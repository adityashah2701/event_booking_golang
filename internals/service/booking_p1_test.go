package service_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/adityashah2701/event-booking-system/internals/database"
	"github.com/adityashah2701/event-booking-system/internals/database/sqlc"
	"github.com/adityashah2701/event-booking-system/internals/domain"
	"github.com/adityashah2701/event-booking-system/internals/service"
	"github.com/google/uuid"
)

func TestBooking_EnrichedResponseAndCancelFlows(t *testing.T) {
	ctx, store, bookingSvc, eventSvc := setupP0Deps(t)

	org, err := store.CreateUser(ctx, sqlc.CreateUserParams{
		Email: "p1-org-" + uuid.NewString() + "@test.com", PasswordHash: "hash", Role: "organizer",
	})
	if err != nil {
		t.Fatal(err)
	}
	buyer, err := store.CreateUser(ctx, sqlc.CreateUserParams{
		Email: "p1-buyer-" + uuid.NewString() + "@test.com", PasswordHash: "hash", Role: "buyer",
	})
	if err != nil {
		t.Fatal(err)
	}

	ev, err := eventSvc.CreateEvent(ctx, org.ID, "Go Systems Conf", "Deep dive", "Mumbai", time.Now().UTC().Add(48*time.Hour), []service.TierInput{
		{Name: "VIP Pass", PriceCents: 15000, TotalSeats: 10},
	})
	if err != nil {
		t.Fatal(err)
	}
	tierID := ev.Tiers[0].ID

	// 1. Reserve 2 seats and verify enriched GetBooking & ListMyBooking fields
	res, err := bookingSvc.ReserveSeats(ctx, buyer.ID, tierID, 2, uuid.NewString())
	if err != nil {
		t.Fatal(err)
	}

	detail, err := bookingSvc.GetBooking(ctx, buyer.ID, res.Booking.ID)
	if err != nil {
		t.Fatal(err)
	}
	if detail.EventTitle != "Go Systems Conf" || detail.TierName != "VIP Pass" {
		t.Fatalf("expected enriched event_title & tier_name, got title=%q tier=%q", detail.EventTitle, detail.TierName)
	}

	// 2. Create payment intent twice -> must be idempotent (same payment_intent_id)
	intent1, err := bookingSvc.CreatePaymentIntent(ctx, buyer.ID, res.Booking.ID)
	if err != nil {
		t.Fatalf("first CreatePaymentIntent failed: %v", err)
	}
	intent2, err := bookingSvc.CreatePaymentIntent(ctx, buyer.ID, res.Booking.ID)
	if err != nil {
		t.Fatalf("second CreatePaymentIntent failed: %v", err)
	}
	if intent1.PaymentIntentID == "" || intent1.PaymentIntentID != intent2.PaymentIntentID {
		t.Fatalf("expected identical payment_intent_id, got %q vs %q", intent1.PaymentIntentID, intent2.PaymentIntentID)
	}

	// 3. Cancel PENDING booking -> status becomes USER_CANCELLED and seats return to 10
	cancelled, err := bookingSvc.CancelBooking(ctx, buyer.ID, res.Booking.ID)
	if err != nil {
		t.Fatalf("cancel PENDING booking failed: %v", err)
	}
	if cancelled.Status != "USER_CANCELLED" {
		t.Fatalf("expected USER_CANCELLED, got %s", cancelled.Status)
	}
	evAfter, _ := eventSvc.GetEventDetail(ctx, ev.Event.ID)
	if evAfter.Tiers[0].AvailableSeats != 10 {
		t.Fatalf("expected 10 available seats after cancel, got %d", evAfter.Tiers[0].AvailableSeats)
	}

	// 4. Cancelling again or paying a cancelled booking must return ErrInvalidBookingState
	if _, err := bookingSvc.CancelBooking(ctx, buyer.ID, res.Booking.ID); !errors.Is(err, domain.ErrInvalidBookingState) {
		t.Fatalf("expected ErrInvalidBookingState on double cancel, got %v", err)
	}
	if _, err := bookingSvc.CreatePaymentIntent(ctx, buyer.ID, res.Booking.ID); !errors.Is(err, domain.ErrInvalidBookingState) {
		t.Fatalf("expected ErrInvalidBookingState on pay after cancel, got %v", err)
	}

	// 5. Confirm a booking then cancel before event starts -> status becomes REFUND_REQUIRED + seats restored
	res2, err := bookingSvc.ReserveSeats(ctx, buyer.ID, tierID, 3, uuid.NewString())
	if err != nil {
		t.Fatal(err)
	}
	if err := bookingSvc.FinalizePayment(ctx, res2.Booking.ID, true); err != nil {
		t.Fatal(err)
	}

	refundedCancel, err := bookingSvc.CancelBooking(ctx, buyer.ID, res2.Booking.ID)
	if err != nil {
		t.Fatalf("cancel CONFIRMED booking failed: %v", err)
	}
	if refundedCancel.Status != "REFUND_REQUIRED" {
		t.Fatalf("expected REFUND_REQUIRED, got %s", refundedCancel.Status)
	}
	evAfter2, _ := eventSvc.GetEventDetail(ctx, ev.Event.ID)
	if evAfter2.Tiers[0].AvailableSeats != 10 {
		t.Fatalf("expected 10 available seats after confirmed cancel, got %d", evAfter2.Tiers[0].AvailableSeats)
	}
}

// reserveForCancelTest creates a 10-seat event and a PENDING 2-seat booking on it.
func reserveForCancelTest(t *testing.T) (ctx context.Context, svc *service.BookingService, events *service.EventService, userID, eventID, bookingID uuid.UUID) {
	t.Helper()
	ctx, store, svc, events := setupP0Deps(t)

	user, err := store.CreateUser(ctx, sqlc.CreateUserParams{
		Email: "p1-" + uuid.NewString() + "@test.com", PasswordHash: "hash", Role: "buyer",
	})
	if err != nil {
		t.Fatal(err)
	}
	ev, err := events.CreateEvent(ctx, user.ID, "Cancel Test", "test", "Mumbai", time.Now().UTC().Add(48*time.Hour), []service.TierInput{
		{Name: "GA", PriceCents: 1000, TotalSeats: 10},
	})
	if err != nil {
		t.Fatal(err)
	}
	res, err := svc.ReserveSeats(ctx, user.ID, ev.Tiers[0].ID, 2, uuid.NewString())
	if err != nil {
		t.Fatal(err)
	}
	return ctx, svc, events, user.ID, ev.Event.ID, res.Booking.ID
}

func outboxEventCount(t *testing.T, ctx context.Context, bookingID uuid.UUID, where string) int {
	t.Helper()
	pool, err := database.NewPostgresPool(ctx, os.Getenv("DB_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	var n int
	err = pool.QueryRow(ctx, "SELECT count(*) FROM outbox_events WHERE partition_key = $1 AND "+where, bookingID.String()).Scan(&n)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestCancelBooking_ConfirmedEmitsRefundEvent(t *testing.T) {
	ctx, svc, _, userID, _, id := reserveForCancelTest(t)
	if err := svc.FinalizePayment(ctx, id, true); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CancelBooking(ctx, userID, id); err != nil {
		t.Fatal(err)
	}
	if n := outboxEventCount(t, ctx, id, "event_type = 'booking.refund_required'"); n != 1 {
		t.Fatalf("expected 1 booking.refund_required event, got %d", n)
	}
	if n := outboxEventCount(t, ctx, id, "event_type = 'booking.cancelled' AND payload->>'refund_required' = 'true'"); n != 1 {
		t.Fatalf("expected booking.cancelled with refund_required=true, got %d", n)
	}
}

func TestCreatePaymentIntent_FirstCallStatus(t *testing.T) {
	ctx, svc, _, userID, _, id := reserveForCancelTest(t)
	intent, err := svc.CreatePaymentIntent(ctx, userID, id)
	if err != nil {
		t.Fatal(err)
	}
	if intent.Status != "requires_payment_method" {
		t.Fatalf("expected requires_payment_method, got %s", intent.Status)
	}
}

func TestFinalizePayment_AfterUserCancel(t *testing.T) {
	ctx, svc, events, userID, eventID, id := reserveForCancelTest(t)
	if _, err := svc.CancelBooking(ctx, userID, id); err != nil {
		t.Fatal(err)
	}

	// A failure changes nothing; a success is refunded once, even if redelivered.
	if err := svc.FinalizePayment(ctx, id, false); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := svc.FinalizePayment(ctx, id, true); err != nil {
			t.Fatal(err)
		}
	}

	b, err := svc.GetBooking(ctx, userID, id)
	if err != nil {
		t.Fatal(err)
	}
	if b.Status != "REFUND_REQUIRED" {
		t.Fatalf("expected REFUND_REQUIRED, got %s", b.Status)
	}
	ev, err := events.GetEventDetail(ctx, eventID)
	if err != nil {
		t.Fatal(err)
	}
	if ev.Tiers[0].AvailableSeats != 10 {
		t.Fatalf("expected seats to stay free (10), got %d", ev.Tiers[0].AvailableSeats)
	}
	if n := outboxEventCount(t, ctx, id, "event_type = 'booking.confirmed'"); n != 0 {
		t.Fatalf("expected no booking.confirmed event, got %d", n)
	}
	if n := outboxEventCount(t, ctx, id, "event_type = 'booking.refund_required'"); n != 1 {
		t.Fatalf("expected 1 booking.refund_required event, got %d", n)
	}
}
