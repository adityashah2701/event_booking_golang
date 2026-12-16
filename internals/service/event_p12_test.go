package service_test

import (
	"errors"
	"testing"
	"time"

	"github.com/adityashah2701/event-booking-system/internals/database/sqlc"
	"github.com/adityashah2701/event-booking-system/internals/domain"
	"github.com/adityashah2701/event-booking-system/internals/service"
	"github.com/google/uuid"
)

func TestEvents_PartialPatchTiersSearchAndCancelCascade(t *testing.T) {
	ctx, store, bookingSvc, eventSvc := setupP0Deps(t)

	org, err := store.CreateUser(ctx, sqlc.CreateUserParams{
		Email: "p12-org-" + uuid.NewString() + "@test.com", PasswordHash: "hash", Role: "organizer",
	})
	if err != nil {
		t.Fatal(err)
	}
	buyer, err := store.CreateUser(ctx, sqlc.CreateUserParams{
		Email: "p12-buyer-" + uuid.NewString() + "@test.com", PasswordHash: "hash", Role: "buyer",
	})
	if err != nil {
		t.Fatal(err)
	}

	uniqueTag := "KubeSummit-" + uuid.NewString()[:8]
	ev, err := eventSvc.CreateEvent(ctx, org.ID, uniqueTag, "Cloud native architecture conference", "BKC Mumbai", time.Now().UTC().Add(72*time.Hour), []service.TierInput{
		{Name: "Early Bird", PriceCents: 10000, TotalSeats: 5},
	})
	if err != nil {
		t.Fatal(err)
	}
	tierID := ev.Tiers[0].ID

	// 1. True partial PATCH: update ONLY title, keep venue & description intact
	newTitle := uniqueTag + " Extended"
	patched, err := eventSvc.UpdateEvent(ctx, org.ID, ev.Event.ID, service.UpdateEventInput{Title: &newTitle})
	if err != nil {
		t.Fatalf("partial update failed: %v", err)
	}
	if patched.Event.Title != newTitle || patched.Event.Venue != "BKC Mumbai" {
		t.Fatalf("partial patch corrupted fields: title=%q venue=%q", patched.Event.Title, patched.Event.Venue)
	}

	// 2. Add a second tier + reserve 3 seats on Early Bird
	vipTier, err := eventSvc.AddTier(ctx, org.ID, ev.Event.ID, service.TierInput{
		Name: "VIP", PriceCents: 50000, TotalSeats: 10,
	})
	if err != nil {
		t.Fatalf("AddTier failed: %v", err)
	}

	resPending, err := bookingSvc.ReserveSeats(ctx, buyer.ID, tierID, 2, uuid.NewString())
	if err != nil {
		t.Fatal(err)
	}
	resConfirmed, err := bookingSvc.ReserveSeats(ctx, buyer.ID, tierID, 1, uuid.NewString())
	if err != nil {
		t.Fatal(err)
	}
	if err := bookingSvc.FinalizePayment(ctx, resConfirmed.Booking.ID, true); err != nil {
		t.Fatal(err)
	}

	// 3. Tier edit guard: shrinking below 3 reserved seats must fail
	tooSmall := int32(2)
	if _, err := eventSvc.UpdateTier(ctx, org.ID, ev.Event.ID, tierID, service.UpdateTierInput{TotalSeats: &tooSmall}); !errors.Is(err, domain.ErrTierCapacityTooLow) {
		t.Fatalf("expected ErrTierCapacityTooLow, got %v", err)
	}
	// Increasing total_seats 5 -> 8 bumps available_seats 2 -> 5
	bigger := int32(8)
	updatedTier, err := eventSvc.UpdateTier(ctx, org.ID, ev.Event.ID, tierID, service.UpdateTierInput{TotalSeats: &bigger})
	if err != nil || updatedTier.AvailableSeats != 5 {
		t.Fatalf("expected available_seats=5 after resize, got %d (err=%v)", updatedTier.AvailableSeats, err)
	}

	// 4. Search filters (q + venue + max_price)
	foundPage, err := eventSvc.ListUpcomingEvents(ctx, service.EventFilter{
		Query:         uniqueTag,
		Venue:         "BKC",
		MaxPriceCents: 15000,
		Limit:         10,
	})
	if err != nil || len(foundPage.Events) != 1 {
		t.Fatalf("expected 1 filtered event, got %d (err=%v)", len(foundPage.Events), err)
	}

	// 5. Organizer dashboard & attendee list
	mine, err := eventSvc.ListMyEvents(ctx, org.ID)
	if err != nil || len(mine) != 1 || mine[0].ReservedSeats != 3 {
		t.Fatalf("expected 1 organizer event with 3 reserved seats, got %+v (err=%v)", mine, err)
	}
	attendees, err := eventSvc.ListEventBookings(ctx, org.ID, ev.Event.ID, "CONFIRMED", "")
	if err != nil || len(attendees.Bookings) != 1 || attendees.Bookings[0].BuyerEmail != buyer.Email {
		t.Fatalf("expected 1 confirmed attendee, got %+v (err=%v)", attendees, err)
	}

	// 6. Cancel event -> PENDING becomes CANCELLED, CONFIRMED becomes REFUND_REQUIRED, new bookings blocked
	cancelRes, err := eventSvc.CancelEvent(ctx, org.ID, ev.Event.ID)
	if err != nil {
		t.Fatalf("CancelEvent failed: %v", err)
	}
	if cancelRes.CancelledBookings != 1 || cancelRes.RefundsRequired != 1 {
		t.Fatalf("expected 1 cancelled + 1 refund required, got %+v", cancelRes)
	}

	b1, _ := bookingSvc.GetBooking(ctx, buyer.ID, resPending.Booking.ID)
	b2, _ := bookingSvc.GetBooking(ctx, buyer.ID, resConfirmed.Booking.ID)
	if b1.Status != "CANCELLED" || b2.Status != "REFUND_REQUIRED" {
		t.Fatalf("unexpected cascaded statuses: pending->%s confirmed->%s", b1.Status, b2.Status)
	}

	if _, err := bookingSvc.ReserveSeats(ctx, buyer.ID, vipTier.ID, 1, uuid.NewString()); !errors.Is(err, domain.ErrEventCancelled) {
		t.Fatalf("expected ErrEventCancelled when booking cancelled event, got %v", err)
	}
}