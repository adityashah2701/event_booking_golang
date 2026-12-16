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
	"github.com/adityashah2701/event-booking-system/internals/repository"
	"github.com/adityashah2701/event-booking-system/internals/service"
	"github.com/google/uuid"
	"github.com/joho/godotenv"
)

func setupP0Deps(t *testing.T) (context.Context, repository.Store, *service.BookingService, *service.EventService) {
	t.Helper()
	_ = godotenv.Load("../../.env")

	dbURL := os.Getenv("DB_URL")
	redisURL := os.Getenv("REDIS_URL")
	if dbURL == "" || redisURL == "" {
		t.Skip("DB_URL and REDIS_URL required for integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)

	pool, err := database.NewPostgresPool(ctx, dbURL)
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	t.Cleanup(pool.Close)

	rdb, err := database.NewRedisClient(ctx, redisURL)
	if err != nil {
		t.Fatalf("connect redis: %v", err)
	}
	t.Cleanup(func() { _ = rdb.Close() })

	store := repository.NewStore(pool)
	return ctx, store, service.NewBookingService(store, rdb), service.NewEventService(store, rdb)
}

func TestReserveSeats_RejectsPastEvent(t *testing.T) {
	ctx, store, bookingSvc, _ := setupP0Deps(t)

	org, err := store.CreateUser(ctx, sqlc.CreateUserParams{
		Email:        "p0-org-" + uuid.NewString() + "@test.com",
		PasswordHash: "hash",
		Role:         "organizer",
	})
	if err != nil {
		t.Fatal(err)
	}
	buyer, err := store.CreateUser(ctx, sqlc.CreateUserParams{
		Email:        "p0-buyer-" + uuid.NewString() + "@test.com",
		PasswordHash: "hash",
		Role:         "buyer",
	})
	if err != nil {
		t.Fatal(err)
	}

	ev, err := store.CreateEvent(ctx, sqlc.CreateEventParams{
		OrganizerID: org.ID,
		Title:       "Past Concert",
		Description: "Already happened",
		Venue:       "Mumbai",
		StartsAt:    time.Now().UTC().Add(-1 * time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	tier, err := store.CreateTicketTier(ctx, sqlc.CreateTicketTierParams{
		EventID:    ev.ID,
		Name:       "GA",
		PriceCents: 1000,
		TotalSeats: 10,
	})
	if err != nil {
		t.Fatal(err)
	}

	_, err = bookingSvc.ReserveSeats(ctx, buyer.ID, tier.ID, 1, uuid.NewString())
	if !errors.Is(err, domain.ErrEventAlreadyStarted) {
		t.Fatalf("expected ErrEventAlreadyStarted, got %v", err)
	}
}

func TestFinalizePayment_LatePaymentOnExpiredBooking(t *testing.T) {
	ctx, store, bookingSvc, eventSvc := setupP0Deps(t)

	org, _ := store.CreateUser(ctx, sqlc.CreateUserParams{
		Email: "p0-late-org-" + uuid.NewString() + "@test.com", PasswordHash: "hash", Role: "organizer",
	})
	buyer1, _ := store.CreateUser(ctx, sqlc.CreateUserParams{
		Email: "p0-late-b1-" + uuid.NewString() + "@test.com", PasswordHash: "hash", Role: "buyer",
	})
	buyer2, _ := store.CreateUser(ctx, sqlc.CreateUserParams{
		Email: "p0-late-b2-" + uuid.NewString() + "@test.com", PasswordHash: "hash", Role: "buyer",
	})

	ev, err := eventSvc.CreateEvent(ctx, org.ID, "Late Pay Test", "Test late webhooks", "Mumbai", time.Now().UTC().Add(24*time.Hour), []service.TierInput{
		{Name: "Single Seat", PriceCents: 5000, TotalSeats: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	tierID := ev.Tiers[0].ID

	// Case A: Booking expires, seats are STILL free -> late payment recovers and confirms it
	res1, err := bookingSvc.ReserveSeats(ctx, buyer1.ID, tierID, 1, uuid.NewString())
	if err != nil {
		t.Fatal(err)
	}
	_, _ = store.UpdateBookingStatus(ctx, sqlc.UpdateBookingStatusParams{ID: res1.Booking.ID, Status: "EXPIRED"})
	_ = store.IncrementAvailableSeats(ctx, sqlc.IncrementAvailableSeatsParams{ID: tierID, Quantity: 1})

	if err := bookingSvc.FinalizePayment(ctx, res1.Booking.ID, true); err != nil {
		t.Fatalf("late recovery failed: %v", err)
	}
	recovered, _ := bookingSvc.GetBooking(ctx, buyer1.ID, res1.Booking.ID)
	if recovered.Status != "CONFIRMED" {
		t.Fatalf("expected CONFIRMED after seat recovery, got %s", recovered.Status)
	}

	// Case B: Create a second tier where another buyer takes the last seat after expiration -> REFUND_REQUIRED
	tier2, err := store.CreateTicketTier(ctx, sqlc.CreateTicketTierParams{
		EventID: ev.Event.ID, Name: "Sold Out Tier", PriceCents: 5000, TotalSeats: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	res2, err := bookingSvc.ReserveSeats(ctx, buyer1.ID, tier2.ID, 1, uuid.NewString())
	if err != nil {
		t.Fatal(err)
	}
	// Simulate sweeper expiring buyer1's hold and returning the seat
	_, _ = store.UpdateBookingStatus(ctx, sqlc.UpdateBookingStatusParams{ID: res2.Booking.ID, Status: "EXPIRED"})
	_ = store.IncrementAvailableSeats(ctx, sqlc.IncrementAvailableSeatsParams{ID: tier2.ID, Quantity: 1})

	// buyer2 grabs that last seat
	if _, err := bookingSvc.ReserveSeats(ctx, buyer2.ID, tier2.ID, 1, uuid.NewString()); err != nil {
		t.Fatal(err)
	}

	// Now buyer1's late payment webhook arrives -> must become REFUND_REQUIRED
	if err := bookingSvc.FinalizePayment(ctx, res2.Booking.ID, true); err != nil {
		t.Fatalf("late refund flag failed: %v", err)
	}
	flagged, _ := bookingSvc.GetBooking(ctx, buyer1.ID, res2.Booking.ID)
	if flagged.Status != "REFUND_REQUIRED" {
		t.Fatalf("expected REFUND_REQUIRED when seats sold out, got %s", flagged.Status)
	}
}

func TestFinalizePayment_FailedThenRetrySucceeds(t *testing.T) {
	ctx, store, bookingSvc, eventSvc := setupP0Deps(t)

	user, err := store.CreateUser(ctx, sqlc.CreateUserParams{
		Email: "p0-fail-" + uuid.NewString() + "@test.com", PasswordHash: "hash", Role: "organizer",
	})
	if err != nil {
		t.Fatal(err)
	}
	ev, err := eventSvc.CreateEvent(ctx, user.ID, "Failed Pay Test", "Test failed webhooks", "Mumbai", time.Now().UTC().Add(24*time.Hour), []service.TierInput{
		{Name: "GA", PriceCents: 5000, TotalSeats: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	tierID := ev.Tiers[0].ID

	assertState := func(bookingID uuid.UUID, status string, seats int32) {
		t.Helper()
		b, err := bookingSvc.GetBooking(ctx, user.ID, bookingID)
		if err != nil {
			t.Fatal(err)
		}
		tier, err := store.GetTicketTierByID(ctx, tierID)
		if err != nil {
			t.Fatal(err)
		}
		if b.Status != status || tier.AvailableSeats != seats {
			t.Fatalf("expected %s with %d seats, got %s with %d", status, seats, b.Status, tier.AvailableSeats)
		}
	}
	finalize := func(bookingID uuid.UUID, succeeded bool) {
		t.Helper()
		if err := bookingSvc.FinalizePayment(ctx, bookingID, succeeded); err != nil {
			t.Fatal(err)
		}
	}

	res, err := bookingSvc.ReserveSeats(ctx, user.ID, tierID, 1, uuid.NewString())
	if err != nil {
		t.Fatal(err)
	}
	id := res.Booking.ID
	assertState(id, "PENDING", 0)

	finalize(id, false)
	assertState(id, "CANCELLED", 1)

	// a redelivered failure must not release the seat twice
	finalize(id, false)
	assertState(id, "CANCELLED", 1)

	// retry succeeds while the seat is free: seat is re-taken
	finalize(id, true)
	assertState(id, "CONFIRMED", 0)

	// retry succeeds after someone else took the seat: refund
	if err := store.IncrementAvailableSeats(ctx, sqlc.IncrementAvailableSeatsParams{ID: tierID, Quantity: 1}); err != nil {
		t.Fatal(err)
	}
	res2, err := bookingSvc.ReserveSeats(ctx, user.ID, tierID, 1, uuid.NewString())
	if err != nil {
		t.Fatal(err)
	}
	finalize(res2.Booking.ID, false)
	if _, err := bookingSvc.ReserveSeats(ctx, user.ID, tierID, 1, uuid.NewString()); err != nil {
		t.Fatal(err)
	}
	finalize(res2.Booking.ID, true)
	assertState(res2.Booking.ID, "REFUND_REQUIRED", 0)
}
