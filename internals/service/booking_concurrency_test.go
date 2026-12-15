package service_test

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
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

func TestReserveSeats_ZeroOversellUnderHighConcurrency(t *testing.T) {
	_ = godotenv.Load("../../.env")

	dbURL := os.Getenv("DB_URL")
	redisURL := os.Getenv("REDIS_URL")
	if dbURL == "" || redisURL == "" {
		t.Skip("DB_URL and REDIS_URL required for integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pool, err := database.NewPostgresPool(ctx, dbURL)
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	defer pool.Close()

	rdb, err := database.NewRedisClient(ctx, redisURL)
	if err != nil {
		t.Fatalf("connect redis: %v", err)
	}
	defer rdb.Close()

	queries := repository.NewStore(pool)
	eventSvc := service.NewEventService(queries, rdb)
	bookingSvc := service.NewBookingService(queries, rdb)

	org, err := queries.CreateUser(ctx, sqlc.CreateUserParams{
		Email:        "race-org-" + uuid.NewString() + "@test.com",
		PasswordHash: "not-used-in-test",
		Role:         "organizer",
	})
	if err != nil {
		t.Fatalf("create organizer: %v", err)
	}

	const totalSeats int32 = 5
	const concurrentBuyers = 50

	ev, err := eventSvc.CreateEvent(
		ctx,
		org.ID,
		"Flash Sale Concert",
		"High concurrency seat locking verification test",
		"Mumbai",
		time.Now().UTC().Add(48*time.Hour),
		[]service.TierInput{
			{Name: "Front Row", PriceCents: 100000, TotalSeats: totalSeats},
		},
	)
	if err != nil {
		t.Fatalf("create event: %v", err)
	}
	tierID := ev.Tiers[0].ID

	buyers := make([]uuid.UUID, concurrentBuyers)
	for i := range concurrentBuyers {
		u, err := queries.CreateUser(ctx, sqlc.CreateUserParams{
			Email:        "race-buyer-" + uuid.NewString() + "@test.com",
			PasswordHash: "not-used-in-test",
			Role:         "buyer",
		})
		if err != nil {
			t.Fatalf("create buyer %d: %v", i, err)
		}
		buyers[i] = u.ID
	}

	var wg sync.WaitGroup
	startGate := make(chan struct{})
	var succeeded atomic.Int32
	var soldOut atomic.Int32

	for i := range concurrentBuyers {
		wg.Add(1)
		go func(buyerID uuid.UUID) {
			defer wg.Done()
			<-startGate

			_, err := bookingSvc.ReserveSeats(ctx, buyerID, tierID, 1, uuid.NewString())
			switch {
			case err == nil:
				succeeded.Add(1)
			case errors.Is(err, domain.ErrSoldOut):
				soldOut.Add(1)
			default:
				t.Errorf("unexpected booking error: %v", err)
			}
		}(buyers[i])
	}

	// Release all 50 goroutines at the exact same instant
	close(startGate)
	wg.Wait()

	if succeeded.Load() != totalSeats {
		t.Fatalf("expected exactly %d bookings to succeed, got %d", totalSeats, succeeded.Load())
	}
	if soldOut.Load() != concurrentBuyers-totalSeats {
		t.Fatalf("expected %d sold-out rejections, got %d", concurrentBuyers-totalSeats, soldOut.Load())
	}

	detail, err := eventSvc.GetEventDetail(ctx, ev.Event.ID)
	if err != nil {
		t.Fatalf("fetch event detail: %v", err)
	}
	if detail.Tiers[0].AvailableSeats != 0 {
		t.Fatalf("expected 0 remaining seats, got %d", detail.Tiers[0].AvailableSeats)
	}
}
