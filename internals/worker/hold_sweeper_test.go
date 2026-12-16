package worker

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/adityashah2701/event-booking-system/internals/database"
	"github.com/adityashah2701/event-booking-system/internals/database/sqlc"
	"github.com/adityashah2701/event-booking-system/internals/repository"
	"github.com/google/uuid"
	"github.com/joho/godotenv"
)

func TestSweepBatch_InvalidatesEventCache(t *testing.T) {
	_ = godotenv.Load("../../.env")
	dbURL, redisURL := os.Getenv("DB_URL"), os.Getenv("REDIS_URL")
	if dbURL == "" || redisURL == "" {
		t.Skip("DB_URL and REDIS_URL required for integration test")
	}
	ctx := context.Background()
	pool, err := database.NewPostgresPool(ctx, dbURL)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	rdb, err := database.NewRedisClient(ctx, redisURL)
	if err != nil {
		t.Fatal(err)
	}
	defer rdb.Close()
	store := repository.NewStore(pool)

	u, err := store.CreateUser(ctx, sqlc.CreateUserParams{Email: "sweep-" + uuid.NewString() + "@test.com", PasswordHash: "hash", Role: "buyer"})
	if err != nil {
		t.Fatal(err)
	}
	ev, err := store.CreateEvent(ctx, sqlc.CreateEventParams{OrganizerID: u.ID, Title: "Sweep", Description: "sweep test", Venue: "Hall", StartsAt: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	tier, err := store.CreateTicketTier(ctx, sqlc.CreateTicketTierParams{EventID: ev.ID, Name: "GA", PriceCents: 100, TotalSeats: 5})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.DecrementAvailableSeats(ctx, sqlc.DecrementAvailableSeatsParams{Quantity: 1, ID: tier.ID}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateBooking(ctx, sqlc.CreateBookingParams{UserID: u.ID, TierID: tier.ID, Quantity: 1, TotalCents: 100, IdemKey: uuid.NewString(), ExpiresAt: time.Now().Add(-time.Minute)}); err != nil {
		t.Fatal(err)
	}

	// Must match service.eventCacheKey.
	key := fmt.Sprintf("event:details:v2:%s", ev.ID)
	if err := rdb.Set(ctx, key, "stale", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	defer rdb.Del(ctx, key)

	s := NewHoldSweeper(store, rdb)
	for {
		n, err := s.sweepBatch(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if n < holdSweeperBatchSize {
			break
		}
	}
	if n, err := rdb.Exists(ctx, key).Result(); err != nil || n != 0 {
		t.Fatalf("expected %s to be deleted (exists=%d, err=%v)", key, n, err)
	}
}
