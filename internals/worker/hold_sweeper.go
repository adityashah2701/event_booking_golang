package worker

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/adityashah2701/event-booking-system/internals/database/sqlc"
	"github.com/adityashah2701/event-booking-system/internals/outbox"
	"github.com/adityashah2701/event-booking-system/internals/repository"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

const holdSweeperBatchSize = 100

type HoldSweeper struct {
	store repository.Store
	redis *redis.Client
}

func NewHoldSweeper(store repository.Store, rdb *redis.Client) *HoldSweeper {
	return &HoldSweeper{
		store: store,
		redis: rdb,
	}
}

func (s *HoldSweeper) Run(ctx context.Context) {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for ctx.Err() == nil {
				released, err := s.sweepBatch(ctx)
				if err != nil {
					slog.ErrorContext(ctx, "hold sweeper failed", "err", err)
					break
				}
				if released > 0 {
					slog.InfoContext(ctx, "swept expired seat holds", "released_booking", released)
				}
				if released < holdSweeperBatchSize {
					break
				}
			}

		}
	}
}

func (s *HoldSweeper) sweepBatch(ctx context.Context) (int, error) {
	var expired []sqlc.GetExpiredPendingBookingsRow
	tierIDs := map[uuid.UUID]struct{}{}

	err := s.store.ExecTx(ctx, func(q *sqlc.Queries) error {
		var err error
		expired, err = q.GetExpiredPendingBookings(ctx)
		if err != nil || len(expired) == 0 {
			return err
		}

		for _, b := range expired {
			if _, err := q.UpdateBookingStatus(ctx, sqlc.UpdateBookingStatusParams{
				ID:     b.ID,
				Status: "EXPIRED",
			}); err != nil {
				return err
			}

			if err := q.IncrementAvailableSeats(ctx, sqlc.IncrementAvailableSeatsParams{
				Quantity: b.Quantity,
				ID:       b.TierID,
			}); err != nil {
				return err
			}

			if err := outbox.Write(ctx, q, outbox.TopicBookingEvents, b.ID.String(), "booking.expired", map[string]any{
				"booking_id": b.ID,
				"user_id":    b.UserID,
				"tier_id":    b.TierID,
				"quantity":   b.Quantity,
				"expired_at": time.Now().UTC(),
			}); err != nil {
				return err
			}

			tierIDs[b.TierID] = struct{}{}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}

	for tierID := range tierIDs {
		if tier, err := s.store.GetTicketTierByID(ctx, tierID); err == nil {
			_ = s.redis.Del(ctx, fmt.Sprintf("event:details:v2:%s", tier.EventID)).Err()
		}
	}

	return len(expired), nil
}
