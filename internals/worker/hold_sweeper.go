package worker

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/adityashah2701/event-booking-system/internals/database/sqlc"
	"github.com/adityashah2701/event-booking-system/internals/outbox"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

type HoldSweeper struct {
	pool    *pgxpool.Pool
	queries *sqlc.Queries
	redis   *redis.Client
}

func NewHoldSweeper(pool *pgxpool.Pool, q *sqlc.Queries, rdb *redis.Client) *HoldSweeper {
	return &HoldSweeper{
		pool:    pool,
		queries: q,
		redis:   rdb,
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
			released, err := s.sweepBatch(ctx)
			if err != nil {
				slog.ErrorContext(ctx, "hold sweeper failed", "err", err)
			} else if released > 0 {
				slog.InfoContext(ctx, "swept expired seat holds", "released_booking", released)
			}

		}
	}
}

func (s *HoldSweeper) sweepBatch(ctx context.Context) (int, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}

	defer tx.Rollback(ctx)

	qtx := s.queries.WithTx(tx)

	expired, err := qtx.GetExpiredPendingBookings(ctx)
	if err != nil || len(expired) == 0 {
		return 0, err
	}

	tierIDs := make(map[uuid.UUID]struct{}, len(expired))

	for _, b := range expired {
		if _, err := qtx.UpdateBookingStatus(ctx, sqlc.UpdateBookingStatusParams{
			ID:     b.ID,
			Status: "EXPIRED",
		}); err != nil {
			return 0, nil
		}

		if err := qtx.IncrementAvailableSeats(ctx, sqlc.IncrementAvailableSeatsParams{
			Quantity: b.Quantity,
			ID:       b.TierID,
		}); err != nil {
			return 0, err
		}

		if err := outbox.Write(ctx, qtx, outbox.TopicBookingEvents, b.ID.String(), "booking.expired", map[string]any{
			"booking_id": b.ID,
			"user_id":    b.UserID,
			"tier_id":    b.TierID,
			"quantity":   b.Quantity,
			"expired_at": time.Now().UTC(),
		}); err != nil {
			return 0, nil
		}

		tierIDs[b.TierID] = struct{}{}
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}

	for tierID := range tierIDs {
		if tier, err := s.queries.GetTicketTierByID(ctx, tierID); err == nil {
			_ = s.redis.Del(ctx, fmt.Sprintf("event:detail:%s", tier.EventID)).Err()
		}
	}

	return len(expired), nil
}
