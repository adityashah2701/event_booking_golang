package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/adityashah2701/event-booking-system/internals/database/sqlc"
	"github.com/adityashah2701/event-booking-system/internals/domain"
	"github.com/adityashah2701/event-booking-system/internals/outbox"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

const bookingHoldDuration = 10 * time.Minute

type BookingService struct {
	pool    *pgxpool.Pool
	queries *sqlc.Queries
	redis   *redis.Client
}

type ReserveResult struct {
	Booking  sqlc.Booking `json:"booking"`
	Replayed bool         `json:"-"`
}

func NewBookingService(pool *pgxpool.Pool, q *sqlc.Queries, rdb *redis.Client) *BookingService {
	return &BookingService{
		pool:    pool,
		queries: q,
		redis:   rdb,
	}
}

func (s *BookingService) ReserveSeats(
	ctx context.Context,
	userID, tierID uuid.UUID,
	qty int32,
	idemKey string,
) (*ReserveResult, error) {
	idemKey = strings.TrimSpace(idemKey)

	if idemKey == "" || len(idemKey) > 128 {
		return nil, domain.ErrInvalidInput
	}

	if existing, err := s.queries.GetBookingByIdemKey(ctx, sqlc.GetBookingByIdemKeyParams{
		UserID:  userID,
		IdemKey: idemKey,
	}); err == nil {
		return &ReserveResult{
			Booking:  existing,
			Replayed: true,
		}, nil
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	lockKey := fmt.Sprintf("idem:%s:%s", userID, idemKey)

	acquired, err := s.redis.SetNX(ctx, lockKey, "PROCESSING", 30*time.Second).Result()

	if err != nil {
		return nil, fmt.Errorf("acquire idempotency lock: %w", err)
	}

	if !acquired {
		return nil, domain.ErrDuplicateRequest
	}

	defer func() {
		_ = s.redis.Del(context.Background(), lockKey).Err()

	}()

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})

	if err != nil {
		return nil, err
	}

	defer tx.Rollback(ctx)

	qtx := s.queries.WithTx(tx)

	tier, err := qtx.GetTicketTierForUpdate(ctx, tierID)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.ErrNotFound
		}

		return nil, err
	}

	if tier.AvailableSeats < qty {
		return nil, domain.ErrSoldOut
	}

	if err := qtx.DecrementAvailableSeats(ctx, sqlc.DecrementAvailableSeatsParams{
		Quantity: qty,
		ID:       tierID,
	}); err != nil {
		return nil, err
	}

	expiresAt := time.Now().UTC().Add(bookingHoldDuration)

	booking, err := qtx.CreateBooking(ctx, sqlc.CreateBookingParams{
		UserID:     userID,
		TierID:     tierID,
		Quantity:   qty,
		TotalCents: int64(qty) * tier.PriceCents,
		IdemKey:    idemKey,
		ExpiresAt:  expiresAt,
	})
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			existing, fetchErr := s.queries.GetBookingByIdemKey(ctx, sqlc.GetBookingByIdemKeyParams{
				UserID:  userID,
				IdemKey: idemKey,
			})
			if fetchErr == nil {
				return &ReserveResult{Booking: existing, Replayed: true}, nil
			}
		}
		return nil, err
	}

	if err := outbox.Write(ctx, qtx, outbox.TopicBookingEvents, booking.ID.String(), "booking.reserved", map[string]any{
		"booking_id":  booking.ID,
		"user_id":     booking.UserID,
		"event_id":    tier.EventID,
		"tier_id":     booking.TierID,
		"quantity":    booking.Quantity,
		"total_cents": booking.TotalCents,
		"expires_at":  booking.ExpiresAt,
	}); err != nil {
		return nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}

	_ = s.redis.Del(ctx, eventCacheKey(tier.EventID)).Err()

	return &ReserveResult{Booking: booking, Replayed: false}, nil
}

func (s *BookingService) GetBooking(ctx context.Context, userID, bookingID uuid.UUID) (sqlc.Booking, error) {
	booking, err := s.queries.GetBookingByIDForUser(ctx, sqlc.GetBookingByIDForUserParams{
		ID:     bookingID,
		UserID: userID,
	})

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return sqlc.Booking{}, domain.ErrNotFound
		}
		return sqlc.Booking{}, err
	}

	return booking, nil
}

func (s *BookingService) ListMyBooking(ctx context.Context, userID uuid.UUID) ([]sqlc.Booking, error) {
	bookings, err := s.queries.ListBookingsByUser(ctx, userID)

	if err != nil {
		return nil, err
	}

	if bookings == nil {
		return []sqlc.Booking{}, nil
	}
	return bookings, nil
}

func (s *BookingService) FinalizePayment(ctx context.Context, bookingID uuid.UUID, succeeded bool) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) // early returns (non-PENDING, errors) must release the row lock

	qtx := s.queries.WithTx(tx)

	booking, err := qtx.GetBookingForUpdate(ctx, bookingID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ErrNotFound
		}
		return err
	}

	if booking.Status != "PENDING" {
		return nil
	}

	if succeeded {
		updated, err := qtx.UpdateBookingStatus(ctx, sqlc.UpdateBookingStatusParams{
			ID:     booking.ID,
			Status: "CONFIRMED",
		})

		if err != nil {
			return err
		}

		if err := outbox.Write(ctx, qtx, outbox.TopicBookingEvents, updated.ID.String(), "booking.confirmed", map[string]any{
			"booking_id":   updated.ID,
			"user_id":      updated.UserID,
			"tier_id":      updated.TierID,
			"quantity":     updated.Quantity,
			"total_cents":  updated.TotalCents,
			"confirmed_at": time.Now().UTC(),
		}); err != nil {
			return err
		}
	} else {
		updated, err := qtx.UpdateBookingStatus(ctx, sqlc.UpdateBookingStatusParams{
			ID:     booking.ID,
			Status: "CANCELLED",
		})

		if err != nil {
			return err
		}

		if err := qtx.IncrementAvailableSeats(ctx, sqlc.IncrementAvailableSeatsParams{
			Quantity: booking.Quantity,
			ID:       booking.TierID,
		}); err != nil {
			return err
		}

		if err := outbox.Write(ctx, qtx, outbox.TopicBookingEvents, updated.ID.String(), "booking.cancelled", map[string]any{
			"booking_id":   updated.ID,
			"user_id":      updated.UserID,
			"tier_id":      updated.TierID,
			"quantity":     updated.Quantity,
			"payment":      "payment_failed",
			"confirmed_at": time.Now().UTC(),
		}); err != nil {
			return err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return err
	}

	if !succeeded {
		if tier, err := s.queries.GetTicketTierByID(ctx, booking.TierID); err == nil {
			_ = s.redis.Del(ctx, eventCacheKey(tier.EventID)).Err()
		}
	}

	return nil
}
