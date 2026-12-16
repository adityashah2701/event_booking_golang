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
	"github.com/adityashah2701/event-booking-system/internals/repository"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/redis/go-redis/v9"
)

var errReplayed = errors.New("booking replayed")

const bookingHoldDuration = 10 * time.Minute

type BookingService struct {
	store repository.Store
	redis *redis.Client
}

type ReserveResult struct {
	Booking  sqlc.Booking `json:"booking"`
	Replayed bool         `json:"-"`
}

func NewBookingService(store repository.Store, rdb *redis.Client) *BookingService {
	return &BookingService{
		store: store,
		redis: rdb,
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

	if existing, err := s.store.GetBookingByIdemKey(ctx, sqlc.GetBookingByIdemKeyParams{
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

	var (
		tier     sqlc.GetTicketTierForUpdateRow
		booking  sqlc.Booking
		replayed *sqlc.Booking
	)

	err = s.store.ExecTx(ctx, func(q *sqlc.Queries) error {
		var err error
		tier, err = q.GetTicketTierForUpdate(ctx, tierID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return domain.ErrNotFound
			}
			return err
		}

		if !tier.EventStartsAt.After(time.Now().UTC()) {
			return domain.ErrEventAlreadyStarted
		}

		if tier.AvailableSeats < qty {
			return domain.ErrSoldOut
		}

		if err := q.DecrementAvailableSeats(ctx, sqlc.DecrementAvailableSeatsParams{
			Quantity: qty,
			ID:       tierID,
		}); err != nil {
			return err
		}

		booking, err = q.CreateBooking(ctx, sqlc.CreateBookingParams{
			UserID:     userID,
			TierID:     tierID,
			Quantity:   qty,
			TotalCents: int64(qty) * tier.PriceCents,
			IdemKey:    idemKey,
			ExpiresAt:  time.Now().UTC().Add(bookingHoldDuration),
		})
		if err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "23505" {
				// the tx is aborted; read the winner outside it via the store
				existing, fetchErr := s.store.GetBookingByIdemKey(ctx, sqlc.GetBookingByIdemKeyParams{
					UserID:  userID,
					IdemKey: idemKey,
				})
				if fetchErr == nil {
					replayed = &existing
					return errReplayed
				}
			}
			return err
		}

		return outbox.Write(ctx, q, outbox.TopicBookingEvents, booking.ID.String(), "booking.reserved", map[string]any{
			"booking_id":  booking.ID,
			"user_id":     booking.UserID,
			"event_id":    tier.EventID,
			"tier_id":     booking.TierID,
			"quantity":    booking.Quantity,
			"total_cents": booking.TotalCents,
			"expires_at":  booking.ExpiresAt,
		})
	})
	if errors.Is(err, errReplayed) {
		return &ReserveResult{Booking: *replayed, Replayed: true}, nil
	}
	if err != nil {
		return nil, err
	}

	_ = s.redis.Del(ctx, eventCacheKey(tier.EventID)).Err()

	return &ReserveResult{Booking: booking, Replayed: false}, nil
}

func (s *BookingService) GetBooking(ctx context.Context, userID, bookingID uuid.UUID) (sqlc.Booking, error) {
	booking, err := s.store.GetBookingByIDForUser(ctx, sqlc.GetBookingByIDForUserParams{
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
	bookings, err := s.store.ListBookingsByUser(ctx, userID)

	if err != nil {
		return nil, err
	}

	if bookings == nil {
		return []sqlc.Booking{}, nil
	}
	return bookings, nil
}

func (s *BookingService) FinalizePayment(ctx context.Context, bookingID uuid.UUID, succeeded bool) error {
	var invalidateEventID uuid.UUID

	err := s.store.ExecTx(ctx, func(q *sqlc.Queries) error {
		booking, err := q.GetBookingForUpdate(ctx, bookingID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return domain.ErrNotFound
			}
			return err
		}
		switch booking.Status {
		case "PENDING":
			if succeeded {
				updated, err := q.UpdateBookingStatus(ctx, sqlc.UpdateBookingStatusParams{
					ID:     booking.ID,
					Status: "CONFIRMED",
				})
				if err != nil {
					return err
				}

				return outbox.Write(ctx, q, outbox.TopicBookingEvents, updated.ID.String(), "booking.confirmed", map[string]any{
					"booking_id":   updated.ID,
					"user_id":      updated.UserID,
					"tier_id":      updated.TierID,
					"quantity":     updated.Quantity,
					"total_cents":  updated.TotalCents,
					"confirmed_at": time.Now().UTC(),
				})
			}

			updated, err := q.UpdateBookingStatus(ctx, sqlc.UpdateBookingStatusParams{
				ID:     booking.ID,
				Status: "CANCELLED",
			})
			if err != nil {
				return err
			}

			if err := q.IncrementAvailableSeats(ctx, sqlc.IncrementAvailableSeatsParams{
				Quantity: booking.Quantity,
				ID:       booking.TierID,
			}); err != nil {
				return err
			}

			if tier, err := q.GetTicketTierByID(ctx, booking.TierID); err == nil {
				invalidateEventID = tier.EventID
			}

			return outbox.Write(ctx, q, outbox.TopicBookingEvents, updated.ID.String(), "booking.cancelled", map[string]any{
				"booking_id":   updated.ID,
				"user_id":      updated.UserID,
				"tier_id":      updated.TierID,
				"quantity":     updated.Quantity,
				"reason":       "payment_failed",
				"cancelled_at": time.Now().UTC(),
			})
		case "EXPIRED", "CANCELLED":
			if !succeeded {
				return nil
			}

			tier, err := q.GetTicketTierForUpdate(ctx, booking.TierID)
			if err != nil {
				return err
			}

			if tier.EventStartsAt.After(time.Now().UTC()) && tier.AvailableSeats >= booking.Quantity {
				if err := q.DecrementAvailableSeats(ctx, sqlc.DecrementAvailableSeatsParams{
					Quantity: booking.Quantity,
					ID:       booking.TierID,
				}); err != nil {
					return err
				}

				updated, err := q.UpdateBookingStatus(ctx, sqlc.UpdateBookingStatusParams{
					ID:     booking.ID,
					Status: "CONFIRMED",
				})
				if err != nil {
					return err
				}

				invalidateEventID = tier.EventID
				return outbox.Write(ctx, q, outbox.TopicBookingEvents, updated.ID.String(), "booking.confirmed", map[string]any{
					"booking_id":             updated.ID,
					"user_id":                updated.UserID,
					"tier_id":                updated.TierID,
					"quantity":               updated.Quantity,
					"total_cents":            updated.TotalCents,
					"recovered_from_expired": true,
					"confirmed_at":           time.Now().UTC(),
				})
			}
			updated, err := q.UpdateBookingStatus(ctx, sqlc.UpdateBookingStatusParams{
				ID:     booking.ID,
				Status: "REFUND_REQUIRED",
			})

			if err != nil {
				return err
			}

			return outbox.Write(ctx, q, outbox.TopicBookingEvents, updated.ID.String(), "booking.refund_required", map[string]any{
				"booking_id":  updated.ID,
				"user_id":     updated.UserID,
				"tier_id":     updated.TierID,
				"quantity":    updated.Quantity,
				"total_cents": updated.TotalCents,
				"reason":      "late_payment_seats_unavailable",
				"flagged_at":  time.Now().UTC(),
			})
		default:
			return nil
		}
	})
	if err != nil {
		return err
	}

	if invalidateEventID != uuid.Nil {
		_ = s.redis.Del(ctx, eventCacheKey(invalidateEventID)).Err()
	}

	return nil
}
