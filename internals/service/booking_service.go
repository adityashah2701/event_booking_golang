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

type PaymentIntent struct {
	PaymentIntentID string    `json:"payment_intent_id"`
	BookingID       uuid.UUID `json:"booking_id"`
	AmountCents     int64     `json:"amount_cents"`
	Currency        string    `json:"currency"`
	Status          string    `json:"status"`
	ExpiresAt       time.Time `json:"expires_at"`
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
		if tier.EventStatus != "ACTIVE" {
			return domain.ErrEventCancelled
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

func (s *BookingService) GetBooking(ctx context.Context, userID, bookingID uuid.UUID) (sqlc.GetBookingByIDForUserRow, error) {
	booking, err := s.store.GetBookingByIDForUser(ctx, sqlc.GetBookingByIDForUserParams{
		ID:     bookingID,
		UserID: userID,
	})

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return sqlc.GetBookingByIDForUserRow{}, domain.ErrNotFound
		}
		return sqlc.GetBookingByIDForUserRow{}, err
	}

	return booking, nil
}

func (s *BookingService) ListMyBooking(ctx context.Context, userID uuid.UUID) ([]sqlc.ListBookingsByUserRow, error) {
	bookings, err := s.store.ListBookingsByUser(ctx, userID)

	if err != nil {
		return nil, err
	}

	if bookings == nil {
		return []sqlc.ListBookingsByUserRow{}, nil
	}
	return bookings, nil
}

func (s *BookingService) FinalizePayment(ctx context.Context, bookingID uuid.UUID, succeeded bool) error {
	var invalidateEventID uuid.UUID

	err := s.store.ExecTx(ctx, func(q *sqlc.Queries) error {
		// Event before booking: same lock order as CancelEvent, and waits out an in-flight cancel.
		eventStatus, err := q.GetEventStatusForBookingForShare(ctx, bookingID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return domain.ErrNotFound
			}
			return err
		}

		booking, err := q.GetBookingForUpdate(ctx, bookingID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return domain.ErrNotFound
			}
			return err
		}
		switch booking.Status {
		case "PENDING":
			if succeeded && eventStatus != "ACTIVE" {
				updated, err := q.UpdateBookingStatus(ctx, sqlc.UpdateBookingStatusParams{
					ID:     booking.ID,
					Status: "REFUND_REQUIRED",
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

				return outbox.Write(ctx, q, outbox.TopicBookingEvents, updated.ID.String(), "booking.refund_required", map[string]any{
					"booking_id":  updated.ID,
					"user_id":     updated.UserID,
					"tier_id":     updated.TierID,
					"quantity":    updated.Quantity,
					"total_cents": updated.TotalCents,
					"reason":      "event_cancelled",
					"flagged_at":  time.Now().UTC(),
				})
			}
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

			if tier.EventStatus == "ACTIVE" && tier.EventStartsAt.After(time.Now().UTC()) && tier.AvailableSeats >= booking.Quantity {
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
		case "USER_CANCELLED":
			if !succeeded {
				return nil
			}

			// Seats were released on cancel and must not be re-taken: the money goes back.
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
				"reason":      "payment_after_user_cancel",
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

func (s *BookingService) CancelBooking(ctx context.Context, userID, bookingID uuid.UUID) (sqlc.GetBookingByIDForUserRow, error) {
	var (
		result            sqlc.GetBookingByIDForUserRow
		invalidateEventID uuid.UUID
	)

	err := s.store.ExecTx(ctx, func(q *sqlc.Queries) error {
		b, err := q.GetBookingForUserForUpdate(ctx, sqlc.GetBookingForUserForUpdateParams{
			ID:     bookingID,
			UserID: userID,
		})

		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return domain.ErrNotFound
			}
			return err
		}

		var nextStatus string

		switch b.Status {
		case "PENDING":
			nextStatus = "USER_CANCELLED"
		case "CONFIRMED":
			if !b.EventStartsAt.After(time.Now().UTC()) {
				return domain.ErrEventAlreadyStarted
			}
			nextStatus = "REFUND_REQUIRED"
		default:
			return domain.ErrInvalidBookingState
		}
		updated, err := q.UpdateBookingStatus(ctx, sqlc.UpdateBookingStatusParams{
			ID:     b.ID,
			Status: nextStatus,
		})

		if err != nil {
			return err
		}

		if err := q.IncrementAvailableSeats(ctx, sqlc.IncrementAvailableSeatsParams{
			Quantity: b.Quantity,
			ID:       b.TierID,
		}); err != nil {
			return err
		}

		now := time.Now().UTC()
		refundNeeded := nextStatus == "REFUND_REQUIRED"

		if err := outbox.Write(ctx, q, outbox.TopicBookingEvents, updated.ID.String(), "booking.cancelled", map[string]any{
			"booking_id":      updated.ID,
			"user_id":         updated.UserID,
			"event_id":        b.EventID,
			"tier_id":         updated.TierID,
			"quantity":        updated.Quantity,
			"reason":          "user_cancelled",
			"refund_required": refundNeeded,
			"cancelled_at":    now,
		}); err != nil {
			return err
		}

		if refundNeeded {
			if err := outbox.Write(ctx, q, outbox.TopicBookingEvents, updated.ID.String(), "booking.refund_required", map[string]any{
				"booking_id":  updated.ID,
				"user_id":     updated.UserID,
				"event_id":    b.EventID,
				"tier_id":     updated.TierID,
				"quantity":    updated.Quantity,
				"total_cents": updated.TotalCents,
				"reason":      "user_cancelled",
				"flagged_at":  now,
			}); err != nil {
				return err
			}
		}

		invalidateEventID = b.EventID

		result = sqlc.GetBookingByIDForUserRow{
			ID:              updated.ID,
			UserID:          updated.UserID,
			TierID:          updated.TierID,
			Quantity:        updated.Quantity,
			TotalCents:      updated.TotalCents,
			Status:          updated.Status,
			IdemKey:         updated.IdemKey,
			PaymentIntentID: b.PaymentIntentID,
			ExpiresAt:       updated.ExpiresAt,
			CreatedAt:       updated.CreatedAt,
			EventID:         b.EventID,
			TierName:        b.TierName,
			EventTitle:      b.EventTitle,
			EventVenue:      b.EventVenue,
			EventStartsAt:   b.EventStartsAt,
		}
		return nil
	})

	if err != nil {
		return sqlc.GetBookingByIDForUserRow{}, err
	}

	if invalidateEventID != uuid.Nil {
		_ = s.redis.Del(ctx, eventCacheKey(invalidateEventID)).Err()
	}

	return result, nil
}

func (s *BookingService) CreatePaymentIntent(ctx context.Context, userID, bookingID uuid.UUID) (*PaymentIntent, error) {
	var intent *PaymentIntent

	err := s.store.ExecTx(ctx, func(q *sqlc.Queries) error {
		b, err := q.GetBookingForUserForUpdate(ctx, sqlc.GetBookingForUserForUpdateParams{
			ID:     bookingID,
			UserID: userID,
		})

		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return domain.ErrNotFound
			}

			return err
		}

		if b.Status != "PENDING" {
			return domain.ErrInvalidBookingState
		}

		now := time.Now().UTC()
		if !b.ExpiresAt.After(now) {
			return domain.ErrBookingExpired
		}
		if b.EventStatus != "ACTIVE" {
			return domain.ErrEventCancelled
		}
		if !b.EventStartsAt.After(now) {
			return domain.ErrEventAlreadyStarted
		}

		if b.PaymentIntentID != "" {
			intent = &PaymentIntent{
				PaymentIntentID: b.PaymentIntentID,
				BookingID:       b.ID,
				AmountCents:     b.TotalCents,
				Currency:        "INR",
				Status:          "requires_payment_method",
				ExpiresAt:       b.ExpiresAt,
			}
			return nil
		}
		intentID := "pi_" + strings.ReplaceAll(uuid.NewString(), "-", "")
		if _, err := q.SetBookingPaymentIntent(ctx, sqlc.SetBookingPaymentIntentParams{
			ID:              b.ID,
			PaymentIntentID: intentID,
		}); err != nil {
			return err
		}

		if err := outbox.Write(ctx, q, outbox.TopicBookingEvents, b.ID.String(), "payment.intent_created", map[string]any{
			"payment_intent_id": intentID,
			"booking_id":        b.ID,
			"user_id":           b.UserID,
			"amount_cents":      b.TotalCents,
			"currency":          "INR",
			"created_at":        now,
		}); err != nil {
			return err
		}
		intent = &PaymentIntent{
			PaymentIntentID: intentID,
			BookingID:       b.ID,
			AmountCents:     b.TotalCents,
			Currency:        "INR",
			Status:          "requires_payment_method",
			ExpiresAt:       b.ExpiresAt,
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	return intent, nil
}
