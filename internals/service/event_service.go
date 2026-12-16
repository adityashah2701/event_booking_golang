package service

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/adityashah2701/event-booking-system/internals/database/sqlc"
	"github.com/adityashah2701/event-booking-system/internals/domain"
	"github.com/adityashah2701/event-booking-system/internals/outbox"
	"github.com/adityashah2701/event-booking-system/internals/repository"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
)

const eventCacheBaseTTL = 5 * time.Minute

type EventService struct {
	store repository.Store
	redis *redis.Client
}

type TierInput struct {
	Name       string `json:"name" binding:"required,min=1,max=80"`
	PriceCents int64  `json:"price_cents" binding:"min=0"`
	TotalSeats int32  `json:"total_seats" binding:"gt=0,lte=100000"`
}

type EventDetail struct {
	Event sqlc.Event        `json:"event"`
	Tiers []sqlc.TicketTier `json:"tiers"`
}

type EventPage struct {
	Events     []sqlc.Event `json:"events"`
	NextCursor string       `json:"next_cursor,omitempty"`
}

type EventBookingPage struct {
	Bookings   []sqlc.ListEventBookingsRow `json:"bookings"`
	NextCursor string                      `json:"next_cursor,omitempty"`
}

type UpdateEventInput struct {
	Title       *string    `json:"title"`
	Description *string    `json:"description"`
	Venue       *string    `json:"venue"`
	StartsAt    *time.Time `json:"starts_at"`
}

type UpdateTierInput struct {
	Name       *string `json:"name"`
	PriceCents *int64  `json:"price_cents"`
	TotalSeats *int32  `json:"total_seats"`
}

type EventFilter struct {
	Query         string
	Venue         string
	From          *time.Time
	To            *time.Time
	MaxPriceCents int64
	Cursor        string
	Limit         int32
}

type CancelEventResult struct {
	Event             sqlc.Event `json:"event"`
	CancelledBookings int        `json:"cancelled_bookings"`
	RefundsRequired   int        `json:"refund_required"`
}

func NewEventService(store repository.Store, rdb *redis.Client) *EventService {
	return &EventService{
		store: store,
		redis: rdb,
	}
}

func eventCacheKey(eventID uuid.UUID) string {
	return fmt.Sprintf("event:details:v2:%s", eventID)
}

func (s *EventService) CreateEvent(ctx context.Context, orgID uuid.UUID, title, desc, venue string, startsAt time.Time, tiers []TierInput) (*EventDetail, error) {
	if !startsAt.After(time.Now().UTC()) {
		return nil, domain.ErrInvalidInput
	}

	var ev sqlc.Event
	createdTiers := make([]sqlc.TicketTier, 0, len(tiers))

	err := s.store.ExecTx(ctx, func(q *sqlc.Queries) error {
		var err error
		ev, err = q.CreateEvent(ctx, sqlc.CreateEventParams{
			OrganizerID: orgID,
			Title:       strings.TrimSpace(title),
			Description: strings.TrimSpace(desc),
			Venue:       strings.TrimSpace(venue),
			StartsAt:    startsAt.UTC(),
		})
		if err != nil {
			return err
		}

		for _, t := range tiers {
			tier, err := q.CreateTicketTier(ctx, sqlc.CreateTicketTierParams{
				EventID:    ev.ID,
				Name:       strings.TrimSpace(t.Name),
				PriceCents: t.PriceCents,
				TotalSeats: t.TotalSeats,
			})
			if err != nil {
				return err
			}
			createdTiers = append(createdTiers, tier)
		}

		return outbox.Write(ctx, q, outbox.TopicCatalogEvents, ev.ID.String(), "event.created", map[string]any{
			"event_id":     ev.ID,
			"organizer_id": ev.OrganizerID,
			"title":        ev.Title,
			"venue":        ev.Venue,
			"starts_at":    ev.StartsAt,
			"tier_count":   len(createdTiers),
		})
	})
	if err != nil {
		return nil, err
	}

	return &EventDetail{Event: ev, Tiers: createdTiers}, nil
}

func (s *EventService) GetEventDetail(ctx context.Context, eventID uuid.UUID) (*EventDetail, error) {
	key := eventCacheKey(eventID)

	if cached, err := s.redis.Get(ctx, key).Bytes(); err == nil {
		var detail EventDetail
		if json.Unmarshal(cached, &detail) == nil {
			return &detail, nil
		}
	}

	ev, err := s.store.GetEventByID(ctx, eventID)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.ErrNotFound
		}

		return nil, err
	}

	tiers, err := s.store.ListTiersByEvent(ctx, eventID)
	if err != nil {
		return nil, err
	}

	detail := &EventDetail{Event: ev, Tiers: tiers}

	if raw, err := json.Marshal(detail); err == nil {
		ttl := eventCacheBaseTTL + time.Duration(rand.IntN(60))*time.Second
		_ = s.redis.Set(ctx, key, raw, ttl).Err()
	}

	return detail, nil

}
func (s *EventService) UpdateEvent(
	ctx context.Context,
	orgID, eventID uuid.UUID,
	in UpdateEventInput,
) (*EventDetail, error) {
	if in.Title == nil && in.Description == nil && in.Venue == nil && in.StartsAt == nil {
		return nil, domain.ErrInvalidInput
	}

	var updated sqlc.Event
	err := s.store.ExecTx(ctx, func(q *sqlc.Queries) error {
		existing, err := q.GetEventForUpdate(ctx, eventID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return domain.ErrNotFound
			}
			return err
		}
		if existing.OrganizerID != orgID {
			return domain.ErrForbidden
		}
		if existing.Status != "ACTIVE" {
			return domain.ErrEventCancelled
		}

		title := existing.Title
		if in.Title != nil {
			title = strings.TrimSpace(*in.Title)
			if n := utf8.RuneCountInString(title); n < 3 || n > 140 {
				return domain.ErrInvalidInput
			}
		}

		desc := existing.Description
		if in.Description != nil {
			desc = strings.TrimSpace(*in.Description)
			if utf8.RuneCountInString(desc) < 10 {
				return domain.ErrInvalidInput
			}
		}

		venue := existing.Venue
		if in.Venue != nil {
			venue = strings.TrimSpace(*in.Venue)
			if n := utf8.RuneCountInString(venue); n < 2 || n > 140 {
				return domain.ErrInvalidInput
			}
		}

		startsAt := existing.StartsAt
		if in.StartsAt != nil {
			if !existing.StartsAt.After(time.Now().UTC()) {
				return domain.ErrEventAlreadyStarted
			}
			if !in.StartsAt.After(time.Now().UTC()) {
				return domain.ErrInvalidInput
			}
			startsAt = in.StartsAt.UTC()
		}

		updated, err = q.UpdateEvent(ctx, sqlc.UpdateEventParams{
			ID:          eventID,
			Title:       title,
			Description: desc,
			Venue:       venue,
			StartsAt:    startsAt,
			OrganizerID: orgID,
		})
		if err != nil {
			return err
		}

		return outbox.Write(ctx, q, outbox.TopicCatalogEvents, updated.ID.String(), "event.updated", map[string]any{
			"event_id":     updated.ID,
			"organizer_id": updated.OrganizerID,
			"title":        updated.Title,
			"venue":        updated.Venue,
			"starts_at":    updated.StartsAt,
		})
	})
	if err != nil {
		return nil, err
	}

	_ = s.redis.Del(ctx, eventCacheKey(eventID)).Err()

	tiers, err := s.store.ListTiersByEvent(ctx, eventID)
	if err != nil {
		return nil, err
	}

	return &EventDetail{Event: updated, Tiers: tiers}, nil
}

func (s *EventService) ListUpcomingEvents(ctx context.Context, filter EventFilter) (*EventPage, error) {
	limit := filter.Limit
	if limit <= 0 || limit > 50 {
		limit = 20
	}

	cursorTime := time.Time{}
	cursorID := uuid.Nil
	if filter.Cursor != "" {
		var err error
		cursorTime, cursorID, err = decodeCursor(filter.Cursor)
		if err != nil {
			return nil, domain.ErrInvalidInput
		}
	}

	var (
		hasFrom, hasTo   bool
		fromTime, toTime time.Time
	)
	if filter.From != nil {
		hasFrom = true
		fromTime = filter.From.UTC()
	}
	if filter.To != nil {
		hasTo = true
		toTime = filter.To.UTC()
	}

	rows, err := s.store.ListUpcomingEvents(ctx, sqlc.ListUpcomingEventsParams{
		CursorStartsAt: cursorTime,
		CursorID:       cursorID,
		SearchQuery:    strings.TrimSpace(filter.Query),
		VenueFilter:    strings.TrimSpace(filter.Venue),
		HasFrom:        hasFrom,
		FromTime:       fromTime,
		HasTo:          hasTo,
		ToTime:         toTime,
		MaxPriceCents:  filter.MaxPriceCents,
		PageLimit:      limit + 1,
	})
	if err != nil {
		return nil, err
	}
	if rows == nil {
		rows = []sqlc.Event{}
	}

	page := &EventPage{Events: rows}
	if int32(len(rows)) > limit {
		last := rows[limit-1]
		page.Events = rows[:limit]
		page.NextCursor = encodeCursor(last.StartsAt, last.ID)
	}
	return page, nil
}

func (s *EventService) CancelEvent(ctx context.Context, orgID, eventID uuid.UUID) (*CancelEventResult, error) {
	var res CancelEventResult

	err := s.store.ExecTx(ctx, func(q *sqlc.Queries) error {
		ev, err := q.GetEventForUpdate(ctx, eventID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return domain.ErrNotFound
			}
			return err
		}
		if ev.OrganizerID != orgID {
			return domain.ErrForbidden
		}
		if ev.Status == "CANCELLED" {
			return domain.ErrEventCancelled
		}
		if !ev.StartsAt.After(time.Now().UTC()) {
			return domain.ErrEventAlreadyStarted
		}

		cancelledEvent, err := q.CancelEvent(ctx, eventID)
		if err != nil {
			return err
		}

		activeBookings, err := q.GetActiveBookingsForEventForUpdate(ctx, eventID)
		if err != nil {
			return err
		}

		now := time.Now().UTC()
		for _, b := range activeBookings {
			nextStatus := "CANCELLED"
			refundNeeded := false
			if b.Status == "CONFIRMED" {
				nextStatus = "REFUND_REQUIRED"
				refundNeeded = true
				res.RefundsRequired++
			} else {
				res.CancelledBookings++
			}

			if _, err := q.UpdateBookingStatus(ctx, sqlc.UpdateBookingStatusParams{
				ID:     b.ID,
				Status: nextStatus,
			}); err != nil {
				return err
			}

			if err := q.IncrementAvailableSeats(ctx, sqlc.IncrementAvailableSeatsParams{
				Quantity: b.Quantity,
				ID:       b.TierID,
			}); err != nil {
				return err
			}

			if err := outbox.Write(ctx, q, outbox.TopicBookingEvents, b.ID.String(), "booking.cancelled", map[string]any{
				"booking_id":      b.ID,
				"user_id":         b.UserID,
				"event_id":        eventID,
				"tier_id":         b.TierID,
				"quantity":        b.Quantity,
				"reason":          "event_cancelled",
				"refund_required": refundNeeded,
				"cancelled_at":    now,
			}); err != nil {
				return err
			}

			if refundNeeded {
				if err := outbox.Write(ctx, q, outbox.TopicBookingEvents, b.ID.String(), "booking.refund_required", map[string]any{
					"booking_id":  b.ID,
					"user_id":     b.UserID,
					"event_id":    eventID,
					"tier_id":     b.TierID,
					"quantity":    b.Quantity,
					"total_cents": b.TotalCents,
					"reason":      "event_cancelled",
					"flagged_at":  now,
				}); err != nil {
					return err
				}
			}
		}

		if err := outbox.Write(ctx, q, outbox.TopicCatalogEvents, cancelledEvent.ID.String(), "event.cancelled", map[string]any{
			"event_id":           cancelledEvent.ID,
			"organizer_id":       cancelledEvent.OrganizerID,
			"title":              cancelledEvent.Title,
			"cancelled_bookings": res.CancelledBookings,
			"refunds_required":   res.RefundsRequired,
			"cancelled_at":       now,
		}); err != nil {
			return err
		}

		res.Event = cancelledEvent
		return nil
	})
	if err != nil {
		return nil, err
	}

	_ = s.redis.Del(ctx, eventCacheKey(eventID)).Err()
	return &res, nil
}

func (s *EventService) ListMyEvents(ctx context.Context, orgID uuid.UUID) ([]sqlc.ListEventsByOrganizerRow, error) {
	events, err := s.store.ListEventsByOrganizer(ctx, orgID)
	if err != nil {
		return nil, err
	}
	if events == nil {
		return []sqlc.ListEventsByOrganizerRow{}, nil
	}
	return events, nil
}

func (s *EventService) AddTier(ctx context.Context, orgID, eventID uuid.UUID, in TierInput) (sqlc.TicketTier, error) {
	var created sqlc.TicketTier

	err := s.store.ExecTx(ctx, func(q *sqlc.Queries) error {
		ev, err := q.GetEventForUpdate(ctx, eventID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return domain.ErrNotFound
			}
			return err
		}
		if ev.OrganizerID != orgID {
			return domain.ErrForbidden
		}
		if ev.Status != "ACTIVE" {
			return domain.ErrEventCancelled
		}

		created, err = q.CreateTicketTier(ctx, sqlc.CreateTicketTierParams{
			EventID:    eventID,
			Name:       strings.TrimSpace(in.Name),
			PriceCents: in.PriceCents,
			TotalSeats: in.TotalSeats,
		})
		if err != nil {
			return err
		}

		return outbox.Write(ctx, q, outbox.TopicCatalogEvents, eventID.String(), "tier.created", map[string]any{
			"event_id":    eventID,
			"tier_id":     created.ID,
			"name":        created.Name,
			"price_cents": created.PriceCents,
			"total_seats": created.TotalSeats,
		})
	})
	if err != nil {
		return sqlc.TicketTier{}, err
	}

	_ = s.redis.Del(ctx, eventCacheKey(eventID)).Err()
	return created, nil
}

func (s *EventService) UpdateTier(ctx context.Context, orgID, eventID, tierID uuid.UUID, in UpdateTierInput) (sqlc.TicketTier, error) {
	if in.Name == nil && in.PriceCents == nil && in.TotalSeats == nil {
		return sqlc.TicketTier{}, domain.ErrInvalidInput
	}

	var updated sqlc.TicketTier
	err := s.store.ExecTx(ctx, func(q *sqlc.Queries) error {
		ev, err := q.GetEventByID(ctx, eventID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return domain.ErrNotFound
			}
			return err
		}
		if ev.OrganizerID != orgID {
			return domain.ErrForbidden
		}
		if ev.Status != "ACTIVE" {
			return domain.ErrEventCancelled
		}

		tier, err := q.GetTicketTierForUpdate(ctx, tierID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return domain.ErrNotFound
			}
			return err
		}
		if tier.EventID != eventID {
			return domain.ErrNotFound
		}

		name := tier.Name
		if in.Name != nil {
			name = strings.TrimSpace(*in.Name)
			if n := utf8.RuneCountInString(name); n == 0 || n > 80 {
				return domain.ErrInvalidInput
			}
		}

		price := tier.PriceCents
		if in.PriceCents != nil {
			if *in.PriceCents < 0 {
				return domain.ErrInvalidInput
			}
			price = *in.PriceCents
		}

		total := tier.TotalSeats
		available := tier.AvailableSeats
		if in.TotalSeats != nil {
			if *in.TotalSeats <= 0 || *in.TotalSeats > 100000 {
				return domain.ErrInvalidInput
			}
			reserved := tier.TotalSeats - tier.AvailableSeats
			if *in.TotalSeats < reserved {
				return domain.ErrTierCapacityTooLow
			}
			total = *in.TotalSeats
			available = total - reserved
		}

		updated, err = q.UpdateTicketTier(ctx, sqlc.UpdateTicketTierParams{
			ID:             tierID,
			Name:           name,
			PriceCents:     price,
			TotalSeats:     total,
			AvailableSeats: available,
			EventID:        eventID,
		})
		if err != nil {
			return err
		}

		return outbox.Write(ctx, q, outbox.TopicCatalogEvents, eventID.String(), "tier.updated", map[string]any{
			"event_id":        eventID,
			"tier_id":         updated.ID,
			"name":            updated.Name,
			"price_cents":     updated.PriceCents,
			"total_seats":     updated.TotalSeats,
			"available_seats": updated.AvailableSeats,
		})
	})
	if err != nil {
		return sqlc.TicketTier{}, err
	}

	_ = s.redis.Del(ctx, eventCacheKey(eventID)).Err()
	return updated, nil
}

func (s *EventService) ListEventBookings(ctx context.Context, orgID, eventID uuid.UUID, statusFilter, cursor string) (*EventBookingPage, error) {
	ev, err := s.store.GetEventByID(ctx, eventID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.ErrNotFound
		}
		return nil, err
	}
	if ev.OrganizerID != orgID {
		return nil, domain.ErrForbidden
	}

	statusFilter = strings.ToUpper(strings.TrimSpace(statusFilter))
	if statusFilter != "" {
		switch statusFilter {
		case "PENDING", "CONFIRMED", "CANCELLED", "EXPIRED", "REFUND_REQUIRED", "REFUNDED":
		default:
			return nil, domain.ErrInvalidInput
		}
	}

	const limit = 100
	params := sqlc.ListEventBookingsParams{
		EventID:      eventID,
		StatusFilter: statusFilter,
		PageLimit:    limit + 1,
	}
	if cursor != "" {
		params.HasCursor = true
		params.CursorCreatedAt, params.CursorID, err = decodeCursor(cursor)
		if err != nil {
			return nil, domain.ErrInvalidInput
		}
	}

	rows, err := s.store.ListEventBookings(ctx, params)
	if err != nil {
		return nil, err
	}
	if rows == nil {
		rows = []sqlc.ListEventBookingsRow{}
	}

	page := &EventBookingPage{Bookings: rows}
	if len(rows) > limit {
		last := rows[limit-1]
		page.Bookings = rows[:limit]
		page.NextCursor = encodeCursor(last.CreatedAt, last.ID)
	}
	return page, nil
}

func encodeCursor(startsAt time.Time, id uuid.UUID) string {
	raw := fmt.Sprintf("%s|%s", startsAt.UTC().Format(time.RFC3339Nano), id.String())

	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func decodeCursor(token string) (time.Time, uuid.UUID, error) {
	b, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return time.Time{}, uuid.Nil, err
	}

	tsStr, idStr, ok := strings.Cut(string(b), "|")
	if !ok {
		return time.Time{}, uuid.Nil, fmt.Errorf("malformed cursor")
	}

	t, err := time.Parse(time.RFC3339Nano, tsStr)
	if err != nil {
		return time.Time{}, uuid.Nil, err
	}

	id, err := uuid.Parse(idStr)

	if err != nil {
		return time.Time{}, uuid.Nil, err
	}

	return t, id, nil
}
