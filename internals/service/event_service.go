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
	title, desc, venue string,
	startsAt time.Time,
) (*EventDetail, error) {
	if !startsAt.After(time.Now().UTC()) {
		return nil, domain.ErrInvalidInput
	}

	existing, err := s.store.GetEventByID(ctx, eventID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.ErrNotFound
		}
		return nil, err
	}

	if existing.OrganizerID != orgID {
		return nil, domain.ErrForbidden
	}

	var updated sqlc.Event
	err = s.store.ExecTx(ctx, func(q *sqlc.Queries) error {
		var err error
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

	return &EventDetail{
		Event: updated,
		Tiers: tiers,
	}, nil
}

func (s *EventService) ListUpcomingEvents(ctx context.Context, rawCursor string, limit int32) (*EventPage, error) {
	if limit <= 0 || limit > 50 {
		limit = 20
	}

	cursorTime := time.Time{}
	cursorID := uuid.Nil

	if rawCursor != "" {
		var err error
		cursorTime, cursorID, err = decodeCursor(rawCursor)

		if err != nil {
			return nil, domain.ErrInvalidInput
		}
	}

	rows, err := s.store.ListUpcomingEvents(ctx, sqlc.ListUpcomingEventsParams{
		CursorStartsAt: cursorTime,
		CursorID:       cursorID,
		PageLimit:      limit + 1,
	})

	if err != nil {
		return nil, err
	}

	page := &EventPage{Events: rows}

	if int32(len(rows)) > limit {
		last := rows[limit-1]
		page.Events = rows[:limit]
		page.NextCursor = encodeCursor(last.StartsAt, last.ID)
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
