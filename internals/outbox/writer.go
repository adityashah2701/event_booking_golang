package outbox

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/adityashah2701/event-booking-system/internals/database/sqlc"
	"github.com/adityashah2701/event-booking-system/internals/requestctx"
)

const (
	TopicAuthEvents    = "auth.events"
	TopicCatalogEvents = "catalog.events"
	TopicBookingEvents = "booking.events"
)

func Write(ctx context.Context, q sqlc.Querier, topic, partitionKey, eventType string, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal outbox payload %w", err)
	}

	return q.InsertOutboxEvent(ctx, sqlc.InsertOutboxEventParams{
		Topic:        topic,
		PartitionKey: partitionKey,
		EventType:    eventType,
		Payload:      raw,
		RequestID:    requestctx.RequestID(ctx),
	})
}
