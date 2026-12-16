package worker

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/adityashah2701/event-booking-system/internals/kafka"
	"github.com/twmb/franz-go/pkg/kgo"
)

type EventConsumer struct {
	consumer      *kgo.Client
	dlqProducer   *kgo.Client
	webhookSecret []byte
}

func NewEventConsumer(consumer *kgo.Client, dlqProducer *kgo.Client, webhookSecret string) *EventConsumer {
	return &EventConsumer{
		consumer:      consumer,
		dlqProducer:   dlqProducer,
		webhookSecret: []byte(webhookSecret),
	}
}

func (c *EventConsumer) Run(ctx context.Context) {
	for {
		fetches := c.consumer.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}

		fetches.EachError(func(topic string, partition int32, err error) {
			slog.ErrorContext(ctx, "kafka fetch error", "topic", topic, "partition", partition, "error", err)
		})

		var commitable []*kgo.Record
		rewinds := make(map[string]map[int32]kgo.EpochOffset)

		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			for _, rec := range p.Records {
				err := c.processWithRetry(ctx, rec)
				if err != nil {
					if rewinds[p.Topic] == nil {
						rewinds[p.Topic] = make(map[int32]kgo.EpochOffset)
					}

					rewinds[p.Topic][p.Partition] = kgo.EpochOffset{
						Epoch:  rec.LeaderEpoch,
						Offset: rec.Offset,
					}
					break
				}
				commitable = append(commitable, rec)
			}
		})
		if len(commitable) > 0 {
			if err := c.consumer.CommitRecords(ctx, commitable...); err != nil {
				slog.ErrorContext(ctx, "commit kafka offset failed", "err", err)
			}
		}

		if len(rewinds) > 0 {
			c.consumer.SetOffsets(rewinds)
			select {
			case <-ctx.Done():
				return
			case <-time.After(1 * time.Second):
			}
		}
	}
}

func (c *EventConsumer) processWithRetry(ctx context.Context, rec *kgo.Record) error {
	const maxAttempts = 3
	var lastErr error

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if err := c.dispatch(ctx, rec); err != nil {
			lastErr = err
			slog.WarnContext(ctx, "event processing attempt failed",
				"topic", rec.Topic,
				"partition", rec.Partition,
				"offset", rec.Offset,
				"attempt", attempt,
				"err", err,
			)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(attempt*200) * time.Millisecond):

			}
			continue
		}
		return nil
	}

	slog.ErrorContext(ctx, "routing failed message to DLQ",
		"original_topic", rec.Topic,
		"partition", rec.Partition,
		"offset", rec.Offset,
		"key", string(rec.Key),
		"err", lastErr,
	)

	dlqHeaders := append([]kgo.RecordHeader{}, rec.Headers...)
	dlqHeaders = append(dlqHeaders,
		kgo.RecordHeader{Key: "original_topic", Value: []byte(rec.Topic)},
		kgo.RecordHeader{Key: "failure_reason", Value: []byte(lastErr.Error())},
	)

	if err := c.dlqProducer.ProduceSync(ctx, &kgo.Record{
		Topic:   kafka.TopicBookingEventsDLQ,
		Key:     rec.Key,
		Value:   rec.Value,
		Headers: dlqHeaders,
	}).FirstErr(); err != nil {
		slog.ErrorContext(ctx, "DLQ publish failed",
			"original_topic", rec.Topic,
			"partition", rec.Partition,
			"offset", rec.Offset,
			"err", err,
		)
		return fmt.Errorf("publish to DLQ: %w", err)
	}
	return nil
}

func (c *EventConsumer) dispatch(ctx context.Context, rec *kgo.Record) error {
	eventType := headerValue(rec.Headers, "event_type")
	requestID := headerValue(rec.Headers, "request_id")

	var payload map[string]any
	if err := json.Unmarshal(rec.Value, &payload); err != nil {
		return fmt.Errorf("unmarshal event payload: %w", err)
	}

	switch rec.Topic {
	case kafka.TopicAuthEvents:
		slog.InfoContext(ctx, "handled auth event", "event_type", eventType, "request_id", requestID, "user_id", payload["user_id"])
	case kafka.TopicCatalogEvents:
		slog.InfoContext(ctx, "handled catalog event", "event_type", eventType, "request_id", requestID, "event_id", payload["event_id"])
	case kafka.TopicBookingEvents:
		switch eventType {
		case "booking.confirmed":
			bookingID := fmt.Sprintf("%v", payload["booking_id"])
			ticketSignature := c.signTicket(bookingID)
			slog.InfoContext(ctx, "generated signed QR ticket & dispatched email",
				"booking_id", bookingID,
				"user_id", payload["user_id"],
				"qr_signature", ticketSignature[:16]+"...",
				"request_id", requestID,
			)
		case "booking.refund_required":
			slog.WarnContext(ctx, "refund required for late payment on expired booking",
				"booking_id", payload["booking_id"],
				"user_id", payload["user_id"],
				"total_cents", payload["total_cents"],
				"reason", payload["reason"],
				"request_id", requestID,
			)
		default:
			slog.InfoContext(ctx, "handled booking lifecycle event",
				"event_type", eventType,
				"booking_id", payload["booking_id"],
				"request_id", requestID,
			)
		}
	}
	return nil
}

func (c *EventConsumer) signTicket(bookingID string) string {
	mac := hmac.New(sha256.New, c.webhookSecret)
	mac.Write([]byte("ticket:" + bookingID))
	return hex.EncodeToString(mac.Sum(nil))
}

func headerValue(headers []kgo.RecordHeader, key string) string {
	for _, h := range headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}
