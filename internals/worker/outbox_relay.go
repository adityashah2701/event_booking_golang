package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/adityashah2701/event-booking-system/internals/database/sqlc"
	"github.com/adityashah2701/event-booking-system/internals/repository"
	"github.com/twmb/franz-go/pkg/kgo"
)

type OutboxRelay struct {
	store    repository.Store
	producer *kgo.Client
}

func NewOutboxRelay(store repository.Store, producer *kgo.Client) *OutboxRelay {
	return &OutboxRelay{
		store:    store,
		producer: producer,
	}
}

func (r *OutboxRelay) Run(ctx context.Context) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for {
				published, err := r.flushBatch(ctx)
				if err != nil {
					slog.ErrorContext(ctx, "outbox relay flush failed", "err", err)
					break // retry on next tick instead of killing the relay
				}
				if published < 50 {
					break
				}
			}
		}
	}
}

func (r *OutboxRelay) flushBatch(ctx context.Context) (int, error) {
	var count int
	err := r.store.ExecTx(ctx, func(q *sqlc.Queries) error {
		events, err := q.GetUnpublishedOutboxEvents(ctx)
		if err != nil || len(events) == 0 {
			return err
		}

		records := make([]*kgo.Record, 0, len(events))
		for _, ev := range events {
			records = append(records, &kgo.Record{
				Topic: ev.Topic,
				Key:   []byte(ev.PartitionKey),
				Value: ev.Payload,
				Headers: []kgo.RecordHeader{
					{Key: "event_id", Value: []byte(ev.ID.String())},
					{Key: "event_type", Value: []byte(ev.EventType)},
					{Key: "request_id", Value: []byte(ev.RequestID)},
				},
			})
		}

		if err := r.producer.ProduceSync(ctx, records...).FirstErr(); err != nil {
			return err
		}

		for _, ev := range events {
			if err := q.MarkOutboxEventPublished(ctx, ev.ID); err != nil {
				return err
			}
		}
		count = len(events)
		return nil
	})
	if err != nil || count == 0 {
		return 0, err
	}

	slog.InfoContext(ctx, "relayed outbox batch to kafka", "count", count)

	return count, nil
}
