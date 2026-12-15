package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/adityashah2701/event-booking-system/internals/database/sqlc"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)


type OutboxRelay struct {
	pool *pgxpool.Pool
	queries *sqlc.Queries
	producer *kgo.Client
}

func NewOutboxRelay(pool *pgxpool.Pool, q *sqlc.Queries, producer *kgo.Client) *OutboxRelay {
	return &OutboxRelay{
		pool: pool,
		queries: q,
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
					return
				}
				if published < 50 {
					break
				}
			}
		}
	}
}

func (r *OutboxRelay) flushBatch(ctx context.Context) (int, error) {
	tx, err := r.pool.Begin(ctx)

	if err != nil {
		return 0, err
	}

	defer tx.Rollback(ctx)

	qtx := r.queries.WithTx(tx)

	events, err := qtx.GetUnpublishedOutboxEvents(ctx)
	if err != nil || len(events) == 0 {
		return 0, err
	}

	records := make([]*kgo.Record,0,len(events))

	for _ , ev := range events {
		records = append(records, &kgo.Record{
			Topic: ev.Topic,
			Key: []byte(ev.PartitionKey),
			Value: ev.Payload,
			Headers: []kgo.RecordHeader{
				{Key:"event_id",Value: []byte(ev.ID.String())},
				{Key:"event_type",Value: []byte(ev.EventType)},
				{Key:"request_id",Value: []byte(ev.RequestID)},
			},
		})
	}

	if err := r.producer.ProduceSync(ctx, records...).FirstErr(); err != nil {
		return 0, err
	}

	for _, ev := range events {
		if err := qtx.MarkOutboxEventPublished(ctx, ev.ID); err != nil {
			return 0, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, nil
	}

	slog.InfoContext(ctx, "relayed outbox batch to kafka", "count", len(events))

	return len(events), nil
}