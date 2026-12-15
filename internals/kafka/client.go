package kafka

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	TopicAuthEvents       = "auth.events"
	TopicCatalogEvents    = "catalog.events"
	TopicBookingEvents    = "booking.events"
	TopicBookingEventsDLQ = "booking.events.dlq"
)

var AllTopics = []string{
	TopicAuthEvents,
	TopicBookingEvents,
	TopicBookingEventsDLQ,
	TopicCatalogEvents,
}

func NewProducer(ctx context.Context, brokers []string) (*kgo.Client, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(kgo.SnappyCompression()),
		kgo.RequestTimeoutOverhead(5*time.Second),
	)

	if err != nil {
		return nil, fmt.Errorf("create kafka producer: %w", err)
	}

	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := cl.Ping(pingCtx); err != nil {
		cl.Close()
		return nil, fmt.Errorf("ping kafka: %w", err)
	}
	return cl, nil
}

func NewConsumer(ctx context.Context, brokers []string, groupID string, topics ...string) (*kgo.Client, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(groupID),
		kgo.ConsumeTopics(topics...),
		kgo.DisableAutoCommit(),
		kgo.FetchMaxWait(2*time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka consumer: %w", err)
	}

	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	if err := cl.Ping(pingCtx); err != nil {
		cl.Close()
		return nil, fmt.Errorf("ping kafka consumer: %w", err)
	}

	return cl, nil
}

func EnsureTopics(ctx context.Context, cl *kgo.Client) error {
	adm := kadm.NewClient(cl)
	resp, err := adm.CreateTopics(ctx, 3, 1, nil, AllTopics...)
	if err != nil {
		return fmt.Errorf("create topics request: %w", err)
	}

	for _, topicResp := range resp {
		if topicResp.Err != nil && !errors.Is(topicResp.Err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("create topic %s: %w", topicResp.Topic, topicResp.Err)
		}
	}
	return nil
}
