package worker_test

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/adityashah2701/event-booking-system/internals/database"
	"github.com/adityashah2701/event-booking-system/internals/database/sqlc"
	"github.com/adityashah2701/event-booking-system/internals/kafka"
	"github.com/adityashah2701/event-booking-system/internals/service"
	"github.com/adityashah2701/event-booking-system/internals/worker"
	"github.com/google/uuid"
	"github.com/joho/godotenv"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestOutboxRelay_DeliversUserRegisteredToKafka(t *testing.T) {
	_ = godotenv.Load("../../.env")

	dbURL := os.Getenv("DB_URL")
	redisURL := os.Getenv("REDIS_URL")
	brokersEnv := os.Getenv("KAFKA_BROKERS")
	if dbURL == "" || redisURL == "" || brokersEnv == "" {
		t.Skip("DB_URL, REDIS_URL, and KAFKA_BROKERS required for Kafka integration test")
	}
	brokers := strings.Split(brokersEnv, ",")

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	pool, err := database.NewPostgresPool(ctx, dbURL)
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	defer pool.Close()

	rdb, err := database.NewRedisClient(ctx, redisURL)
	if err != nil {
		t.Fatalf("connect redis: %v", err)
	}
	defer rdb.Close()

	producer, err := kafka.NewProducer(ctx, brokers)
	if err != nil {
		t.Fatalf("connect kafka producer: %v", err)
	}
	defer producer.Close()

	if err := kafka.EnsureTopics(ctx, producer); err != nil {
		t.Fatalf("ensure topics: %v", err)
	}

	consumer, err := kafka.NewConsumer(ctx, brokers, "test-group-"+uuid.NewString(), kafka.TopicAuthEvents)
	if err != nil {
		t.Fatalf("connect kafka consumer: %v", err)
	}
	defer consumer.Close()

	queries := sqlc.New(pool)
	authSvc := service.NewAuthService(pool, queries, rdb, "test-secret")

	user, err := authSvc.Register(ctx, "kafka-e2e-"+uuid.NewString()+"@test.com", "password123", "buyer")
	if err != nil {
		t.Fatalf("register user: %v", err)
	}

	relayCtx, stopRelay := context.WithCancel(ctx)
	defer stopRelay()
	go worker.NewOutboxRelay(pool, queries, producer).Run(relayCtx)

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		fetches := consumer.PollFetches(ctx)
		found := false
		fetches.EachRecord(func(rec *kgo.Record) {
			if string(rec.Key) != user.ID.String() {
				return
			}
			var body map[string]any
			if json.Unmarshal(rec.Value, &body) == nil && body["email"] == user.Email {
				found = true
			}
		})
		if found {
			return
		}
	}

	t.Fatalf("timed out waiting for user.registered event for user %s in Kafka", user.ID)
}
