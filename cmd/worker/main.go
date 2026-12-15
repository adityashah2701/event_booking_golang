package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/adityashah2701/event-booking-system/internals/config"
	"github.com/adityashah2701/event-booking-system/internals/database"
	"github.com/adityashah2701/event-booking-system/internals/database/sqlc"
	"github.com/adityashah2701/event-booking-system/internals/kafka"
	"github.com/adityashah2701/event-booking-system/internals/worker"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))

	cfg, err := config.Load()

	if err != nil {
		slog.Error("failed to load the config", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT,syscall.SIGTERM)
	defer stop()

	pool, err := database.NewPostgresPool(ctx, cfg.DBURL)
	if err != nil {
		slog.Error("postgres connection failed", "err", err)
		os.Exit(1)
	}

	defer pool.Close()

	rdb, err := database.NewRedisClient(ctx, cfg.RedisUrl)

	if err != nil {
		slog.Error("redis connection failed", "err", err)
		os.Exit(1)
	}

	defer rdb.Close()

	producer, err := kafka.NewProducer(ctx, cfg.KafkaBrokers)

	if err != nil {
		slog.Error("kafka producer failed", "err", err)
		os.Exit(1)
	}

	defer producer.Close()

	if err := kafka.EnsureTopics(ctx, producer); err != nil {
		slog.Error("ensure kafka topic failed", "err", err)
		os.Exit(1)
	}

	consumer, err := kafka.NewConsumer(
		ctx,
		cfg.KafkaBrokers,
		"event-booking-worker",
		kafka.TopicAuthEvents,
		kafka.TopicBookingEvents,
		kafka.TopicCatalogEvents,
	)

	if err != nil {
		slog.Error("kafka consumer failed", "err", err)
		os.Exit(1)
	}

	defer consumer.Close()

	queries := sqlc.New(pool)
	relay := worker.NewOutboxRelay(pool, queries, producer)
	eventConsumer := worker.NewEventConsumer(consumer, producer, cfg.WebhookSecret)
	sweeper := worker.NewHoldSweeper(pool, queries, rdb)

	var wg sync.WaitGroup
	wg.Add(3)
	
	go func() {
		defer wg.Done()
		relay.Run(ctx)
	}()

	go func() {
		defer wg.Done()
		eventConsumer.Run(ctx)
	}()
	go func() {
		defer wg.Done()
		sweeper.Run(ctx)
	}()

	slog.Info("background worker running", "brokers", cfg.KafkaBrokers)
	<-ctx.Done()
	slog.Info("worker shutdown signal received, draining loops ...")
	wg.Wait()
	slog.Info("worker stopped cleanly")
}