package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/adityashah2701/event-booking-system/internals/config"
	"github.com/adityashah2701/event-booking-system/internals/database"
	"github.com/adityashah2701/event-booking-system/internals/database/sqlc"
	"github.com/adityashah2701/event-booking-system/internals/handler"
	"github.com/adityashah2701/event-booking-system/internals/kafka"
	"github.com/adityashah2701/event-booking-system/internals/router"
	"github.com/adityashah2701/event-booking-system/internals/service"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	cfg, err := config.Load()
	if err != nil {
		slog.Error("failed to load config", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(
		context.Background(),
		syscall.SIGINT,
		syscall.SIGTERM,
	)
	defer stop()
	pool, err := database.NewPostgresPool(ctx, cfg.DBURL)

	if err != nil {
		slog.Error("postgres connection failed", "err", err)
		os.Exit(1)
	}
	defer pool.Close()
	rdb, err := database.NewRedisClient(ctx, cfg.RedisUrl)

	if err != nil {
		slog.Error("postgres connection failed", "err", err)
		os.Exit(1)
	}
	defer rdb.Close()

	kafkaClient, err := kafka.NewProducer(ctx, cfg.KafkaBrokers)

	if err != nil {
		slog.Error("kafka connection failed", "err", err)
		os.Exit(1)
	}
	defer kafkaClient.Close()
	queries := sqlc.New(pool)

	//--------------------------------SERVICE----------------------------------//
	authSvc := service.NewAuthService(pool, queries, rdb, cfg.JWTSecret)
	eventSvc := service.NewEventService(pool, queries, rdb)
	bookingSvc := service.NewBookingService(pool, queries, rdb)

	//--------------------------------HANDLER----------------------------------//
	authH := handler.NewAuthHandler(authSvc)
	eventH := handler.NewEventHandler(eventSvc)
	bookingH := handler.NewBookingHandler(bookingSvc)
	webhookH := handler.NewWebhookHandler(bookingSvc, cfg.WebhookSecret)

	httpHandler := router.New(router.Deps{
		AppEnv:         cfg.AppEnv,
		JWTSecret:      cfg.JWTSecret,
		Pool:           pool,
		Redis:          rdb,
		Kafka:          kafkaClient,
		AuthHandler:    authH,
		EventHandler:   eventH,
		BookingHandler: bookingH,
		WebhookHandler: webhookH,
	})

	srv := &http.Server{
		Addr:         ":" + cfg.Port,
		Handler:      httpHandler,
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
		IdleTimeout:  cfg.IdleTimeout,
	}

	serverErr := make(chan error, 1)

	go func() {
		slog.Info("starting http server", "port", cfg.Port, "env", cfg.AppEnv)

		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
	}()

	select {
	case err := <-serverErr:
		slog.Error("server crashed", "err", err)
		os.Exit(1)

	case <-ctx.Done():
		slog.Info("shutdown signal received")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		slog.Error("graceful shutdown failed", "err", err)
		os.Exit(1)
	}

	slog.Info("server stopped cleanly")
}
