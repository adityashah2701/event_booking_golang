package router

import (
	"net/http"

	"github.com/adityashah2701/event-booking-system/internals/domain"
	"github.com/adityashah2701/event-booking-system/internals/handler"
	"github.com/adityashah2701/event-booking-system/internals/middleware"
	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Deps struct {
	AppEnv         string
	JWTSecret      string
	Pool           *pgxpool.Pool
	Redis          *redis.Client
	Kafka          *kgo.Client
	AuthHandler    *handler.AuthHandler
	EventHandler   *handler.EventHandler
	BookingHandler *handler.BookingHandler
	WebhookHandler *handler.WebhookHandler
}

func New(deps Deps) http.Handler {
	if deps.AppEnv == "prod" {
		gin.SetMode(gin.ReleaseMode)
	}

	r := gin.Default()
	r.Use(
		middleware.SecurityHeaders(deps.AppEnv == "prod"),
		middleware.RequestID(),
		middleware.StructuredLogger(),
		middleware.Recovery(),
	)

	r.NoRoute(func(c *gin.Context) {
		handler.RespondError(c, domain.ErrNotFound)
	})

	registerHealthRoutes(r, deps)
	registerDocsRoutes(r)

	v1 := r.Group("/api/v1")
	{
		registerAuthRoutes(v1, deps)
		registerEventRoutes(v1, deps)
		registerBookingRoutes(v1, deps)
		registerWebhookRoutes(v1, deps)
		registerUserRoutes(v1, deps)
	}

	return r
}

func registerHealthRoutes(r *gin.Engine, deps Deps) {
	r.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{
			"status": "alive",
		})
	})

	r.GET("readyz", func(c *gin.Context) {
		if err := deps.Pool.Ping(c.Request.Context()); err != nil {
			handler.WriteError(c, http.StatusServiceUnavailable, "POSTGRES_DOWN", "database unavailable")
			return
		}

		if err := deps.Redis.Ping(c.Request.Context()).Err(); err != nil {
			handler.WriteError(c, http.StatusServiceUnavailable, "REDIS_DOWN", "cache unavailable")
			return
		}

		if err := deps.Kafka.Ping(c.Request.Context()); err != nil {
			handler.WriteError(c, http.StatusServiceUnavailable, "KAFKA_DOWN", "message broker unavailable")
			return
		}

		c.JSON(http.StatusOK, gin.H{
			"status": "ready",
		})
	})
}
