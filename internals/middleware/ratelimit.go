package middleware

import (
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/adityashah2701/event-booking-system/internals/handler"
	"github.com/adityashah2701/event-booking-system/internals/requestctx"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
)

var rateLimitScript = redis.NewScript(`
	local current = redis.call("INCR", KEYS[1])
	if current == 1 then 
		redis.call("PEXPIRE", KEYS[1], ARGV[1])
	end
	local ttl = redis.call("PTTL", KEYS[1])
	return {current , ttl}
`)

func RateLimit(rdb *redis.Client, limit int64, window time.Duration) gin.HandlerFunc {
	return func(c *gin.Context) {
		identifier := c.ClientIP()

		if uid, exists := c.Get("user_id"); exists {
			identifier = fmt.Sprintf("user:%v", uid)
		}
		key := fmt.Sprintf("rl:%s:%s", c.FullPath(), identifier)
		res, err := rateLimitScript.Run(
			c.Request.Context(),
			rdb,
			[]string{key},
			window.Milliseconds(),
		).Int64Slice()

		if err != nil || len(res) < 2 {
			slog.WarnContext(c.Request.Context(), "rate limiter redis error, failing open", "request_id", requestctx.RequestID(c.Request.Context()), "err", err)
			c.Next()
			return
		}

		count, ttlMs := res[0], res[1]
		remaining := max(0, limit-count)

		c.Header("X-RateLimit-Limit", strconv.FormatInt(limit,10))
		c.Header("X-RateLimit-Remaining",strconv.FormatInt(remaining, 10))

		if count > limit {
			retryAfterSec := max(1, (ttlMs+999)/1000)
			c.Header("Retry-After", strconv.FormatInt(retryAfterSec, 10))
			handler.WriteError(c, http.StatusTooManyRequests, "RATE_LIMITED", "too many booking attempts, please slow down")
			return
		}

		c.Next()
		
	}
}
