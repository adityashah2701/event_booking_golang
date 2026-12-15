package middleware

import (
	"strings"

	"github.com/adityashah2701/event-booking-system/internals/auth"
	"github.com/adityashah2701/event-booking-system/internals/domain"
	"github.com/adityashah2701/event-booking-system/internals/handler"
	"github.com/gin-gonic/gin"
)

func RequireAuth(jwtSecret string) gin.HandlerFunc {
	return func(c *gin.Context) {
		header := c.GetHeader("Authorization")
		tokenStr, ok := strings.CutPrefix(header, "Bearer ")
		if !ok || tokenStr == "" {
			handler.RespondError(c, domain.ErrUnauthorized)
			return
		}

		claims, err := auth.ParseAccessToken(jwtSecret, tokenStr)

		if err != nil {
			handler.RespondError(c, domain.ErrUnauthorized)
			return
		}

		c.Set("user_id", claims.UserID)
		c.Set("role", claims.Role)
		c.Next()
	}
}

func RequireRole(allowed ...string) gin.HandlerFunc {
	set := make(map[string]struct{}, len(allowed))
	for _, r := range allowed {
		set[r] = struct{}{}
	}
	return func(c *gin.Context) {
		if _, ok := set[c.GetString("role")]; !ok {
			handler.RespondError(c, domain.ErrForbidden)
			return
		}
		c.Next()
	}
}
