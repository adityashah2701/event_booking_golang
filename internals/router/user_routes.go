package router

import (
	"time"

	"github.com/adityashah2701/event-booking-system/internals/middleware"
	"github.com/gin-gonic/gin"
)



func registerUserRoutes(v1 *gin.RouterGroup, deps Deps) {
	users := v1.Group("/users")
	users.Use(middleware.RequireAuth(deps.JWTSecret))
	{
		users.GET("/me", deps.AuthHandler.Me)
		users.PATCH("/me", middleware.RateLimit(deps.Redis, 5, time.Minute), deps.AuthHandler.UpdateProfile)
	}
}