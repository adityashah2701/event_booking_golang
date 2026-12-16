package router

import (
	"time"

	"github.com/adityashah2701/event-booking-system/internals/middleware"
	"github.com/gin-gonic/gin"
)

func registerAuthRoutes(v1 *gin.RouterGroup, deps Deps) {
	authGroup := v1.Group("/auth")
	{
		authGroup.POST("register", deps.AuthHandler.Register)
		authGroup.POST("/login", deps.AuthHandler.Login)
		authGroup.POST("/refresh", deps.AuthHandler.Refresh)
		authGroup.POST("/logout", deps.AuthHandler.Logout)
		authGroup.GET("/me", middleware.RequireAuth(deps.JWTSecret), deps.AuthHandler.Me)
		authGroup.POST("/change-password", middleware.RequireAuth(deps.JWTSecret), middleware.RateLimit(deps.Redis, 5, time.Minute), deps.AuthHandler.ChangePassword)
	}
}
