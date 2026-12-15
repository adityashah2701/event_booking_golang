package router

import (
	"github.com/adityashah2701/event-booking-system/internals/middleware"
	"github.com/gin-gonic/gin"
)

func registerEventRoutes(v1 *gin.RouterGroup, deps Deps) {
	events := v1.Group("/events")
	{
		events.GET("", deps.EventHandler.List)
		events.GET("/:id", deps.EventHandler.GetByID)

		manage := events.Group("")
		manage.Use(middleware.RequireAuth(deps.JWTSecret), middleware.RequireRole("organizer", "admin"))
		{
			manage.POST("", deps.EventHandler.Create)
			manage.PATCH("/:id", deps.EventHandler.Update)
		}
	}
}
