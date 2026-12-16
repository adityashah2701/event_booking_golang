package router

import (
	"github.com/adityashah2701/event-booking-system/internals/middleware"
	"github.com/gin-gonic/gin"
)

func registerEventRoutes(v1 *gin.RouterGroup, deps Deps) {
	events := v1.Group("/events")
	{
		events.GET("", deps.EventHandler.List)

		manage := events.Group("")
		manage.Use(middleware.RequireAuth(deps.JWTSecret), middleware.RequireRole("organizer", "admin"))
		{	
			manage.GET("/mine",deps.EventHandler.ListMine)
			manage.POST("", deps.EventHandler.Create)
			manage.PATCH("/:id", deps.EventHandler.Update)
			manage.DELETE("/:id", deps.EventHandler.Cancel)
			manage.POST("/:id/tiers", deps.EventHandler.AddTier)
			manage.POST("/:id/tiers/:tierId", deps.EventHandler.UpdateTier)
			manage.GET("/:id/bookings", deps.EventHandler.ListBooking)


		}
		events.GET("/:id", deps.EventHandler.GetByID)

	}
}
