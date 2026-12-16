package router

import (
	"time"

	"github.com/adityashah2701/event-booking-system/internals/middleware"
	"github.com/gin-gonic/gin"
)

func registerBookingRoutes(v1 *gin.RouterGroup, deps Deps) {
	bookings := v1.Group("/bookings")

	bookings.Use(middleware.RequireAuth(deps.JWTSecret))
	{
		bookings.POST("", middleware.RateLimit(deps.Redis, 5, time.Minute), deps.BookingHandler.Reserve)
		bookings.GET("", deps.BookingHandler.ListMine)
		bookings.GET("/:id", deps.BookingHandler.GetByID)
		bookings.POST("/:id/cancel",deps.BookingHandler.Cancel)
		bookings.POST("/:id/pay", deps.BookingHandler.Pay)
	}
}
