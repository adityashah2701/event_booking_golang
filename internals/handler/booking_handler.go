package handler

import (
	"net/http"

	"github.com/adityashah2701/event-booking-system/internals/domain"
	"github.com/adityashah2701/event-booking-system/internals/service"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

type BookingHandler struct {
	svc *service.BookingService
}

func NewBookingHandler(svc *service.BookingService) *BookingHandler {
	return &BookingHandler{svc: svc}
}

func (h *BookingHandler) Reserve(c *gin.Context) {
	idemKey := c.GetHeader("Idempotency-Key")

	if idemKey == "" {
		WriteError(c, http.StatusBadRequest, "MISSING_IDOMPOTENCY_KEY", "Idempotency-Key header is required")
		return
	}

	var req struct {
		TierID   uuid.UUID `json:"tier_id" binding:"required"`
		Quantity int32     `json:"quantity" binding:"required,gt=0,lte=10"`
	}

	if err := c.ShouldBindJSON(&req); err != nil {
		RespondError(c, domain.ErrInvalidInput)
		return
	}

	userID := c.MustGet("user_id").(uuid.UUID)

	res, err := h.svc.ReserveSeats(c.Request.Context(), userID, req.TierID, req.Quantity, idemKey)

	if err != nil {
		RespondError(c, err)
		return
	}

	if res.Replayed {
		c.Header("X-Idempotent-Replay", "true")
		c.JSON(http.StatusOK, res.Booking)
		return
	}

	c.JSON(http.StatusCreated, res.Booking)
}

func (h *BookingHandler) GetByID(c *gin.Context) {
	bookingID, err := uuid.Parse(c.Param("id"))

	if err != nil {
		RespondError(c, domain.ErrInvalidInput)
		return
	}
	userID := c.MustGet("user_id").(uuid.UUID)

	booking, err := h.svc.GetBooking(c.Request.Context(), userID, bookingID)

	if err != nil {
		RespondError(c, err)
		return
	}

	c.JSON(http.StatusOK, booking)

}

func (h *BookingHandler) ListMine(c *gin.Context) {
	userID := c.MustGet("user_id").(uuid.UUID)

	bookings, err := h.svc.ListMyBooking(c.Request.Context(), userID)

	if err != nil {
		RespondError(c, err)
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"bookings": bookings,
	})

}

func (h *BookingHandler) Cancel(c *gin.Context) {
	bookingID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		RespondError(c, domain.ErrInvalidInput)
		return
	}

	userID := c.MustGet("user_id").(uuid.UUID)

	booking, err := h.svc.CancelBooking(c.Request.Context(), userID, bookingID)

	if err != nil {
		RespondError(c, err)
		return
	}

	c.JSON(http.StatusOK,booking)
}

func (h *BookingHandler) Pay(c *gin.Context) {
	bookingID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		RespondError(c, domain.ErrInvalidInput)
		return 
	}

	userID := c.MustGet("user_id").(uuid.UUID)

	intent, err := h.svc.CreatePaymentIntent(c.Request.Context(), userID, bookingID)

	if err != nil {
		RespondError(c, err)
		return
	}

	c.JSON(http.StatusOK, intent)
}
