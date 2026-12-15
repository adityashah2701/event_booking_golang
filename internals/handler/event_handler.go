package handler

import (
	"net/http"
	"strconv"
	"time"

	"github.com/adityashah2701/event-booking-system/internals/domain"
	"github.com/adityashah2701/event-booking-system/internals/service"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

type EventHandler struct {
	svc *service.EventService
}

func NewEventHandler(svc *service.EventService) *EventHandler {
	return &EventHandler{svc: svc}
}

func (h *EventHandler) Create(c *gin.Context) {
	var req struct {
		Title       string              `json:"title" binding:"required,min=3,max=140"`
		Description string              `json:"description" binding:"required,min=10"`
		Venue       string              `json:"venue" binding:"required,min=2,max=140"`
		StartsAt    time.Time           `json:"starts_at" binding:"required"`
		Tiers       []service.TierInput `json:"tiers" binding:"required,min=1,max=10,dive"`
	}

	if err := c.ShouldBindJSON(&req); err != nil {
		RespondError(c, domain.ErrInvalidInput)
		return
	}

	orgID := c.MustGet("user_id").(uuid.UUID)
	detail, err := h.svc.CreateEvent(c.Request.Context(), orgID, req.Title, req.Description, req.Venue, req.StartsAt, req.Tiers)

	if err != nil {
		RespondError(c, err)
		return
	}

	c.JSON(http.StatusCreated, detail)
}

func (h *EventHandler) GetByID(c *gin.Context) {
	eventID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		RespondError(c, domain.ErrInvalidInput)
		return
	}

	detail, err := h.svc.GetEventDetail(c.Request.Context(), eventID)
	if err != nil {
		RespondError(c, domain.ErrInvalidInput)
		return
	}

	c.JSON(http.StatusOK, detail)
}

func (h *EventHandler) Update(c *gin.Context) {
	eventID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		RespondError(c, domain.ErrInvalidInput)
		return
	}

	var req struct {
		Title       string    `json:"title" binding:"required,min=3,max=140"`
		Description string    `json:"description" binding:"required,min=10"`
		Venue       string    `json:"venue" binding:"required,min=2,max=140"`
		StartsAt    time.Time `json:"starts_at" binding:"required"`
	}

	if err := c.ShouldBindJSON(&req); err != nil {
		RespondError(c, domain.ErrInvalidInput)
		return
	}

	orgID := c.MustGet("user_id").(uuid.UUID)
	detail, err := h.svc.UpdateEvent(c.Request.Context(), orgID, eventID, req.Title, req.Description, req.Venue, req.StartsAt)

	if err != nil {
		RespondError(c, err)
		return
	}

	c.JSON(http.StatusOK, detail)
}

func (h *EventHandler) List(c *gin.Context) {
	limit := 20

	if rawLimit := c.Query("limit"); rawLimit != "" {
		parsed, err := strconv.Atoi(rawLimit)
		if err != nil || parsed <= 0 {
			RespondError(c, domain.ErrInvalidInput)
			return
		}

		limit = parsed
	}

	page, err := h.svc.ListUpcomingEvents(c.Request.Context(), c.Query("cursor"), int32(limit))
	if err != nil {
		RespondError(c, err)
		return
	}

	c.JSON(http.StatusOK, page)
}
