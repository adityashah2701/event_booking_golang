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
		RespondError(c, err)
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

	var req service.UpdateEventInput
	if err := c.ShouldBindJSON(&req); err != nil {
		RespondError(c, domain.ErrInvalidInput)
		return
	}

	orgID := c.MustGet("user_id").(uuid.UUID)
	detail, err := h.svc.UpdateEvent(c.Request.Context(), orgID, eventID, req)
	if err != nil {
		RespondError(c, err)
		return
	}
	c.JSON(http.StatusOK, detail)
}

func (h *EventHandler) List(c *gin.Context) {
	filter := service.EventFilter{
		Query:         c.Query("q"),
		Venue:         c.Query("venue"),
		Cursor:        c.Query("cursor"),
		MaxPriceCents: -1,
		Limit:         20,
	}

	if rawLimit := c.Query("limit"); rawLimit != "" {
		parsed, err := strconv.Atoi(rawLimit)
		if err != nil || parsed <= 0 {
			RespondError(c, domain.ErrInvalidInput)
			return
		}
		filter.Limit = int32(parsed)
	}

	if rawFrom := c.Query("from"); rawFrom != "" {
		t, err := time.Parse(time.RFC3339, rawFrom)
		if err != nil {
			RespondError(c, domain.ErrInvalidInput)
			return
		}
		filter.From = &t
	}

	if rawTo := c.Query("to"); rawTo != "" {
		t, err := time.Parse(time.RFC3339, rawTo)
		if err != nil {
			RespondError(c, domain.ErrInvalidInput)
			return
		}
		filter.To = &t
	}

	if rawMaxPrice := c.Query("max_price"); rawMaxPrice != "" {
		p, err := strconv.ParseInt(rawMaxPrice, 10, 64)
		if err != nil || p < 0 {
			RespondError(c, domain.ErrInvalidInput)
			return
		}
		filter.MaxPriceCents = p
	}

	page, err := h.svc.ListUpcomingEvents(c.Request.Context(), filter)
	if err != nil {
		RespondError(c, err)
		return
	}
	c.JSON(http.StatusOK, page)
}

func (h *EventHandler) Cancel(c *gin.Context) {
	eventID, err := uuid.Parse(c.Param("id"))

	if err != nil {
		RespondError(c, domain.ErrInvalidInput)
		return
	}

	orgID := c.MustGet("user_id").(uuid.UUID)

	res, err := h.svc.CancelEvent(c.Request.Context(), orgID, eventID)

	if err != nil {
		RespondError(c, err)
		return
	}

	c.JSON(http.StatusOK, res)
}

func (h *EventHandler) ListMine(c *gin.Context) {
	orgID := c.MustGet("user_id").(uuid.UUID)
	events, err := h.svc.ListMyEvents(c.Request.Context(), orgID)

	if err != nil {
		RespondError(c, err)
		return
	}

	c.JSON(http.StatusOK, events)
}

func (h *EventHandler) AddTier(c *gin.Context) {
	eventID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		RespondError(c, domain.ErrInvalidInput)
		return
	}

	var req service.TierInput

	if err := c.ShouldBindJSON(&req); err != nil {
		RespondError(c, domain.ErrInvalidInput)
		return
	}

	orgID := c.MustGet("user_id").(uuid.UUID)
	tier, err := h.svc.AddTier(c.Request.Context(), orgID, eventID, req)
	if err != nil {
		RespondError(c, err)
		return
	}
	c.JSON(http.StatusCreated, tier)
}

func (h *EventHandler) UpdateTier(c *gin.Context) {
	eventID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		RespondError(c, domain.ErrInvalidInput)
		return
	}

	tierID, err := uuid.Parse(c.Param("tierId"))

	if err != nil {
		RespondError(c, domain.ErrInvalidInput)
		return
	}

	var req service.UpdateTierInput

	if err := c.ShouldBindJSON(&req); err != nil {
		RespondError(c, domain.ErrInvalidInput)
		return
	}

	orgID := c.MustGet("user_id").(uuid.UUID)

	tier, err := h.svc.UpdateTier(c.Request.Context(), orgID, eventID, tierID, req)

	if err != nil {
		RespondError(c, err)
		return
	}

	c.JSON(http.StatusOK, tier)
}

func (h *EventHandler) ListBooking(c *gin.Context) {
	eventID, err := uuid.Parse(c.Param("id"))

	if err != nil {
		RespondError(c, domain.ErrInvalidInput)
		return
	}

	orgID := c.MustGet("user_id").(uuid.UUID)

	page, err := h.svc.ListEventBookings(c.Request.Context(), orgID, eventID, c.Query("status"), c.Query("cursor"))

	if err != nil {
		RespondError(c,err)
		return
	}

	c.JSON(http.StatusOK, page)
}

