package handler

import (
	"errors"
	"log/slog"
	"net/http"

	"github.com/adityashah2701/event-booking-system/internals/domain"
	"github.com/adityashah2701/event-booking-system/internals/requestctx"
	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgconn"
)

type ErrorBody struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	RequestID string `json:"request_id,omitempty"`
}

func WriteError(c *gin.Context, status int, code, message string) {
	c.AbortWithStatusJSON(status, gin.H{
		"error": ErrorBody{
			Code:      code,
			Message:   message,
			RequestID: requestctx.RequestID(c.Request.Context()),
		},
	})
}

func RespondError(c *gin.Context, err error) {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "23505":
			WriteError(c, http.StatusConflict, "ALREADY_EXISTS", "resource already exists")
			return
		case "23503":
			WriteError(c, http.StatusBadRequest, "INVALID_REFERENCE", "reference resource does not exist")
			return
		}
	}

	switch {
	case errors.Is(err, domain.ErrInvalidInput):
		WriteError(c, http.StatusBadRequest, "BAD_REQUEST", err.Error())
	case errors.Is(err, domain.ErrUnauthorized):
		WriteError(c, http.StatusUnauthorized, "UNAUTHORIZED", err.Error())
	case errors.Is(err, domain.ErrForbidden):
		WriteError(c, http.StatusForbidden, "FORBIDDEN", err.Error())
	case errors.Is(err, domain.ErrNotFound):
		WriteError(c, http.StatusNotFound, "NOT_FOUND", err.Error())
	case errors.Is(err, domain.ErrSoldOut):
		WriteError(c, http.StatusConflict, "SOLD_OUT", err.Error())
	case errors.Is(err, domain.ErrEventAlreadyStarted):
		WriteError(c, http.StatusConflict, "EVENT_ALREADY_STARTED", err.Error())
	case errors.Is(err, domain.ErrEventCancelled):
		WriteError(c, http.StatusConflict, "EVENT_CANCELLED", err.Error())
	case errors.Is(err, domain.ErrTierCapacityTooLow):
		WriteError(c, http.StatusConflict, "TIER_CAPACITY_TOO_LOW", err.Error())
	case errors.Is(err, domain.ErrInvalidBookingState):
		WriteError(c, http.StatusConflict, "INVALID_BOOKING_STATE", err.Error())
	case errors.Is(err, domain.ErrBookingExpired):
		WriteError(c, http.StatusGone, "BOOKING_EXPIRED", err.Error())
	case errors.Is(err, domain.ErrDuplicateRequest), errors.Is(err, domain.ErrConflict):
		WriteError(c, http.StatusConflict, "CONFLICT", err.Error())
	default:
		slog.ErrorContext(c.Request.Context(), "unhandled internal error",
			"request_id", requestctx.RequestID(c.Request.Context()),
			"method", c.Request.Method,
			"path", c.Request.URL.Path,
			"err", err,
		)
		WriteError(c, http.StatusInternalServerError, "INTERNAL_ERROR", "something went wrong")
	}
}
