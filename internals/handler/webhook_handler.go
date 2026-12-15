package handler

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"github.com/adityashah2701/event-booking-system/internals/domain"
	"github.com/adityashah2701/event-booking-system/internals/service"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

type WebhookHandler struct {
	svc    *service.BookingService
	secret []byte
}

func NewWebhookHandler(svc *service.BookingService, secret string) *WebhookHandler {
	return &WebhookHandler{
		svc:    svc,
		secret: []byte(secret),
	}
}

func (h *WebhookHandler) PaymentWebhook(c *gin.Context) {
	body, err := io.ReadAll(io.LimitReader(c.Request.Body, 1<<20))
	if err != nil {
		RespondError(c, domain.ErrInvalidInput)
		return
	}

	sigHeader := strings.TrimPrefix(strings.TrimSpace(c.GetHeader("X-Signature")), "sha256=")

	if sigHeader == "" || !h.verifySignature(body, sigHeader) {
		WriteError(c, http.StatusUnauthorized, "INVALID_SIGNATURE", "webhook signature verification failed")
		return
	}

	var payload struct {
		BookingID uuid.UUID `json:"booking_id"`
		Status    string    `json:"status"`
	}

	if err := json.Unmarshal(body, &payload); err != nil || payload.BookingID == uuid.Nil {
		RespondError(c, domain.ErrInvalidInput)
		return
	}

	if payload.Status != "succeeded" && payload.Status != "failed" {
		WriteError(c, http.StatusBadRequest, "INVALID_STATUS", "status must be 'succeeded' or 'failed'")
		return
	}
	if err := h.svc.FinalizePayment(c.Request.Context(), payload.BookingID, payload.Status == "succeeded"); err != nil {
		RespondError(c, err)
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"status": "processed",
	})
}

func (h *WebhookHandler) verifySignature(payload []byte, providedHex string) bool {
	providedMAC, err := hex.DecodeString(providedHex)
	if err != nil {
		return false
	}

	mac := hmac.New(sha256.New, h.secret)
	mac.Write(payload)
	expectedMAC := mac.Sum(nil)
	return hmac.Equal(providedMAC, expectedMAC)

}
