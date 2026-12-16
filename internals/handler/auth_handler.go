package handler

import (
	"net/http"

	"github.com/adityashah2701/event-booking-system/internals/domain"
	"github.com/adityashah2701/event-booking-system/internals/service"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

type AuthHandler struct {
	svc *service.AuthService
}

func NewAuthHandler(svc *service.AuthService) *AuthHandler {
	return &AuthHandler{svc: svc}
}

func (h *AuthHandler) Register(c *gin.Context) {
	var req struct {
		Email    string `json:"email" binding:"required,email"`
		Password string `json:"password" binding:"required,min=8,max=72"`
		Role     string `json:"role" binding:"omitempty,oneof=buyer organizer"`
	}

	if err := c.ShouldBindJSON(&req); err != nil {
		RespondError(c, domain.ErrInvalidInput)
		return
	}

	user, err := h.svc.Register(c.Request.Context(), req.Email, req.Password, req.Role)

	if err != nil {
		RespondError(c, err)
		return
	}

	c.JSON(http.StatusCreated, gin.H{
		"id":         user.ID,
		"email":      user.Email,
		"role":       user.Role,
		"created_at": user.CreatedAt,
	})

}

func (h *AuthHandler) Login(c *gin.Context) {
	var req struct {
		Email    string `json:"email" binding:"required,email"`
		Password string `json:"password" binding:"required"`
	}

	if err := c.ShouldBindJSON(&req); err != nil {
		RespondError(c, domain.ErrInvalidInput)
		return
	}
	tokens, err := h.svc.Login(c.Request.Context(), req.Email, req.Password, c.ClientIP())

	if err != nil {
		RespondError(c, err)
		return
	}

	c.JSON(http.StatusOK, tokens)

}

func (h *AuthHandler) Refresh(c *gin.Context) {
	var req struct {
		RefreshToken string `json:"refresh_token" binding:"required"`
	}

	if err := c.ShouldBindJSON(&req); err != nil {
		RespondError(c, domain.ErrInvalidInput)
		return
	}

	tokens, err := h.svc.Refresh(c.Request.Context(), req.RefreshToken, c.ClientIP())

	if err != nil {
		RespondError(c, err)
		return
	}

	c.JSON(http.StatusOK, tokens)
}

func (h *AuthHandler) Logout(c *gin.Context) {
	var req struct {
		RefreshToken string `json:"refresh_token" binding:"required"`
	}

	if err := c.ShouldBindJSON(&req); err != nil {
		RespondError(c, domain.ErrInvalidInput)
		return
	}

	if err := h.svc.Logout(c.Request.Context(), req.RefreshToken); err != nil {
		RespondError(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}

func (h *AuthHandler) Me(c *gin.Context) {

	userID := c.MustGet("user_id").(uuid.UUID)

	profile, err := h.svc.GetProfile(c.Request.Context(), userID)
	if err != nil {
		RespondError(c,err)
		return
	}
	c.JSON(http.StatusOK, profile)
}

func (h *AuthHandler) UpdateProfile(c *gin.Context) {
	var req service.UpdateProfileInput 

	if err := c.ShouldBindJSON(&req); err != nil {
		RespondError(c, domain.ErrInvalidInput)
		return
	}

	userID := c.MustGet("user_id").(uuid.UUID)
	profile, err := h.svc.UpdateProfile(c.Request.Context(), userID, req)
	if err != nil {
		RespondError(c, err)
		return
	}

	c.JSON(http.StatusOK, profile)
}

func (h *AuthHandler) ChangePassword(c *gin.Context) {
	var req struct {
		CurrentPassword string `json:"current_password" binding:"required"`
		NewPassword string `json:"new_password" binding:"required,min=8,max=72"`
	}

	if err := c.ShouldBindJSON(&req); err != nil {
		RespondError(c, domain.ErrInvalidInput)
		return
	}

	userID := c.MustGet("user_id").(uuid.UUID)
	tokens, err := h.svc.ChangePassword(c.Request.Context(), userID, req.CurrentPassword, req.NewPassword, c.ClientIP())

	if err != nil {
		RespondError(c, err)
		return
	}
	c.JSON(http.StatusOK, tokens)
}

