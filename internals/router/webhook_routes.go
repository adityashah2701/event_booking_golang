package router

import "github.com/gin-gonic/gin"

func registerWebhookRoutes(v1 *gin.RouterGroup, deps Deps) {
	webhooks := v1.Group("/webhooks")
	{
		webhooks.POST("/payments", deps.WebhookHandler.PaymentWebhook)
	}
}
