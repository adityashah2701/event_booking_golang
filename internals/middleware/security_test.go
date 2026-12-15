package middleware_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/adityashah2701/event-booking-system/internals/middleware"
	"github.com/gin-gonic/gin"
)

func TestSecurityHeaders(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(middleware.SecurityHeaders(true))
	r.GET("/x", func(c *gin.Context) { c.Status(200) })
	r.GET("/docs", func(c *gin.Context) { c.Status(200) })

	for path, wantCSP := range map[string]string{"/x": "default-src 'none'", "/docs": "cdn.jsdelivr.net"} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		for _, h := range []string{"X-Content-Type-Options", "X-Frame-Options", "Strict-Transport-Security"} {
			if w.Header().Get(h) == "" {
				t.Errorf("%s: missing %s", path, h)
			}
		}
		if !strings.Contains(w.Header().Get("Content-Security-Policy"), wantCSP) {
			t.Errorf("%s: unexpected CSP %q", path, w.Header().Get("Content-Security-Policy"))
		}
	}
}
