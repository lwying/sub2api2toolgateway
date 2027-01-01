//go:build unit

package server

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestPLRT02_ConfigureTrustedProxiesBridgeAndDiagnostics(t *testing.T) {
	gin.SetMode(gin.TestMode)

	t.Run("docker bridge CIDR resolves real client IP and never sets TrustedPlatform", func(t *testing.T) {
		r := gin.New()
		cfg := config.ServerConfig{
			Mode:                     "release",
			TrustedProxies:           []string{"127.0.0.1/32", "::1/128", "192.168.224.1/32"},
			TrustedProxiesConfigured: true,
		}
		configureTrustedProxies(r, cfg)
		require.Empty(t, r.TrustedPlatform, "must never set bare Gin TrustedPlatform = Cloudflare")

		r.GET("/ip", func(c *gin.Context) { c.String(http.StatusOK, c.ClientIP()) })
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/ip", nil)
		req.RemoteAddr = "192.168.224.1:41234"
		req.Header.Set("CF-Connecting-IP", "1.2.3.4")
		req.Header.Set("X-Forwarded-For", "1.2.3.4, 198.51.100.77")
		r.ServeHTTP(w, req)

		require.Equal(t, http.StatusOK, w.Code)
		require.Equal(t, "198.51.100.77", w.Body.String())
	})

	t.Run("diagnostics warn on missing proxy CIDRs, loopback-only bridge risk, and wildcard", func(t *testing.T) {
		warnings := diagnoseTrustedProxiesConfig(config.ServerConfig{
			Mode:                     "release",
			TrustedProxiesConfigured: false,
		}, false)
		require.NotEmpty(t, warnings, "must warn when trusted_proxies is unconfigured with trust_forwarded_ip=false")

		loopbackOnlyWarnings := diagnoseTrustedProxiesConfig(config.ServerConfig{
			Mode:                     "release",
			TrustedProxies:           []string{"127.0.0.1/32", "::1/128"},
			TrustedProxiesConfigured: true,
		}, false)
		require.NotEmpty(t, loopbackOnlyWarnings,
			"must emit bridge-collapse diagnostic when trusted_proxies contains only loopback addresses")

		wildcardWarnings := diagnoseTrustedProxiesConfig(config.ServerConfig{
			Mode:                     "release",
			TrustedProxies:           []string{"0.0.0.0/0"},
			TrustedProxiesConfigured: true,
		}, false)
		require.NotEmpty(t, wildcardWarnings, "must warn on wildcard trusted_proxies CIDR")

		okWarnings := diagnoseTrustedProxiesConfig(config.ServerConfig{
			Mode:                     "release",
			TrustedProxies:           []string{"127.0.0.1/32", "::1/128", "192.168.224.1/32"},
			TrustedProxiesConfigured: true,
		}, false)
		require.Empty(t, okWarnings, "loopback + explicit Docker bridge gateway CIDR must produce zero warnings")
	})
}
