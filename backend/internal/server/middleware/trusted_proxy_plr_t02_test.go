//go:build unit

package middleware

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ip"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type plrT02SettingRepoStub struct {
	values  map[string]string
	updates map[string]string
}

func (s *plrT02SettingRepoStub) Get(context.Context, string) (*service.Setting, error) {
	return nil, service.ErrSettingNotFound
}
func (s *plrT02SettingRepoStub) GetValue(_ context.Context, key string) (string, error) {
	if v, ok := s.values[key]; ok {
		return v, nil
	}
	return "", service.ErrSettingNotFound
}
func (s *plrT02SettingRepoStub) Set(context.Context, string, string) error { return nil }
func (s *plrT02SettingRepoStub) GetMultiple(_ context.Context, keys []string) (map[string]string, error) {
	out := make(map[string]string, len(keys))
	for _, k := range keys {
		if v, ok := s.values[k]; ok {
			out[k] = v
		}
	}
	return out, nil
}
func (s *plrT02SettingRepoStub) SetMultiple(_ context.Context, settings map[string]string) error {
	s.updates = make(map[string]string, len(settings))
	for k, v := range settings {
		s.updates[k] = v
	}
	return nil
}
func (s *plrT02SettingRepoStub) GetAll(context.Context) (map[string]string, error) {
	return s.values, nil
}
func (s *plrT02SettingRepoStub) Delete(context.Context, string) error { return nil }

func TestPLRT02_TrustedBridgeAntiSpoofing_IPACLAndInvalidAuthRateLimitSeam(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const (
		bridgePeer    = "192.168.224.1:54321"
		spoofedIP     = "1.2.3.4"
		realClientIP  = "198.51.100.77"
		otherClientIP = "203.0.113.55"
	)

	cfg := &config.Config{
		RunMode: config.RunModeSimple,
		Server: config.ServerConfig{
			Mode:                     "release",
			TrustedProxies:           []string{"127.0.0.1/32", "::1/128", "192.168.224.1/32"},
			TrustedProxiesConfigured: true,
		},
		APIKeyAuth: config.APIKeyAuthCacheConfig{
			InvalidAbuse: config.InvalidAuthAbuseConfig{
				Enabled:       true,
				Threshold:     3,
				WindowSeconds: 60,
				BlockSeconds:  60,
				Capacity:      256,
			},
		},
	}

	// Simulate startup DB load with legacy stored false and NO v2 migration marker.
	// Even if TrustedProxiesConfigured were false, v2 load must NEVER flip false -> true.
	settingRepo := &plrT02SettingRepoStub{
		values: map[string]string{
			service.SettingKeyAPIKeyACLTrustForwardedIP: "false",
		},
	}
	cfgNoProxyFlag := &config.Config{}
	settingSvcNoProxy := service.NewSettingService(settingRepo, cfgNoProxyFlag)
	require.NoError(t, settingSvcNoProxy.LoadForwardedClientIPSettings(context.Background()))
	require.False(t, cfgNoProxyFlag.TrustForwardedIPForAPIKeyACL(), "legacy v2 load must not flip false back to true")

	settingSvc := service.NewSettingService(settingRepo, cfg)
	require.NoError(t, settingSvc.LoadForwardedClientIPSettings(context.Background()))
	require.False(t, cfg.TrustForwardedIPForAPIKeyACL())

	user := &service.User{ID: 7, Status: service.StatusActive, Role: service.RoleUser, Balance: 100}
	makeKey := func(id int64, raw string, whitelist []string) *service.APIKey {
		return &service.APIKey{
			ID:                  id,
			UserID:              user.ID,
			Key:                 raw,
			Status:              service.StatusActive,
			User:                user,
			IPWhitelist:         whitelist,
			CompiledIPWhitelist: ip.CompileIPRules(whitelist),
		}
	}
	keyAllowReal := makeKey(1, "sk-allow-real", []string{realClientIP})
	keyAllowSpoof := makeKey(2, "sk-allow-spoof", []string{spoofedIP})
	keyAllowBridge := makeKey(3, "sk-allow-bridge", []string{"192.168.224.1"})

	apiKeyRepo := &stubApiKeyRepo{
		getByKey: func(_ context.Context, raw string) (*service.APIKey, error) {
			switch raw {
			case keyAllowReal.Key:
				return keyAllowReal, nil
			case keyAllowSpoof.Key:
				return keyAllowSpoof, nil
			case keyAllowBridge.Key:
				return keyAllowBridge, nil
			default:
				return nil, service.ErrAPIKeyNotFound
			}
		},
	}
	apiKeySvc := service.NewAPIKeyService(apiKeyRepo, nil, nil, nil, nil, nil, cfg)

	r := gin.New()
	require.NoError(t, r.SetTrustedProxies(cfg.Server.TrustedProxies))
	require.Empty(t, r.TrustedPlatform, "TrustedPlatform must stay empty (never bare Gin PlatformCloudflare)")
	r.Use(SessionBindingContext(cfg))
	r.Use(gin.HandlerFunc(NewAPIKeyAuthMiddleware(apiKeySvc, nil, cfg)))

	var observedClientIP string
	r.POST("/v1/messages", func(c *gin.Context) {
		observedClientIP = SecurityClientIP(c)
		c.Status(http.StatusOK)
	})

	newSpoofedBridgeReq := func(apiKey, xff, cfIP string) *http.Request {
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		req.RemoteAddr = bridgePeer
		req.Header.Set("x-api-key", apiKey)
		if cfIP != "" {
			req.Header.Set("CF-Connecting-IP", cfIP)
		}
		if xff != "" {
			req.Header.Set("X-Forwarded-For", xff)
		}
		return req
	}

	// 1. Real client IP allowed even when attacker injects spoofed CF-Connecting-IP and spoofed XFF prefix.
	w := httptest.NewRecorder()
	r.ServeHTTP(w, newSpoofedBridgeReq(keyAllowReal.Key, spoofedIP+", "+realClientIP, spoofedIP))
	require.Equal(t, http.StatusOK, w.Code, "real client IP must pass its own IP ACL without collapsing to bridge IP")
	require.Equal(t, realClientIP, observedClientIP)

	// 2. Spoofed CF-Connecting-IP & spoofed XFF prefix must NOT satisfy an ACL allowing 1.2.3.4.
	w = httptest.NewRecorder()
	r.ServeHTTP(w, newSpoofedBridgeReq(keyAllowSpoof.Key, spoofedIP+", "+realClientIP, spoofedIP))
	require.Equal(t, http.StatusForbidden, w.Code, "spoofed CF-Connecting-IP / XFF prefix must be denied by IP ACL")

	// 3. Client IP must NOT collapse to Docker bridge gateway 192.168.224.1.
	w = httptest.NewRecorder()
	r.ServeHTTP(w, newSpoofedBridgeReq(keyAllowBridge.Key, spoofedIP+", "+realClientIP, spoofedIP))
	require.Equal(t, http.StatusForbidden, w.Code, "client IP must not collapse to Docker bridge IP 192.168.224.1")

	// 4. Invalid-auth rate limiter tracks realClientIP despite rotating spoofed CF-Connecting-IP headers,
	//    and does NOT block an unrelated client arriving via the same Docker bridge gateway.
	for i, rotatedSpoof := range []string{"1.2.3.4", "5.6.7.8", "9.10.11.12"} {
		w = httptest.NewRecorder()
		r.ServeHTTP(w, newSpoofedBridgeReq("sk-invalid-"+string(rune('a'+i)), rotatedSpoof+", "+realClientIP, rotatedSpoof))
		require.Equal(t, http.StatusUnauthorized, w.Code)
	}
	// 4th attempt from realClientIP with yet another spoofed CF-Connecting-IP must be rate-limited (429).
	w = httptest.NewRecorder()
	r.ServeHTTP(w, newSpoofedBridgeReq("sk-invalid-d", "13.14.15.16, "+realClientIP, "13.14.15.16"))
	require.Equal(t, http.StatusTooManyRequests, w.Code, "rotating CF-Connecting-IP must not bypass invalid-auth rate limit")
	require.Contains(t, w.Body.String(), "INVALID_AUTH_RATE_LIMITED")

	// Unrelated client via same bridge peer 192.168.224.1 must remain unblocked (401, not 429).
	w = httptest.NewRecorder()
	r.ServeHTTP(w, newSpoofedBridgeReq("sk-invalid-other", "1.2.3.4, "+otherClientIP, "1.2.3.4"))
	require.Equal(t, http.StatusUnauthorized, w.Code, "rate limiting one client must not collapse and lock out other clients behind 192.168.224.1")
}
