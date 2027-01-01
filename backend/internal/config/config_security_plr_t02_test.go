//go:build unit

package config

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/util/urlvalidator"
	"github.com/stretchr/testify/require"
)

type captureSlogHandler struct {
	mu      sync.Mutex
	records []slog.Record
}

func (h *captureSlogHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *captureSlogHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, r.Clone())
	return nil
}

func (h *captureSlogHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *captureSlogHandler) WithGroup(string) slog.Handler      { return h }

func (h *captureSlogHandler) hasWarningContaining(substr string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, r := range h.records {
		if r.Level >= slog.LevelWarn && strings.Contains(r.Message, substr) {
			return true
		}
	}
	return false
}

func TestPLRT02_DefaultTrustForwardedIPForAPIKeyACLIsFalse(t *testing.T) {
	resetViperWithJWTSecret(t)

	cfg, err := Load()
	require.NoError(t, err)
	require.False(t, cfg.Security.TrustForwardedIPForAPIKeyACL,
		"security.trust_forwarded_ip_for_api_key_acl must default to false")
	require.False(t, cfg.TrustForwardedIPForAPIKeyACL(),
		"runtime forwarded IP trust must default to false")
}

func TestPLRT02_URLAllowlistUpstreamHostsCommaSeparatedEnvAndSSRFGate(t *testing.T) {
	resetViperWithJWTSecret(t)
	t.Setenv("SECURITY_URL_ALLOWLIST_ENABLED", "true")
	t.Setenv("SECURITY_URL_ALLOWLIST_ALLOW_PRIVATE_HOSTS", "true")
	t.Setenv("SECURITY_URL_ALLOWLIST_ALLOW_INSECURE_HTTP", "false")
	t.Setenv("SECURITY_URL_ALLOWLIST_UPSTREAM_HOSTS", "node-01.ingress.internal, 192.168.224.20")

	cfg, err := Load()
	require.NoError(t, err)
	require.True(t, cfg.Security.URLAllowlist.Enabled)
	require.True(t, cfg.Security.URLAllowlist.AllowPrivateHosts)
	require.False(t, cfg.Security.URLAllowlist.AllowInsecureHTTP)
	require.Equal(t, []string{"node-01.ingress.internal", "192.168.224.20"}, cfg.Security.URLAllowlist.UpstreamHosts)

	opts := urlvalidator.ValidationOptions{
		AllowedHosts:     cfg.Security.URLAllowlist.UpstreamHosts,
		RequireAllowlist: true,
		AllowPrivate:     cfg.Security.URLAllowlist.AllowPrivateHosts,
	}

	// Only explicitly allowlisted Node Ingress hosts are permitted.
	for _, allowedURL := range []string{
		"https://node-01.ingress.internal:8443/v1/messages",
		"https://192.168.224.20:8443/v1/messages",
	} {
		_, err := urlvalidator.ValidateHTTPSURL(allowedURL, opts)
		require.NoError(t, err, "allowlisted Node Ingress URL %q must be permitted", allowedURL)
	}

	// Unlisted loopback, container subnets, cloud metadata, HTTP, and arbitrary external hosts must be rejected.
	for _, blockedURL := range []string{
		"https://127.0.0.1:8443/v1/messages",
		"https://localhost:8443/v1/messages",
		"https://[::1]:8443/v1/messages",
		"https://192.168.224.99:8443/v1/messages",
		"https://172.18.0.5:8080/internal",
		"https://169.254.169.254/latest/meta-data/",
		"https://evil.example.com/v1/messages",
		"http://node-01.ingress.internal:8443/v1/messages",
	} {
		_, err := urlvalidator.ValidateHTTPSURL(blockedURL, opts)
		require.Error(t, err, "unlisted/insecure URL %q must be rejected by SSRF allowlist", blockedURL)
	}
}

func TestPLRT02_URLAllowlistDisabledWithPrivateHostsEmitsHighPriorityStartupWarning(t *testing.T) {
	resetViperWithJWTSecret(t)
	t.Setenv("SECURITY_URL_ALLOWLIST_ENABLED", "false")
	t.Setenv("SECURITY_URL_ALLOWLIST_ALLOW_PRIVATE_HOSTS", "true")

	capture := &captureSlogHandler{}
	prev := slog.Default()
	slog.SetDefault(slog.New(capture))
	t.Cleanup(func() { slog.SetDefault(prev) })

	_, err := Load()
	require.NoError(t, err)
	require.True(t, capture.hasWarningContaining("HIGH-RISK SSRF"),
		"must emit high-priority SSRF warning when url_allowlist.enabled=false and allow_private_hosts=true")
}
