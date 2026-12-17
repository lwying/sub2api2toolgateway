//go:build unit

package routes

import (
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func clientOSGroup(platform string, allowedOS ...string) *service.Group {
	return &service.Group{
		ID:              1,
		Platform:        platform,
		Status:          service.StatusActive,
		Hydrated:        true,
		AllowedClientOS: allowedOS,
	}
}

// TestGatewayRoutesGroupClientOSMountedOnEveryGatewayRoute verifies that every
// gateway route chain mounts groupClientOS right after API key auth so no
// endpoint can bypass group OS restrictions.
func TestGatewayRoutesGroupClientOSMountedOnEveryGatewayRoute(t *testing.T) {
	routeSource, err := os.ReadFile("gateway.go")
	require.NoError(t, err)
	source := string(routeSource)

	allowlistUses := regexp.MustCompile(`\bgroupModelAllowlist\b`).FindAllStringIndex(source, -1)
	precededByClientOS := regexp.MustCompile(`\bgroupClientOS(\)\s+\w+\.Use\(|, )groupModelAllowlist\b`).FindAllStringIndex(source, -1)
	require.Len(t, precededByClientOS, len(allowlistUses)-1,
		"every chain that mounts groupModelAllowlist must mount groupClientOS right before it")
	require.GreaterOrEqual(t, len(precededByClientOS), 6, "gateway, gemini, root aliases, codexDirect and both antigravity chains")

	// /antigravity/models standalone GET route must also enforce groupClientOS.
	require.Contains(t, source, `r.GET("/antigravity/models", gin.HandlerFunc(apiKeyAuth), groupClientOS, requireGroupAnthropic, h.Gateway.AntigravityModels)`)
}

func TestGatewayRoutesGroupClientOS_BlocksAcrossEndpointsBeforeHandler(t *testing.T) {
	router := newGatewayRoutesTestRouterWithGroup(clientOSGroup(service.PlatformAnthropic, service.ClientOSWindows))

	endpoints := []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodPost, "/v1/messages", `{"model":"claude-sonnet-4-6","messages":[{"role":"user","content":"hi"}]}`},
		{http.MethodPost, "/v1/messages/count_tokens", `{"model":"claude-sonnet-4-6","messages":[{"role":"user","content":"hi"}]}`},
		{http.MethodGet, "/v1/models", ""},
		{http.MethodPost, "/v1/responses", `{"model":"gpt-5.4","input":"hi"}`},
		{http.MethodPost, "/v1/chat/completions", `{"model":"gpt-5.4","messages":[{"role":"user","content":"hi"}]}`},
		{http.MethodPost, "/responses", `{"model":"gpt-5.4","input":"hi"}`},
		{http.MethodPost, "/chat/completions", `{"model":"gpt-5.4","messages":[{"role":"user","content":"hi"}]}`},
		{http.MethodPost, "/messages/count_tokens", `{"model":"claude-sonnet-4-6","messages":[{"role":"user","content":"hi"}]}`},
		{http.MethodPost, "/backend-api/codex/responses", `{"model":"gpt-5.4","input":"hi"}`},
		{http.MethodPost, "/antigravity/v1/messages", `{"model":"claude-sonnet-4-6","messages":[{"role":"user","content":"hi"}]}`},
		{http.MethodGet, "/antigravity/models", ""},
	}

	for _, ep := range endpoints {
		req := httptest.NewRequest(ep.method, ep.path, strings.NewReader(ep.body))
		if ep.body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		req.Header.Set("X-Stainless-OS", "MacOS")
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)

		require.Equal(t, http.StatusForbidden, w.Code, "%s %s should return 403, body=%s", ep.method, ep.path, w.Body.String())
		require.Contains(t, w.Body.String(), "permission_error", "%s %s", ep.method, ep.path)
		require.Contains(t, w.Body.String(), "operating system", "%s %s", ep.method, ep.path)
	}
}
