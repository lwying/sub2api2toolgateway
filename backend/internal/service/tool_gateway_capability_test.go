//go:build unit

package service

import (
	"crypto/sha256"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestIsRetiredToolGatewayModel(t *testing.T) {
	retired := []string{
		"claude-sonnet-4-6",
		"claude-sonnet-4.6",
		"claude-sonnet-4-6[1m]",
		"claude-sonnet-4.6[1M]",
		"claude-sonnet-4-6-20260218",
		"claude-sonnet-4.6-20260218",
		"claude-sonnet-4-6-thinking",
		"anthropic/claude-sonnet-4-6",
		"anthropic/claude-sonnet-4.6",
		"models/claude-sonnet-4-6",
		"us.anthropic.claude-sonnet-4-6-20260218",
	}
	for _, m := range retired {
		require.True(t, IsRetiredToolGatewayModel(m), "expected retired: %s", m)
	}

	allowed := []string{
		"",
		"claude-sonnet-5-5",
		"claude-sonnet-5.5",
		"claude-sonnet-5",
		"claude-sonnet-4-5",
		"claude-sonnet-4-5-20250929",
		"claude-sonnet-4-60",
		"claude-opus-4-6",
		"claude-haiku-5-5",
		"claude-fable-5-2",
	}
	for _, m := range allowed {
		require.False(t, IsRetiredToolGatewayModel(m), "expected non-retired: %s", m)
	}
}

func TestValidateToolGatewayRequest_ZeroMutationAndE02Matrix(t *testing.T) {
	raw := []byte("{ \"model\": \"claude-sonnet-5.5\", \"thinking\": { \"type\": \"between_tools\" }, \"output_config\": { \"effort\": \"high\" }, \"messages\": [{\"role\":\"user\",\"content\":\"hi\"}] }\n")
	origSum := sha256.Sum256(raw)
	require.NoError(t, ValidateToolGatewayRequest(raw, "claude-sonnet-5.5"))
	require.Equal(t, origSum, sha256.Sum256(raw), "ValidateToolGatewayRequest must never mutate input slice")

	// Reject between_tools with forbidden subfields or effort > high
	for _, bad := range []string{
		`{"model":"claude-sonnet-5-5","thinking":{"type":"between_tools","display":"updates"}}`,
		`{"model":"claude-sonnet-5-5","thinking":{"type":"between_tools","budget_tokens":1024}}`,
		`{"model":"claude-sonnet-5-5","thinking":{"type":"between_tools","block_binding":"strict"}}`,
		`{"model":"claude-sonnet-5-5","thinking":{"type":"between_tools"},"output_config":{"effort":"max"}}`,
		`{"model":"claude-sonnet-5-5","thinking":{"type":"enabled","budget_tokens":2048}}`,
		`{"model":"claude-opus-5-5","thinking":{"type":"enabled","budget_tokens":2048}}`,
		`{"model":"claude-haiku-5-5","thinking":{"type":"disabled"}}`,
		`{"model":"claude-fable-5-2","thinking":{"type":"disabled"}}`,
		`{"model":"claude-opus-4-8","thinking":{"type":"disabled"},"output_config":{"effort":"xhigh"}}`,
		`{"model":"claude-opus-4-6","thinking":{"type":"disabled"},"output_config":{"effort":"max"}}`,
		`{"model":"claude-sonnet-4.5","thinking":{"type":"adaptive"}}`,
		`{"model":"claude-opus-4-5-20251101","output_config":{"effort":"max"}}`,
	} {
		require.Error(t, ValidateToolGatewayRequest([]byte(bad), ""), "expected rejection for: %s", bad)
	}

	// Admit legacy sonnet-4.5 without unsupported thinking/effort (backward compat for env cells)
	require.NoError(t, ValidateToolGatewayRequest([]byte(`{"model":"claude-sonnet-4.5","max_tokens":128,"messages":[{"role":"user","content":"hi"}]}`), "claude-sonnet-4.5"))
	// Admit opus-4-8 / sonnet-5 disabled at effort <= high
	require.NoError(t, ValidateToolGatewayRequest([]byte(`{"model":"claude-opus-4.8","thinking":{"type":"disabled"},"output_config":{"effort":"high"}}`), "claude-opus-4.8"))
}

func TestStripInboundSpoofedAGWHeaders_PreservesBranchOnly(t *testing.T) {
	h := http.Header{
		"X-Agw-Branch":                 {"fork-1"},
		"X-Agw-Segment-Outcome":        {"accepted"},
		"X-AGW-Turn-Terminal":          {"true"},
		"X-AGW-Operation-Id":           {"op-spoof"},
		"X-AGW-Billable-Usage":         {`{"input_tokens":1}`},
		"X-AGW-Internal-Search-Worker": {"1"},
		"X-Claude-Code-Session-Id":     {"sess-1"},
	}
	StripInboundSpoofedAGWHeaders(h)
	require.Equal(t, "fork-1", h.Get("X-AGW-Branch"))
	require.Equal(t, "sess-1", h.Get("X-Claude-Code-Session-Id"))
	require.Empty(t, h.Get("X-AGW-Segment-Outcome"))
	require.Empty(t, h.Get("X-AGW-Turn-Terminal"))
	require.Empty(t, h.Get("X-AGW-Operation-Id"))
	require.Empty(t, h.Get("X-AGW-Billable-Usage"))
	require.Empty(t, h.Get("X-AGW-Internal-Search-Worker"))
}

func TestAnthropicMessagesSubpathSuffix(t *testing.T) {
	gin.SetMode(gin.TestMode)

	valid := map[string]string{
		"/v1/messages/count_tokens":                  "/count_tokens",
		"/v1/messages/evaluate_safeguards?beta=true": "/evaluate_safeguards",
		"/v1/messages/threads/thr_01/messages":       "/threads/thr_01/messages",
		"/v1/messages/batches":                       "/batches",
		"/v1/messages":                               "",
	}
	for target, want := range valid {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, target, nil)
		got, ok := AnthropicMessagesSubpathSuffix(c)
		require.True(t, ok, "target=%s", target)
		require.Equal(t, want, got, "target=%s", target)
	}

	invalid := []string{
		"/v1/messages/",
		"/v1/messages//evaluate_safeguards",
		"/v1/messages/../admin",
		"/v1/messages/%2e%2e/admin",
		"/v1/messages/..%2fadmin",
		"/v1/messages/%63ount_tokens",
		`/v1/messages/a\b`,
	}
	for _, target := range invalid {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, target, nil)
		_, ok := AnthropicMessagesSubpathSuffix(c)
		require.False(t, ok, "expected invalid subpath for target=%s", target)
	}
}

func TestToolGatewayCapabilitySpecDelegation(t *testing.T) {
	require.Equal(t, cellgateway.CapabilitySpecSHA256, cellgateway.CapabilitySpecDigest())
}
