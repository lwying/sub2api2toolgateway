//go:build unit

package service

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

const toolGatewayGoldenVectorsSHA256 = "257d76d59fd07d3420fdb5bf90119b78249e9ff058c321f5bb1e44d440d2277d"

//go:embed tool_gateway_capability_golden.json
var toolGatewayCapabilityGoldenJSON []byte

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

type toolGatewayGoldenSuite struct {
	SchemaVersion int                     `json:"schema_version"`
	Cases         []toolGatewayGoldenCase `json:"cases"`
}

type toolGatewayGoldenCase struct {
	Name                 string `json:"name"`
	Model                string `json:"model"`
	Effort               string `json:"effort"`
	ThinkingType         string `json:"thinking_type"`
	HasThinkingDisplay   bool   `json:"has_thinking_display"`
	ThinkingDisplay      string `json:"thinking_display"`
	HasBudgetTokens      bool   `json:"has_budget_tokens"`
	BudgetTokens         *int   `json:"budget_tokens"`
	MaxTokens            *int   `json:"max_tokens"`
	OmitMaxTokens        bool   `json:"omit_max_tokens"`
	HasBlockBinding      bool   `json:"has_block_binding"`
	UnknownThinkingField bool   `json:"unknown_thinking_field"`
	ExpectRetired        bool   `json:"expect_retired"`
	ExpectAllow          bool   `json:"expect_allow"`
}

func TestToolGatewayCapabilitySpecAndGoldenSHA256Pin(t *testing.T) {
	require.Equal(t, toolGatewayCapabilitySpecSHA256, toolGatewayCapSpecDigest)
	sum := sha256.Sum256(toolGatewayCapabilityGoldenJSON)
	require.Equal(t, toolGatewayGoldenVectorsSHA256, hex.EncodeToString(sum[:]))
}

func TestToolGatewaySharedGoldenCapabilityVectors(t *testing.T) {
	var suite toolGatewayGoldenSuite
	require.NoError(t, json.Unmarshal(toolGatewayCapabilityGoldenJSON, &suite))
	require.Equal(t, 1, suite.SchemaVersion)
	require.NotEmpty(t, suite.Cases)

	for _, tc := range suite.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			require.Equal(t, tc.ExpectRetired, IsRetiredToolGatewayModel(tc.Model), "model=%s", tc.Model)

			payload := map[string]any{
				"model": tc.Model,
			}
			if !tc.OmitMaxTokens {
				if tc.MaxTokens != nil {
					payload["max_tokens"] = *tc.MaxTokens
				} else {
					payload["max_tokens"] = 32000
				}
			}
			if tc.Effort != "" {
				payload["output_config"] = map[string]any{"effort": tc.Effort}
			}
			if tc.ThinkingType != "" {
				thinking := map[string]any{"type": tc.ThinkingType}
				if tc.ThinkingDisplay != "" {
					thinking["display"] = tc.ThinkingDisplay
				} else if tc.HasThinkingDisplay {
					thinking["display"] = "updates"
				}
				if tc.BudgetTokens != nil {
					thinking["budget_tokens"] = *tc.BudgetTokens
				} else if tc.HasBudgetTokens {
					thinking["budget_tokens"] = 8000
				}
				if tc.HasBlockBinding {
					thinking["block_binding"] = "strict"
				}
				if tc.UnknownThinkingField {
					thinking["extra"] = 1
				}
				payload["thinking"] = thinking
			}
			raw, err := json.Marshal(payload)
			require.NoError(t, err)
			before := sha256.Sum256(raw)

			valErr := ValidateToolGatewayRequest(raw, tc.Model)
			require.Equal(t, before, sha256.Sum256(raw), "ValidateToolGatewayRequest must never mutate input bytes")
			if tc.ExpectAllow {
				require.NoError(t, valErr, "case=%s model=%s", tc.Name, tc.Model)
			} else {
				require.Error(t, valErr, "case=%s model=%s", tc.Name, tc.Model)
			}
		})
	}
}

func TestToolGatewayCrossRepoCapabilitySpecByteEquality(t *testing.T) {
	repoRoot, err := filepath.Abs(filepath.Join("..", "..", ".."))
	require.NoError(t, err)
	parent := filepath.Dir(repoRoot)
	base := filepath.Base(repoRoot)

	candidates := []string{
		filepath.Join(parent, "agent-cli"),
	}
	if strings.HasSuffix(base, "-sub2api2toolgateway-main") {
		candidates = append([]string{filepath.Join(parent, strings.TrimSuffix(base, "-sub2api2toolgateway-main")+"-agent-cli")}, candidates...)
	}

	var siblingRoot string
	for _, dir := range candidates {
		if info, statErr := os.Stat(filepath.Join(dir, "internal", "modelprofile", "capability_spec.json")); statErr == nil && !info.IsDir() {
			siblingRoot = dir
			break
		}
	}
	if siblingRoot == "" {
		return
	}

	pairs := [][2]string{
		{
			filepath.Join(repoRoot, "backend", "internal", "service", "tool_gateway_capability_spec.json"),
			filepath.Join(siblingRoot, "internal", "modelprofile", "capability_spec.json"),
		},
		{
			filepath.Join(repoRoot, "backend", "internal", "service", "tool_gateway_capability_golden.json"),
			filepath.Join(siblingRoot, "internal", "modelprofile", "capability_golden.json"),
		},
	}
	for _, pair := range pairs {
		left, readErr := os.ReadFile(pair[0])
		require.NoError(t, readErr)
		right, readErr := os.ReadFile(pair[1])
		require.NoError(t, readErr)
		require.True(t, bytes.Equal(left, right), "cross-repo capability file drift between %s and %s", pair[0], pair[1])
	}
}
