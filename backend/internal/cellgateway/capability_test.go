//go:build unit

package cellgateway

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const goldenVectorsSHA256 = "5b95fb0cac20483ab92746d1428049838093fe862caea7d698e6b74800d1bb67"

//go:embed capability_golden.json
var capabilityGoldenJSON []byte

type goldenSuite struct {
	SchemaVersion int          `json:"schema_version"`
	Cases         []goldenCase `json:"cases"`
}

type goldenCase struct {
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
	HasTemperature       bool   `json:"has_temperature"`
	TemperatureNull      bool   `json:"temperature_null"`
	ExpectRetired        bool   `json:"expect_retired"`
	ExpectAllow          bool   `json:"expect_allow"`
}

func TestCapabilitySpecAndGoldenVectors(t *testing.T) {
	require.Equal(t, CapabilitySpecSHA256, CapabilitySpecDigest())
	sum := sha256.Sum256(capabilityGoldenJSON)
	require.Equal(t, goldenVectorsSHA256, hex.EncodeToString(sum[:]))

	var suite goldenSuite
	require.NoError(t, json.Unmarshal(capabilityGoldenJSON, &suite))
	require.Equal(t, 1, suite.SchemaVersion)
	require.NotEmpty(t, suite.Cases)

	for _, tc := range suite.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			require.Equal(t, tc.ExpectRetired, IsRetiredModel(tc.Model), "model=%s", tc.Model)

			payload := map[string]any{"model": tc.Model}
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
			if tc.TemperatureNull {
				payload["temperature"] = nil
			} else if tc.HasTemperature {
				payload["temperature"] = 1
			}
			raw, err := json.Marshal(payload)
			require.NoError(t, err)
			before := sha256.Sum256(raw)

			valErr := ValidateRequest(raw, tc.Model)
			require.Equal(t, before, sha256.Sum256(raw), "ValidateRequest must never mutate input bytes")
			if tc.ExpectAllow {
				require.NoError(t, valErr, "case=%s model=%s", tc.Name, tc.Model)
			} else {
				require.Error(t, valErr, "case=%s model=%s", tc.Name, tc.Model)
			}
		})
	}
}

func TestCapabilitySpecSingleAuthoritativeCopyAndCrossRepoByteParity(t *testing.T) {
	_, specErr := os.Stat(filepath.Join("..", "service", "tool_gateway_capability_spec.json"))
	require.True(t, os.IsNotExist(specErr), "duplicate internal/service/tool_gateway_capability_spec.json must not exist")

	_, goldenErr := os.Stat(filepath.Join("..", "service", "tool_gateway_capability_golden.json"))
	require.True(t, os.IsNotExist(goldenErr), "duplicate internal/service/tool_gateway_capability_golden.json must not exist")

	repoRoot, err := filepath.Abs(filepath.Join("..", "..", ".."))
	require.NoError(t, err)

	parent := filepath.Dir(repoRoot)
	base := filepath.Base(repoRoot)
	candidates := []string{filepath.Join(parent, "agent-cli")}
	if strings.HasSuffix(base, "-sub2api2toolgateway-main") {
		candidates = append([]string{filepath.Join(parent, strings.TrimSuffix(base, "-sub2api2toolgateway-main")+"-agent-cli")}, candidates...)
	}
	for _, dir := range candidates {
		specPath := filepath.Join(dir, "internal", "modelprofile", "capability_spec.json")
		if info, statErr := os.Stat(specPath); statErr == nil && !info.IsDir() {
			siblingSpec, err := os.ReadFile(specPath)
			require.NoError(t, err)
			require.True(t, bytes.Equal(CapabilitySpecBytes(), siblingSpec))

			siblingGolden, err := os.ReadFile(filepath.Join(dir, "internal", "modelprofile", "capability_golden.json"))
			require.NoError(t, err)
			require.True(t, bytes.Equal(capabilityGoldenJSON, siblingGolden))
			break
		}
	}
}

func TestValidateRequest_StrictSemanticOuterOptionSyntaxAndCaseParity(t *testing.T) {
	rejectCases := []struct {
		name string
		body string
	}{
		{
			name: "uppercase_effort_HIGH",
			body: `{"model":"claude-sonnet-5-5","max_tokens":4096,"output_config":{"effort":"HIGH"},"messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name: "padded_effort_high",
			body: `{"model":"claude-sonnet-5-5","max_tokens":4096,"output_config":{"effort":" high "},"messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name: "empty_string_effort",
			body: `{"model":"claude-sonnet-5-5","max_tokens":4096,"output_config":{"effort":""},"messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name: "non_string_effort",
			body: `{"model":"claude-sonnet-5-5","max_tokens":4096,"output_config":{"effort":123},"messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name: "uppercase_thinking_type_ADAPTIVE",
			body: `{"model":"claude-sonnet-5-5","max_tokens":4096,"thinking":{"type":"ADAPTIVE"},"messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name: "padded_thinking_type_adaptive",
			body: `{"model":"claude-sonnet-5-5","max_tokens":4096,"thinking":{"type":" adaptive "},"messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name: "output_config_string_bad",
			body: `{"model":"claude-sonnet-5-5","max_tokens":4096,"output_config":"bad","messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name: "output_config_array_bad",
			body: `{"model":"claude-sonnet-5-5","max_tokens":4096,"output_config":[],"messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name: "output_config_unknown_key",
			body: `{"model":"claude-sonnet-5-5","max_tokens":4096,"output_config":{"effort":"high","unknown":1},"messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name: "output_config_structured_output_format_unsupported_type",
			body: `{"model":"claude-sonnet-5-5","max_tokens":4096,"output_config":{"format":{"type":"regex","schema":{}}},"messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name: "thinking_string_bad",
			body: `{"model":"claude-sonnet-5-5","max_tokens":4096,"thinking":"bad","messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name: "thinking_array_bad",
			body: `{"model":"claude-sonnet-5-5","max_tokens":4096,"thinking":[],"messages":[{"role":"user","content":"hi"}]}`,
		},
	}

	for _, tc := range rejectCases {
		t.Run("reject_"+tc.name, func(t *testing.T) {
			raw := []byte(tc.body)
			before := sha256.Sum256(raw)
			err := ValidateRequest(raw, "claude-sonnet-5-5")
			require.Equal(t, before, sha256.Sum256(raw), "ValidateRequest must never mutate input bytes")
			require.Error(t, err, "expected strict rejection for %s: %s", tc.name, tc.body)
		})
	}

	allowCases := []struct {
		name string
		body string
	}{
		{
			name: "null_output_config_and_thinking",
			body: `{"model":"claude-sonnet-5-5","max_tokens":4096,"output_config":null,"thinking":null,"messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name: "empty_output_config_object",
			body: `{"model":"claude-sonnet-5-5","max_tokens":4096,"output_config":{},"messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name: "null_effort_in_output_config",
			body: `{"model":"claude-sonnet-5-5","max_tokens":4096,"output_config":{"effort":null},"messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name: "canonical_lowercase_adaptive_high",
			body: `{"model":"claude-sonnet-5-5","max_tokens":4096,"thinking":{"type":"adaptive"},"output_config":{"effort":"high"},"messages":[{"role":"user","content":"hi"}]}`,
		},
	}

	for _, tc := range allowCases {
		t.Run("allow_"+tc.name, func(t *testing.T) {
			raw := []byte(tc.body)
			before := sha256.Sum256(raw)
			err := ValidateRequest(raw, "claude-sonnet-5-5")
			require.Equal(t, before, sha256.Sum256(raw), "ValidateRequest must never mutate input bytes")
			require.NoError(t, err, "expected allow for %s: %s", tc.name, tc.body)
		})
	}
}

func TestDPRT01CatalogTokenLimitsAndAdmissionIsolation(t *testing.T) {
	cases := []struct {
		model     string
		wantInput int
		wantMax   int
		wantOK    bool
	}{
		{"claude-opus-5-6", 1000000, 128000, true},
		{"claude-sonnet-5-5", 1000000, 128000, true},
		{"claude-haiku-5-5", 1000000, 128000, true},
		{"claude-opus-4-6", 1000000, 128000, true},
		{"claude-opus-4-7", 1000000, 128000, true},
		{"claude-opus-4-8", 1000000, 128000, true},
		{"claude-fable-5-2", 1000000, 128000, true},
		{"claude-mythos-5-2", 1000000, 128000, true},
		{"claude-haiku-4-5-20251001", 200000, 64000, true},
		{"claude-sonnet-4-5-20250929", 200000, 64000, true},
		{"claude-opus-4-5-20251101", 200000, 64000, true},
		{"claude-opus-4-1", 200000, 32000, true},
		{"claude-opus-4-1-20250805", 200000, 32000, true},
		{"gpt-5.4", 0, 0, false},
		{"unknown-custom-model", 0, 0, false},
	}
	for _, tc := range cases {
		gotIn, gotMax, ok := CatalogTokenLimits(tc.model)
		require.Equal(t, tc.wantOK, ok, "model=%s", tc.model)
		require.Equal(t, tc.wantInput, gotIn, "model=%s", tc.model)
		require.Equal(t, tc.wantMax, gotMax, "model=%s", tc.model)
	}

	_, inModels := capSpec.Models["claude-opus-4-1"]
	require.False(t, inModels, "claude-opus-4-1 must remain isolated in catalog_limits, not executable models")

	// Retired model prefixes must ALWAYS be rejected by CatalogTokenLimits (parity with agent-cli/internal/modelprofile).
	capSpec.CatalogLimits["claude-sonnet-4-6"] = catalogLimits{MaxInputTokens: 200000, MaxTokens: 64000}
	defer delete(capSpec.CatalogLimits, "claude-sonnet-4-6")
	gotIn, gotMax, ok := CatalogTokenLimits("claude-sonnet-4-6-20260101")
	require.False(t, ok, "retired model must never return catalog token limits")
	require.Equal(t, 0, gotIn)
	require.Equal(t, 0, gotMax)
}

func TestValidateRequest_OutputConfigFormatJSONSchema(t *testing.T) {
	allowCases := []struct {
		name  string
		model string
		body  string
	}{
		{
			name:  "haiku55_json_schema_only",
			model: "claude-haiku-5-5",
			body:  `{"model":"claude-haiku-5-5","max_tokens":1024,"output_config":{"format":{"type":"json_schema","schema":{"type":"object","properties":{"ok":{"type":"boolean"}},"required":["ok"],"additionalProperties":false}}},"messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name:  "sonnet55_effort_and_json_schema",
			model: "claude-sonnet-5-5",
			body:  `{"model":"claude-sonnet-5-5","max_tokens":4096,"output_config":{"effort":"medium","format":{"type":"json_schema","schema":{"type":"object"}}},"messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name:  "null_format_in_output_config",
			model: "claude-haiku-5-5",
			body:  `{"model":"claude-haiku-5-5","max_tokens":1024,"output_config":{"format":null},"messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name:  "haiku55_json_schema_with_client_tool",
			model: "claude-haiku-5-5",
			body:  `{"model":"claude-haiku-5-5","max_tokens":1024,"output_config":{"format":{"type":"json_schema","schema":{"type":"object"}}},"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name:  "haiku55_null_format_with_web_search_tool",
			model: "claude-haiku-5-5",
			body:  `{"model":"claude-haiku-5-5","max_tokens":1024,"output_config":{"format":null},"tools":[{"type":"web_search_20250305","name":"web_search","max_uses":8}],"messages":[{"role":"user","content":"hi"}]}`,
		},
	}
	for _, tc := range allowCases {
		t.Run("allow_"+tc.name, func(t *testing.T) {
			raw := []byte(tc.body)
			before := sha256.Sum256(raw)
			err := ValidateRequest(raw, tc.model)
			require.Equal(t, before, sha256.Sum256(raw), "ValidateRequest must never mutate input bytes")
			require.NoError(t, err)
		})
	}

	oversizedSchema := `{"type":"object","description":"` + strings.Repeat("x", 65536) + `"}`
	rejectCases := []struct {
		name string
		body string
	}{
		{
			name: "format_not_object_string",
			body: `{"model":"claude-haiku-5-5","max_tokens":1024,"output_config":{"format":"json"},"messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name: "format_missing_type",
			body: `{"model":"claude-haiku-5-5","max_tokens":1024,"output_config":{"format":{"schema":{"type":"object"}}},"messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name: "format_unsupported_type",
			body: `{"model":"claude-haiku-5-5","max_tokens":1024,"output_config":{"format":{"type":"regex","schema":{"type":"object"}}},"messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name: "format_missing_schema",
			body: `{"model":"claude-haiku-5-5","max_tokens":1024,"output_config":{"format":{"type":"json_schema"}},"messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name: "format_null_schema",
			body: `{"model":"claude-haiku-5-5","max_tokens":1024,"output_config":{"format":{"type":"json_schema","schema":null}},"messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name: "format_array_schema",
			body: `{"model":"claude-haiku-5-5","max_tokens":1024,"output_config":{"format":{"type":"json_schema","schema":[]}},"messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name: "format_unknown_field",
			body: `{"model":"claude-haiku-5-5","max_tokens":1024,"output_config":{"format":{"type":"json_schema","schema":{},"strict":true}},"messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name: "format_oversized_schema",
			body: `{"model":"claude-haiku-5-5","max_tokens":1024,"output_config":{"format":{"type":"json_schema","schema":` + oversizedSchema + `}},"messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name: "output_config_unknown_sibling_with_format",
			body: `{"model":"claude-haiku-5-5","max_tokens":1024,"output_config":{"format":{"type":"json_schema","schema":{}},"extra":1},"messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name: "format_with_web_search_20250305",
			body: `{"model":"claude-haiku-5-5","max_tokens":1024,"output_config":{"format":{"type":"json_schema","schema":{"type":"object"}}},"tools":[{"type":"web_search_20250305","name":"web_search","max_uses":8}],"messages":[{"role":"user","content":"hi"}]}`,
		},
		{
			name: "format_with_future_web_search_server_tool",
			body: `{"model":"claude-haiku-5-5","max_tokens":1024,"output_config":{"format":{"type":"json_schema","schema":{"type":"object"}}},"tools":[{"name":"Read","input_schema":{"type":"object"}},{"type":"web_search_20260209","name":"web_search"}],"messages":[{"role":"user","content":"hi"}]}`,
		},
	}
	for _, tc := range rejectCases {
		t.Run("reject_"+tc.name, func(t *testing.T) {
			raw := []byte(tc.body)
			before := sha256.Sum256(raw)
			err := ValidateRequest(raw, "claude-haiku-5-5")
			require.Equal(t, before, sha256.Sum256(raw), "ValidateRequest must never mutate input bytes")
			require.Error(t, err, "expected fail-closed rejection for %s", tc.name)
		})
	}
}
