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

const goldenVectorsSHA256 = "257d76d59fd07d3420fdb5bf90119b78249e9ff058c321f5bb1e44d440d2277d"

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

func TestCapabilitySpecInternalAndCrossRepoByteParity(t *testing.T) {
	serviceSpec, err := os.ReadFile(filepath.Join("..", "service", "tool_gateway_capability_spec.json"))
	require.NoError(t, err)
	require.True(t, bytes.Equal(CapabilitySpecBytes(), serviceSpec), "cellgateway capability_spec.json must match service copy byte-for-byte")

	serviceGolden, err := os.ReadFile(filepath.Join("..", "service", "tool_gateway_capability_golden.json"))
	require.NoError(t, err)
	require.True(t, bytes.Equal(capabilityGoldenJSON, serviceGolden), "cellgateway capability_golden.json must match service copy byte-for-byte")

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
