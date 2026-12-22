//go:build unit

package cellgateway

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestC56T03_SubscriptionCatalog56AndNonEmptyModelMappingHardening(t *testing.T) {
	t.Parallel()

	loginProUnmapped := &CellAccount{
		ID:       1,
		Platform: "anthropic",
		Type:     "apikey",
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"cell_id":           "cell-01",
			"auth_mode":         "login",
			"subscription_type": "pro",
		},
	}

	t.Run("login_pro_unmapped_exposes_and_admits_claude_56", func(t *testing.T) {
		listed := loginProUnmapped.ListingModelIDs()
		require.Contains(t, listed, "claude-opus-5-6")
		require.Contains(t, listed, "claude-sonnet-5-6")
		require.NotContains(t, listed, "claude-sonnet-4-6")

		for _, m := range []string{
			"claude-opus-5-6",
			"claude-sonnet-5-6",
			"claude-opus-5.6",
			"claude-sonnet-5.6",
			"claude-opus-5-6-20261222",
			"claude-sonnet-5-6[1m]",
			"claude-opus-5-6[1M]",
			"opus",
			"sonnet",
			"claude-haiku-4-5-20251001",
		} {
			require.True(t, loginProUnmapped.IsModelSupported(m), "unmapped login pro should support %s", m)
		}
		require.False(t, loginProUnmapped.IsModelSupported("claude-sonnet-4-6"))
		require.False(t, loginProUnmapped.IsModelSupported("fable"))
	})

	loginProStaticSonnetOnly := &CellAccount{
		ID:       2,
		Platform: "anthropic",
		Type:     "apikey",
		Credentials: map[string]any{
			"model_mapping": map[string]any{
				"claude-sonnet-5-6": "claude-sonnet-5-6",
				"claude-sonnet-5-5": "claude-sonnet-5-5",
			},
		},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"cell_id":           "cell-01",
			"auth_mode":         "login",
			"subscription_type": "pro",
		},
	}

	t.Run("non_empty_static_mapping_supports_dotted_dated_1m_short_alias_and_background_classifier", func(t *testing.T) {
		// Allowed variants matching the whitelisted sonnet models.
		for _, m := range []string{
			"claude-sonnet-5-6",
			"claude-sonnet-5.6",
			"claude-sonnet-5-6-20261222",
			"claude-sonnet-5-6-20261222[1m]",
			"claude-sonnet-5.6[1M]",
			"sonnet",
			// Implicit background classifier models remain admitted when not mapped to retired.
			"claude-haiku-4-5-20251001",
			"claude-haiku-4-5",
		} {
			require.True(t, loginProStaticSonnetOnly.IsModelSupported(m), "static sonnet whitelist should support %s", m)
		}

		// Negative enforcement: unwhitelisted primary families MUST stay blocked!
		for _, blocked := range []string{
			"claude-opus-5-6",
			"claude-opus-5.6",
			"opus",
			"fable",
			"claude-fable-5-2",
			"claude-sonnet-4-6",
			"claude-sonnet-4.6",
		} {
			require.False(t, loginProStaticSonnetOnly.IsModelSupported(blocked), "static sonnet whitelist MUST reject %s", blocked)
		}
	})

	t.Run("fable_short_alias_respects_subscription_tier_even_with_static_mapping", func(t *testing.T) {
		proWithFable := &CellAccount{
			ID:       3,
			Platform: "anthropic",
			Type:     "apikey",
			Credentials: map[string]any{
				"model_mapping": map[string]any{
					"claude-fable-5-2": "claude-fable-5-2",
				},
			},
			Extra: map[string]any{
				"tool_gateway_mode": true,
				"cell_id":           "cell-01",
				"auth_mode":         "login",
				"subscription_type": "pro",
			},
		}
		require.False(t, proWithFable.IsModelSupported("fable"), "Pro without extra usage must not admit fable short alias")

		maxWithFable := &CellAccount{
			ID:       4,
			Platform: "anthropic",
			Type:     "apikey",
			Credentials: map[string]any{
				"model_mapping": map[string]any{
					"claude-fable-5-2": "claude-fable-5-2",
				},
			},
			Extra: map[string]any{
				"tool_gateway_mode": true,
				"cell_id":           "cell-01",
				"auth_mode":         "login",
				"subscription_type": "max",
			},
		}
		require.True(t, maxWithFable.IsModelSupported("fable"), "Max with fable-5-2 mapped should admit fable short alias")
	})

	t.Run("background_classifier_explicitly_mapped_to_retired_is_rejected", func(t *testing.T) {
		retiredBg := &CellAccount{
			ID:       5,
			Platform: "anthropic",
			Type:     "apikey",
			Credentials: map[string]any{
				"model_mapping": map[string]any{
					"claude-haiku-4-5-20251001": "claude-sonnet-4-6",
					"claude-sonnet-5-6":         "claude-sonnet-5-6",
				},
			},
			Extra: map[string]any{
				"tool_gateway_mode": true,
				"cell_id":           "cell-01",
				"auth_mode":         "env",
			},
		}
		require.False(t, retiredBg.IsModelSupported("claude-haiku-4-5-20251001"))
	})

	t.Run("preflight_forbid_temperature_on_56_allows_null_rejects_non_null", func(t *testing.T) {
		require.NoError(t, ValidateRequest([]byte(`{"model":"claude-opus-5-6","max_tokens":4096,"thinking":{"type":"adaptive"},"output_config":{"effort":"xhigh"},"temperature":null}`), "claude-opus-5-6"))
		require.NoError(t, ValidateRequest([]byte(`{"model":"claude-sonnet-5-6","max_tokens":4096,"thinking":{"type":"adaptive"}}`), "claude-sonnet-5-6"))
		require.Error(t, ValidateRequest([]byte(`{"model":"claude-opus-5-6","max_tokens":4096,"temperature":1}`), "claude-opus-5-6"))
		require.Error(t, ValidateRequest([]byte(`{"model":"claude-sonnet-5.6","max_tokens":4096,"temperature":1}`), "claude-sonnet-5.6"))
		require.Error(t, ValidateRequest([]byte(`{"model":"opus","max_tokens":4096,"temperature":1}`), "opus"))
		require.NoError(t, ValidateRequest([]byte(`{"model":"claude-sonnet-5-5","max_tokens":4096,"temperature":1}`), "claude-sonnet-5-5"))
	})
}
