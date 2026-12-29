package service

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func TestPBCT01_RemoteDriftLocksClaudeSonnet5AndPreservesOpusPriorityAndLogsWarn(t *testing.T) {
	logSink, restore := captureStructuredLog(t)
	defer restore()

	// No FallbackFile configured: compile-time embedded baseline must still protect first-party models.
	svc := NewPricingService(&config.Config{}, nil)

	remoteJSON := `{
		"claude-sonnet-5": {
			"litellm_provider": "anthropic",
			"mode": "chat",
			"input_cost_per_token": 2e-6,
			"output_cost_per_token": 1e-5,
			"cache_creation_input_token_cost": 2.5e-6,
			"cache_creation_input_token_cost_above_1hr": 4e-6,
			"cache_read_input_token_cost": 2e-7,
			"max_input_tokens": 1000000,
			"max_output_tokens": 128000,
			"supports_prompt_caching": true
		},
		"claude-opus-5-6": {
			"litellm_provider": "anthropic",
			"mode": "chat",
			"input_cost_per_token": 4e-6,
			"output_cost_per_token": 2e-5,
			"cache_creation_input_token_cost": 5e-6,
			"cache_read_input_token_cost": 2e-7,
			"supports_prompt_caching": true
		},
		"claude-opus-5-5": {
			"litellm_provider": "anthropic",
			"mode": "chat",
			"input_cost_per_token": 4e-6,
			"output_cost_per_token": 2e-5,
			"cache_creation_input_token_cost": 5e-6,
			"cache_read_input_token_cost": 2e-7,
			"supports_prompt_caching": true
		}
	}`

	data, _, err := svc.buildPricingData([]byte(remoteJSON))
	require.NoError(t, err)
	svc.pricingData = data

	// 1. claude-sonnet-5 cache read MUST remain locked at $0.10/MTok (1e-7), not remote 2e-7.
	sonnet5 := data["claude-sonnet-5"]
	require.NotNil(t, sonnet5)
	require.InDelta(t, 1e-7, sonnet5.CacheReadInputTokenCost, 1e-12)

	billing := NewBillingService(&config.Config{}, svc)
	cost, err := billing.CalculateCostUnified(CostInput{
		Ctx:            context.Background(),
		Model:          "claude-sonnet-5",
		Tokens:         UsageTokens{CacheReadTokens: 29_938_122},
		RateMultiplier: 1.0,
		Resolver:       NewModelPricingResolver(nil, billing),
	})
	require.NoError(t, err)
	require.InDelta(t, 2.9938122, cost.ActualCost, 1e-8)

	// 2. claude-opus-5-6 and claude-opus-5-5 MUST retain all 4 *_priority fields and *_above_1hr.
	for _, opusModel := range []string{"claude-opus-5-6", "claude-opus-5-5"} {
		entry := data[opusModel]
		require.NotNil(t, entry, opusModel)
		require.InDelta(t, 8e-6, entry.InputCostPerTokenPriority, 1e-12, opusModel)
		require.InDelta(t, 4e-5, entry.OutputCostPerTokenPriority, 1e-12, opusModel)
		require.InDelta(t, 1e-5, entry.CacheCreationInputTokenCostPriority, 1e-12, opusModel)
		require.InDelta(t, 4e-7, entry.CacheReadInputTokenCostPriority, 1e-12, opusModel)
		require.InDelta(t, 8e-6, entry.CacheCreationInputTokenCostAbove1hr, 1e-12, opusModel)

		fastCost, err := billing.CalculateCostUnified(CostInput{
			Ctx:         context.Background(),
			Model:       opusModel,
			ServiceTier: "fast",
			Tokens: UsageTokens{
				InputTokens:           1000,
				OutputTokens:          500,
				CacheCreationTokens:   1000,
				CacheCreation5mTokens: 600,
				CacheCreation1hTokens: 400,
				CacheReadTokens:       2000,
			},
			RateMultiplier: 1.0,
			Resolver:       NewModelPricingResolver(nil, billing),
		})
		require.NoError(t, err, opusModel)
		// Std: in 0.004 + out 0.01 + cw5m 0.003 + cw1h 0.0032 + cr 0.0004 = 0.0206; Fast 2x = 0.0412
		require.InDelta(t, 0.0412, fastCost.ActualCost, 1e-10, opusModel)
	}

	// 3. Structured WARN drift log MUST contain model, field, embedded value, remote value.
	require.True(t, logSink.ContainsMessageAtLevel("claude-sonnet-5", "warn"), "expected WARN drift log for claude-sonnet-5")
	require.True(t, logSink.ContainsMessageAtLevel("cache_read_input_token_cost", "warn"), "expected WARN drift log field name")
	require.True(t, logSink.ContainsMessageAtLevel("claude-opus-5-6", "warn"), "expected WARN drift log for claude-opus-5-6")
	require.True(t, logSink.ContainsMessageAtLevel("input_cost_per_token_priority", "warn"), "expected WARN drift log for missing priority field")
}

func TestPBCT01_EmbeddedBaselineProtectsAll11CoreModelsAndAliasesWithoutFallbackFile(t *testing.T) {
	svc := NewPricingService(&config.Config{}, nil)

	remoteJSON := `{
		"claude-opus-5": {"litellm_provider": "anthropic", "mode": "chat", "input_cost_per_token": 9e-6, "output_cost_per_token": 9e-5},
		"claude-fable-5": {"litellm_provider": "anthropic", "mode": "chat", "input_cost_per_token": 1e-6, "output_cost_per_token": 2e-6},
		"claude-fable-5-1": {"litellm_provider": "anthropic", "mode": "chat", "input_cost_per_token": 1e-6, "output_cost_per_token": 2e-6},
		"claude-fable-5-2": {"litellm_provider": "anthropic", "mode": "chat", "input_cost_per_token": 1e-6, "output_cost_per_token": 2e-6},
		"claude-mythos-5-2": {"litellm_provider": "anthropic", "mode": "chat", "input_cost_per_token": 1e-6, "output_cost_per_token": 2e-6},
		"claude-sonnet-5-5": {"litellm_provider": "anthropic", "mode": "chat", "input_cost_per_token": 9e-6, "output_cost_per_token": 9e-5},
		"claude-sonnet-5-6": {"litellm_provider": "anthropic", "mode": "chat", "input_cost_per_token": 9e-6, "output_cost_per_token": 9e-5},
		"claude-haiku-5-5": {"litellm_provider": "anthropic", "mode": "chat", "input_cost_per_token": 9e-6, "output_cost_per_token": 9e-5},
		"anthropic/claude-sonnet-5": {"litellm_provider": "anthropic", "mode": "chat", "input_cost_per_token": 2e-6, "output_cost_per_token": 1e-5, "cache_read_input_token_cost": 9e-7},
		"global.anthropic.claude-opus-5.6": {"litellm_provider": "anthropic", "mode": "chat", "input_cost_per_token": 9e-6, "output_cost_per_token": 9e-5},
		"claude-sonnet-5[1m]": {"litellm_provider": "anthropic", "mode": "chat", "input_cost_per_token": 2e-6, "output_cost_per_token": 1e-5, "cache_read_input_token_cost": 5e-7}
	}`

	data, _, err := svc.buildPricingData([]byte(remoteJSON))
	require.NoError(t, err)
	svc.pricingData = data

	// All 11 first-party canonical models must stay locked to compile-time embedded rates.
	expectedInput := map[string]float64{
		"claude-opus-5":     5e-6,
		"claude-opus-5-5":   4e-6,
		"claude-opus-5-6":   4e-6,
		"claude-sonnet-5":   2e-6,
		"claude-sonnet-5-5": 2e-6,
		"claude-sonnet-5-6": 2e-6,
		"claude-haiku-5-5":  1e-7,
		"claude-fable-5":    1e-5,
		"claude-fable-5-1":  1e-5,
		"claude-fable-5-2":  8e-6,
		"claude-mythos-5-2": 8e-6,
	}
	for model, want := range expectedInput {
		got := data[model]
		require.NotNil(t, got, "missing embedded model %s", model)
		require.InDelta(t, want, got.InputCostPerToken, 1e-12, model)
	}

	// Alias keys supplied by remote must also be locked so exact-map lookup cannot bypass the lock.
	require.InDelta(t, 1e-7, svc.GetModelPricing("anthropic/claude-sonnet-5").CacheReadInputTokenCost, 1e-12)
	require.InDelta(t, 4e-6, svc.GetModelPricing("global.anthropic.claude-opus-5.6").InputCostPerToken, 1e-12)
	require.InDelta(t, 1e-7, svc.GetModelPricing("claude-sonnet-5[1m]").CacheReadInputTokenCost, 1e-12)

	// Haiku 5.5 long-context ladder (<=100k 1x vs >100k 5x) must survive without FallbackFile.
	billing := NewBillingService(&config.Config{}, svc)
	stdHaiku, err := billing.CalculateCostUnified(CostInput{
		Ctx: context.Background(), Model: "claude-haiku-5-5",
		Tokens: UsageTokens{InputTokens: 100_000, OutputTokens: 1_000}, RateMultiplier: 1.0,
		Resolver: NewModelPricingResolver(nil, billing),
	})
	require.NoError(t, err)
	require.InDelta(t, 0.0105, stdHaiku.ActualCost, 1e-10)
	longHaiku, err := billing.CalculateCostUnified(CostInput{
		Ctx: context.Background(), Model: "claude-haiku-5-5",
		Tokens: UsageTokens{InputTokens: 100_001, OutputTokens: 1_000}, RateMultiplier: 1.0,
		Resolver: NewModelPricingResolver(nil, billing),
	})
	require.NoError(t, err)
	require.True(t, longHaiku.LongContextBillingApplied)
	require.InDelta(t, (100_001*1e-7+1_000*5e-7)*5, longHaiku.ActualCost, 1e-10)
}

func TestPBCT01_OverrideFileWinsOverFirstPartyLock(t *testing.T) {
	dir := t.TempDir()
	overridePath := filepath.Join(dir, "overrides.json")
	require.NoError(t, os.WriteFile(overridePath, []byte(`{
		"claude-sonnet-5": {"cache_read_input_token_cost": 1.5e-7}
	}`), 0644))

	cfg := &config.Config{}
	cfg.Pricing.OverrideFile = overridePath
	svc := NewPricingService(cfg, nil)

	remoteJSON := `{
		"claude-sonnet-5": {
			"litellm_provider": "anthropic",
			"mode": "chat",
			"input_cost_per_token": 2e-6,
			"output_cost_per_token": 1e-5,
			"cache_read_input_token_cost": 2e-7
		}
	}`
	data, _, err := svc.buildPricingData([]byte(remoteJSON))
	require.NoError(t, err)
	require.InDelta(t, 1.5e-7, data["claude-sonnet-5"].CacheReadInputTokenCost, 1e-12)
	require.InDelta(t, 2e-6, data["claude-sonnet-5"].InputCostPerToken, 1e-12)
}

func TestPBCT01_NonCoreMergeAntiLopsidedLadderGuard(t *testing.T) {
	logSink, restore := captureStructuredLog(t)
	defer restore()

	// Pick a real non-core model present in the embedded catalog with *_above_272k_tokens: gpt-5.4.
	// Base in embedded: input 2.5e-6, output 1.5e-5; above_272k: input 5e-6 (2x), output 2.25e-5 (1.5x).
	svc := NewPricingService(&config.Config{}, nil)
	remoteJSON := `{
		"gpt-5.4": {
			"litellm_provider": "openai",
			"mode": "chat",
			"input_cost_per_token": 6e-6,
			"output_cost_per_token": 2e-5
		}
	}`
	data, _, err := svc.buildPricingData([]byte(remoteJSON))
	require.NoError(t, err)

	got := data["gpt-5.4"]
	require.NotNil(t, got)
	require.InDelta(t, 6e-6, got.InputCostPerToken, 1e-12)
	require.InDelta(t, 2e-5, got.OutputCostPerToken, 1e-12)
	require.False(t, isLopsidedLongContextLadder(got), "must not mix old absolute above_tier price with updated remote base price")
	require.Equal(t, 272000, got.LongContextInputTokenThreshold)
	require.InDelta(t, 2.0, got.LongContextInputCostMultiplier, 1e-9)
	require.InDelta(t, 1.5, got.LongContextOutputCostMultiplier, 1e-9)

	// Verify embedded JSON itself didn't fail parse and check warning emitted.
	var checkMap map[string]any
	require.NoError(t, json.Unmarshal([]byte(remoteJSON), &checkMap))
	require.True(t, logSink.ContainsMessageAtLevel("gpt-5.4", "warn"))
}

func TestPBCT01_CanonicalOverrideBeatsMaterializedFirstPartyAliasKeys(t *testing.T) {
	t.Run("canonical_override_applies_to_all_aliases", func(t *testing.T) {
		dir := t.TempDir()
		overridePath := filepath.Join(dir, "overrides.json")
		require.NoError(t, os.WriteFile(overridePath, []byte(`{
			"claude-sonnet-5": {"cache_read_input_token_cost": 1.5e-7}
		}`), 0644))

		cfg := &config.Config{}
		cfg.Pricing.OverrideFile = overridePath
		svc := NewPricingService(cfg, nil)

		remoteJSON := `{
			"claude-sonnet-5": {
				"litellm_provider": "anthropic",
				"mode": "chat",
				"input_cost_per_token": 2e-6,
				"output_cost_per_token": 1e-5,
				"cache_read_input_token_cost": 2e-7
			},
			"anthropic/claude-sonnet-5": {
				"litellm_provider": "anthropic",
				"mode": "chat",
				"input_cost_per_token": 2e-6,
				"output_cost_per_token": 1e-5,
				"cache_read_input_token_cost": 2e-7
			},
			"global.anthropic.claude-sonnet-5": {
				"litellm_provider": "anthropic",
				"mode": "chat",
				"input_cost_per_token": 2e-6,
				"output_cost_per_token": 1e-5,
				"cache_read_input_token_cost": 2e-7
			},
			"claude-sonnet-5[1m]": {
				"litellm_provider": "anthropic",
				"mode": "chat",
				"input_cost_per_token": 2e-6,
				"output_cost_per_token": 1e-5,
				"cache_read_input_token_cost": 2e-7
			},
			"claude-sonnet-5-20260101": {
				"litellm_provider": "anthropic",
				"mode": "chat",
				"input_cost_per_token": 2e-6,
				"output_cost_per_token": 1e-5,
				"cache_read_input_token_cost": 2e-7
			}
		}`
		data, _, err := svc.buildPricingData([]byte(remoteJSON))
		require.NoError(t, err)
		svc.pricingData = data
		billing := NewBillingService(cfg, svc)

		for _, key := range []string{
			"claude-sonnet-5",
			"anthropic/claude-sonnet-5",
			"global.anthropic.claude-sonnet-5",
			"claude-sonnet-5[1m]",
			"claude-sonnet-5-20260101",
		} {
			p := svc.GetModelPricing(key)
			require.NotNil(t, p, key)
			require.InDelta(t, 1.5e-7, p.CacheReadInputTokenCost, 1e-12, "GetModelPricing(%s)", key)

			cost, err := billing.CalculateCostUnified(CostInput{
				Ctx:            context.Background(),
				Model:          key,
				Tokens:         UsageTokens{CacheReadTokens: 1_000_000},
				RateMultiplier: 1.0,
				Resolver:       NewModelPricingResolver(nil, billing),
			})
			require.NoError(t, err, key)
			require.InDelta(t, 0.15, cost.ActualCost, 1e-9, "CalculateCostUnified(%s)", key)
		}
	})

	t.Run("exact_alias_override_wins_over_canonical_override", func(t *testing.T) {
		dir := t.TempDir()
		overridePath := filepath.Join(dir, "overrides.json")
		require.NoError(t, os.WriteFile(overridePath, []byte(`{
			"claude-sonnet-5": {"cache_read_input_token_cost": 1.5e-7},
			"anthropic/claude-sonnet-5": {"cache_read_input_token_cost": 1.8e-7}
		}`), 0644))

		cfg := &config.Config{}
		cfg.Pricing.OverrideFile = overridePath
		svc := NewPricingService(cfg, nil)

		remoteJSON := `{
			"claude-sonnet-5": {
				"litellm_provider": "anthropic",
				"mode": "chat",
				"input_cost_per_token": 2e-6,
				"output_cost_per_token": 1e-5,
				"cache_read_input_token_cost": 2e-7
			},
			"anthropic/claude-sonnet-5": {
				"litellm_provider": "anthropic",
				"mode": "chat",
				"input_cost_per_token": 2e-6,
				"output_cost_per_token": 1e-5,
				"cache_read_input_token_cost": 2e-7
			},
			"global.anthropic.claude-sonnet-5": {
				"litellm_provider": "anthropic",
				"mode": "chat",
				"input_cost_per_token": 2e-6,
				"output_cost_per_token": 1e-5,
				"cache_read_input_token_cost": 2e-7
			}
		}`
		data, _, err := svc.buildPricingData([]byte(remoteJSON))
		require.NoError(t, err)
		svc.pricingData = data

		require.InDelta(t, 1.8e-7, svc.GetModelPricing("anthropic/claude-sonnet-5").CacheReadInputTokenCost, 1e-12)
		require.InDelta(t, 1.5e-7, svc.GetModelPricing("global.anthropic.claude-sonnet-5").CacheReadInputTokenCost, 1e-12)
		require.InDelta(t, 1.5e-7, svc.GetModelPricing("claude-sonnet-5").CacheReadInputTokenCost, 1e-12)
	})

	t.Run("mixed_case_canonical_override_updates_both_canonical_and_aliases_without_false_warn", func(t *testing.T) {
		logSink, restore := captureStructuredLog(t)
		defer restore()

		dir := t.TempDir()
		overridePath := filepath.Join(dir, "overrides.json")
		require.NoError(t, os.WriteFile(overridePath, []byte(`{
			"Claude-Sonnet-5": {"cache_read_input_token_cost": 1.5e-7}
		}`), 0644))

		cfg := &config.Config{}
		cfg.Pricing.OverrideFile = overridePath
		svc := NewPricingService(cfg, nil)

		remoteJSON := `{
			"claude-sonnet-5": {
				"litellm_provider": "anthropic",
				"mode": "chat",
				"input_cost_per_token": 2e-6,
				"output_cost_per_token": 1e-5,
				"cache_read_input_token_cost": 2e-7
			},
			"anthropic/claude-sonnet-5": {
				"litellm_provider": "anthropic",
				"mode": "chat",
				"input_cost_per_token": 2e-6,
				"output_cost_per_token": 1e-5,
				"cache_read_input_token_cost": 2e-7
			},
			"claude-sonnet-5-20260101": {
				"litellm_provider": "anthropic",
				"mode": "chat",
				"input_cost_per_token": 2e-6,
				"output_cost_per_token": 1e-5,
				"cache_read_input_token_cost": 2e-7
			}
		}`
		data, _, err := svc.buildPricingData([]byte(remoteJSON))
		require.NoError(t, err)
		svc.pricingData = data

		for _, key := range []string{"Claude-Sonnet-5", "claude-sonnet-5", "anthropic/claude-sonnet-5", "claude-sonnet-5-20260101"} {
			p := svc.GetModelPricing(key)
			require.NotNil(t, p, key)
			require.InDelta(t, 1.5e-7, p.CacheReadInputTokenCost, 1e-12, "GetModelPricing(%s)", key)
		}
		require.False(t, logSink.ContainsMessageAtLevel("override had no effect", "warn"), "unexpected false-positive ineffective override warning")
	})

	t.Run("unmaterialized_first_party_variant_single_field_patch", func(t *testing.T) {
		logSink, restore := captureStructuredLog(t)
		defer restore()

		dir := t.TempDir()
		overridePath := filepath.Join(dir, "overrides.json")
		require.NoError(t, os.WriteFile(overridePath, []byte(`{
			"claude-opus-5.6": {"cache_read_input_token_cost": 1.5e-7},
			"claude-sonnet-5-20260901": {"cache_read_input_token_cost": 1.6e-7}
		}`), 0644))

		cfg := &config.Config{}
		cfg.Pricing.OverrideFile = overridePath
		svc := NewPricingService(cfg, nil)

		remoteJSON := `{
			"claude-opus-5-6": {
				"litellm_provider": "anthropic",
				"mode": "chat",
				"input_cost_per_token": 4e-6,
				"output_cost_per_token": 2e-5,
				"cache_read_input_token_cost": 2e-7
			},
			"claude-sonnet-5": {
				"litellm_provider": "anthropic",
				"mode": "chat",
				"input_cost_per_token": 2e-6,
				"output_cost_per_token": 1e-5,
				"cache_read_input_token_cost": 1e-7
			}
		}`
		data, _, err := svc.buildPricingData([]byte(remoteJSON))
		require.NoError(t, err)
		svc.pricingData = data

		opusVar := svc.GetModelPricing("claude-opus-5.6")
		require.NotNil(t, opusVar)
		require.InDelta(t, 1.5e-7, opusVar.CacheReadInputTokenCost, 1e-12)
		require.InDelta(t, 4e-6, opusVar.InputCostPerToken, 1e-12)
		require.InDelta(t, 8e-6, opusVar.InputCostPerTokenPriority, 1e-12)
		require.InDelta(t, 2e-7, svc.GetModelPricing("claude-opus-5-6").CacheReadInputTokenCost, 1e-12)

		sonnetVar := svc.GetModelPricing("claude-sonnet-5-20260901")
		require.NotNil(t, sonnetVar)
		require.InDelta(t, 1.6e-7, sonnetVar.CacheReadInputTokenCost, 1e-12)
		require.InDelta(t, 2e-6, sonnetVar.InputCostPerToken, 1e-12)
		require.InDelta(t, 1e-7, svc.GetModelPricing("claude-sonnet-5").CacheReadInputTokenCost, 1e-12)

		require.False(t, logSink.ContainsMessageAtLevel("override had no effect", "warn"), "unexpected ineffective override warning")
	})

	t.Run("canonical_override_composes_with_unmaterialized_variant_patch", func(t *testing.T) {
		dir := t.TempDir()
		overridePath := filepath.Join(dir, "overrides.json")
		require.NoError(t, os.WriteFile(overridePath, []byte(`{
			"Claude-Opus-5-6": {"input_cost_per_token": 3e-6},
			"claude-opus-5.6": {"cache_read_input_token_cost": 1.5e-7}
		}`), 0644))

		cfg := &config.Config{}
		cfg.Pricing.OverrideFile = overridePath
		svc := NewPricingService(cfg, nil)

		remoteJSON := `{
			"claude-opus-5-6": {
				"litellm_provider": "anthropic",
				"mode": "chat",
				"input_cost_per_token": 4e-6,
				"output_cost_per_token": 2e-5,
				"cache_read_input_token_cost": 2e-7
			}
		}`
		data, _, err := svc.buildPricingData([]byte(remoteJSON))
		require.NoError(t, err)
		svc.pricingData = data

		opusCanon := svc.GetModelPricing("claude-opus-5-6")
		require.NotNil(t, opusCanon)
		require.InDelta(t, 3e-6, opusCanon.InputCostPerToken, 1e-12)
		require.InDelta(t, 2e-7, opusCanon.CacheReadInputTokenCost, 1e-12)

		opusVar := svc.GetModelPricing("claude-opus-5.6")
		require.NotNil(t, opusVar)
		require.InDelta(t, 3e-6, opusVar.InputCostPerToken, 1e-12)
		require.InDelta(t, 1.5e-7, opusVar.CacheReadInputTokenCost, 1e-12)
	})
}
