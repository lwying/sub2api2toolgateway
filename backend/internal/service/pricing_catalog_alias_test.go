package service

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func TestPricingCatalogAliases(t *testing.T) {
	cfg := &config.Config{}
	cfg.Pricing.OverrideFile = filepath.Join(t.TempDir(), "override.json")
	require.NoError(t, os.WriteFile(cfg.Pricing.OverrideFile, []byte(`{
		"gemini-helium":{"cache_read_input_token_cost":0.000000075},
		"variant":{"input_cost_per_token":0,"output_cost_per_token_priority":null}
	}`), 0o600))
	svc := NewPricingService(cfg, nil)
	data, _, err := svc.buildPricingData([]byte(`{
		"variant":{"alias_of":"gemini-4-helium"},
		"gemini-4-helium":{"alias_of":"gemini-helium"},
		"gemini-helium":{"input_cost_per_token":0.0000015,"output_cost_per_token":0.0000075,"output_cost_per_token_priority":0.0000135},
		"gpt-astra-latest":{"alias_of":"gpt-6.3-astra"},
		"gpt-6.3-astra":{"input_cost_per_token":0.000008,"output_cost_per_token":0.00004,"input_cost_per_token_above_256k_tokens":0.000016},
		"gpt-5.4":{"input_cost_per_token":0.0000025,"output_cost_per_token":0.000015},
		"image":{"output_cost_per_image":0.1},"image-alias":{"alias_of":"image"},
		"cycle-a":{"alias_of":"cycle-b"},"cycle-b":{"alias_of":"cycle-a"},
		"broken":{"alias_of":"missing"},"self":{"alias_of":"self"},
		"priced":{"alias_of":"missing","input_cost_per_token":1}
	}`))
	require.NoError(t, err)
	svc.pricingData = data
	for _, key := range []string{"cycle-a", "cycle-b", "broken", "self"} {
		require.NotContains(t, data, key)
	}
	require.Equal(t, 1.0, data["priced"].InputCostPerToken)
	require.Contains(t, data, "image-alias")
	require.True(t, data["image-alias"].TokenPricingAbsent)
	require.Contains(t, data, "variant")
	require.Equal(t, "gemini-helium", data["variant"].aliasTarget)
	require.True(t, data["variant"].priceOverrides.input)
	require.True(t, data["variant"].priceOverrides.cacheRead)
	require.Equal(t, 0.0, data["variant"].InputCostPerToken)
	require.Equal(t, 0.0, data["variant"].OutputCostPerTokenPriority)
	require.Equal(t, 7.5e-6, data["variant"].OutputCostPerToken)
	require.Equal(t, 1.5e-6, data["gemini-helium"].InputCostPerToken)
	require.Equal(t, 13.5e-6, data["gemini-helium"].OutputCostPerTokenPriority)
	billing := NewBillingService(cfg, svc)
	require.False(t, billing.HasIdentifiedTokenPricing("image-alias"))
	for alias, target := range map[string]string{"models/gemini-4-helium": "gemini-helium", "gpt-astra-latest": "gpt-6.3-astra"} {
		require.True(t, billing.HasIdentifiedPositiveTokenPricing(alias))
		a, err := billing.GetModelPricing(alias)
		require.NoError(t, err)
		b, err := billing.GetModelPricing(target)
		require.NoError(t, err)
		require.Equal(t, b.InputPricePerToken, a.InputPricePerToken)
		require.Equal(t, b.OutputPricePerToken, a.OutputPricePerToken)
		require.Equal(t, b.CacheReadPricePerToken, a.CacheReadPricePerToken)
		require.Equal(t, b.CacheCreationPricePerToken, a.CacheCreationPricePerToken)
		require.Equal(t, b.LongContextInputThreshold, a.LongContextInputThreshold)
	}
}

func TestPricingCatalogAliasDeepSeekPolicy(t *testing.T) {
	cfg := &config.Config{}
	svc := NewPricingService(cfg, nil)
	data, err := svc.parsePricingData([]byte(`{
		"deepseek-pro-latest":{"alias_of":"deepseek-v4-pro"},
		"deepseek-v4-pro":{"input_cost_per_token":0.00000132,"output_cost_per_token":0.00000396}
	}`))
	require.NoError(t, err)
	svc.pricingData = data
	billing := NewBillingService(cfg, svc)
	resolver := NewModelPricingResolver(nil, billing)
	for _, hour := range []int{2, 12} {
		cost := func(model string) float64 {
			v, err := billing.CalculateCostUnified(CostInput{
				Ctx: context.Background(), Model: model,
				Tokens:         UsageTokens{InputTokens: 1000, OutputTokens: 500, CacheReadTokens: 1000},
				RateMultiplier: 1, Resolver: resolver,
				PricingAt: time.Date(2026, 8, 24, hour, 0, 0, 0, time.UTC),
			})
			require.NoError(t, err)
			return v.TotalCost
		}
		require.Equal(t, cost("deepseek-v4-pro"), cost("deepseek-pro-latest"))
	}
}

func TestGeminiThinkingTierAliasesIncludeXHighAndHydrogen(t *testing.T) {
	cfg := &config.Config{}
	svc := NewPricingService(cfg, nil)
	require.NoError(t, svc.loadPricingData(filepath.Join("..", "..", "resources", "model-pricing", "model_prices_and_context_window.json")))

	for _, variant := range []string{
		"gemini-4-carbon-xhigh",
		"gemini-4-argon-xhigh",
		"gemini-4-hydrogen-low",
		"gemini-4-hydrogen-medium",
		"gemini-4-hydrogen-high",
		"gemini-4-hydrogen-xhigh",
		"gemini-4-hydrogen-max",
		"gemini-3.8-flash-xhigh",
	} {
		t.Run(variant, func(t *testing.T) {
			if variant != "gemini-3.8-flash-xhigh" {
				require.NotNil(t, svc.GetIdentifiedModelPricing(variant), "catalog should identify %s", variant)
			}
			for _, catalog := range []*PricingService{svc, nil} {
				p, err := NewBillingService(cfg, catalog).GetModelPricing(variant)
				require.NoError(t, err)
				require.NotNil(t, p)
				require.Greater(t, p.InputPricePerToken, 0.0)
				require.Greater(t, p.OutputPricePerToken, 0.0)
			}
		})
	}
}

func TestParsePricingData_MixedCaseOverrideAppliesToLowercaseAlias(t *testing.T) {
	cfg := &config.Config{}
	cfg.Pricing.OverrideFile = filepath.Join(t.TempDir(), "override.json")
	require.NoError(t, os.WriteFile(cfg.Pricing.OverrideFile, []byte(`{
		"Claude-Sonnet-5": {"input_cost_per_token": 0.000004},
		"Claude-Sonnet-5-20260901": {"output_cost_per_token": 0.00002},
		"Helium-Variant": {"input_cost_per_token": 0.0000025},
		"Exact-Variant": {"input_cost_per_token": 0.000009},
		"exact-variant": {"input_cost_per_token": 0.000005}
	}`), 0o600))

	svc := NewPricingService(cfg, nil)
	data, err := svc.parsePricingData([]byte(`{
		"claude-sonnet-5": {"input_cost_per_token": 0.000003, "output_cost_per_token": 0.000015, "cache_read_input_token_cost": 0.0000003},
		"claude-sonnet-5-20260901": {"alias_of": "claude-sonnet-5"},
		"gemini-helium": {"input_cost_per_token": 0.0000015, "output_cost_per_token": 0.0000075},
		"helium-variant": {"alias_of": "gemini-helium"},
		"exact-variant": {"alias_of": "gemini-helium"}
	}`))
	require.NoError(t, err)

	sonnetVariant := data["claude-sonnet-5-20260901"]
	require.NotNil(t, sonnetVariant)
	require.Equal(t, "claude-sonnet-5", sonnetVariant.aliasTarget)
	require.InDelta(t, 0.000004, sonnetVariant.InputCostPerToken, 1e-12)
	require.InDelta(t, 0.00002, sonnetVariant.OutputCostPerToken, 1e-12)
	require.InDelta(t, 0.0000003, sonnetVariant.CacheReadInputTokenCost, 1e-12)
	require.True(t, sonnetVariant.priceOverrides.input)
	require.True(t, sonnetVariant.priceOverrides.output)

	heliumVariant := data["helium-variant"]
	require.NotNil(t, heliumVariant)
	require.Equal(t, "gemini-helium", heliumVariant.aliasTarget)
	require.InDelta(t, 0.0000025, heliumVariant.InputCostPerToken, 1e-12)
	require.InDelta(t, 0.0000075, heliumVariant.OutputCostPerToken, 1e-12)
	require.True(t, heliumVariant.priceOverrides.input)

	exactVariant := data["exact-variant"]
	require.NotNil(t, exactVariant)
	require.Equal(t, "gemini-helium", exactVariant.aliasTarget)
	require.InDelta(t, 0.000005, exactVariant.InputCostPerToken, 1e-12)
	require.InDelta(t, 0.0000075, exactVariant.OutputCostPerToken, 1e-12)
}

func TestBuildPricingData_MixedCaseAliasOverrideClosure(t *testing.T) {
	const catalogJSON = `{
		"gemini-helium": {"input_cost_per_token": 0.0000015, "output_cost_per_token": 0.0000075},
		"helium-variant": {"alias_of": "gemini-helium"},
		"exact-variant": {"alias_of": "gemini-helium"},
		"cache-only-variant": {"alias_of": "gemini-helium"}
	}`

	t.Run("no phantom entries and zero false warnings without unknown models", func(t *testing.T) {
		logSink, restore := captureStructuredLog(t)
		defer restore()

		cfg := &config.Config{}
		cfg.Pricing.OverrideFile = filepath.Join(t.TempDir(), "override.json")
		require.NoError(t, os.WriteFile(cfg.Pricing.OverrideFile, []byte(`{
			"Helium-Variant": {"input_cost_per_token": 0.0000025},
			"Exact-Variant": {"input_cost_per_token": 0.000009},
			"exact-variant": {"input_cost_per_token": 0.000005},
			"Cache-Only-Variant": {"cache_read_input_token_cost": 0.000000075}
		}`), 0o600))

		svc := NewPricingService(cfg, nil)
		data, _, err := svc.buildPricingData([]byte(catalogJSON))
		require.NoError(t, err)
		svc.pricingData = data

		require.NotContains(t, data, "Helium-Variant")
		require.NotContains(t, data, "Exact-Variant")
		require.NotContains(t, data, "Cache-Only-Variant")

		heliumVariant := data["helium-variant"]
		require.NotNil(t, heliumVariant)
		require.Equal(t, "gemini-helium", heliumVariant.aliasTarget)
		require.InDelta(t, 2.5e-6, heliumVariant.InputCostPerToken, 1e-12)
		require.InDelta(t, 7.5e-6, heliumVariant.OutputCostPerToken, 1e-12)
		require.True(t, heliumVariant.priceOverrides.input)

		exactVariant := data["exact-variant"]
		require.NotNil(t, exactVariant)
		require.Equal(t, "gemini-helium", exactVariant.aliasTarget)
		require.InDelta(t, 5e-6, exactVariant.InputCostPerToken, 1e-12)
		require.InDelta(t, 7.5e-6, exactVariant.OutputCostPerToken, 1e-12)

		cacheOnly := data["cache-only-variant"]
		require.NotNil(t, cacheOnly)
		require.Equal(t, "gemini-helium", cacheOnly.aliasTarget)
		require.InDelta(t, 1.5e-6, cacheOnly.InputCostPerToken, 1e-12)
		require.InDelta(t, 7.5e-6, cacheOnly.OutputCostPerToken, 1e-12)
		require.InDelta(t, 7.5e-8, cacheOnly.CacheReadInputTokenCost, 1e-12)
		require.True(t, cacheOnly.priceOverrides.cacheRead)

		for i := 0; i < 20; i++ {
			gotHelium := svc.GetModelPricing("helium-variant-20260901")
			require.NotNil(t, gotHelium)
			require.Equal(t, "gemini-helium", gotHelium.aliasTarget)
			require.InDelta(t, 2.5e-6, gotHelium.InputCostPerToken, 1e-12)
			require.InDelta(t, 7.5e-6, gotHelium.OutputCostPerToken, 1e-12)

			gotExact := svc.GetModelPricing("exact-variant-20260901")
			require.NotNil(t, gotExact)
			require.Equal(t, "gemini-helium", gotExact.aliasTarget)
			require.InDelta(t, 5e-6, gotExact.InputCostPerToken, 1e-12)
			require.InDelta(t, 7.5e-6, gotExact.OutputCostPerToken, 1e-12)
		}

		require.False(t, logSink.ContainsMessageAtLevel("override had no effect", "warn"))
	})

	t.Run("genuinely unknown override still warns while mixed-case alias patch stays silent", func(t *testing.T) {
		logSink, restore := captureStructuredLog(t)
		defer restore()

		cfg := &config.Config{}
		cfg.Pricing.OverrideFile = filepath.Join(t.TempDir(), "override.json")
		require.NoError(t, os.WriteFile(cfg.Pricing.OverrideFile, []byte(`{
			"Cache-Only-Variant": {"cache_read_input_token_cost": 0.000000075},
			"typo-model": {"long_context_input_token_threshold": 0}
		}`), 0o600))

		svc := NewPricingService(cfg, nil)
		data, _, err := svc.buildPricingData([]byte(catalogJSON))
		require.NoError(t, err)

		require.NotContains(t, data, "Cache-Only-Variant")
		require.NotContains(t, data, "typo-model")
		require.InDelta(t, 7.5e-8, data["cache-only-variant"].CacheReadInputTokenCost, 1e-12)
		require.True(t, logSink.ContainsMessageAtLevel("override had no effect for 1 model(s): typo-model", "warn"))
	})

	t.Run("invalid non-object mixed-case alias override warns skip without phantom or no-effect warning", func(t *testing.T) {
		logSink, restore := captureStructuredLog(t)
		defer restore()

		cfg := &config.Config{}
		cfg.Pricing.OverrideFile = filepath.Join(t.TempDir(), "override.json")
		require.NoError(t, os.WriteFile(cfg.Pricing.OverrideFile, []byte(`{
			"Helium-Variant": 123
		}`), 0o600))

		svc := NewPricingService(cfg, nil)
		data, _, err := svc.buildPricingData([]byte(catalogJSON))
		require.NoError(t, err)

		require.NotContains(t, data, "Helium-Variant")
		require.InDelta(t, 1.5e-6, data["helium-variant"].InputCostPerToken, 1e-12)
		require.InDelta(t, 7.5e-6, data["helium-variant"].OutputCostPerToken, 1e-12)
		require.True(t, logSink.ContainsMessageAtLevel(`override entry "Helium-Variant" skipped: not a JSON object`, "warn"))
		require.False(t, logSink.ContainsMessageAtLevel("override had no effect", "warn"))
	})
}
