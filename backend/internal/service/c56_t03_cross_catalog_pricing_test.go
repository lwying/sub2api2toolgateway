//go:build unit

package service

import (
	"context"
	"encoding/json"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/claude"
	"github.com/stretchr/testify/require"
)

// TestC56T03_CrossFourCatalogFiveComponentClaudePricingGuard dynamically takes
// the union of all non-retired concrete Claude models across:
//  1. capability_spec.json (cross-repo Model capability profile)
//  2. claude effort catalog
//  3. claude.DefaultModels
//  4. cellgateway Subscription model catalog (proBase + fable + implicitBackground)
//
// and verifies all five pricing pipeline components (embedded JSON catalog,
// PricingService, BillingService, ModelPricingResolver, and account_stats_pricing)
// under embedded_catalog / older_catalog / no_catalog sources, while locking
// non-Claude [1m] (kimi-k3[1m]) against stripping.
func TestC56T03_CrossFourCatalogFiveComponentClaudePricingGuard(t *testing.T) {
	t.Parallel()

	// Explicit allowlist of preview-only entries with no public Anthropic pricing
	// (C56-01 §13 #1: never fabricate rates).
	unpricedPreviewAllowlist := map[string]string{
		"claude-mythos-preview": "unpublished preview alias in effort_catalog/capability_spec with no official Anthropic public pricing",
	}

	embeddedBytes, err := os.ReadFile("../../resources/model-pricing/model_prices_and_context_window.json")
	require.NoError(t, err)

	var rawCatalog map[string]map[string]any
	require.NoError(t, json.Unmarshal(embeddedBytes, &rawCatalog))

	// Collect dynamic union across all 4 catalogs.
	modelSet := map[string]struct{}{}

	// Catalog 1: capability_spec.json models.
	var capSpec struct {
		Models map[string]json.RawMessage `json:"models"`
	}
	require.NoError(t, json.Unmarshal(cellgateway.CapabilitySpecBytes(), &capSpec))
	for id := range capSpec.Models {
		modelSet[id] = struct{}{}
	}

	// Catalog 2: claude.DefaultModels.
	for _, m := range claude.DefaultModels {
		modelSet[m.ID] = struct{}{}
	}

	// Catalog 3: cellgateway Subscription model catalog (Max login + env + implicit background).
	for _, acc := range []*cellgateway.CellAccount{
		{Extra: map[string]any{"tool_gateway_mode": true, "auth_mode": "login", "subscription_type": "max"}},
		{Extra: map[string]any{"tool_gateway_mode": true, "auth_mode": "env"}},
	} {
		for _, id := range acc.ListingModelIDs() {
			modelSet[id] = struct{}{}
		}
	}
	for _, bg := range []string{"claude-haiku-4-5-20251001", "claude-haiku-4-5"} {
		modelSet[bg] = struct{}{}
	}

	// Catalog 4: effort_catalog known concrete Claude models.
	for _, effortModel := range []string{
		"claude-opus-5-6", "claude-sonnet-5-6",
		"claude-opus-5-5", "claude-sonnet-5-5", "claude-haiku-5-5",
		"claude-opus-5", "claude-sonnet-5",
		"claude-opus-4-8", "claude-opus-4-7", "claude-opus-4-6", "claude-opus-4-5-20251101",
		"claude-sonnet-4-5-20250929", "claude-haiku-4-5-20251001",
		"claude-fable-5-2", "claude-fable-5-1", "claude-fable-5",
		"claude-mythos-5-2", "claude-mythos-preview",
	} {
		modelSet[effortModel] = struct{}{}
	}

	var concreteModels []string
	for id := range modelSet {
		if !strings.HasPrefix(id, "claude-") {
			continue
		}
		if cellgateway.IsRetiredModel(id) {
			continue
		}
		if _, exempted := unpricedPreviewAllowlist[id]; exempted {
			continue
		}
		concreteModels = append(concreteModels, id)
	}
	sort.Strings(concreteModels)
	require.NotEmpty(t, concreteModels)

	// Explicitly verify embedded JSON catalog registers claude-fable-5, claude-fable-5-1,
	// claude-opus-5-6, and claude-sonnet-5-6.
	for _, requiredJSONKey := range []string{
		"claude-fable-5",
		"claude-fable-5-1",
		"claude-fable-5-2",
		"claude-mythos-5-2",
		"claude-opus-5-6",
		"claude-sonnet-5-6",
	} {
		entry, ok := rawCatalog[requiredJSONKey]
		require.True(t, ok, "embedded model_prices_and_context_window.json missing %s", requiredJSONKey)
		inCost, _ := entry["input_cost_per_token"].(float64)
		outCost, _ := entry["output_cost_per_token"].(float64)
		require.Greater(t, inCost, 0.0, "embedded %s input_cost_per_token must be > 0", requiredJSONKey)
		require.Greater(t, outCost, 0.0, "embedded %s output_cost_per_token must be > 0", requiredJSONKey)
	}

	// Verify exact rates for claude-fable-5 and claude-fable-5-1 in embedded JSON.
	require.InDelta(t, 10e-6, rawCatalog["claude-fable-5"]["input_cost_per_token"].(float64), 1e-12)
	require.InDelta(t, 50e-6, rawCatalog["claude-fable-5"]["output_cost_per_token"].(float64), 1e-12)
	require.InDelta(t, 12.5e-6, rawCatalog["claude-fable-5"]["cache_creation_input_token_cost"].(float64), 1e-12)
	require.InDelta(t, 20e-6, rawCatalog["claude-fable-5"]["cache_creation_input_token_cost_above_1hr"].(float64), 1e-12)
	require.InDelta(t, 1.0e-6, rawCatalog["claude-fable-5"]["cache_read_input_token_cost"].(float64), 1e-12)

	require.InDelta(t, 10e-6, rawCatalog["claude-fable-5-1"]["input_cost_per_token"].(float64), 1e-12)
	require.InDelta(t, 50e-6, rawCatalog["claude-fable-5-1"]["output_cost_per_token"].(float64), 1e-12)
	require.InDelta(t, 12.5e-6, rawCatalog["claude-fable-5-1"]["cache_creation_input_token_cost"].(float64), 1e-12)
	require.InDelta(t, 20e-6, rawCatalog["claude-fable-5-1"]["cache_creation_input_token_cost_above_1hr"].(float64), 1e-12)
	require.InDelta(t, 0.25e-6, rawCatalog["claude-fable-5-1"]["cache_read_input_token_cost"].(float64), 1e-12)

	embeddedCatalog := newStubPricingServiceFromJSON(t, string(embeddedBytes))
	olderCatalog := newStubPricingServiceFromJSON(t, `{
		"claude-sonnet-4-5": {"input_cost_per_token": 3e-6, "output_cost_per_token": 15e-6}
	}`)
	sources := map[string]*BillingService{
		"embedded_catalog": NewBillingService(&config.Config{}, embeddedCatalog),
		"older_catalog":    NewBillingService(&config.Config{}, olderCatalog),
		"no_catalog":       NewBillingService(&config.Config{}, nil),
	}

	sampleTokens := UsageTokens{
		InputTokens:           10_000,
		OutputTokens:          1_000,
		CacheReadTokens:       2_000,
		CacheCreationTokens:   1_000,
		CacheCreation5mTokens: 600,
		CacheCreation1hTokens: 400,
	}

	for sourceName, svc := range sources {
		t.Run(sourceName, func(t *testing.T) {
			t.Parallel()
			resolver := NewModelPricingResolver(nil, svc)

			for _, model := range concreteModels {
				// 1. Embedded JSON must have every model (normalized via claude.NormalizeModelID or direct).
				if sourceName == "embedded_catalog" {
					_, direct := rawCatalog[model]
					_, norm := rawCatalog[claude.NormalizeModelID(model)]
					require.True(t, direct || norm, "embedded JSON catalog missing concrete model %s", model)
				}

				for _, variant := range []string{model, model + "[1m]", model + "[1M]"} {
					// 2. HasIdentifiedPositiveTokenPricing
					require.True(t, svc.HasIdentifiedPositiveTokenPricing(variant), "%s: HasIdentifiedPositiveTokenPricing(%s) must be true", sourceName, variant)

					// 3. BillingService + ModelPricingResolver unified customer cost
					cost, err := svc.CalculateCostUnified(CostInput{
						Ctx:            context.Background(),
						Model:          variant,
						Tokens:         sampleTokens,
						RateMultiplier: 1,
						Resolver:       resolver,
					})
					require.NoError(t, err, "%s: CalculateCostUnified(%s)", sourceName, variant)
					require.Greater(t, cost.TotalCost, 0.0, "%s: TotalCost(%s) must be > 0", sourceName, variant)
					require.Greater(t, cost.InputCost, 0.0, "%s: InputCost(%s) must be > 0", sourceName, variant)
					require.Greater(t, cost.OutputCost, 0.0, "%s: OutputCost(%s) must be > 0", sourceName, variant)

					// 4. account_stats_pricing
					statsCost := tryModelFilePricing(svc, variant, sampleTokens, "", time.Time{}, false)
					require.NotNil(t, statsCost, "%s: tryModelFilePricing(%s) must not be nil", sourceName, variant)
					require.Greater(t, *statsCost, 0.0, "%s: account stats cost(%s) must be > 0", sourceName, variant)
				}
			}

			// Claude 5.6 exact rates, dotted aliases, Bedrock Global, and Opus 5.6 Fast 2x.
			for _, m := range []string{"claude-opus-5-6", "claude-opus-5.6", "claude-opus-5-6[1m]", "global.anthropic.claude-opus-5-6"} {
				p, err := svc.GetModelPricing(m)
				require.NoError(t, err, m)
				require.InDelta(t, 4e-6, p.InputPricePerToken, 1e-12, m)
				require.InDelta(t, 20e-6, p.OutputPricePerToken, 1e-12, m)
				fastCost, err := svc.CalculateCostWithServiceTier(m, UsageTokens{InputTokens: 100_000, OutputTokens: 1_000}, 1, "fast")
				require.NoError(t, err, m)
				require.InDelta(t, 100_000*4e-6*2, fastCost.InputCost, 1e-12, m)
				require.InDelta(t, 1_000*20e-6*2, fastCost.OutputCost, 1e-12, m)
			}
			for _, m := range []string{"claude-sonnet-5-6", "claude-sonnet-5.6", "claude-sonnet-5-6[1M]", "global.anthropic.claude-sonnet-5-6"} {
				p, err := svc.GetModelPricing(m)
				require.NoError(t, err, m)
				require.InDelta(t, 2e-6, p.InputPricePerToken, 1e-12, m)
				require.InDelta(t, 10e-6, p.OutputPricePerToken, 1e-12, m)
			}

			// Negative control: non-Claude [1m] MUST NOT be stripped to match a fallback price.
			require.False(t, svc.HasIdentifiedPositiveTokenPricing("kimi-k3[1m]"))
			require.Nil(t, svc.getFallbackPricing("kimi-k3[1m]"))
		})
	}
}
