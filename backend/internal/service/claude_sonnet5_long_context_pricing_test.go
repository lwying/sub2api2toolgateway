//go:build unit

package service

import (
	"context"
	"encoding/json"
	"os"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func TestClaudeSonnet5AndLongContextPricing_AllSources(t *testing.T) {
	t.Parallel()

	embeddedBytes, err := os.ReadFile("../../resources/model-pricing/model_prices_and_context_window.json")
	require.NoError(t, err)

	// Verify embedded JSON catalog explicitly registers claude-sonnet-5 with 1M context / 128K output.
	var rawCatalog map[string]struct {
		InputCostPerToken                   float64 `json:"input_cost_per_token"`
		OutputCostPerToken                  float64 `json:"output_cost_per_token"`
		CacheCreationInputTokenCost         float64 `json:"cache_creation_input_token_cost"`
		CacheCreationInputTokenCostAbove1hr float64 `json:"cache_creation_input_token_cost_above_1hr"`
		CacheReadInputTokenCost             float64 `json:"cache_read_input_token_cost"`
		MaxInputTokens                      int     `json:"max_input_tokens"`
		MaxOutputTokens                     int     `json:"max_output_tokens"`
	}
	require.NoError(t, json.Unmarshal(embeddedBytes, &rawCatalog))
	sonnet5Raw, ok := rawCatalog["claude-sonnet-5"]
	require.True(t, ok, "embedded catalog must register claude-sonnet-5")
	require.InDelta(t, 2e-6, sonnet5Raw.InputCostPerToken, 1e-12)
	require.InDelta(t, 10e-6, sonnet5Raw.OutputCostPerToken, 1e-12)
	require.InDelta(t, 2.5e-6, sonnet5Raw.CacheCreationInputTokenCost, 1e-12)
	require.InDelta(t, 4e-6, sonnet5Raw.CacheCreationInputTokenCostAbove1hr, 1e-12)
	require.InDelta(t, 0.1e-6, sonnet5Raw.CacheReadInputTokenCost, 1e-12)
	require.Equal(t, 1_000_000, sonnet5Raw.MaxInputTokens)
	require.Equal(t, 128_000, sonnet5Raw.MaxOutputTokens)

	embeddedCatalog := newStubPricingServiceFromJSON(t, string(embeddedBytes))
	olderCatalog := newStubPricingServiceFromJSON(t, `{
		"claude-opus-5": {"input_cost_per_token": 5e-6, "output_cost_per_token": 25e-6, "cache_creation_input_token_cost": 6.25e-6, "cache_creation_input_token_cost_above_1hr": 10e-6, "cache_read_input_token_cost": 0.5e-6},
		"claude-opus-4-8": {"input_cost_per_token": 5e-6, "output_cost_per_token": 25e-6, "cache_creation_input_token_cost": 6.25e-6, "cache_creation_input_token_cost_above_1hr": 10e-6, "cache_read_input_token_cost": 0.5e-6},
		"claude-sonnet-4-5": {"input_cost_per_token": 3e-6, "output_cost_per_token": 15e-6, "cache_creation_input_token_cost": 3.75e-6, "cache_read_input_token_cost": 0.3e-6},
		"claude-fable-5-1": {"input_cost_per_token": 10e-6, "output_cost_per_token": 50e-6}
	}`)

	sources := map[string]*BillingService{
		"embedded_catalog": NewBillingService(&config.Config{}, embeddedCatalog),
		"older_catalog":    NewBillingService(&config.Config{}, olderCatalog),
		"no_catalog":       NewBillingService(&config.Config{}, nil),
	}

	for sourceName, svc := range sources {
		t.Run(sourceName, func(t *testing.T) {
			t.Parallel()

			// 1. claude-sonnet-5 and its [1m]/[1M]/dated/provider variants.
			for _, model := range []string{
				"claude-sonnet-5",
				"claude-sonnet-5[1m]",
				"claude-sonnet-5[1M]",
				"claude-sonnet-5[1m][1m]",
				"claude-sonnet-5[1M][1m]",
				"anthropic/claude-sonnet-5[1m]",
				"us.anthropic.claude-sonnet-5[1m]",
				"us.anthropic.claude-sonnet-5-v1",
				"claude-sonnet-5-20260701",
				"claude-sonnet-5-20260701[1m]",
				"claude-sonnet-5-thinking[1m]",
			} {
				t.Run("sonnet5/"+model, func(t *testing.T) {
					p, err := svc.GetModelPricing(model)
					require.NoError(t, err)
					require.InDelta(t, 2e-6, p.InputPricePerToken, 1e-12)
					require.InDelta(t, 10e-6, p.OutputPricePerToken, 1e-12)
					require.InDelta(t, 2.5e-6, p.CacheCreationPricePerToken, 1e-12)
					require.InDelta(t, 2.5e-6, p.CacheCreation5mPrice, 1e-12)
					require.InDelta(t, 4e-6, p.CacheCreation1hPrice, 1e-12)
					require.InDelta(t, 0.1e-6, p.CacheReadPricePerToken, 1e-12)
					require.True(t, p.SupportsCacheBreakdown)

					// Real session regression: 731,461 input + 143 output -> $1.464352 (never $2.196528).
					realCost, err := svc.CalculateCost(model, UsageTokens{
						InputTokens:  731_461,
						OutputTokens: 143,
					}, 1)
					require.NoError(t, err)
					require.InDelta(t, 1.464352, realCost.TotalCost, 1e-9)

					// Cache 5m/1h split billing.
					splitTokens := UsageTokens{
						InputTokens:           100_000,
						OutputTokens:          500,
						CacheReadTokens:       1_000,
						CacheCreationTokens:   1_000,
						CacheCreation5mTokens: 400,
						CacheCreation1hTokens: 600,
					}
					splitCost, err := svc.CalculateCostUnified(CostInput{
						Ctx:            context.Background(),
						Model:          model,
						Tokens:         splitTokens,
						RateMultiplier: 1,
						Resolver:       NewModelPricingResolver(nil, svc),
					})
					require.NoError(t, err)
					require.InDelta(t, 100_000*2e-6, splitCost.InputCost, 1e-12)
					require.InDelta(t, 500*10e-6, splitCost.OutputCost, 1e-12)
					require.InDelta(t, 400*2.5e-6+600*4e-6, splitCost.CacheCreationCost, 1e-12)
					require.InDelta(t, 1_000*0.1e-6, splitCost.CacheReadCost, 1e-12)
					require.False(t, splitCost.LongContextBillingApplied)
				})
			}

			// 2. claude-sonnet-5-5[1m]
			for _, model := range []string{"claude-sonnet-5-5[1m]", "claude-sonnet-5-5[1M][1m]", "anthropic/claude-sonnet-5.5[1m]"} {
				t.Run("sonnet55/"+model, func(t *testing.T) {
					p, err := svc.GetModelPricing(model)
					require.NoError(t, err)
					require.InDelta(t, 2e-6, p.InputPricePerToken, 1e-12)
					require.InDelta(t, 10e-6, p.OutputPricePerToken, 1e-12)
					require.InDelta(t, 2.5e-6, p.CacheCreation5mPrice, 1e-12)
					require.InDelta(t, 4e-6, p.CacheCreation1hPrice, 1e-12)
					require.InDelta(t, 0.1e-6, p.CacheReadPricePerToken, 1e-12)
					require.True(t, p.SupportsCacheBreakdown)
				})
			}

			// 3. claude-opus-5-5[1m] must bill at $4/$20 (NOT Opus 5 $5/$25) and keep Fast 2x.
			for _, model := range []string{"claude-opus-5-5[1m]", "claude-opus-5-5[1M]", "claude-opus-5-5[1m][1m]", "anthropic/claude-opus-5.5[1m]"} {
				t.Run("opus55/"+model, func(t *testing.T) {
					p, err := svc.GetModelPricing(model)
					require.NoError(t, err)
					require.InDelta(t, 4e-6, p.InputPricePerToken, 1e-12)
					require.InDelta(t, 20e-6, p.OutputPricePerToken, 1e-12)
					require.InDelta(t, 5e-6, p.CacheCreation5mPrice, 1e-12)
					require.InDelta(t, 8e-6, p.CacheCreation1hPrice, 1e-12)
					require.InDelta(t, 0.2e-6, p.CacheReadPricePerToken, 1e-12)
					require.True(t, p.SupportsCacheBreakdown)

					fastCost, err := svc.CalculateCostWithServiceTier(model, UsageTokens{InputTokens: 100_000, OutputTokens: 1_000}, 1, "fast")
					require.NoError(t, err)
					require.InDelta(t, 100_000*4e-6*2, fastCost.InputCost, 1e-12)
					require.InDelta(t, 1_000*20e-6*2, fastCost.OutputCost, 1e-12)
				})
			}

			// 4. claude-haiku-5-5[1m] including <=100k (1x) and >100k (5x entire bill) tier.
			for _, model := range []string{"claude-haiku-5-5[1m]", "claude-haiku-5-5[1M][1m]"} {
				t.Run("haiku55/"+model, func(t *testing.T) {
					for _, promptTokens := range []int{100_000, 100_001} {
						tokens := UsageTokens{
							InputTokens:         promptTokens - 3_000,
							CacheReadTokens:     2_000,
							CacheCreationTokens: 1_000,
							OutputTokens:        500,
						}
						cost, err := svc.CalculateCost(model, tokens, 1)
						require.NoError(t, err)
						mult := 1.0
						if promptTokens > 100_000 {
							mult = 5.0
						}
						require.InDelta(t, float64(tokens.InputTokens)*1e-7*mult, cost.InputCost, 1e-12)
						require.InDelta(t, 1_000*1.25e-7*mult, cost.CacheCreationCost, 1e-12)
						require.InDelta(t, 2_000*1e-8*mult, cost.CacheReadCost, 1e-12)
						require.InDelta(t, 500*5e-7*mult, cost.OutputCost, 1e-12)
						require.Equal(t, promptTokens > 100_000, cost.LongContextBillingApplied)
					}
				})
			}

			// 5. claude-fable-5-2[1m] & claude-mythos-5-2[1m] ($8/$40, 5m $10, 1h $16, read $0.20).
			for _, model := range []string{"claude-fable-5-2[1m]", "claude-fable-5-2[1M][1m]", "claude-mythos-5-2[1m]", "claude-mythos-5-2[1M]"} {
				t.Run("claude52/"+model, func(t *testing.T) {
					p, err := svc.GetModelPricing(model)
					require.NoError(t, err)
					require.InDelta(t, 8e-6, p.InputPricePerToken, 1e-12)
					require.InDelta(t, 40e-6, p.OutputPricePerToken, 1e-12)
					require.InDelta(t, 10e-6, p.CacheCreation5mPrice, 1e-12)
					require.InDelta(t, 16e-6, p.CacheCreation1hPrice, 1e-12)
					require.InDelta(t, 0.2e-6, p.CacheReadPricePerToken, 1e-12)
					require.True(t, p.SupportsCacheBreakdown)
				})
			}

			// 6. claude-opus-5[1m] & claude-opus-4-8[1m] ($5/$25).
			for _, model := range []string{"claude-opus-5[1m]", "claude-opus-5[1M][1m]", "claude-opus-4-8[1m]", "claude-opus-4-8[1M]"} {
				t.Run("opus5_48/"+model, func(t *testing.T) {
					p, err := svc.GetModelPricing(model)
					require.NoError(t, err)
					require.InDelta(t, 5e-6, p.InputPricePerToken, 1e-12)
					require.InDelta(t, 25e-6, p.OutputPricePerToken, 1e-12)
					require.InDelta(t, 6.25e-6, p.CacheCreationPricePerToken, 1e-12)
					require.InDelta(t, 0.5e-6, p.CacheReadPricePerToken, 1e-12)
				})
			}
		})
	}
}

func TestHasIdentifiedPositiveTokenPricing_ClaudeLongContextAndSnapshots(t *testing.T) {
	t.Parallel()

	embeddedBytes, err := os.ReadFile("../../resources/model-pricing/model_prices_and_context_window.json")
	require.NoError(t, err)
	embeddedCatalog := newStubPricingServiceFromJSON(t, string(embeddedBytes))

	sources := map[string]*BillingService{
		"embedded_catalog": NewBillingService(&config.Config{}, embeddedCatalog),
		"no_catalog":       NewBillingService(&config.Config{}, nil),
	}

	baseModels := []string{
		"claude-sonnet-5",
		"claude-sonnet-5-5",
		"claude-opus-5-5",
		"claude-haiku-5-5",
		"claude-fable-5-2",
		"claude-mythos-5-2",
		"claude-opus-5",
		"claude-opus-4-8",
	}

	for sourceName, svc := range sources {
		t.Run(sourceName, func(t *testing.T) {
			t.Parallel()
			for _, base := range baseModels {
				for _, variant := range []string{
					base,
					base + "[1m]",
					base + "[1M]",
					base + "[1m][1m]",
					base + "-20260928",
					base + "-20260928[1m]",
				} {
					require.True(t, svc.HasIdentifiedPositiveTokenPricing(variant), "%s: expected true for %s", sourceName, variant)
				}
			}

			// Dotted, Bedrock, multi-segment, Vertex @YYYYMMDD, and -thinking variants must also identify cleanly.
			for _, extra := range []string{
				"anthropic/claude-sonnet-5.5[1m]",
				"anthropic/claude-sonnet-5.5-20260928[1m]",
				"claude-opus-5.5[1m]",
				"claude-haiku-5.5[1m]",
				"claude-fable-5.2[1m]",
				"claude-mythos-5.2[1m]",
				"us.anthropic.claude-sonnet-5[1m]",
				"us.anthropic.claude-sonnet-5-v1",
				"us.anthropic.claude-sonnet-5-v1:0",
				"openrouter/anthropic/claude-sonnet-5[1m]",
				"publishers/anthropic/models/claude-sonnet-5[1m]",
				"claude-sonnet-5@20260701[1m]",
				"claude-sonnet-5-thinking[1m]",
			} {
				require.True(t, svc.HasIdentifiedTokenPricing(extra), "%s: HasIdentifiedTokenPricing expected true for %s", sourceName, extra)
				require.True(t, svc.HasIdentifiedPositiveTokenPricing(extra), "%s: HasIdentifiedPositiveTokenPricing expected true for %s", sourceName, extra)
			}

			// Negative controls must stay unidentified.
			for _, unknown := range []string{
				"claude-sonnet-50",
				"claude-sonnet-50[1m]",
				"claude-sonnet-5-preview",
				"kimi-k3[1m]",
				"moonshot/kimi-k3[1m]",
				"evil-claude-sonnet-5[1m]",
				"claude/kimi-k3[1m]",
				"anthropic/kimi-k3[1m]",
				"openrouter/anthropic/kimi-k3[1m]",
				"anthropic.kimi-k3[1m]",
				"claude-forged/kimi-k3[1m]",
				"anthropic/gpt-5.4[1m]",
				"claude-forged/gpt-5.4[1m]",
				"foo/claude-forged/gpt-5.4[1m]",
				"totally-made-up-haiku-v9",
			} {
				require.False(t, svc.HasIdentifiedTokenPricing(unknown), "%s: HasIdentifiedTokenPricing expected false for %s", sourceName, unknown)
				require.False(t, svc.HasIdentifiedPositiveTokenPricing(unknown), "%s: HasIdentifiedPositiveTokenPricing expected false for %s", sourceName, unknown)
			}
		})
	}
}

func TestClaudeLongContextNegativeBoundaries_NonClaudeAndVersionIsolation(t *testing.T) {
	t.Parallel()

	embeddedBytes, err := os.ReadFile("../../resources/model-pricing/model_prices_and_context_window.json")
	require.NoError(t, err)
	embeddedCatalog := newStubPricingServiceFromJSON(t, string(embeddedBytes))

	for sourceName, svc := range map[string]*BillingService{
		"embedded_catalog": NewBillingService(&config.Config{}, embeddedCatalog),
		"no_catalog":       NewBillingService(&config.Config{}, nil),
	} {
		t.Run(sourceName, func(t *testing.T) {
			t.Parallel()

			// Non-Claude models & forged prefix wrappers MUST NEVER strip [1m].
			for _, nonClaude := range []string{
				"kimi-k3[1m]",
				"moonshot/kimi-k3[1m]",
				"kimi-k3[1M]",
				"claude/kimi-k3[1m]",
				"anthropic/kimi-k3[1m]",
				"openrouter/anthropic/kimi-k3[1m]",
				"anthropic.kimi-k3[1m]",
				"claude-forged/kimi-k3[1m]",
			} {
				require.Nil(t, svc.getFallbackPricing(nonClaude), "getFallbackPricing(%s) must be nil", nonClaude)
				pricing, err := svc.GetModelPricing(nonClaude)
				require.ErrorIs(t, err, ErrModelPricingUnavailable, "GetModelPricing(%s) must fail", nonClaude)
				require.Nil(t, pricing)
			}

			// Forged non-Claude leaf models (e.g. gpt-5.4[1m]) wrapped in claude/anthropic prefixes must never strip [1m]
			// or qualify as deterministically identified pricing (OpenAI prefix fallback is separate from [1m] stripping).
			for _, forgedNonClaude := range []string{
				"anthropic/gpt-5.4[1m]",
				"claude-forged/gpt-5.4[1m]",
				"foo/claude-forged/gpt-5.4[1m]",
			} {
				if svc.pricingService != nil {
					require.Nil(t, svc.pricingService.GetIdentifiedModelPricing(forgedNonClaude), "GetIdentifiedModelPricing(%s) must be nil", forgedNonClaude)
				}
				require.False(t, svc.HasIdentifiedTokenPricing(forgedNonClaude), "HasIdentifiedTokenPricing(%s) must be false", forgedNonClaude)
				require.False(t, svc.HasIdentifiedPositiveTokenPricing(forgedNonClaude), "HasIdentifiedPositiveTokenPricing(%s) must be false", forgedNonClaude)
			}

			// Forged evil-claude-sonnet-5[1m] must never strip [1m], never identify, and never match claude-sonnet-5 ($2/$10).
			require.False(t, svc.HasIdentifiedTokenPricing("evil-claude-sonnet-5[1m]"))
			require.False(t, svc.HasIdentifiedPositiveTokenPricing("evil-claude-sonnet-5[1m]"))
			if p := svc.getFallbackPricing("evil-claude-sonnet-5[1m]"); p != nil {
				require.NotEqual(t, 2e-6, p.InputPricePerToken, "evil-claude-sonnet-5[1m] must not match claude-sonnet-5")
			}

			// Unknown claude-sonnet-50 must NOT be hijacked by claude-sonnet-5 ($2/$10).
			for _, unknownSonnet := range []string{"claude-sonnet-50", "claude-sonnet-50[1m]"} {
				p := svc.getFallbackPricing(unknownSonnet)
				require.NotNil(t, p)
				require.InDelta(t, 3e-6, p.InputPricePerToken, 1e-12, "%s must not match claude-sonnet-5 ($2/MTok)", unknownSonnet)
				require.InDelta(t, 15e-6, p.OutputPricePerToken, 1e-12)
			}
		})
	}
}

func TestToolGatewayUseCellBody_PreservesBytesAndBillsAccurately(t *testing.T) {
	t.Parallel()

	embeddedBytes, err := os.ReadFile("../../resources/model-pricing/model_prices_and_context_window.json")
	require.NoError(t, err)
	svc := NewBillingService(&config.Config{}, newStubPricingServiceFromJSON(t, string(embeddedBytes)))

	cases := []struct {
		name           string
		rawBody        string
		wantModel      string
		tokens         UsageTokens
		wantTotalCost  float64
		wantInputPrice float64
	}{
		{
			name:           "claude-opus-5-5[1m] byte-preserved and billed at $4/$20",
			rawBody:        `{"model":"claude-opus-5-5[1m]","max_tokens":1024,"messages":[{"role":"user","content":"hi"}]}`,
			wantModel:      "claude-opus-5-5[1m]",
			tokens:         UsageTokens{InputTokens: 100_000, OutputTokens: 1_000},
			wantTotalCost:  100_000*4e-6 + 1_000*20e-6,
			wantInputPrice: 4e-6,
		},
		{
			name:           "claude-sonnet-5[1m] byte-preserved and billed at $2/$10",
			rawBody:        `{"model":"claude-sonnet-5[1m]","max_tokens":1024,"messages":[{"role":"user","content":"classify"}]}`,
			wantModel:      "claude-sonnet-5[1m]",
			tokens:         UsageTokens{InputTokens: 731_461, OutputTokens: 143},
			wantTotalCost:  1.464352,
			wantInputPrice: 2e-6,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			parsed := &ParsedRequest{}
			require.NoError(t, parsed.UseCellBody([]byte(tc.rawBody)))
			require.Equal(t, tc.rawBody, string(parsed.Body.Bytes()), "UseCellBody must never rewrite request bytes")
			require.Equal(t, tc.wantModel, parsed.Model)

			pricing, err := svc.GetModelPricing(parsed.Model)
			require.NoError(t, err)
			require.InDelta(t, tc.wantInputPrice, pricing.InputPricePerToken, 1e-12)

			cost, err := svc.CalculateCost(parsed.Model, tc.tokens, 1)
			require.NoError(t, err)
			require.InDelta(t, tc.wantTotalCost, cost.TotalCost, 1e-9)
		})
	}
}

func TestModelPricingResolverAndAccountStats_ClaudeLongContextCustomCards(t *testing.T) {
	t.Parallel()

	embeddedBytes, err := os.ReadFile("../../resources/model-pricing/model_prices_and_context_window.json")
	require.NoError(t, err)
	billing := NewBillingService(&config.Config{}, newStubPricingServiceFromJSON(t, string(embeddedBytes)))

	ptr := func(v float64) *float64 { return &v }
	tokens := UsageTokens{InputTokens: 1_000_000, OutputTokens: 1_000_000}

	// 1. Group custom card: exact base "claude-sonnet-5" beats wildcard "claude-*" for "claude-sonnet-5[1m]",
	// while explicit literal "claude-sonnet-5[1m]" still wins when configured; non-Claude "kimi-k3[1m]" never strips.
	t.Run("group_custom_card", func(t *testing.T) {
		group := &Group{
			ID:       101,
			Platform: PlatformAnthropic,
			ModelPricing: []ChannelModelPricing{
				{Models: []string{"claude-*"}, BillingMode: BillingModeToken, InputPrice: ptr(9e-6), OutputPrice: ptr(90e-6)},
				{Models: []string{"claude-sonnet-5"}, BillingMode: BillingModeToken, InputPrice: ptr(1.5e-6), OutputPrice: ptr(7.5e-6)},
				{Models: []string{"kimi-k3"}, BillingMode: BillingModeToken, InputPrice: ptr(0.5e-6), OutputPrice: ptr(2e-6)},
			},
		}
		resolver := NewModelPricingResolver(nil, billing)

		cost, err := billing.CalculateCostUnified(CostInput{
			Ctx: context.Background(), Model: "claude-sonnet-5[1m]", Tokens: tokens,
			RateMultiplier: 1, Group: group, Resolver: resolver,
		})
		require.NoError(t, err)
		require.InDelta(t, 1.5, cost.InputCost, 1e-9)
		require.InDelta(t, 7.5, cost.OutputCost, 1e-9)

		// Literal override takes precedence over stripped base.
		groupWithLiteral := &Group{
			ID:       102,
			Platform: PlatformAnthropic,
			ModelPricing: []ChannelModelPricing{
				{Models: []string{"claude-sonnet-5"}, BillingMode: BillingModeToken, InputPrice: ptr(1.5e-6), OutputPrice: ptr(7.5e-6)},
				{Models: []string{"claude-sonnet-5[1m]"}, BillingMode: BillingModeToken, InputPrice: ptr(2.2e-6), OutputPrice: ptr(11e-6)},
			},
		}
		literalCost, err := billing.CalculateCostUnified(CostInput{
			Ctx: context.Background(), Model: "claude-sonnet-5[1m]", Tokens: tokens,
			RateMultiplier: 1, Group: groupWithLiteral, Resolver: resolver,
		})
		require.NoError(t, err)
		require.InDelta(t, 2.2, literalCost.InputCost, 1e-9)
		require.InDelta(t, 11.0, literalCost.OutputCost, 1e-9)

		// Negative control: kimi-k3[1m] and anthropic/kimi-k3[1m] must NOT match kimi-k3 group card.
		require.Nil(t, matchGroupModelPricing(group, "kimi-k3[1m]"))
		require.Nil(t, matchGroupModelPricing(group, "anthropic/kimi-k3[1m]"))
	})

	// 2. Channel custom card via CalculateCostUnified + ModelPricingResolver.
	t.Run("channel_custom_card", func(t *testing.T) {
		groupID := int64(201)
		ch := Channel{
			ID:       1,
			Status:   StatusActive,
			GroupIDs: []int64{groupID},
			ModelPricing: []ChannelModelPricing{
				{
					ID: 101, Platform: PlatformAnthropic, Models: []string{"claude-opus-5-5"},
					BillingMode: BillingModeToken, InputPrice: ptr(3.25e-6), OutputPrice: ptr(16.25e-6),
				},
				{
					ID: 102, Platform: PlatformAnthropic, Models: []string{"kimi-k3"},
					BillingMode: BillingModeToken, InputPrice: ptr(0.5e-6), OutputPrice: ptr(2e-6),
				},
			},
		}
		channelSvc := newTestChannelService(makeStandardRepo(ch, map[int64]string{groupID: PlatformAnthropic}))
		resolver := NewModelPricingResolver(channelSvc, billing)

		cost, err := billing.CalculateCostUnified(CostInput{
			Ctx: context.Background(), Model: "claude-opus-5-5[1m]", Tokens: tokens,
			RateMultiplier: 1, GroupID: &groupID, Resolver: resolver,
		})
		require.NoError(t, err)
		require.InDelta(t, 3.25, cost.InputCost, 1e-9)
		require.InDelta(t, 16.25, cost.OutputCost, 1e-9)

		// Negative control: kimi-k3[1m] and anthropic/kimi-k3[1m] must NOT hit kimi-k3 channel card.
		require.Nil(t, resolver.lookupChannelPricingNormalized(context.Background(), groupID, "kimi-k3[1m]"))
		require.Nil(t, resolver.lookupChannelPricingNormalized(context.Background(), groupID, "anthropic/kimi-k3[1m]"))
	})

	// 3. Account-stats custom pricing lookup (findPricingForModel).
	t.Run("account_stats_custom_card", func(t *testing.T) {
		rules := []ChannelModelPricing{
			{Platform: PlatformAnthropic, Models: []string{"claude-*"}, BillingMode: BillingModeToken, InputPrice: ptr(9e-6)},
			{Platform: PlatformAnthropic, Models: []string{"claude-sonnet-5"}, BillingMode: BillingModeToken, InputPrice: ptr(1.8e-6)},
			{Platform: PlatformAnthropic, Models: []string{"claude-sonnet-5-5"}, BillingMode: BillingModeToken, InputPrice: ptr(1.9e-6)},
			{Platform: PlatformAnthropic, Models: []string{"kimi-k3"}, BillingMode: BillingModeToken, InputPrice: ptr(0.5e-6)},
		}

		p1 := findPricingForModel(rules, PlatformAnthropic, "claude-sonnet-5[1m]")
		require.NotNil(t, p1)
		require.InDelta(t, 1.8e-6, *p1.InputPrice, 1e-12)

		p2 := findPricingForModel(rules, PlatformAnthropic, "claude-sonnet-5.5[1m]")
		require.NotNil(t, p2)
		require.InDelta(t, 1.9e-6, *p2.InputPrice, 1e-12)

		// Negative controls must not strip [1m] for non-Claude models.
		require.Nil(t, findPricingForModel(rules, PlatformAnthropic, "kimi-k3[1m]"))
		require.Nil(t, findPricingForModel(rules, PlatformAnthropic, "anthropic/kimi-k3[1m]"))
	})
}
