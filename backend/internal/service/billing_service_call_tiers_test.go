//go:build unit

package service

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func TestPLRT01_CallTiersLongContextBilling(t *testing.T) {
	cfg := &config.Config{}
	pricingSvc := NewPricingService(cfg, nil)
	require.NoError(t, pricingSvc.Initialize())
	bs := NewBillingService(cfg, pricingSvc)
	resolver := NewModelPricingResolver(nil, bs)
	group := &Group{
		ID:                        101,
		Platform:                  PlatformAnthropic,
		RateMultiplier:            1.0,
		LongContextPricingEnabled: true,
	}
	gid := group.ID
	resolved := resolver.Resolve(context.Background(), PricingInput{
		Model:   "claude-haiku-5-5",
		GroupID: &gid,
		Group:   group,
	})

	// claude-haiku-5-5 base rates:
	// input: $0.10/M (0.1e-6), output: $0.50/M (0.5e-6),
	// cache_read: $0.01/M (0.01e-6), cache_5m: $0.125/M (0.125e-6), cache_1h: $0.20/M (0.2e-6)
	// >100k threshold: 5x input & 5x output (strictly > 100000)

	t.Run("haiku_5x30k_sub_threshold_coalesced_bills_1x_live_and_carryover", func(t *testing.T) {
		tokens := UsageTokens{
			InputTokens:          5000,
			OutputTokens:         2000,
			CacheReadTokens:      145000, // sum = 150,000 > 100,000 across 5 calls of 30k each!
			CallCount:            5,
			MaxCallInputTokens:   30000,
			ToolGatewayCoalesced: true,
			CallTiers: []UsageCallTier{{
				MaxTotalInput:   30000,
				InputTokens:     5000,
				OutputTokens:    2000,
				CacheReadTokens: 145000,
			}},
		}

		// Expected 1x: 5000*0.1e-6 + 2000*0.5e-6 + 145000*0.01e-6 = 0.0005 + 0.001 + 0.00145 = 0.00295
		want1x := 5000*0.1e-6 + 2000*0.5e-6 + 145000*0.01e-6

		liveCost, err := bs.CalculateTokenCostForRequest(TokenCostRequest{
			Ctx:            context.Background(),
			Model:          "claude-haiku-5-5",
			Group:          group,
			Tokens:         tokens,
			RateMultiplier: 1.0,
			Resolver:       resolver,
			Resolved:       resolved,
		})
		require.NoError(t, err)
		require.False(t, liveCost.LongContextBillingApplied, "5x30k calls must NOT trigger 5x long-context surcharge")
		require.InDelta(t, want1x, liveCost.ActualCost, 1e-12)

		// Carryover path via settleOneCarryoverReceipt must compute identical 1x cost.
		billingRepo := &pbcT02CaptureBillingStub{}
		usageRepo := &pbcT02CaptureLogStub{}
		groupRepo := &plrT01GroupRepoStub{groups: map[int64]*Group{group.ID: group}}
		svc := &adminServiceImpl{
			billingService:   bs,
			pricingResolver:  resolver,
			groupRepo:        groupRepo,
			usageBillingRepo: billingRepo,
			usageLogRepo:     usageRepo,
			carryoverAttrRepo: pbcT02AttrStub{attr: &ToolGatewayCarryoverAttribution{
				UserID:                10,
				APIKeyID:              20,
				GroupID:               group.ID,
				BillingType:           BillingTypeBalance,
				GroupRateMultiplier:   1.0,
				AccountRateMultiplier: 1.0,
			}},
		}
		receipt := CarryoverSettlementReceipt{
			CarryoverID:          "agw-carry:cell-01:haiku5x30k:1",
			SessionID:            "sess-haiku-5x30k",
			Model:                "claude-haiku-5-5",
			InputTokens:          5000,
			OutputTokens:         2000,
			CacheReadInputTokens: 145000,
			CallCount:            5,
			MaxCallInputTokens:   30000,
			CallTiers: []cellgateway.CallTierUsage{{
				MaxTotalInput:        30000,
				InputTokens:          5000,
				OutputTokens:         2000,
				CacheReadInputTokens: 145000,
			}},
			ObservedAt: time.Now().UTC().Format(time.RFC3339),
		}
		require.True(t, svc.settleOneCarryoverReceipt(context.Background(), []int64{group.ID}, 99, receipt))
		require.Len(t, billingRepo.cmds, 1)
		require.InDelta(t, want1x, billingRepo.cmds[0].BalanceCost, 1e-12)
		require.Len(t, usageRepo.logs, 1)
		require.False(t, usageRepo.logs[0].LongContextBillingApplied)
	})

	t.Run("boundary_100000_is_1x_and_mixed_100001_or_125000_is_5x_per_bucket", func(t *testing.T) {
		tokens := UsageTokens{
			InputTokens:           3000,
			OutputTokens:          2500,
			CacheReadTokens:       310000,
			CacheCreationTokens:   15000,
			CacheCreation5mTokens: 10000,
			CacheCreation1hTokens: 5000,
			CallCount:             4,
			MaxCallInputTokens:    125000,
			ToolGatewayCoalesced:  true,
			CallTiers: []UsageCallTier{
				{
					// Exact boundary 100,000 -> 1x (strictly > 100,000)
					MaxTotalInput:         100000,
					InputTokens:           2000,
					OutputTokens:          1500,
					CacheReadTokens:       190000,
					CacheCreationTokens:   10000,
					CacheCreation5mTokens: 10000,
					CacheCreation1hTokens: 0,
				},
				{
					// Strictly above boundary 125,000 -> 5x
					MaxTotalInput:         125000,
					InputTokens:           1000,
					OutputTokens:          1000,
					CacheReadTokens:       120000,
					CacheCreationTokens:   5000,
					CacheCreation5mTokens: 0,
					CacheCreation1hTokens: 5000,
				},
			},
		}

		bucket1 := 2000*0.1e-6 + 1500*0.5e-6 + 190000*0.01e-6 + 10000*0.125e-6
		bucket2 := 5.0 * (1000*0.1e-6 + 1000*0.5e-6 + 120000*0.01e-6 + 5000*0.2e-6)
		wantMixed := bucket1 + bucket2

		got, err := bs.CalculateTokenCostForRequest(TokenCostRequest{
			Ctx:            context.Background(),
			Model:          "claude-haiku-5-5",
			Group:          group,
			Tokens:         tokens,
			RateMultiplier: 1.0,
			Resolver:       resolver,
			Resolved:       resolved,
		})
		require.NoError(t, err)
		require.True(t, got.LongContextBillingApplied)
		require.InDelta(t, wantMixed, got.ActualCost, 1e-12)

		// Boundary 100001 alone must trigger 5x.
		b100001 := UsageTokens{
			InputTokens:          1,
			OutputTokens:         100,
			CacheReadTokens:      100000,
			CallCount:            1,
			MaxCallInputTokens:   100001,
			ToolGatewayCoalesced: true,
			CallTiers: []UsageCallTier{{
				MaxTotalInput:   100001,
				InputTokens:     1,
				OutputTokens:    100,
				CacheReadTokens: 100000,
			}},
		}
		got100001, err := bs.CalculateTokenCostForRequest(TokenCostRequest{
			Ctx:            context.Background(),
			Model:          "claude-haiku-5-5",
			Group:          group,
			Tokens:         b100001,
			RateMultiplier: 1.0,
			Resolver:       resolver,
			Resolved:       resolved,
		})
		require.NoError(t, err)
		require.True(t, got100001.LongContextBillingApplied)
		require.InDelta(t, 5.0*(1*0.1e-6+100*0.5e-6+100000*0.01e-6), got100001.ActualCost, 1e-12)
	})

	t.Run("legacy_unsplit_toolgateway_exempt_but_call_count_1_evaluates_normally", func(t *testing.T) {
		legacy := UsageTokens{
			InputTokens:          5000,
			OutputTokens:         1000,
			CacheReadTokens:      145000, // sum 150k > 100k
			CallCount:            0,
			ToolGatewayCoalesced: true,
		}
		want1x := 5000*0.1e-6 + 1000*0.5e-6 + 145000*0.01e-6
		gotLegacy, err := bs.CalculateTokenCostForRequest(TokenCostRequest{
			Ctx:            context.Background(),
			Model:          "claude-haiku-5-5",
			Group:          group,
			Tokens:         legacy,
			RateMultiplier: 1.0,
			Resolver:       resolver,
			Resolved:       resolved,
		})
		require.NoError(t, err)
		require.False(t, gotLegacy.LongContextBillingApplied, "legacy unsplit ToolGateway receipt (len==0 && call_count==0) must bypass aggregate 5x")
		require.InDelta(t, want1x, gotLegacy.ActualCost, 1e-12)

		singleCall := legacy
		singleCall.CallCount = 1
		gotSingle, err := bs.CalculateTokenCostForRequest(TokenCostRequest{
			Ctx:            context.Background(),
			Model:          "claude-haiku-5-5",
			Group:          group,
			Tokens:         singleCall,
			RateMultiplier: 1.0,
			Resolver:       resolver,
			Resolved:       resolved,
		})
		require.NoError(t, err)
		require.True(t, gotSingle.LongContextBillingApplied, "explicit call_count==1 must still evaluate long-context normally")
		require.InDelta(t, 5.0*want1x, gotSingle.ActualCost, 1e-12)
	})

	t.Run("malformed_or_mismatched_call_tiers_logs_warn_and_falls_back_1x", func(t *testing.T) {
		sink := initCarryoverTestLogger(t)
		want1x := 5000*0.1e-6 + 1000*0.5e-6 + 145000*0.01e-6

		for _, tc := range []struct {
			name  string
			tiers []UsageCallTier
		}{
			{
				name: "sum_mismatch",
				tiers: []UsageCallTier{{
					MaxTotalInput:   125000,
					InputTokens:     4999, // off by 1 from top-level 5000
					OutputTokens:    1000,
					CacheReadTokens: 145000,
				}},
			},
			{
				name: "negative_bucket_tokens",
				tiers: []UsageCallTier{
					{MaxTotalInput: 50000, InputTokens: 6000, OutputTokens: 1000, CacheReadTokens: 145000},
					{MaxTotalInput: 50000, InputTokens: -1000, OutputTokens: 0, CacheReadTokens: 0},
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				beforeLogs := len(sink.list())
				tokens := UsageTokens{
					InputTokens:          5000,
					OutputTokens:         1000,
					CacheReadTokens:      145000,
					CallCount:            2,
					ToolGatewayCoalesced: true,
					CallTiers:            tc.tiers,
				}
				got, err := bs.CalculateTokenCostForRequest(TokenCostRequest{
					Ctx:            context.Background(),
					Model:          "claude-haiku-5-5",
					Group:          group,
					Tokens:         tokens,
					RateMultiplier: 1.0,
					Resolver:       resolver,
					Resolved:       resolved,
				})
				require.NoError(t, err)
				require.False(t, got.LongContextBillingApplied, "malformed/mismatched call_tiers must exempt aggregate multiplication")
				require.InDelta(t, want1x, got.ActualCost, 1e-12)
				require.GreaterOrEqual(t, got.ActualCost, 0.0)

				foundWarn := false
				for _, ev := range sink.list()[beforeLogs:] {
					if ev != nil && ev.Level == "warn" {
						foundWarn = true
						break
					}
				}
				require.True(t, foundWarn, "malformed/mismatched call_tiers must emit structured WARN log")
			})
		}
	})

	t.Run("channel_intervals_evaluated_per_bucket_max_total_input", func(t *testing.T) {
		chBS, chResolver := newTokenCostTestEnv(t, PlatformAnthropic, []ChannelModelPricing{{
			Platform:    PlatformAnthropic,
			Models:      []string{"claude-haiku-5-5"},
			BillingMode: BillingModeToken,
			Intervals: []PricingInterval{
				{MinTokens: 0, MaxTokens: testPtrInt(100000), InputPrice: testPtrFloat64(1e-6), OutputPrice: testPtrFloat64(2e-6)},
				{MinTokens: 100000, MaxTokens: nil, InputPrice: testPtrFloat64(5e-6), OutputPrice: testPtrFloat64(10e-6)},
			},
		}}, pricingSvc)
		chGroup := &Group{ID: 100, Platform: PlatformAnthropic, LongContextPricingEnabled: true}
		chGID := chGroup.ID
		chResolved := chResolver.Resolve(context.Background(), PricingInput{Model: "claude-haiku-5-5", GroupID: &chGID, Group: chGroup})

		tokens := UsageTokens{
			InputTokens:          150000,
			OutputTokens:         2000,
			CallCount:            3,
			MaxCallInputTokens:   120000,
			ToolGatewayCoalesced: true,
			CallTiers: []UsageCallTier{
				{MaxTotalInput: 50000, InputTokens: 100000, OutputTokens: 1000},  // tier 1: 100000*1e-6 + 1000*2e-6 = 0.102
				{MaxTotalInput: 120000, InputTokens: 50000, OutputTokens: 1000}, // tier 2: 50000*5e-6 + 1000*10e-6 = 0.260
			},
		}
		got, err := chBS.CalculateTokenCostForRequest(TokenCostRequest{
			Ctx:            context.Background(),
			Model:          "claude-haiku-5-5",
			Group:          chGroup,
			Tokens:         tokens,
			RateMultiplier: 1.0,
			Resolver:       chResolver,
			Resolved:       chResolved,
		})
		require.NoError(t, err)
		require.InDelta(t, 0.102+0.260, got.ActualCost, 1e-12)
	})

	t.Run("carryover_with_cache_ttl_override_syncs_buckets_and_preserves_checksum", func(t *testing.T) {
		billingRepo := &pbcT02CaptureBillingStub{}
		usageRepo := &pbcT02CaptureLogStub{}
		groupRepo := &plrT01GroupRepoStub{groups: map[int64]*Group{group.ID: group}}
		accountRepo := &plrT01AccountRepoStub{
			accounts: map[int64]*Account{
				99: {
					ID:       99,
					Platform: PlatformAnthropic,
					Type:     AccountTypeAPIKey,
					Extra: map[string]any{
						"tool_gateway_mode":          true,
						"cache_ttl_override_enabled": true,
						"cache_ttl_override_target":  "5m",
					},
				},
			},
		}
		svc := &adminServiceImpl{
			billingService:   bs,
			pricingResolver:  resolver,
			groupRepo:        groupRepo,
			accountRepo:      accountRepo,
			usageBillingRepo: billingRepo,
			usageLogRepo:     usageRepo,
			carryoverAttrRepo: pbcT02AttrStub{attr: &ToolGatewayCarryoverAttribution{
				UserID:                10,
				APIKeyID:              20,
				GroupID:               group.ID,
				BillingType:           BillingTypeBalance,
				GroupRateMultiplier:   1.0,
				AccountRateMultiplier: 1.0,
			}},
		}
		// Mixed buckets (100000 at 1x, 125000 at 5x) with 1h cache creation overridden to 5m!
		receipt := CarryoverSettlementReceipt{
			CarryoverID:              "agw-carry:cell-01:ttl-override:1",
			SessionID:                "sess-carry-ttl",
			Model:                    "claude-haiku-5-5",
			InputTokens:              3000,
			OutputTokens:             2500,
			CacheReadInputTokens:     310000,
			CacheCreationInputTokens: 15000,
			CacheCreation5mTokens:    4000,
			CacheCreation1hTokens:    11000,
			CallCount:                4,
			MaxCallInputTokens:       125000,
			CallTiers: []cellgateway.CallTierUsage{
				{
					MaxTotalInput:            100000,
					InputTokens:              2000,
					OutputTokens:             1500,
					CacheReadInputTokens:     190000,
					CacheCreationInputTokens: 10000,
					CacheCreation5mTokens:    4000,
					CacheCreation1hTokens:    6000,
				},
				{
					MaxTotalInput:            125000,
					InputTokens:              1000,
					OutputTokens:             1000,
					CacheReadInputTokens:     120000,
					CacheCreationInputTokens: 5000,
					CacheCreation5mTokens:    0,
					CacheCreation1hTokens:    5000,
				},
			},
			ObservedAt: time.Now().UTC().Format(time.RFC3339),
		}
		require.True(t, svc.settleOneCarryoverReceipt(context.Background(), []int64{group.ID}, 99, receipt))
		require.Len(t, billingRepo.cmds, 1)
		require.Len(t, usageRepo.logs, 1)

		// All cache creation billed at 5m rate ($0.125/M = 0.125e-6); bucket 1 at 1x, bucket 2 at 5x.
		wantBucket1 := 2000*0.1e-6 + 1500*0.5e-6 + 190000*0.01e-6 + 10000*0.125e-6
		wantBucket2 := 5.0 * (1000*0.1e-6 + 1000*0.5e-6 + 120000*0.01e-6 + 5000*0.125e-6)
		require.InDelta(t, wantBucket1+wantBucket2, billingRepo.cmds[0].BalanceCost, 1e-12)
		require.True(t, usageRepo.logs[0].CacheTTLOverridden)
		require.True(t, usageRepo.logs[0].LongContextBillingApplied)
		require.Equal(t, 15000, usageRepo.logs[0].CacheCreation5mTokens)
		require.Equal(t, 0, usageRepo.logs[0].CacheCreation1hTokens)
	})
}

type plrT01AccountRepoStub struct {
	AccountRepository
	accounts map[int64]*Account
}

func (s *plrT01AccountRepoStub) GetByID(_ context.Context, id int64) (*Account, error) {
	if a, ok := s.accounts[id]; ok {
		return a, nil
	}
	return nil, ErrAccountNotFound
}

type plrT01GroupRepoStub struct {
	GroupRepository
	groups map[int64]*Group
}

func (s *plrT01GroupRepoStub) GetByID(_ context.Context, id int64) (*Group, error) {
	if g, ok := s.groups[id]; ok {
		return g, nil
	}
	return nil, ErrGroupNotFound
}
