//go:build unit

package service

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

type pbcT02GroupRepoStub struct {
	AdminGroupRepository
	group *Group
}

func (r pbcT02GroupRepoStub) GetByID(context.Context, int64) (*Group, error) {
	if r.group == nil {
		return nil, ErrGroupNotFound
	}
	return r.group, nil
}

type pbcT02AccountRepoStub struct {
	AdminAccountRepository
	account *Account
}

func (r pbcT02AccountRepoStub) GetByID(context.Context, int64) (*Account, error) {
	if r.account == nil {
		return nil, ErrAccountNotFound
	}
	return r.account, nil
}

type pbcT02CaptureBillingStub struct {
	UsageBillingRepository
	cmds []*UsageBillingCommand
}

func (b *pbcT02CaptureBillingStub) Apply(_ context.Context, cmd *UsageBillingCommand) (*UsageBillingApplyResult, error) {
	cp := *cmd
	b.cmds = append(b.cmds, &cp)
	return &UsageBillingApplyResult{Applied: true}, nil
}

type pbcT02CaptureLogStub struct {
	UsageLogRepository
	logs []*UsageLog
}

func (u *pbcT02CaptureLogStub) Create(_ context.Context, entry *UsageLog) (bool, error) {
	cp := *entry
	u.logs = append(u.logs, &cp)
	return true, nil
}

type pbcT02ChannelRepoStub struct {
	ChannelRepository
	channels []*Channel
}

func (r pbcT02ChannelRepoStub) ListAll(context.Context) ([]Channel, error) {
	out := make([]Channel, 0, len(r.channels))
	for _, ch := range r.channels {
		out = append(out, *ch)
	}
	return out, nil
}

func (r pbcT02ChannelRepoStub) ListAllModelPricing(context.Context) ([]ChannelModelPricing, error) {
	var out []ChannelModelPricing
	for _, ch := range r.channels {
		out = append(out, ch.ModelPricing...)
	}
	return out, nil
}

func (r pbcT02ChannelRepoStub) GetGroupIDsByChannelID(_ context.Context, channelID int64) ([]int64, error) {
	for _, ch := range r.channels {
		if ch.ID == channelID {
			return ch.GroupIDs, nil
		}
	}
	return nil, nil
}

func TestPBCT02_CarryoverUsesGroupChannelPricingAndAccountQuotaFlags(t *testing.T) {
	cfg := &config.Config{}
	pricing := NewPricingService(cfg, nil)
	require.NoError(t, pricing.Initialize())
	billing := NewBillingService(cfg, pricing)

	t.Run("group_custom_model_pricing_and_long_context_flag", func(t *testing.T) {
		customOut := 5e-5
		customIn := 1e-6
		group := &Group{
			ID:                        30,
			Platform:                  PlatformAnthropic,
			LongContextPricingEnabled: false,
			ModelPricing: []ChannelModelPricing{
				{
					Models:      []string{"claude-sonnet-5"},
					BillingMode: BillingModeToken,
					InputPrice:  &customIn,
					OutputPrice: &customOut,
				},
			},
		}
		billingRepo := &pbcT02CaptureBillingStub{}
		usageRepo := &pbcT02CaptureLogStub{}
		svc := &adminServiceImpl{
			billingService:    billing,
			usageBillingRepo:  billingRepo,
			usageLogRepo:      usageRepo,
			groupRepo:         pbcT02GroupRepoStub{group: group},
			pricingResolver:   NewModelPricingResolver(nil, billing),
			carryoverAttrRepo: pbcT02AttrStub{attr: &ToolGatewayCarryoverAttribution{UserID: 10, APIKeyID: 20, GroupID: 30, BillingType: BillingTypeBalance, GroupRateMultiplier: 1.0, AccountRateMultiplier: 1.0}},
		}
		receipt := CarryoverSettlementReceipt{
			CarryoverID:  "agw-carry:cell-01:grp:1",
			SessionID:    "sess-grp",
			Model:        "claude-sonnet-5",
			InputTokens:  1000,
			OutputTokens: 1000,
			ObservedAt:   time.Now().UTC().Format(time.RFC3339),
		}
		require.True(t, svc.settleOneCarryoverReceipt(context.Background(), []int64{30}, 99, receipt))
		require.Len(t, usageRepo.logs, 1)
		// Group card: 1000*1e-6 + 1000*5e-5 = 0.051 (catalog default would be 0.002 + 0.01 = 0.012).
		require.InDelta(t, 0.051, usageRepo.logs[0].ActualCost, 1e-9)

		// LongContextPricingEnabled=false must suppress haiku-5-5 >100k 5x surcharge.
		haikuReceipt := CarryoverSettlementReceipt{
			CarryoverID:  "agw-carry:cell-01:grp:2",
			SessionID:    "sess-grp",
			Model:        "claude-haiku-5-5",
			InputTokens:  100_001,
			OutputTokens: 1_000,
			ObservedAt:   time.Now().UTC().Format(time.RFC3339),
		}
		require.True(t, svc.settleOneCarryoverReceipt(context.Background(), []int64{30}, 99, haikuReceipt))
		require.Len(t, usageRepo.logs, 2)
		require.False(t, usageRepo.logs[1].LongContextBillingApplied)
		require.InDelta(t, 100_001*1e-7+1_000*5e-7, usageRepo.logs[1].ActualCost, 1e-10)
	})

	t.Run("account_daily_and_weekly_quota_flags_match_online_path", func(t *testing.T) {
		daily := 50.0
		weekly := 200.0
		acctWithLimits := &Account{
			ID:       99,
			Platform: PlatformAnthropic,
			Type:     AccountTypeAPIKey,
			Extra: map[string]any{
				"quota_daily_limit":  daily,
				"quota_weekly_limit": weekly,
			},
		}
		acctWithoutLimits := &Account{
			ID:       100,
			Platform: PlatformAnthropic,
			Type:     AccountTypeAPIKey,
		}

		billingRepo := &pbcT02CaptureBillingStub{}
		usageRepo := &pbcT02CaptureLogStub{}
		svc := &adminServiceImpl{
			billingService:    billing,
			usageBillingRepo:  billingRepo,
			usageLogRepo:      usageRepo,
			accountRepo:       pbcT02AccountRepoStub{account: acctWithLimits},
			carryoverAttrRepo: pbcT02AttrStub{attr: &ToolGatewayCarryoverAttribution{UserID: 10, APIKeyID: 20, GroupID: 30, AccountType: AccountTypeAPIKey, BillingType: BillingTypeBalance, GroupRateMultiplier: 1.0, AccountRateMultiplier: 1.5}},
		}
		receipt := CarryoverSettlementReceipt{
			CarryoverID:  "agw-carry:cell-01:quota:1",
			SessionID:    "sess-q",
			Model:        "claude-sonnet-5",
			OutputTokens: 1000,
			ObservedAt:   time.Now().UTC().Format(time.RFC3339),
		}
		require.True(t, svc.settleOneCarryoverReceipt(context.Background(), []int64{30}, 99, receipt))
		require.Len(t, billingRepo.cmds, 1)
		require.True(t, billingRepo.cmds[0].AccountQuotaHasDailyLimit)
		require.True(t, billingRepo.cmds[0].AccountQuotaHasWeeklyLimit)
		require.InDelta(t, 0.015, billingRepo.cmds[0].AccountQuotaCost, 1e-10)

		svc.accountRepo = pbcT02AccountRepoStub{account: acctWithoutLimits}
		receipt.CarryoverID = "agw-carry:cell-01:quota:2"
		require.True(t, svc.settleOneCarryoverReceipt(context.Background(), []int64{30}, 100, receipt))
		require.Len(t, billingRepo.cmds, 2)
		require.False(t, billingRepo.cmds[1].AccountQuotaHasDailyLimit)
		require.False(t, billingRepo.cmds[1].AccountQuotaHasWeeklyLimit)
		require.Zero(t, billingRepo.cmds[1].AccountQuotaCost)
	})

	t.Run("channel_pricing_via_injected_resolver", func(t *testing.T) {
		chOut := 4e-5
		chIn := 3e-6
		chSvc := NewChannelService(nil, nil, nil, nil, nil)
		chSvc.cache.Store(&channelCache{
			pricingByGroupModel: map[channelModelKey]*ChannelModelPricing{
				{groupID: 30, platform: PlatformAnthropic, model: "claude-sonnet-5"}: {
					Models:      []string{"claude-sonnet-5"},
					BillingMode: BillingModeToken,
					InputPrice:  &chIn,
					OutputPrice: &chOut,
				},
			},
			channelByGroupID: map[int64]*Channel{
				30: {ID: 1, Status: StatusActive},
			},
			groupPlatform: map[int64]string{30: PlatformAnthropic},
			loadedAt:      time.Now(),
		})

		billingRepo := &pbcT02CaptureBillingStub{}
		usageRepo := &pbcT02CaptureLogStub{}
		svc := &adminServiceImpl{
			billingService:    billing,
			usageBillingRepo:  billingRepo,
			usageLogRepo:      usageRepo,
			pricingResolver:   NewModelPricingResolver(chSvc, billing),
			carryoverAttrRepo: pbcT02AttrStub{attr: &ToolGatewayCarryoverAttribution{UserID: 10, APIKeyID: 20, GroupID: 30, BillingType: BillingTypeBalance, GroupRateMultiplier: 1.0, AccountRateMultiplier: 1.0}},
		}
		receipt := CarryoverSettlementReceipt{
			CarryoverID:  "agw-carry:cell-01:ch:1",
			SessionID:    "sess-ch",
			Model:        "claude-sonnet-5",
			InputTokens:  1000,
			OutputTokens: 1000,
			ObservedAt:   time.Now().UTC().Format(time.RFC3339),
		}
		require.True(t, svc.settleOneCarryoverReceipt(context.Background(), []int64{30}, 99, receipt))
		require.Len(t, usageRepo.logs, 1)
		// Channel card: 1000*3e-6 + 1000*4e-5 = 0.043.
		require.InDelta(t, 0.043, usageRepo.logs[0].ActualCost, 1e-9)
	})

	t.Run("group_per_request_billing_mode_propagates_to_usage_log", func(t *testing.T) {
		perReq := 0.075
		group := &Group{
			ID:       30,
			Platform: PlatformAnthropic,
			ModelPricing: []ChannelModelPricing{
				{
					Models:          []string{"claude-sonnet-5"},
					BillingMode:     BillingModePerRequest,
					PerRequestPrice: &perReq,
				},
			},
		}
		billingRepo := &pbcT02CaptureBillingStub{}
		usageRepo := &pbcT02CaptureLogStub{}
		svc := &adminServiceImpl{
			billingService:    billing,
			usageBillingRepo:  billingRepo,
			usageLogRepo:      usageRepo,
			groupRepo:         pbcT02GroupRepoStub{group: group},
			pricingResolver:   NewModelPricingResolver(nil, billing),
			carryoverAttrRepo: pbcT02AttrStub{attr: &ToolGatewayCarryoverAttribution{UserID: 10, APIKeyID: 20, GroupID: 30, BillingType: BillingTypeBalance, GroupRateMultiplier: 1.0, AccountRateMultiplier: 1.0}},
		}
		receipt := CarryoverSettlementReceipt{
			CarryoverID:  "agw-carry:cell-01:perreq:1",
			SessionID:    "sess-pr",
			Model:        "claude-sonnet-5",
			InputTokens:  1000,
			OutputTokens: 1000,
			ObservedAt:   time.Now().UTC().Format(time.RFC3339),
		}
		require.True(t, svc.settleOneCarryoverReceipt(context.Background(), []int64{30}, 99, receipt))
		require.Len(t, usageRepo.logs, 1)
		require.InDelta(t, 0.075, usageRepo.logs[0].ActualCost, 1e-9)
		require.NotNil(t, usageRepo.logs[0].BillingMode)
		require.Equal(t, string(BillingModePerRequest), *usageRepo.logs[0].BillingMode)
	})
}
