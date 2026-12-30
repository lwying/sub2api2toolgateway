//go:build unit

package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

type pbcT02AttrStub struct {
	attr *ToolGatewayCarryoverAttribution
}

func (a pbcT02AttrStub) ResolveCarryoverAttribution(context.Context, []int64, int64, string, time.Time) (*ToolGatewayCarryoverAttribution, error) {
	return a.attr, nil
}

type pbcT02BillingStub struct {
	UsageBillingRepository
	calls int
}

func (b *pbcT02BillingStub) Apply(_ context.Context, _ *UsageBillingCommand) (*UsageBillingApplyResult, error) {
	b.calls++
	return &UsageBillingApplyResult{Applied: b.calls == 1}, nil
}

type pbcT02UsageLogStub struct {
	UsageLogRepository
	failFirst bool
	calls     int
}

func (u *pbcT02UsageLogStub) Create(context.Context, *UsageLog) (bool, error) {
	u.calls++
	if u.failFirst && u.calls == 1 {
		return false, errors.New("transient usage_logs insert error")
	}
	return true, nil
}

func TestPBCT02_UsageLogCreateFailureDoesNotConfirmCarryover(t *testing.T) {
	cfg := &config.Config{}
	pricing := NewPricingService(cfg, nil)
	require.NoError(t, pricing.Initialize())
	billing := NewBillingService(cfg, pricing)

	attr := &ToolGatewayCarryoverAttribution{
		UserID:                10,
		APIKeyID:              20,
		GroupID:               30,
		BillingType:           BillingTypeBalance,
		GroupRateMultiplier:   1.0,
		AccountRateMultiplier: 1.0,
	}
	billingRepo := &pbcT02BillingStub{}
	usageRepo := &pbcT02UsageLogStub{failFirst: true}
	svc := &adminServiceImpl{
		billingService:    billing,
		usageBillingRepo:  billingRepo,
		usageLogRepo:      usageRepo,
		carryoverAttrRepo: pbcT02AttrStub{attr: attr},
	}

	receipt := CarryoverSettlementReceipt{
		CarryoverID:  "agw-carry:cell-01:abc:1",
		SessionID:    "sess-1",
		Model:        "claude-sonnet-5",
		OutputTokens: 1000,
		ObservedAt:   time.Now().UTC().Format(time.RFC3339),
	}

	// First attempt: Apply succeeds, usage_logs.Create fails -> MUST return false so Cell retries.
	require.False(t, svc.settleOneCarryoverReceipt(context.Background(), []int64{30}, 99, receipt))
	// Second attempt: Apply is idempotent (Applied=false), usage_logs.Create succeeds -> confirmed true.
	require.True(t, svc.settleOneCarryoverReceipt(context.Background(), []int64{30}, 99, receipt))
	require.Equal(t, 2, billingRepo.calls)
	require.Equal(t, 2, usageRepo.calls)
}
