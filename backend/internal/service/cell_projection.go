package service

import (
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
)

func CellSafeCode(value string) string {
	return cellgateway.SafeCode(value)
}

func (c ToolGatewaySyncCellInput) toCellGateway() cellgateway.NodeSyncCellInput {
	return cellgateway.NodeSyncCellInput{
		ConfigGeneration:         c.ConfigGeneration,
		AccountBindingGeneration: c.AccountBindingGeneration,
		Revision:                 c.Revision,
		ObservedAt:               c.ObservedAt,
		AuthMode:                 c.AuthMode,
		SubscriptionType:         c.SubscriptionType,
		LoginExpiresAt:           c.LoginExpiresAt,
		LoginExpiresSupported:    c.LoginExpiresSupported,
		SubjectHash:              c.SubjectHash,
		IdentityState:            c.IdentityState,
		NodeSchedulable:          c.NodeSchedulable,
		NodeReason:               c.NodeReason,
		UpstreamHealth:           c.UpstreamHealth,
		QuotaSnapshot:            c.QuotaSnapshot,
		ResetCredits:             c.ResetCredits,
		ResetCreditsSummary:      c.ResetCreditsSummary,
		OperationID:              c.OperationID,
		CellID:                   c.CellID,
		Name:                     c.Name,
		APIKey:                   c.APIKey,
		Concurrency:              c.Concurrency,
		MaxScopes:                c.MaxScopes,
		MaxMainSessions:          c.MaxMainSessions,
		Schedulable:              c.Schedulable,
		Reason:                   c.Reason,
		FreshEmptyVolume:         c.FreshEmptyVolume,
		NonResidentialTest:       c.NonResidentialTest,
		HistoryFork:              c.HistoryFork,
		MainOnly:                 c.MainOnly,
		StickyOnlyEnterPercent:   c.StickyOnlyEnterPercent,
		StickyOnlyExitPercent:    c.StickyOnlyExitPercent,
		AllRolesRunning:          c.AllRolesRunning,
		NeedsRecover:             c.NeedsRecover,
		ReadinessLatch:           c.ReadinessLatch,
		RunsUnknown:              c.RunsUnknown,
		UnreconciledCount:        c.UnreconciledCount,
		SafeReconcilableCount:    c.SafeReconcilableCount,
		ActiveRunCount:           c.ActiveRunCount,
		MaxApprovalWaitMS:        c.MaxApprovalWaitMS,
		AutoHealState:            c.AutoHealState,
		AutoHealAttempts:         c.AutoHealAttempts,
		LastAutoHealAt:           c.LastAutoHealAt,
		LastAutoHealError:        c.LastAutoHealError,
		NodeControlCapabilities:  append([]string(nil), c.NodeControlCapabilities...),
		CarryoverReceipts:        append([]cellgateway.CarryoverSettlementReceipt(nil), c.CarryoverReceipts...),
	}
}

func (c ToolGatewaySyncCellInput) Projection() map[string]any {
	return c.toCellGateway().Projection()
}

// CellPublicSnapshot allows documented observation fields. Nested rows receive
// their own allowlist so credentials and account identifiers never enter DTOs.
func CellPublicSnapshot(kind string, raw map[string]any) map[string]any {
	return cellgateway.PublicSnapshot(kind, raw)
}

func (a *Account) CellPublicSnapshot(kind string) map[string]any {
	raw, _ := a.Extra[kind].(map[string]any)
	return CellPublicSnapshot(kind, raw)
}

func (a *Account) CellStateAndReason(now time.Time) (string, string) {
	if a == nil {
		return "available", ""
	}
	return cellgateway.StateAndReason(a.ID, a.Extra, now)
}

// CellLifecycleState includes concurrent restrictions so a change in a
// secondary restriction is audited even while a higher priority one is active.
func CellLifecycleState(extra map[string]any) (state, reason string) {
	return cellgateway.LifecycleState(0, extra, time.Now())
}

// CellManagedExtraKeys are written by node sync and the Cell gateway/control service.
var CellManagedExtraKeys = append([]string(nil), cellgateway.ManagedExtraKeys...)
