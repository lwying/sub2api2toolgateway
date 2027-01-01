package service

import (
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
)

func CellSafeCode(value string) string {
	return cellgateway.SafeCode(value)
}

func (c ToolGatewaySyncCellInput) toCellGateway() cellgateway.NodeSyncCellInput {
	out := cellgateway.NodeSyncCellInput{
		ConfigGeneration:         c.ConfigGeneration,
		AccountBindingGeneration: c.AccountBindingGeneration,
		Revision:                 c.Revision,
		ObservedAt:               c.ObservedAt,
		AuthMode:                 c.AuthMode,
		SubscriptionType:         c.SubscriptionType,
		SubscriptionTier:         c.SubscriptionTier,
		Note:                     c.Note,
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
		EgressFingerprint:        c.EgressFingerprint,
		EgressCorrelation:        c.EgressCorrelation,
		CarryoverReceipts:        append([]cellgateway.CarryoverSettlementReceipt(nil), c.CarryoverReceipts...),
	}
	out.SetHealthTelemetry(c.CellHealthTelemetry)
	return out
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
	return cellgateway.StateAndReasonWithConcurrency(a.ID, a.Extra, a.CellEffectiveMaxMainSessions(), now)
}

// CellLifecycleState includes concurrent restrictions so a change in a
// secondary restriction is audited even while a higher priority one is active.
func CellLifecycleState(extra map[string]any) (state, reason string) {
	return CellLifecycleStateWithConcurrency(extra, 0)
}

// CellLifecycleStateWithConcurrency evaluates intrinsic Cell lifecycle state using
// concurrency as maxMainFallback for legacy subscription_type="max" tier inference.
func CellLifecycleStateWithConcurrency(extra map[string]any, concurrency int) (state, reason string) {
	return cellgateway.LifecycleStateWithConcurrency(0, extra, concurrency, time.Now())
}

// CellManagedExtraKeys are written by node sync and the Cell gateway/control service.
var CellManagedExtraKeys = append([]string(nil), cellgateway.ManagedExtraKeys...)

// CellEffectiveMaxMainSessions returns extra["max_main_sessions"] when positive,
// falling back to Account.Concurrency.
func (a *Account) CellEffectiveMaxMainSessions() int {
	if a == nil {
		return 0
	}
	if maxMain := int(cellgateway.ExtraInt64(a.Extra, "max_main_sessions")); maxMain > 0 {
		return maxMain
	}
	if a.Concurrency > 0 {
		return a.Concurrency
	}
	return 0
}

// CellDetectedSubscriptionTier returns the validated node-detected subscription tier.
func (a *Account) CellDetectedSubscriptionTier() string {
	if a == nil {
		return ""
	}
	return cellgateway.DetectedCellSubscriptionTier(a.Extra)
}

// CellAdminSubscriptionTier returns the validated admin override subscription tier.
func (a *Account) CellAdminSubscriptionTier() string {
	if a == nil {
		return ""
	}
	return cellgateway.AdminOverrideCellSubscriptionTier(a.Extra)
}

// CellEffectiveSubscriptionTier computes the authoritative effective subscription tier.
func (a *Account) CellEffectiveSubscriptionTier() string {
	if a == nil {
		return ""
	}
	return cellgateway.ResolveCellSubscriptionTier(a.Extra, a.CellEffectiveMaxMainSessions())
}

// CellNote returns the sanitized node-synced cell_note from extra.
func (a *Account) CellNote() string {
	if a == nil {
		return ""
	}
	return cellgateway.SanitizeCellNote(a.GetExtraString(cellgateway.CellNoteExtraKey))
}

// ValidateAndNormalizeCellAdminSubscriptionTierFull validates extra["admin_subscription_tier"]
// on full extra writes (CreateAccount / UpdateAccount).
func ValidateAndNormalizeCellAdminSubscriptionTierFull(extra map[string]any) error {
	return cellgateway.ValidateAndNormalizeAdminSubscriptionTierFull(extra)
}

// ValidateAndNormalizeCellAdminSubscriptionTierPatch validates updates["admin_subscription_tier"]
// on incremental extra writes (UpdateAccountExtra / BulkUpdateAccounts).
func ValidateAndNormalizeCellAdminSubscriptionTierPatch(updates map[string]any) error {
	return cellgateway.ValidateAndNormalizeAdminSubscriptionTierPatch(updates)
}
