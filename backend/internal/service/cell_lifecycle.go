package service

import (
	"encoding/hex"
	"time"
)

// CellNodeSchedulable defaults to true for manually registered and legacy Cells,
// and fails closed whenever the self-heal circuit breaker is open.
func (a *Account) CellNodeSchedulable() bool {
	if a.GetExtraString("auto_heal_state") == "circuit_open" || a.CellNodeReason() == "auto_heal_circuit_open" {
		return false
	}
	enabled, ok := a.Extra["node_schedulable"].(bool)
	return !ok || enabled
}

func (a *Account) CellNodeReason() string {
	if reason := a.GetExtraString("node_reason"); reason != "" {
		return reason
	}
	return a.GetExtraString("sync_reason")
}

func (a *Account) CellRouteAuthFailed() bool {
	failed, _ := a.Extra["route_auth_failed"].(bool)
	return failed
}

// CellAdmits uses active Run evidence recorded by the row-locked Begin.
func (a *Account) CellAdmits(p CellPost, now time.Time) bool {
	return a.CellAdmitsWithGroupLatch(p, now, false)
}

// CellAdmitsWithGroupLatch evaluates row-locked Cell admission including the
// per-(account, group) Redis hysteresis latch tg_sticky:<acc>:<grp>.
// Delegates to cellgateway.CellAccount.Admits as the single source of truth
// while preserving SupportsAccountQuota() && IsQuotaExceeded() via toCellGatewayAccount().
func (a *Account) CellAdmitsWithGroupLatch(p CellPost, now time.Time, wasGroupSticky bool) bool {
	return a.toCellGatewayAccount().Admits(p, now, wasGroupSticky)
}

// CellAdmitsPostWithLatch evaluates the non-cooldown Cell eligibility gate via cellgateway.
func (a *Account) CellAdmitsPostWithLatch(p CellPost, now time.Time, wasGroupSticky bool) bool {
	return a.toCellGatewayAccount().AdmitsPost(p, now, wasGroupSticky)
}

func (a *Account) CellHardCooldown(requestedModel string, now time.Time) bool {
	return a.toCellGatewayAccount().HardCooldown(requestedModel, now)
}

// CellSchedulingThresholdDetail delegates to cellgateway.CellAccount.SchedulingThresholdDetail.
func (a *Account) CellSchedulingThresholdDetail(requestedModel string, now time.Time, platformThreshold int) (bool, time.Time) {
	return a.toCellGatewayAccount().SchedulingThresholdDetail(requestedModel, now, platformThreshold)
}

// CellBaseHardCooldownDetail delegates to cellgateway.CellAccount.BaseHardCooldownDetail.
func (a *Account) CellBaseHardCooldownDetail(requestedModel string, now time.Time) (string, time.Time) {
	return a.toCellGatewayAccount().BaseHardCooldownDetail(requestedModel, now)
}

// CellHardCooldownDetailWithThreshold delegates to cellgateway.CellAccount.HardCooldownDetailWithThreshold.
func (a *Account) CellHardCooldownDetailWithThreshold(requestedModel string, now time.Time, platformThreshold int) (string, time.Time) {
	return a.toCellGatewayAccount().HardCooldownDetailWithThreshold(requestedModel, now, platformThreshold)
}

func (a *Account) CellTargetFingerprint() string {
	digest := cellTarget(a)
	return hex.EncodeToString(digest[:])
}
