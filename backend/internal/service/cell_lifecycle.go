package service

import (
	"encoding/hex"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
)

// CellNodeSchedulable defaults to true for manually registered and legacy Cells.
func (a *Account) CellNodeSchedulable() bool {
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

func serviceCellPostToCellGateway(p CellPost) cellgateway.CellPost {
	return cellgateway.CellPost{
		Model:                          p.Model,
		ToolResult:                     p.ToolResult,
		ToolWait:                       p.ToolWait,
		PenetratesHardCooldown:         p.PenetratesHardCooldown,
		Continuation:                   p.Continuation,
		HistoryForkSeed:                p.HistoryForkSeed,
		Key:                            cellgateway.SessionKey{Group: p.Key.Group, User: p.Key.User, ID: p.Key.ID},
		Account:                        p.Account,
		Target:                         p.Target,
		Fence:                          p.Fence,
		CountOnly:                      p.CountOnly,
		New:                            p.New,
		SideRequest:                    p.SideRequest,
		SubScope:                       p.SubScope,
		CreatedHold:                    p.CreatedHold,
		StickyPolicy:                   p.StickyPolicy,
		PlatformSchedulingThreshold:    p.PlatformSchedulingThreshold,
		PlatformSchedulingThresholdSet: p.PlatformSchedulingThresholdSet,
		ClientEcosystem: cellgateway.ClientEcosystem{
			OS:      cellgateway.ClientOS(p.ClientEcosystem.OS),
			Surface: cellgateway.ClientSurface(p.ClientEcosystem.Surface),
		},
	}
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
	return a.toCellGatewayAccount().Admits(serviceCellPostToCellGateway(p), now, wasGroupSticky)
}

// CellAdmitsPostWithLatch evaluates the non-cooldown Cell eligibility gate via cellgateway.
func (a *Account) CellAdmitsPostWithLatch(p CellPost, now time.Time, wasGroupSticky bool) bool {
	return a.toCellGatewayAccount().AdmitsPost(serviceCellPostToCellGateway(p), now, wasGroupSticky)
}

func (a *Account) CellHardCooldown(requestedModel string, now time.Time) bool {
	return a.toCellGatewayAccount().HardCooldown(requestedModel, now)
}

// CellHardCooldownDetailWithThreshold delegates to cellgateway.CellAccount.HardCooldownDetailWithThreshold.
func (a *Account) CellHardCooldownDetailWithThreshold(requestedModel string, now time.Time, platformThreshold int) (string, time.Time) {
	return a.toCellGatewayAccount().HardCooldownDetailWithThreshold(requestedModel, now, platformThreshold)
}

func (a *Account) CellTargetFingerprint() string {
	digest := cellTarget(a)
	return hex.EncodeToString(digest[:])
}
