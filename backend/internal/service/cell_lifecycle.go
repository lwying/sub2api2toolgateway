package service

import (
	"context"
	"encoding/hex"
	"strings"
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

func cellCooldown(health map[string]any, now time.Time) bool {
	if health["state"] != "cooldown" && health["state"] != "rate_limited" && health["state"] != "overloaded" {
		return false
	}
	raw, _ := health["until"].(string)
	until, err := time.Parse(time.RFC3339Nano, raw)
	return err != nil || now.Before(until)
}

// CellAdmits uses active Run evidence recorded by the row-locked Begin.
func (a *Account) CellAdmits(p CellPost, now time.Time) bool {
	return a.CellAdmitsWithGroupLatch(p, now, false)
}

// CellAdmitsWithGroupLatch evaluates row-locked Cell admission including the
// per-(account, group) Redis hysteresis latch tg_sticky:<acc>:<grp>.
func (a *Account) CellAdmitsWithGroupLatch(p CellPost, now time.Time, wasGroupSticky bool) bool {
	return a.cellAdmitsPostWithLatch(p, now, wasGroupSticky) &&
		(p.PenetratesHardCooldown || (a.CellNodeSchedulable() && !a.CellHardCooldown(p.Model, now)))
}

func (a *Account) cellAdmitsPostWithLatch(p CellPost, now time.Time, wasGroupSticky bool) bool {
	if !a.IsToolGateway() || !a.IsActive() || !a.Schedulable || a.CellRouteAuthFailed() ||
		(a.AutoPauseOnExpired && a.ExpiresAt != nil && !now.Before(*a.ExpiresAt)) {
		return false
	}
	if !a.CellNodeSchedulable() && (!p.canCheckCooldownException() || !IsCellContinuationSyncReasonAllowed(a.CellNodeReason())) {
		return false
	}
	if a.CellDuplicateSubjectConflict() || a.CellNonResidentialTestBlocked() {
		return false
	}
	health, _ := a.Extra["upstream_health"].(map[string]any)
	identity := a.cellIdentityState()
	switch identity {
	case "identity_changed", "duplicate_subject", "signed_out":
		return false
	}
	if health["state"] == "action_required" || a.TempUnschedulableUntil != nil && now.Before(*a.TempUnschedulableUntil) {
		return false
	}
	if p.New && p.HistoryForkSeed && !cellgateway.SupportsHistoryForkExtra(a.Extra) {
		return false
	}
	if p.New && a.CellStickyOnlyForGroup(now, p.StickyPolicy, wasGroupSticky) {
		return false
	}
	if a.SupportsAccountQuota() && a.IsQuotaExceeded() {
		return false
	}
	return true
}

func (a *Account) CellHardCooldown(requestedModel string, now time.Time) bool {
	state, _ := a.cellHardCooldown(requestedModel, now)
	return state != ""
}

func (a *Account) cellHardCooldown(requestedModel string, now time.Time) (string, time.Time) {
	health, _ := a.Extra["upstream_health"].(map[string]any)
	models, _ := health["model_cooldowns"].(map[string]any)
	model, _ := models[requestedModel].(map[string]any)
	family, _ := models[cellModelFamily(requestedModel)].(map[string]any)
	for _, cooldown := range []map[string]any{health, model, family} {
		if cellCooldown(cooldown, now) {
			raw, _ := cooldown["until"].(string)
			until, _ := time.Parse(time.RFC3339Nano, raw)
			state, _ := cooldown["state"].(string)
			reason, _ := cooldown["reason_code"].(string)
			if state == "cooldown" {
				switch reason {
				case "rate_limit", "rate_limited":
					state = "rate_limited"
				case "overloaded":
					state = "overloaded"
				}
			}
			return state, until
		}
	}
	if hasNonEmptyMapValue(a.Extra, modelRateLimitsKey) {
		for _, key := range a.modelRateLimitKeysForRequest(context.Background(), requestedModel) {
			if reset := a.modelRateLimitResetAt(key); reset != nil && now.Before(*reset) {
				return "rate_limited", *reset
			}
		}
	}
	if a.RateLimitResetAt != nil && now.Before(*a.RateLimitResetAt) {
		return "rate_limited", *a.RateLimitResetAt
	}
	if a.OverloadUntil != nil && now.Before(*a.OverloadUntil) {
		return "overloaded", *a.OverloadUntil
	}
	return "", time.Time{}
}

func cellModelFamily(model string) string {
	model = strings.ToLower(model)
	for _, family := range []string{"opus", "sonnet", "haiku"} {
		if strings.Contains(model, family) {
			return family
		}
	}
	return ""
}

func (a *Account) CellTargetFingerprint() string {
	digest := cellTarget(a)
	return hex.EncodeToString(digest[:])
}
