package service

import (
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

func CellSafeCode(value string) string {
	value = strings.TrimSpace(value)
	if value == "" || !utf8.ValidString(value) || utf8.RuneCountInString(value) > 128 {
		return ""
	}
	for _, r := range value {
		if unicode.IsControl(r) || unicode.Is(unicode.Zl, r) || unicode.Is(unicode.Zp, r) || r == '<' || r == '>' {
			return ""
		}
	}
	return value
}

func (c ToolGatewaySyncCellInput) Projection() map[string]any {
	patch := make(map[string]any)
	for key, value := range map[string]int64{"config_generation": c.ConfigGeneration, "account_binding_generation": c.AccountBindingGeneration, "revision": c.Revision} {
		if value > 0 {
			patch[key] = value
		}
	}
	if c.ObservedAt != "" {
		patch["observed_at"] = c.ObservedAt
	}
	if c.NodeSchedulable != nil {
		patch["node_schedulable"] = *c.NodeSchedulable
	} else if c.Schedulable != nil {
		patch["node_schedulable"] = *c.Schedulable
	}
	if c.NodeReason != nil {
		patch["node_reason"] = CellSafeCode(*c.NodeReason)
		patch["sync_reason"] = patch["node_reason"]
	} else if c.Schedulable != nil || c.Reason != "" {
		patch["node_reason"] = CellSafeCode(c.Reason)
		patch["sync_reason"] = patch["node_reason"]
	}
	for key, value := range map[string]*string{"auth_mode": c.AuthMode, "subscription_type": c.SubscriptionType, "login_expires_at": c.LoginExpiresAt, "subject_hash": c.SubjectHash, "identity_state": c.IdentityState} {
		if value != nil {
			safe := CellSafeCode(*value)
			if key == "subject_hash" {
				if normalized := NormalizeCellSubjectHash(safe); normalized != "" {
					safe = normalized
				}
			}
			patch[key] = safe
		}
	}
	if c.NonResidentialTest != nil {
		patch["non_residential_test"] = *c.NonResidentialTest
	}
	if c.StickyOnlyEnterPercent != nil {
		patch["sticky_only_enter_percent"] = *c.StickyOnlyEnterPercent
	}
	if c.StickyOnlyExitPercent != nil {
		patch["sticky_only_exit_percent"] = *c.StickyOnlyExitPercent
	}
	if c.LoginExpiresSupported != nil {
		patch["login_expires_supported"] = *c.LoginExpiresSupported
		if !*c.LoginExpiresSupported && c.LoginExpiresAt == nil {
			patch["login_expires_at"] = nil
		}
	}
	if c.ResetCredits == nil {
		c.ResetCredits = c.ResetCreditsSummary
	}
	for key, value := range map[string]map[string]any{"upstream_health": c.UpstreamHealth, "quota_snapshot": c.QuotaSnapshot, "reset_credits": c.ResetCredits} {
		if value != nil {
			patch[key] = CellPublicSnapshot(key, value)
		}
	}
	return patch
}

// CellPublicSnapshot allows documented observation fields. Nested rows receive
// their own allowlist so credentials and account identifiers never enter DTOs.
func CellPublicSnapshot(kind string, raw map[string]any) map[string]any {
	if raw == nil {
		return nil
	}
	var fields []string
	switch kind {
	case "upstream_health":
		fields = []string{"state", "sticky_only", "until", "reason_code", "identity_state", "consecutive_529", "consecutive_5xx", "updated_at"}
	case "quota_snapshot":
		fields = []string{"subscription_type", "account_binding_generation", "login_expires_at", "login_expires_supported", "cli_usage_supported", "observed_at"}
	case "reset_credits":
		fields = []string{"enabled", "state", "held_count", "available_count", "cooldown_until", "weekly_resets_at", "fetched_at", "degraded_reason"}
	}
	out := cellScalarFields(raw, fields)
	switch kind {
	case "upstream_health":
		if models, ok := raw["model_cooldowns"].(map[string]any); ok {
			safe := make(map[string]any)
			for name, value := range models {
				if row, ok := value.(map[string]any); ok && CellSafeCode(name) != "" {
					safe[name] = cellScalarFields(row, []string{"state", "until", "reason_code"})
				}
			}
			out["model_cooldowns"] = safe
		}
	case "quota_snapshot":
		cellProjectRows(out, raw, "windows", []string{"kind", "scope", "utilization", "status", "resets_at", "observed_at", "freshness", "source"})
		if cap, ok := raw["capability"].(map[string]any); ok {
			out["capability"] = cellScalarFields(cap, []string{"cli_usage_supported", "login_expires_supported"})
		}
	case "reset_credits":
		cellProjectRows(out, raw, "credits", []string{"label", "state", "type", "kind", "status", "redeemable", "resets_left", "starts_at", "earned_at", "expires_at", "available_at", "cooldown_until"})
	}
	return out
}

func cellScalarFields(raw map[string]any, fields []string) map[string]any {
	out := make(map[string]any)
	for _, key := range fields {
		switch value := raw[key].(type) {
		case string:
			out[key] = CellSafeCode(value)
		case map[string]any, []any:
		default:
			if value, ok := raw[key]; ok {
				out[key] = value
			}
		}
	}
	return out
}

func cellProjectRows(out, raw map[string]any, key string, fields []string) {
	if rows, ok := raw[key].([]any); ok {
		safe := make([]any, 0, len(rows))
		for _, value := range rows {
			if row, ok := value.(map[string]any); ok {
				projection := cellScalarFields(row, fields)
				if key == "credits" {
					for _, name := range []string{"clears", "blocking"} {
						if codes, ok := row[name].([]any); ok {
							values := make([]string, 0, len(codes))
							for _, code := range codes {
								if value, ok := code.(string); ok && CellSafeCode(value) != "" {
									values = append(values, value)
								}
							}
							projection[name] = values
						}
					}
				}
				safe = append(safe, projection)
			}
		}
		out[key] = safe
	}
}

func (a *Account) CellPublicSnapshot(kind string) map[string]any {
	raw, _ := a.Extra[kind].(map[string]any)
	return CellPublicSnapshot(kind, raw)
}

func (a *Account) CellStateAndReason(now time.Time) (string, string) {
	if a.CellRouteAuthFailed() {
		return "route_auth_failed", "cell_key"
	}
	if a.CellDuplicateSubjectConflict() {
		return "duplicate_subject", CellDuplicateSubjectReason
	}
	if a.CellNonResidentialTestBlocked() {
		return "node_unschedulable", CellNonResidentialTestProdReason
	}
	identity := a.cellIdentityState()
	switch identity {
	case "identity_changed", "duplicate_subject", "signed_out":
		return identity, identity
	}
	health, _ := a.Extra["upstream_health"].(map[string]any)
	reason, _ := health["reason_code"].(string)
	switch {
	case health["state"] == "action_required":
		return "action_required", CellSafeCode(reason)
	case cellCooldown(health, now):
		return "cooldown", CellSafeCode(reason)
	case !a.CellNodeSchedulable():
		return "node_unschedulable", CellSafeCode(a.CellNodeReason())
	case a.CellStickyOnly(now, nil):
		return "sticky_only", "sticky_only"
	}
	return "available", ""
}

// CellLifecycleState includes concurrent restrictions so a change in a
// secondary restriction is audited even while a higher priority one is active.
func CellLifecycleState(extra map[string]any) (state, reason string) {
	a := Account{Extra: extra}
	now := time.Now()
	state, reason = a.CellStateAndReason(now)
	health, _ := extra["upstream_health"].(map[string]any)
	if value, _ := health["state"].(string); value == "cooldown" || value == "action_required" {
		if state != value {
			state += "+" + value
		}
	}
	if !a.CellNodeSchedulable() && state != "node_unschedulable" {
		state += "+node_unschedulable"
		reason = CellSafeCode(a.CellNodeReason())
	}
	if a.CellStickyOnly(now, nil) && state != "sticky_only" {
		state += "+sticky_only"
	}
	models, _ := health["model_cooldowns"].(map[string]any)
	var cooling []string
	for name, value := range models {
		model, _ := value.(map[string]any)
		if CellSafeCode(name) != "" && cellCooldown(model, now) {
			cooling = append(cooling, name)
		}
	}
	if len(cooling) > 0 {
		sort.Strings(cooling)
		if state == "available" {
			state = "model_cooldown"
		} else {
			state += "+model_cooldown"
		}
		if reason != "" {
			reason += " "
		}
		reason += strings.Join(cooling, ",")
	}
	return state, reason
}

// CellManagedExtraKeys are written by node sync and the Cell gateway/control service.
var CellManagedExtraKeys = []string{
	"node_schedulable", "node_reason", "sync_reason", "config_generation", "account_binding_generation",
	"revision", "observed_at", "auth_mode", "subscription_type", "login_expires_at", "login_expires_supported",
	"subject_hash", "identity_state", "upstream_health", "quota_snapshot", "reset_credits",
	"route_auth_failed", "route_auth_failed_at", "state_transitions",
	"non_residential_test", "non_residential_test_blocked",
	"duplicate_subject_conflict", "duplicate_subject_conflict_at", "duplicate_subject_conflict_reason",
	"sticky_only_active",
}
