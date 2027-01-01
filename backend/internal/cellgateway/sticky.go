package cellgateway

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

const (
	DefaultStickyEnterPercent = 85.0
	MinStickyEnterPercent     = 50.0
	MaxStickyEnterPercent     = 100.0
	MaxGroupStickyEnterBound  = 100.0

	DefaultStickyExitPercent = 75.0
	MinStickyExitPercent     = 0.0

	Max5xDefaultStickyEnterPercent  = 90.0
	Max5xDefaultStickyExitPercent   = 82.0
	Max20xDefaultStickyEnterPercent = 93.0
	Max20xDefaultStickyExitPercent  = 88.0

	StickyResetJitterMin = 60 * time.Second
	StickyResetJitterMax = 300 * time.Second

	StickyLatchMinTTL = 5 * time.Minute

	StickyOverrideSourceExtraKey = "sticky_only_override_source"
	StickyOverrideSourceAdmin    = "admin"

	AdminStickyEnterExtraKey       = "sticky_only_enter_percent"
	AdminStickyExitExtraKey        = "sticky_only_exit_percent"
	LegacyAdminStickyEnterExtraKey = "sticky_enter_percent"
	LegacyAdminStickyExitExtraKey  = "sticky_exit_percent"

	NodeStickyEnterExtraKey = "node_sticky_only_enter_percent"
	NodeStickyExitExtraKey  = "node_sticky_only_exit_percent"

	DuplicateSubjectReason                = "duplicate_subject_fingerprint"
	NonResidentialTestProdReason          = "non_residential_test_in_prod_group"
	SettingKeyGroupStickyPolicies         = "tool_gateway_group_sticky_policies"
	SettingKeyAccountSchedulingThresholds = "account_scheduling_thresholds"

	accountSchedulingThresholdCredentialKey = "account_scheduling_threshold"
	defaultSchedulingThresholdCooldown      = 5 * time.Minute
)

// StickyPolicy configures the Sticky-only utilization enter and hysteresis exit thresholds.
type StickyPolicy struct {
	EnterPercent float64 `json:"enter_percent"`
	ExitPercent  float64 `json:"exit_percent"`
}

// DefaultStickyPolicy returns the baseline 85% / 75% Sticky-only thresholds.
func DefaultStickyPolicy() StickyPolicy {
	return StickyPolicy{
		EnterPercent: DefaultStickyEnterPercent,
		ExitPercent:  DefaultStickyExitPercent,
	}
}

// DefaultStickyPolicyForTier returns the tier-aware unoverridden default Sticky-only thresholds
// (pro: 85/75, max_5x: 90/82, max_20x: 93/88).
func DefaultStickyPolicyForTier(tier string) StickyPolicy {
	switch NormalizeCellSubscriptionTier(tier) {
	case SubscriptionTierMax5x:
		return StickyPolicy{
			EnterPercent: Max5xDefaultStickyEnterPercent,
			ExitPercent:  Max5xDefaultStickyExitPercent,
		}
	case SubscriptionTierMax20x:
		return StickyPolicy{
			EnterPercent: Max20xDefaultStickyEnterPercent,
			ExitPercent:  Max20xDefaultStickyExitPercent,
		}
	default:
		return DefaultStickyPolicy()
	}
}

// DefaultStickyPolicyForAccount returns the tier-aware unoverridden default Sticky-only policy
// strictly for login Cells (auth_mode == "login"), using maxMainFallback (e.g. Account.Concurrency)
// when extra["max_main_sessions"] is unset. Env and unset auth_mode Cells always use 85% / 75%.
func DefaultStickyPolicyForAccount(extra map[string]any, maxMainFallback int) StickyPolicy {
	if len(extra) == 0 {
		return DefaultStickyPolicy()
	}
	authMode, _ := extra["auth_mode"].(string)
	if !strings.EqualFold(strings.TrimSpace(authMode), "login") {
		return DefaultStickyPolicy()
	}
	return DefaultStickyPolicyForTier(ResolveCellSubscriptionTier(extra, maxMainFallback))
}

// DefaultStickyPolicyForExtra returns the tier-aware unoverridden default Sticky-only policy
// strictly for login Cells (auth_mode == "login") with 0 maxMainFallback; env and unset
// auth_mode Cells always use the baseline 85% / 75% policy.
func DefaultStickyPolicyForExtra(extra map[string]any) StickyPolicy {
	return DefaultStickyPolicyForAccount(extra, 0)
}

func defaultStickyExitForEnter(enter float64) float64 {
	if enter <= 0 {
		return 0
	}
	if enter > DefaultStickyExitPercent {
		return DefaultStickyExitPercent
	}
	return math.Max(0, enter-10.0)
}

func applyStickyEnter(policy StickyPolicy, enter float64) StickyPolicy {
	return applyExplicitStickyEnter(policy, enter, true)
}

func applyExplicitStickyEnter(policy StickyPolicy, enter float64, exitIsExplicit bool) StickyPolicy {
	prevEnter := policy.EnterPercent
	policy.EnterPercent = enter
	if enter == 0 {
		policy.ExitPercent = 0
		return policy
	}
	if !exitIsExplicit || prevEnter == 0 || !isValidStickyExit(policy.ExitPercent, enter) {
		policy.ExitPercent = defaultStickyExitForEnter(enter)
	}
	return policy
}

func isValidPhysicalStickyEnter(v float64) bool {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return false
	}
	return v == 0 || (v >= MinStickyEnterPercent && v <= MaxStickyEnterPercent)
}

func isValidGroupStickyEnter(v float64) bool {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return false
	}
	return v == 0 || (v >= MinStickyEnterPercent && v <= MaxGroupStickyEnterBound)
}

func isValidStickyExit(v, enter float64) bool {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return false
	}
	if enter == 0 {
		return v == 0
	}
	return v >= MinStickyExitPercent && v < enter
}

// ValidateStickyThresholds validates physical node or admin account Sticky-only overrides
// (0 = disabled, or enter in [50, 100] with 0 <= exit < enter).
func ValidateStickyThresholds(enter, exit *float64) error {
	effectiveEnter := DefaultStickyEnterPercent
	if enter != nil {
		if !isValidPhysicalStickyEnter(*enter) {
			return infraerrors.BadRequest(
				"INVALID_CELL_STICKY_THRESHOLD",
				fmt.Sprintf("sticky_only_enter_percent must be 0 (disabled) or between %.0f and %.0f", MinStickyEnterPercent, MaxStickyEnterPercent),
			)
		}
		effectiveEnter = *enter
	}
	if effectiveEnter == 0 {
		if exit != nil && (math.IsNaN(*exit) || math.IsInf(*exit, 0) || *exit != 0) {
			return infraerrors.BadRequest(
				"INVALID_CELL_STICKY_THRESHOLD",
				"sticky_only_exit_percent must be 0 or omitted when sticky_only_enter_percent is 0",
			)
		}
		return nil
	}
	if exit != nil {
		if !isValidStickyExit(*exit, effectiveEnter) {
			return infraerrors.BadRequest(
				"INVALID_CELL_STICKY_THRESHOLD",
				fmt.Sprintf("sticky_only_exit_percent must be >= %.0f and < %.0f", MinStickyExitPercent, effectiveEnter),
			)
		}
	}
	return nil
}

// InheritBatchStickyThresholds resolves effective per-cell Sticky-only thresholds from
// optional cell overrides and batch defaults, normalizing (0, nil) -> (0, 0).
// Returned pointers are always fresh copies and never alias any input pointer.
func InheritBatchStickyThresholds(cellEnter, cellExit, batchEnter, batchExit *float64) (*float64, *float64) {
	cellSetEnter := cellEnter != nil
	var enter, exit *float64
	if cellSetEnter {
		v := *cellEnter
		enter = &v
	} else if batchEnter != nil {
		v := *batchEnter
		enter = &v
	}
	if cellExit != nil {
		v := *cellExit
		exit = &v
	} else if enter != nil && *enter == 0 {
		zero := 0.0
		exit = &zero
	} else if !cellSetEnter && batchExit != nil {
		v := *batchExit
		exit = &v
	}
	return enter, exit
}

// ValidateAdminStickyExtraUpdates validates optional Sticky-only keys in an admin account extra map.
func ValidateAdminStickyExtraUpdates(extra map[string]any) error {
	if len(extra) == 0 {
		return nil
	}
	var enterPtr, exitPtr *float64
	for _, key := range []string{AdminStickyEnterExtraKey, LegacyAdminStickyEnterExtraKey} {
		if raw, exists := extra[key]; exists && raw != nil {
			v, ok := ToFloat64(raw)
			if !ok {
				return infraerrors.BadRequest("INVALID_CELL_STICKY_THRESHOLD", key+" must be a valid number")
			}
			enterPtr = &v
		}
	}
	for _, key := range []string{AdminStickyExitExtraKey, LegacyAdminStickyExitExtraKey} {
		if raw, exists := extra[key]; exists && raw != nil {
			v, ok := ToFloat64(raw)
			if !ok {
				return infraerrors.BadRequest("INVALID_CELL_STICKY_THRESHOLD", key+" must be a valid number")
			}
			exitPtr = &v
		}
	}
	return ValidateStickyThresholds(enterPtr, exitPtr)
}

// StampAdminStickyOverrideFull stamps sticky_only_override_source="admin" when an admin
// full-extra payload (CreateAccount / UpdateAccount) sets sticky_only_*, or removes the
// stamp when no admin sticky override keys are present.
func StampAdminStickyOverrideFull(extra map[string]any) {
	if len(extra) == 0 {
		return
	}
	if hasAnyStickyValue(extra) {
		extra[StickyOverrideSourceExtraKey] = StickyOverrideSourceAdmin
		return
	}
	delete(extra, StickyOverrideSourceExtraKey)
}

// StampAdminStickyOverridePatch stamps sticky_only_override_source="admin" on incremental
// admin extra updates (UpdateAccountExtra / BulkUpdateAccounts) when setting sticky_only_*,
// or clears the stamp to nil when clearing all remaining admin sticky override keys.
func StampAdminStickyOverridePatch(existingExtra, updates map[string]any) {
	if len(updates) == 0 {
		return
	}
	delete(updates, StickyOverrideSourceExtraKey)
	if hasAnyStickyValue(updates) {
		updates[StickyOverrideSourceExtraKey] = StickyOverrideSourceAdmin
		return
	}
	touched := false
	for _, k := range []string{AdminStickyEnterExtraKey, LegacyAdminStickyEnterExtraKey, AdminStickyExitExtraKey, LegacyAdminStickyExitExtraKey} {
		if _, exists := updates[k]; exists {
			touched = true
			break
		}
	}
	if !touched {
		return
	}
	merged := make(map[string]any, len(existingExtra)+len(updates))
	for k, v := range existingExtra {
		merged[k] = v
	}
	for k, v := range updates {
		if v == nil {
			delete(merged, k)
		} else {
			merged[k] = v
		}
	}
	if !hasAnyStickyValue(merged) {
		updates[StickyOverrideSourceExtraKey] = nil
	}
}

func hasAnyStickyValue(m map[string]any) bool {
	for _, k := range []string{AdminStickyEnterExtraKey, LegacyAdminStickyEnterExtraKey, AdminStickyExitExtraKey, LegacyAdminStickyExitExtraKey} {
		if v, ok := m[k]; ok && v != nil {
			if _, okNum := ToFloat64(v); okNum {
				return true
			}
		}
	}
	return false
}

// MigrateLegacyStickyExtra migrates pre-upgrade unstamped node-synced sticky_only_* keys
// into node_sticky_only_* and deletes the legacy keys so they never shadow group policies.
// Explicit admin overrides (sticky_only_override_source == "admin") are preserved untouched.
func MigrateLegacyStickyExtra(extra map[string]any) bool {
	if len(extra) == 0 || HasAdminStickyOverride(extra) {
		return false
	}
	migrated := false
	if v, ok := ExtraFloat(extra, AdminStickyEnterExtraKey, LegacyAdminStickyEnterExtraKey); ok {
		if _, hasNode := ExtraFloat(extra, NodeStickyEnterExtraKey); !hasNode {
			extra[NodeStickyEnterExtraKey] = v
		}
		delete(extra, AdminStickyEnterExtraKey)
		delete(extra, LegacyAdminStickyEnterExtraKey)
		migrated = true
	} else {
		for _, k := range []string{AdminStickyEnterExtraKey, LegacyAdminStickyEnterExtraKey} {
			if _, exists := extra[k]; exists {
				delete(extra, k)
				migrated = true
			}
		}
	}
	if v, ok := ExtraFloat(extra, AdminStickyExitExtraKey, LegacyAdminStickyExitExtraKey); ok {
		if _, hasNode := ExtraFloat(extra, NodeStickyExitExtraKey); !hasNode {
			extra[NodeStickyExitExtraKey] = v
		}
		delete(extra, AdminStickyExitExtraKey)
		delete(extra, LegacyAdminStickyExitExtraKey)
		migrated = true
	} else {
		for _, k := range []string{AdminStickyExitExtraKey, LegacyAdminStickyExitExtraKey} {
			if _, exists := extra[k]; exists {
				delete(extra, k)
				migrated = true
			}
		}
	}
	return migrated
}

// HasAdminStickyOverride reports whether extra carries an explicit admin-authored sticky override.
func HasAdminStickyOverride(extra map[string]any) bool {
	if len(extra) == 0 {
		return false
	}
	src, _ := extra[StickyOverrideSourceExtraKey].(string)
	return strings.TrimSpace(src) == StickyOverrideSourceAdmin
}

func resolveNodeStickyValues(extra map[string]any, maxMainFallback int) (enter float64, hasEnter bool, exit float64, hasExit bool) {
	if v, ok := ExtraFloat(extra, NodeStickyEnterExtraKey); ok && isValidPhysicalStickyEnter(v) {
		enter, hasEnter = v, true
	} else if !HasAdminStickyOverride(extra) {
		if v, ok := ExtraFloat(extra, AdminStickyEnterExtraKey, LegacyAdminStickyEnterExtraKey); ok && isValidPhysicalStickyEnter(v) {
			enter, hasEnter = v, true
		}
	}

	effEnterForExit := DefaultStickyPolicyForAccount(extra, maxMainFallback).EnterPercent
	if hasEnter {
		effEnterForExit = enter
	}
	if v, ok := ExtraFloat(extra, NodeStickyExitExtraKey); ok && isValidStickyExit(v, effEnterForExit) {
		exit, hasExit = v, true
	} else if !HasAdminStickyOverride(extra) {
		if v, ok := ExtraFloat(extra, AdminStickyExitExtraKey, LegacyAdminStickyExitExtraKey); ok && isValidStickyExit(v, effEnterForExit) {
			exit, hasExit = v, true
		}
	}
	return enter, hasEnter, exit, hasExit
}

func applyAdminStickyOverride(policy StickyPolicy, extra map[string]any, exitIsExplicit bool) StickyPolicy {
	if !HasAdminStickyOverride(extra) {
		return policy
	}
	if enter, ok := ExtraFloat(extra, AdminStickyEnterExtraKey, LegacyAdminStickyEnterExtraKey); ok && isValidPhysicalStickyEnter(enter) {
		policy = applyExplicitStickyEnter(policy, enter, exitIsExplicit)
	}
	if exit, ok := ExtraFloat(extra, AdminStickyExitExtraKey, LegacyAdminStickyExitExtraKey); ok && isValidStickyExit(exit, policy.EnterPercent) {
		policy.ExitPercent = exit
	}
	return policy
}

func resolvePhysicalNodeStickyPolicyState(extra map[string]any, maxMainFallback int) (StickyPolicy, bool) {
	policy := DefaultStickyPolicyForAccount(extra, maxMainFallback)
	exitIsExplicit := false
	enter, hasEnter, exit, hasExit := resolveNodeStickyValues(extra, maxMainFallback)
	if hasEnter {
		policy = applyExplicitStickyEnter(policy, enter, false)
	}
	if hasExit && isValidStickyExit(exit, policy.EnterPercent) {
		policy.ExitPercent = exit
		exitIsExplicit = true
	}
	return policy, exitIsExplicit
}

// ResolvePhysicalNodeStickyPolicyWithConcurrency resolves the physical Cell's own baseline threshold
// (node_sticky_only_* or legacy unstamped sticky_only_* > tier-aware login default > 85/75),
// using maxMainFallback (e.g. Account.Concurrency) for legacy subscription_type="max" tier inference.
func ResolvePhysicalNodeStickyPolicyWithConcurrency(extra map[string]any, maxMainFallback int) StickyPolicy {
	policy, _ := resolvePhysicalNodeStickyPolicyState(extra, maxMainFallback)
	return policy
}

// ResolvePhysicalNodeStickyPolicy resolves the physical Cell's own baseline threshold
// with 0 maxMainFallback, ignoring admin and group overrides.
func ResolvePhysicalNodeStickyPolicy(extra map[string]any) StickyPolicy {
	return ResolvePhysicalNodeStickyPolicyWithConcurrency(extra, 0)
}

// PhysicalCellStickyFloorEnterWithConcurrency returns the physical Cell's local Sticky-only floor
// enter threshold using maxMainFallback for legacy tier inference (0 for env Cells without node threshold).
func PhysicalCellStickyFloorEnterWithConcurrency(extra map[string]any, maxMainFallback int) float64 {
	if enter, hasEnter, _, _ := resolveNodeStickyValues(extra, maxMainFallback); hasEnter {
		return enter
	}
	authMode, _ := extra["auth_mode"].(string)
	if strings.EqualFold(strings.TrimSpace(authMode), "env") {
		return 0
	}
	return DefaultStickyPolicyForAccount(extra, maxMainFallback).EnterPercent
}

// PhysicalCellStickyFloorEnter returns the physical Cell's local Sticky-only floor enter threshold
// (node_sticky_only_enter_percent, or tier-aware login default; 0 for env Cells without node threshold).
func PhysicalCellStickyFloorEnter(extra map[string]any) float64 {
	return PhysicalCellStickyFloorEnterWithConcurrency(extra, 0)
}

// ResolveIntrinsicStickyPolicyWithConcurrency implements Query 1 (Intrinsic Cell Lifecycle Projection)
// with maxMainFallback for legacy tier inference.
func ResolveIntrinsicStickyPolicyWithConcurrency(extra map[string]any, maxMainFallback int) StickyPolicy {
	policy, exitIsExplicit := resolvePhysicalNodeStickyPolicyState(extra, maxMainFallback)
	return applyAdminStickyOverride(policy, extra, exitIsExplicit)
}

// ResolveIntrinsicStickyPolicy implements Query 1 (Intrinsic Cell Lifecycle Projection):
// precedence: admin override > node_sticky_only_* (or legacy unstamped sticky_only_*) > default 85/75.
func ResolveIntrinsicStickyPolicy(extra map[string]any) StickyPolicy {
	return ResolveIntrinsicStickyPolicyWithConcurrency(extra, 0)
}

// ResolveTrafficGroupStickyPolicyWithConcurrency implements Query 2 (Traffic-Group New-Session Admission)
// with maxMainFallback for legacy tier inference and physical Cell floor clamping.
func ResolveTrafficGroupStickyPolicyWithConcurrency(extra map[string]any, maxMainFallback int, groupPolicy *StickyPolicy) StickyPolicy {
	physPolicy, exitIsExplicit := resolvePhysicalNodeStickyPolicyState(extra, maxMainFallback)
	policy := physPolicy
	if groupPolicy != nil {
		if isValidGroupStickyEnter(groupPolicy.EnterPercent) {
			policy = applyExplicitStickyEnter(policy, groupPolicy.EnterPercent, exitIsExplicit)
		}
		if isValidStickyExit(groupPolicy.ExitPercent, policy.EnterPercent) {
			policy.ExitPercent = groupPolicy.ExitPercent
			exitIsExplicit = true
		}
	}
	policy = applyAdminStickyOverride(policy, extra, exitIsExplicit)

	nodeEnter := PhysicalCellStickyFloorEnterWithConcurrency(extra, maxMainFallback)
	if nodeEnter > 0 {
		if policy.EnterPercent <= 0 {
			policy = physPolicy
		} else if nodeEnter < policy.EnterPercent {
			policy.EnterPercent = nodeEnter
		}
	}
	if policy.EnterPercent <= 0 {
		policy.EnterPercent = 0
		policy.ExitPercent = 0
		return policy
	}
	if policy.ExitPercent > policy.EnterPercent-1 {
		policy.ExitPercent = policy.EnterPercent - 1
	}
	return policy
}

// ResolveTrafficGroupStickyPolicy implements Query 2 (Traffic-Group New-Session Admission):
// precedence: admin override > group StickyPolicy > node_sticky_only_* > default 85/75,
// clamped to the physical Cell floor:
//
//	if nodeEnter > 0: effectiveEnter = min(resolvedEnter, nodeEnter)
//	effectiveExit = min(resolvedExit, effectiveEnter - 1)
func ResolveTrafficGroupStickyPolicy(extra map[string]any, groupPolicy *StickyPolicy) StickyPolicy {
	return ResolveTrafficGroupStickyPolicyWithConcurrency(extra, 0, groupPolicy)
}

// StickySeed derives the deterministic per-Cell reset jitter seed.
func StickySeed(accountID int64, extra map[string]any) string {
	if extra != nil {
		if id, _ := extra["cell_id"].(string); strings.TrimSpace(id) != "" {
			return strings.TrimSpace(id)
		}
	}
	if accountID > 0 {
		return fmt.Sprintf("account:%d", accountID)
	}
	return "cell"
}

// StickyResetJitter returns a deterministic duration in [60s, 300s] derived from
// SHA-256("agw-sticky-reset-jitter:" + seed).
func StickyResetJitter(seed string) time.Duration {
	sum := sha256.Sum256([]byte("agw-sticky-reset-jitter:" + strings.TrimSpace(seed)))
	span := uint64((StickyResetJitterMax - StickyResetJitterMin) / time.Second)
	offset := binary.BigEndian.Uint64(sum[:8]) % (span + 1)
	return StickyResetJitterMin + time.Duration(offset)*time.Second
}

// EvaluateStickyWindows evaluates Sticky-only status against a resolved StickyPolicy
// and prior sticky state wasSticky, preserving sticky state across [resets_at, resets_at+jitter)
// strictly via (hasUtil && util >= EnterPercent) || (wasSticky && (!hasUtil || util >= ExitPercent)).
func EvaluateStickyWindows(extra map[string]any, seed string, now time.Time, policy StickyPolicy, wasSticky bool) bool {
	if policy.EnterPercent <= 0 {
		return false
	}
	quota, _ := extra["quota_snapshot"].(map[string]any)
	windows, _ := quota["windows"].([]any)
	if len(windows) == 0 {
		return wasSticky
	}

	jitter := StickyResetJitter(seed)
	maxUse := -1.0
	confirmed := true
	jitterHold := false
	considered := false

	for _, rawWin := range windows {
		w, ok := rawWin.(map[string]any)
		if !ok {
			continue
		}
		kind, _ := w["kind"].(string)
		if kind == "model_weekly" {
			continue
		}
		considered = true

		freshness, _ := w["freshness"].(string)
		var observedAt time.Time
		if rawObs, ok := w["observed_at"].(string); ok && strings.TrimSpace(rawObs) != "" {
			if parsed, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(rawObs)); err == nil {
				observedAt = parsed
			}
		}
		var resetsAt *time.Time
		if rawReset, ok := w["resets_at"].(string); ok && strings.TrimSpace(rawReset) != "" {
			if parsed, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(rawReset)); err == nil {
				resetsAt = &parsed
			}
		}
		util, hasUtil := ToFloat64(w["utilization"])
		status := strings.ToLower(strings.TrimSpace(stringFromAny(w["status"])))
		if status == "rejected" && (!hasUtil || util < 100.0) {
			util = 100.0
			hasUtil = true
		}

		if resetsAt != nil && !resetsAt.After(now) {
			if !observedAt.IsZero() && !observedAt.Before(*resetsAt) && (freshness == "" || freshness == "fresh") && hasUtil {
				if util > maxUse {
					maxUse = util
				}
				continue
			}
			releaseAt := resetsAt.Add(jitter)
			if now.Before(releaseAt) {
				if (hasUtil && util >= policy.EnterPercent) || (wasSticky && (!hasUtil || util >= policy.ExitPercent)) {
					jitterHold = true
				}
			}
			continue
		}

		if observedAt.IsZero() || (freshness != "" && freshness != "fresh") || !hasUtil {
			confirmed = false
			continue
		}
		if util > maxUse {
			maxUse = util
		}
	}

	if !considered {
		return wasSticky
	}
	if jitterHold || maxUse >= policy.EnterPercent {
		return true
	}
	if wasSticky {
		if confirmed && maxUse < policy.ExitPercent {
			return false
		}
		return true
	}
	return false
}

// ParseAccountSchedulingThresholdValue parses a scheduling threshold percent (1..100).
func ParseAccountSchedulingThresholdValue(raw any) (int, bool) {
	var value int
	switch v := raw.(type) {
	case int:
		value = v
	case int64:
		value = int(v)
	case float64:
		value = int(math.Round(v))
	case float32:
		value = int(math.Round(float64(v)))
	case json.Number:
		parsed, err := v.Float64()
		if err != nil {
			return 0, false
		}
		value = int(math.Round(parsed))
	case string:
		trimmed := strings.TrimSpace(v)
		if trimmed == "" {
			return 0, false
		}
		if parsed, err := strconv.Atoi(trimmed); err == nil {
			value = parsed
			break
		}
		parsedFloat, floatErr := strconv.ParseFloat(trimmed, 64)
		if floatErr != nil {
			return 0, false
		}
		value = int(math.Round(parsedFloat))
	default:
		return 0, false
	}
	if value < 1 || value > 100 {
		return 0, false
	}
	return value, true
}

// ParsePlatformSchedulingThresholdJSON extracts a platform's scheduling threshold (1..100)
// from a JSON object setting such as {"anthropic":95,"openai":90}, returning 0 if unset/invalid.
func ParsePlatformSchedulingThresholdJSON(raw, platform string) int {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(trimmed), &parsed); err != nil {
		return 0
	}
	target := strings.ToLower(strings.TrimSpace(platform))
	for k, v := range parsed {
		if strings.ToLower(strings.TrimSpace(k)) == target {
			if pct, ok := ParseAccountSchedulingThresholdValue(v); ok {
				return pct
			}
			return 0
		}
	}
	return 0
}

// ResolveEffectiveSchedulingThreshold resolves account-level override > platform default.
// Returns 0 when neither is configured. Values >= 100 disable hard-cap blocking.
func ResolveEffectiveSchedulingThreshold(credentials map[string]any, platformThreshold int) int {
	if credentials != nil {
		if raw, exists := credentials[accountSchedulingThresholdCredentialKey]; exists && raw != nil {
			if pct, ok := ParseAccountSchedulingThresholdValue(raw); ok {
				return pct
			}
		}
	}
	if platformThreshold >= 1 && platformThreshold <= 100 {
		return platformThreshold
	}
	return 0
}

func modelWeeklyScopeFamily(scope string) string {
	trimmed := strings.ToLower(strings.TrimSpace(scope))
	if trimmed == "" {
		return ""
	}
	for _, seg := range strings.Split(trimmed, "/") {
		part := strings.TrimSpace(seg)
		if part == "" || strings.HasPrefix(part, "surface:") {
			continue
		}
		if fam := modelFamily(part); fam != "" {
			return fam
		}
	}
	return ""
}

// SchedulingThresholdWindowCandidate captures one active subscription quota window
// parsed from ToolGateway quota_snapshot.windows (shared between real-time hard-cap
// enforcement and read-only service diagnostic evaluation).
type SchedulingThresholdWindowCandidate struct {
	Window      string
	Scope       string
	UsedPercent float64
	Until       time.Time
}

// ScanSchedulingThresholdWindows extracts active subscription quota windows from
// extra["quota_snapshot"].windows at now, including [resets_at, resets_at+jitter)
// post-reset jitter hold windows. When modelFamilies is non-empty, matching
// model_weekly windows are included alongside account-wide five_hour / seven_day windows.
func ScanSchedulingThresholdWindows(
	accountID int64,
	extra map[string]any,
	modelFamilies []string,
	now time.Time,
) []SchedulingThresholdWindowCandidate {
	if len(extra) == 0 {
		return nil
	}
	quota, _ := extra["quota_snapshot"].(map[string]any)
	windows, _ := quota["windows"].([]any)
	if len(windows) == 0 {
		return nil
	}

	jitter := StickyResetJitter(StickySeed(accountID, extra))
	var out []SchedulingThresholdWindowCandidate

	for _, rawWin := range windows {
		w, ok := rawWin.(map[string]any)
		if !ok {
			continue
		}
		kind := strings.ToLower(strings.TrimSpace(stringFromAny(w["kind"])))
		scope := strings.ToLower(strings.TrimSpace(stringFromAny(w["scope"])))
		var winName string
		switch kind {
		case "five_hour":
			if scope != "" {
				continue
			}
			winName = "5h"
		case "seven_day":
			if scope != "" {
				continue
			}
			winName = "7d"
		case "model_weekly":
			fam := modelWeeklyScopeFamily(scope)
			if fam == "" || !slices.Contains(modelFamilies, fam) {
				continue
			}
			winName = "7d"
		default:
			// Ignore "overage" (including normalized seven_day_overage_included) and unknown kinds.
			continue
		}

		freshness := strings.ToLower(strings.TrimSpace(stringFromAny(w["freshness"])))
		var observedAt time.Time
		if rawObs := strings.TrimSpace(stringFromAny(w["observed_at"])); rawObs != "" {
			if parsed, err := time.Parse(time.RFC3339Nano, rawObs); err == nil {
				observedAt = parsed
			}
		}
		var resetsAt *time.Time
		if rawReset := strings.TrimSpace(stringFromAny(w["resets_at"])); rawReset != "" {
			if parsed, err := time.Parse(time.RFC3339Nano, rawReset); err == nil {
				resetsAt = &parsed
			}
		}
		util, hasUtil := ToFloat64(w["utilization"])
		status := strings.ToLower(strings.TrimSpace(stringFromAny(w["status"])))
		if status == "rejected" && (!hasUtil || util < 100.0) {
			util = 100.0
			hasUtil = true
		}
		if !hasUtil {
			continue
		}

		if resetsAt != nil && !resetsAt.After(now) {
			if !observedAt.IsZero() && !observedAt.Before(*resetsAt) && (freshness == "" || freshness == "fresh") {
				out = append(out, SchedulingThresholdWindowCandidate{
					Window:      winName,
					Scope:       scope,
					UsedPercent: util,
					Until:       now.Add(defaultSchedulingThresholdCooldown),
				})
				continue
			}
			releaseAt := resetsAt.Add(jitter)
			if now.Before(releaseAt) {
				out = append(out, SchedulingThresholdWindowCandidate{
					Window:      winName,
					Scope:       scope,
					UsedPercent: util,
					Until:       releaseAt,
				})
			}
			continue
		}

		if observedAt.IsZero() || (freshness != "" && freshness != "fresh") {
			continue
		}
		candUntil := now.Add(defaultSchedulingThresholdCooldown)
		if resetsAt != nil && resetsAt.After(now) {
			candUntil = *resetsAt
		}
		out = append(out, SchedulingThresholdWindowCandidate{
			Window:      winName,
			Scope:       scope,
			UsedPercent: util,
			Until:       candUntil,
		})
	}
	return out
}

// EvaluateSchedulingThresholdCooldown evaluates whether a subscription Cell's quota_snapshot.windows
// has reached the effective account_scheduling_threshold (Tier 2 hard cap above 85% Sticky-only).
// During a [resets_at, resets_at+jitter) hold without a post-reset observation, the returned deadline
// is resets_at.Add(jitter) so Retry-After remains strictly positive.
func EvaluateSchedulingThresholdCooldown(
	accountID int64,
	credentials map[string]any,
	extra map[string]any,
	modelFamilies []string,
	now time.Time,
	platformThreshold int,
) (bool, time.Time) {
	threshold := ResolveEffectiveSchedulingThreshold(credentials, platformThreshold)
	if threshold <= 0 || threshold >= 100 {
		return false, time.Time{}
	}

	breached := false
	var latestUntil time.Time
	for _, cand := range ScanSchedulingThresholdWindows(accountID, extra, modelFamilies, now) {
		if cand.UsedPercent >= float64(threshold) {
			breached = true
			if cand.Until.After(latestUntil) {
				latestUntil = cand.Until
			}
		}
	}

	return breached, latestUntil
}

func stringFromAny(v any) string {
	s, _ := v.(string)
	return s
}

// EvaluateIntrinsicStickyOnlyWithConcurrency evaluates Query 1 (Intrinsic Cell Lifecycle Projection)
// with maxMainFallback for legacy tier inference.
func EvaluateIntrinsicStickyOnlyWithConcurrency(accountID int64, extra map[string]any, maxMainFallback int, now time.Time) bool {
	if len(extra) == 0 {
		return false
	}
	policy := ResolveIntrinsicStickyPolicyWithConcurrency(extra, maxMainFallback)
	if policy.EnterPercent <= 0 {
		return false
	}
	health, _ := extra["upstream_health"].(map[string]any)
	wasSticky := ExtraBool(health, "sticky_only") || ExtraBool(extra, "sticky_only_active")
	return EvaluateStickyWindows(extra, StickySeed(accountID, extra), now, policy, wasSticky)
}

// EvaluateIntrinsicStickyOnly evaluates Query 1 (Intrinsic Cell Lifecycle Projection).
func EvaluateIntrinsicStickyOnly(accountID int64, extra map[string]any, now time.Time) bool {
	return EvaluateIntrinsicStickyOnlyWithConcurrency(accountID, extra, 0, now)
}

// HasFreshPhysicalUpstreamStickyVetoWithConcurrency reports whether the physical Cell currently
// holds a same-generation fresh upstream_health.sticky_only == true veto with maxMainFallback.
func HasFreshPhysicalUpstreamStickyVetoWithConcurrency(accountID int64, extra map[string]any, maxMainFallback int, now time.Time) bool {
	if len(extra) == 0 {
		return false
	}
	physPolicy := ResolvePhysicalNodeStickyPolicyWithConcurrency(extra, maxMainFallback)
	if physPolicy.EnterPercent <= 0 {
		return false
	}
	health, _ := extra["upstream_health"].(map[string]any)
	if !ExtraBool(health, "sticky_only") {
		return false
	}
	quota, _ := extra["quota_snapshot"].(map[string]any)
	if accGen := ExtraInt64(extra, "account_binding_generation"); accGen > 0 && quota != nil {
		if qGen := ExtraInt64(quota, "account_binding_generation"); qGen > 0 && qGen != accGen {
			return false
		}
	}
	// If upstream_health carries an updated_at strictly newer than quota_snapshot's
	// latest observed timestamp, the physical sticky_only signal unconditionally vetoes.
	healthUpdatedAt := parseRFC3339Time(health["updated_at"])
	latestQuotaObs := latestQuotaWindowObservedAt(quota)
	if !healthUpdatedAt.IsZero() && !latestQuotaObs.IsZero() && healthUpdatedAt.After(latestQuotaObs) {
		return true
	}
	return EvaluateStickyWindows(extra, StickySeed(accountID, extra), now, physPolicy, true)
}

// HasFreshPhysicalUpstreamStickyVeto reports whether the physical Cell currently holds a
// same-generation fresh upstream_health.sticky_only == true veto that has not expired past
// resets_at + jitter or been superseded by a newer low-utilization quota_snapshot.
func HasFreshPhysicalUpstreamStickyVeto(accountID int64, extra map[string]any, now time.Time) bool {
	return HasFreshPhysicalUpstreamStickyVetoWithConcurrency(accountID, extra, 0, now)
}

// EvaluateTrafficGroupStickyOnlyWithConcurrency evaluates Query 2 (Traffic-Group New-Session Admission)
// with maxMainFallback for legacy tier inference.
func EvaluateTrafficGroupStickyOnlyWithConcurrency(accountID int64, extra map[string]any, maxMainFallback int, now time.Time, groupPolicy *StickyPolicy, wasGroupSticky bool) bool {
	if len(extra) == 0 {
		return false
	}
	if HasFreshPhysicalUpstreamStickyVetoWithConcurrency(accountID, extra, maxMainFallback, now) {
		return true
	}
	policy := ResolveTrafficGroupStickyPolicyWithConcurrency(extra, maxMainFallback, groupPolicy)
	return EvaluateStickyWindows(extra, StickySeed(accountID, extra), now, policy, wasGroupSticky)
}

// EvaluateTrafficGroupStickyOnly evaluates Query 2 (Traffic-Group New-Session Admission),
// combining the group's clamped StickyPolicy + Redis tg_sticky:<acc>:<grp> latch state
// with the physical Cell's fresh upstream_health.sticky_only == true unconditional veto.
func EvaluateTrafficGroupStickyOnly(accountID int64, extra map[string]any, now time.Time, groupPolicy *StickyPolicy, wasGroupSticky bool) bool {
	return EvaluateTrafficGroupStickyOnlyWithConcurrency(accountID, extra, 0, now, groupPolicy, wasGroupSticky)
}

// StickyOnlyRetryUntilWithConcurrency computes a strictly positive recovery deadline (> now)
// for a Sticky-only new-subagent rejection with maxMainFallback for legacy tier inference.
func StickyOnlyRetryUntilWithConcurrency(accountID int64, extra map[string]any, maxMainFallback int, now time.Time, groupPolicy *StickyPolicy, wasGroupSticky bool) time.Time {
	fallback := now.Add(defaultSchedulingThresholdCooldown)
	if len(extra) == 0 {
		return fallback
	}
	quota, _ := extra["quota_snapshot"].(map[string]any)
	windows, _ := quota["windows"].([]any)
	if len(windows) == 0 {
		return fallback
	}

	policy := ResolveTrafficGroupStickyPolicyWithConcurrency(extra, maxMainFallback, groupPolicy)
	physPolicy := ResolvePhysicalNodeStickyPolicyWithConcurrency(extra, maxMainFallback)
	effectiveEnter := policy.EnterPercent
	effectiveExit := policy.ExitPercent
	if physPolicy.EnterPercent > 0 && (effectiveEnter <= 0 || physPolicy.EnterPercent < effectiveEnter) {
		effectiveEnter = physPolicy.EnterPercent
	}
	if physPolicy.EnterPercent > 0 && (effectiveExit <= 0 || physPolicy.ExitPercent < effectiveExit) {
		effectiveExit = physPolicy.ExitPercent
	}
	if effectiveEnter <= 0 {
		return fallback
	}
	wasSticky := wasGroupSticky || HasFreshPhysicalUpstreamStickyVetoWithConcurrency(accountID, extra, maxMainFallback, now)
	jitter := StickyResetJitter(StickySeed(accountID, extra))

	var triggeringUntil time.Time
	var fallbackWindowUntil time.Time

	for _, rawWin := range windows {
		w, ok := rawWin.(map[string]any)
		if !ok {
			continue
		}
		kind := strings.ToLower(strings.TrimSpace(stringFromAny(w["kind"])))
		scope := strings.ToLower(strings.TrimSpace(stringFromAny(w["scope"])))
		if (kind != "five_hour" && kind != "seven_day") || scope != "" {
			continue
		}

		freshness := strings.ToLower(strings.TrimSpace(stringFromAny(w["freshness"])))
		observedAt := parseRFC3339Time(w["observed_at"])
		resetsAtVal := parseRFC3339Time(w["resets_at"])
		var resetsAt *time.Time
		if !resetsAtVal.IsZero() {
			t := resetsAtVal
			resetsAt = &t
		}
		util, hasUtil := ToFloat64(w["utilization"])
		status := strings.ToLower(strings.TrimSpace(stringFromAny(w["status"])))
		if status == "rejected" && (!hasUtil || util < 100.0) {
			util = 100.0
			hasUtil = true
		}

		if resetsAt != nil && !resetsAt.After(now) {
			if !observedAt.IsZero() && !observedAt.Before(*resetsAt) && (freshness == "" || freshness == "fresh") && hasUtil {
				if util >= effectiveEnter && fallback.After(triggeringUntil) {
					triggeringUntil = fallback
				}
				continue
			}
			releaseAt := resetsAt.Add(jitter)
			if now.Before(releaseAt) {
				if releaseAt.After(fallbackWindowUntil) {
					fallbackWindowUntil = releaseAt
				}
				if (hasUtil && util >= effectiveEnter) || (wasSticky && (!hasUtil || util >= effectiveExit)) {
					if releaseAt.After(triggeringUntil) {
						triggeringUntil = releaseAt
					}
				}
			}
			continue
		}

		var candUntil time.Time
		if resetsAt != nil && resetsAt.After(now) {
			candUntil = *resetsAt
			if fallbackWindowUntil.IsZero() || candUntil.Before(fallbackWindowUntil) {
				fallbackWindowUntil = candUntil
			}
		} else {
			candUntil = fallback
		}
		if (hasUtil && util >= effectiveEnter) || (wasSticky && (!hasUtil || util >= effectiveExit)) {
			if candUntil.After(triggeringUntil) {
				triggeringUntil = candUntil
			}
		}
	}

	if triggeringUntil.After(now) {
		return triggeringUntil
	}
	if fallbackWindowUntil.After(now) {
		return fallbackWindowUntil
	}
	return fallback
}

// StickyOnlyRetryUntil computes a strictly positive recovery deadline (> now) for a
// Sticky-only new-subagent rejection from active five_hour/seven_day windows (including
// [resets_at, resets_at+jitter) holds), falling back to defaultSchedulingThresholdCooldown.
func StickyOnlyRetryUntil(accountID int64, extra map[string]any, now time.Time, groupPolicy *StickyPolicy, wasGroupSticky bool) time.Time {
	return StickyOnlyRetryUntilWithConcurrency(accountID, extra, 0, now, groupPolicy, wasGroupSticky)
}

// ComputeGroupStickyLatchStateWithConcurrency evaluates ONLY the per-(account, group) hysteresis latch
// transition (to be persisted at tg_sticky:<acc>:<grp>) with maxMainFallback for legacy tier inference.
func ComputeGroupStickyLatchStateWithConcurrency(accountID int64, extra map[string]any, maxMainFallback int, now time.Time, groupPolicy *StickyPolicy, wasGroupSticky bool) (latched bool, ttl time.Duration) {
	if len(extra) == 0 {
		return false, StickyLatchMinTTL
	}
	policy := ResolveTrafficGroupStickyPolicyWithConcurrency(extra, maxMainFallback, groupPolicy)
	seed := StickySeed(accountID, extra)
	latched = EvaluateStickyWindows(extra, seed, now, policy, wasGroupSticky)
	if !latched && HasFreshPhysicalUpstreamStickyVetoWithConcurrency(accountID, extra, maxMainFallback, now) {
		latched = true
	}
	return latched, StickyLatchTTL(extra, seed, now)
}

// ComputeGroupStickyLatchState evaluates ONLY the per-(account, group) hysteresis latch
// transition (to be persisted at tg_sticky:<acc>:<grp>) during quota sync.
func ComputeGroupStickyLatchState(accountID int64, extra map[string]any, now time.Time, groupPolicy *StickyPolicy, wasGroupSticky bool) (latched bool, ttl time.Duration) {
	return ComputeGroupStickyLatchStateWithConcurrency(accountID, extra, 0, now, groupPolicy, wasGroupSticky)
}

// StickyLatchKey returns the canonical Redis key tg_sticky:<acc>:<grp>.
func StickyLatchKey(accountID, groupID int64) string {
	return "tg_sticky:" + strconv.FormatInt(accountID, 10) + ":" + strconv.FormatInt(groupID, 10)
}

// StickyLatchTTL computes max(untilReset + jitter, 5m) across active non-model_weekly windows.
func StickyLatchTTL(extra map[string]any, seed string, now time.Time) time.Duration {
	ttl := StickyLatchMinTTL
	quota, _ := extra["quota_snapshot"].(map[string]any)
	windows, _ := quota["windows"].([]any)
	if len(windows) == 0 {
		return ttl
	}
	jitter := StickyResetJitter(seed)
	for _, rawWin := range windows {
		w, ok := rawWin.(map[string]any)
		if !ok {
			continue
		}
		if kind, _ := w["kind"].(string); kind == "model_weekly" {
			continue
		}
		resetsAt := parseRFC3339Time(w["resets_at"])
		if resetsAt.IsZero() {
			continue
		}
		if rem := resetsAt.Add(jitter).Sub(now); rem > ttl {
			ttl = rem
		}
	}
	return ttl
}

// ParseStickyPolicyFromGroupDescription parses an optional zero-migration directive
// from a group's description, e.g. "[sticky_only:80/75]", "[sticky_only:90/80]", or "[sticky_only:82]".
func ParseStickyPolicyFromGroupDescription(desc string) *StickyPolicy {
	lower := strings.ToLower(desc)
	const prefix = "[sticky_only:"
	idx := strings.Index(lower, prefix)
	if idx < 0 {
		return nil
	}
	rest := lower[idx+len(prefix):]
	end := strings.IndexByte(rest, ']')
	if end <= 0 {
		return nil
	}
	spec := strings.TrimSpace(rest[:end])
	parts := strings.Split(spec, "/")
	if len(parts) == 0 || len(parts) > 2 {
		return nil
	}
	enterVal, err := strconv.ParseFloat(strings.TrimSpace(parts[0]), 64)
	if err != nil || !isValidGroupStickyEnter(enterVal) {
		return nil
	}
	exitVal := defaultStickyExitForEnter(enterVal)
	if len(parts) == 2 {
		parsedExit, err := strconv.ParseFloat(strings.TrimSpace(parts[1]), 64)
		if err != nil || !isValidStickyExit(parsedExit, enterVal) {
			return nil
		}
		exitVal = parsedExit
	} else if !isValidStickyExit(exitVal, enterVal) {
		return nil
	}
	return &StickyPolicy{EnterPercent: enterVal, ExitPercent: exitVal}
}

// ParseGroupStickyPoliciesJSON parses the tool_gateway_group_sticky_policies setting JSON.
func ParseGroupStickyPoliciesJSON(raw string) map[string]StickyPolicy {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	var parsed map[string]struct {
		EnterPercent *float64 `json:"enter_percent"`
		ExitPercent  *float64 `json:"exit_percent"`
	}
	if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
		return nil
	}
	out := make(map[string]StickyPolicy, len(parsed))
	for key, item := range parsed {
		policy := DefaultStickyPolicy()
		if item.EnterPercent != nil {
			if !isValidGroupStickyEnter(*item.EnterPercent) {
				continue
			}
			policy = applyStickyEnter(policy, *item.EnterPercent)
		}
		if item.ExitPercent != nil {
			if !isValidStickyExit(*item.ExitPercent, policy.EnterPercent) {
				continue
			}
			policy.ExitPercent = *item.ExitPercent
		} else if !isValidStickyExit(policy.ExitPercent, policy.EnterPercent) {
			continue
		}
		out[strings.TrimSpace(key)] = policy
	}
	return out
}

// ResolveGroupStickyPolicyFromSources resolves a group's configured StickyPolicy from
// parsed settings map and group description.
func ResolveGroupStickyPolicyFromSources(policies map[string]StickyPolicy, groupID int64, groupDescription string) *StickyPolicy {
	if len(policies) > 0 {
		if groupID > 0 {
			if p, ok := policies[strconv.FormatInt(groupID, 10)]; ok {
				cp := p
				return &cp
			}
		}
		if p, ok := policies["default"]; ok {
			cp := p
			return &cp
		}
	}
	return ParseStickyPolicyFromGroupDescription(groupDescription)
}

// NormalizeSubjectHash returns the canonical 64-character lowercase hex subject_hash, or "".
func NormalizeSubjectHash(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if len(s) != 64 {
		return ""
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return ""
		}
	}
	return s
}

var nonProductionGroupTokens = map[string]struct{}{
	"test":     {},
	"testing":  {},
	"staging":  {},
	"stage":    {},
	"dev":      {},
	"devel":    {},
	"sandbox":  {},
	"lab":      {},
	"qa":       {},
	"nonprod":  {},
	"non-prod": {},
}

// IsProductionGroup reports whether a group is treated as a production group (fail-closed default = true).
func IsProductionGroup(name, description string) bool {
	lowerName := strings.ToLower(strings.TrimSpace(name))
	if strings.Contains(lowerName, "non-prod") {
		return false
	}
	tokens := strings.FieldsFunc(lowerName, func(r rune) bool {
		return (r < 'a' || r > 'z') && (r < '0' || r > '9')
	})
	for _, tok := range tokens {
		if _, nonProd := nonProductionGroupTokens[tok]; nonProd {
			return false
		}
	}
	lowerDesc := strings.ToLower(description)
	for _, marker := range []string{"[non-prod]", "[nonprod]", "[test]", "allow_non_residential_test"} {
		if strings.Contains(lowerDesc, marker) {
			return false
		}
	}
	return true
}

// SafeCode sanitizes observation strings so control characters or angle brackets never enter logs/DTOs.
func SafeCode(value string) string {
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

// PublicSnapshot projects upstream_health, quota_snapshot, or reset_credits using strict allowlists.
func PublicSnapshot(kind string, raw map[string]any) map[string]any {
	if raw == nil {
		return nil
	}
	var fields []string
	switch kind {
	case "upstream_health":
		fields = []string{"state", "sticky_only", "until", "reason_code", "identity_state", "consecutive_529", "consecutive_5xx", "updated_at"}
	case "quota_snapshot":
		fields = []string{"subscription_type", "subscription_tier", "account_binding_generation", "login_expires_at", "login_expires_supported", "cli_usage_supported", "observed_at"}
	case "reset_credits":
		fields = []string{"enabled", "state", "held_count", "available_count", "cooldown_until", "weekly_resets_at", "fetched_at", "degraded_reason"}
	}
	out := ScalarFields(raw, fields)
	switch kind {
	case "upstream_health":
		if models, ok := raw["model_cooldowns"].(map[string]any); ok {
			safe := make(map[string]any)
			for name, value := range models {
				if row, ok := value.(map[string]any); ok && SafeCode(name) != "" {
					safe[name] = ScalarFields(row, []string{"state", "until", "reason_code"})
				}
			}
			out["model_cooldowns"] = safe
		}
	case "quota_snapshot":
		if rawTier, ok := out[SubscriptionTierExtraKey].(string); ok {
			if tier := NormalizeCellSubscriptionTier(rawTier); tier != "" {
				out[SubscriptionTierExtraKey] = tier
			} else {
				delete(out, SubscriptionTierExtraKey)
			}
		}
		projectRows(out, raw, "windows", []string{"kind", "scope", "utilization", "status", "resets_at", "observed_at", "freshness", "source"})
		if capMap, ok := raw["capability"].(map[string]any); ok {
			out["capability"] = ScalarFields(capMap, []string{"cli_usage_supported", "login_expires_supported"})
		}
	case "reset_credits":
		projectRows(out, raw, "credits", []string{"label", "state", "type", "kind", "status", "redeemable", "resets_left", "starts_at", "earned_at", "expires_at", "available_at", "cooldown_until"})
	}
	return out
}

// ScalarFields extracts allowlisted scalar fields with SafeCode string sanitization.
func ScalarFields(raw map[string]any, fields []string) map[string]any {
	out := make(map[string]any)
	for _, key := range fields {
		switch value := raw[key].(type) {
		case string:
			out[key] = SafeCode(value)
		case map[string]any, []any:
		default:
			if value, ok := raw[key]; ok {
				out[key] = value
			}
		}
	}
	return out
}

func projectRows(out, raw map[string]any, key string, fields []string) {
	if rows, ok := raw[key].([]any); ok {
		safe := make([]any, 0, len(rows))
		for _, value := range rows {
			if row, ok := value.(map[string]any); ok {
				projection := ScalarFields(row, fields)
				if key == "credits" {
					for _, name := range []string{"clears", "blocking"} {
						if codes, ok := row[name].([]any); ok {
							values := make([]string, 0, len(codes))
							for _, code := range codes {
								if strVal, ok := code.(string); ok && SafeCode(strVal) != "" {
									values = append(values, strVal)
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

// ManagedExtraKeys lists all system/node-managed keys in accounts.extra (including node_sticky_only_*).
var ManagedExtraKeys = []string{
	"node_schedulable", "node_reason", "sync_reason", "config_generation", "account_binding_generation",
	"revision", "observed_at", "auth_mode", "subscription_type", "subscription_tier", "cell_note", "login_expires_at", "login_expires_supported",
	"subject_hash", "identity_state", "upstream_health", "quota_snapshot", "reset_credits",
	"route_auth_failed", "route_auth_failed_at", "state_transitions",
	"non_residential_test", "non_residential_test_blocked",
	"history_fork", "main_only",
	"duplicate_subject_conflict", "duplicate_subject_conflict_at", "duplicate_subject_conflict_reason",
	"sticky_only_active",
	"all_roles_running", "needs_recover", "readiness_latch", "runs_unknown",
	"unreconciled_count", "safe_reconcilable_count", "active_run_count", "max_approval_wait_ms",
	"auto_heal_state", "auto_heal_attempts", "last_auto_heal_at", "last_auto_heal_error",
	"node_control_capabilities",
	EgressFingerprintExtraKey, EgressCorrelationExtraKey,
	NodeStickyEnterExtraKey, NodeStickyExitExtraKey,
}

func appendLifecycleToken(state, token string) (string, bool) {
	if token == "" {
		return state, false
	}
	if state == "" || state == "available" {
		return token, true
	}
	for _, part := range strings.Split(state, "+") {
		if part == token {
			return state, false
		}
	}
	return state + "+" + token, true
}

// LifecycleStateWithConcurrency evaluates Query 1 intrinsic Cell lifecycle state and reason
// with maxMainFallback for legacy tier inference.
func LifecycleStateWithConcurrency(accountID int64, extra map[string]any, maxMainFallback int, now time.Time) (state, reason string) {
	state, reason = StateAndReasonWithConcurrency(accountID, extra, maxMainFallback, now)
	health, _ := extra["upstream_health"].(map[string]any)
	if value, _ := health["state"].(string); value == "action_required" {
		state, _ = appendLifecycleToken(state, value)
	} else if IsCooldownActive(health, now) {
		state, _ = appendLifecycleToken(state, "cooldown")
	}
	if !NodeSchedulable(extra) {
		var added bool
		state, added = appendLifecycleToken(state, "node_unschedulable")
		if added && reason == "" {
			reason = SafeCode(NodeReason(extra))
		}
	}
	if EvaluateIntrinsicStickyOnlyWithConcurrency(accountID, extra, maxMainFallback, now) {
		state, _ = appendLifecycleToken(state, "sticky_only")
	}
	models, _ := health["model_cooldowns"].(map[string]any)
	var cooling []string
	for name, value := range models {
		model, _ := value.(map[string]any)
		if SafeCode(name) != "" && IsCooldownActive(model, now) {
			cooling = append(cooling, name)
		}
	}
	if len(cooling) > 0 {
		sort.Strings(cooling)
		state, _ = appendLifecycleToken(state, "model_cooldown")
		if reason != "" {
			reason += " "
		}
		reason += strings.Join(cooling, ",")
	}
	return state, reason
}

// LifecycleState evaluates Query 1 intrinsic Cell lifecycle state and reason.
func LifecycleState(accountID int64, extra map[string]any, now time.Time) (state, reason string) {
	return LifecycleStateWithConcurrency(accountID, extra, 0, now)
}

// StateAndReasonWithConcurrency evaluates Query 1 primary Cell state and reason
// with maxMainFallback for legacy tier inference.
func StateAndReasonWithConcurrency(accountID int64, extra map[string]any, maxMainFallback int, now time.Time) (string, string) {
	if ExtraBool(extra, "route_auth_failed") {
		return "route_auth_failed", "cell_key"
	}
	if ExtraBool(extra, "duplicate_subject_conflict") {
		return "duplicate_subject", DuplicateSubjectReason
	}
	if ExtraBool(extra, "non_residential_test_blocked") {
		return "node_unschedulable", NonResidentialTestProdReason
	}
	identity := IdentityState(extra)
	switch identity {
	case "identity_changed", "duplicate_subject", "signed_out":
		return identity, identity
	}
	health, _ := extra["upstream_health"].(map[string]any)
	reason, _ := health["reason_code"].(string)
	switch {
	case health["state"] == "action_required":
		return "action_required", SafeCode(reason)
	case IsCooldownActive(health, now):
		return "cooldown", SafeCode(reason)
	case !NodeSchedulable(extra):
		return "node_unschedulable", SafeCode(NodeReason(extra))
	case EvaluateIntrinsicStickyOnlyWithConcurrency(accountID, extra, maxMainFallback, now):
		return "sticky_only", "sticky_only"
	}
	return "available", ""
}

// StateAndReason evaluates Query 1 primary Cell state and reason.
func StateAndReason(accountID int64, extra map[string]any, now time.Time) (string, string) {
	return StateAndReasonWithConcurrency(accountID, extra, 0, now)
}

// NodeSchedulable reports whether node_schedulable is unset or true.
func NodeSchedulable(extra map[string]any) bool {
	if extra == nil {
		return true
	}
	enabled, ok := extra["node_schedulable"].(bool)
	return !ok || enabled
}

// NodeReason extracts node_reason or legacy sync_reason from extra.
func NodeReason(extra map[string]any) string {
	if extra == nil {
		return ""
	}
	if r, _ := extra["node_reason"].(string); r != "" {
		return r
	}
	r, _ := extra["sync_reason"].(string)
	return r
}

// IdentityState extracts identity_state from top-level extra or upstream_health.
func IdentityState(extra map[string]any) string {
	if extra == nil {
		return ""
	}
	if id, _ := extra["identity_state"].(string); id != "" {
		return id
	}
	health, _ := extra["upstream_health"].(map[string]any)
	id, _ := health["identity_state"].(string)
	return id
}

// IsCooldownActive reports whether a health/model_cooldowns map has an active cooldown at now.
func IsCooldownActive(health map[string]any, now time.Time) bool {
	if health == nil {
		return false
	}
	if health["state"] != "cooldown" && health["state"] != "rate_limited" && health["state"] != "overloaded" {
		return false
	}
	raw, _ := health["until"].(string)
	until, err := time.Parse(time.RFC3339Nano, raw)
	return err != nil || now.Before(until)
}

// ExtraBool safely reads a boolean value from a JSON map.
func ExtraBool(m map[string]any, key string) bool {
	if m == nil {
		return false
	}
	v, _ := m[key].(bool)
	return v
}

// ExtraFloat reads the first valid numeric value among keys in extra.
func ExtraFloat(extra map[string]any, keys ...string) (float64, bool) {
	if extra == nil {
		return 0, false
	}
	for _, key := range keys {
		raw, exists := extra[key]
		if !exists || raw == nil {
			continue
		}
		if f, ok := ToFloat64(raw); ok {
			return f, true
		}
	}
	return 0, false
}

// ExtraInt64 reads an integer value from a JSON map (supporting json.Number, float64, int64, int).
func ExtraInt64(m map[string]any, key string) int64 {
	if m == nil {
		return 0
	}
	switch v := m[key].(type) {
	case int64:
		return v
	case int:
		return int64(v)
	case float64:
		return int64(v)
	case json.Number:
		n, _ := v.Int64()
		return n
	default:
		return 0
	}
}

// ToFloat64 converts numeric JSON values to float64 while rejecting NaN and Inf.
func ToFloat64(raw any) (float64, bool) {
	switch v := raw.(type) {
	case float64:
		return v, !math.IsNaN(v) && !math.IsInf(v, 0)
	case float32:
		f := float64(v)
		return f, !math.IsNaN(f) && !math.IsInf(f, 0)
	case int:
		return float64(v), true
	case int64:
		return float64(v), true
	case json.Number:
		f, err := v.Float64()
		return f, err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
	default:
		return 0, false
	}
}

func parseRFC3339Time(raw any) time.Time {
	s, ok := raw.(string)
	if !ok || strings.TrimSpace(s) == "" {
		return time.Time{}
	}
	t, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(s))
	if err != nil {
		return time.Time{}
	}
	return t
}

func latestQuotaWindowObservedAt(quota map[string]any) time.Time {
	if quota == nil {
		return time.Time{}
	}
	var latest time.Time
	if obs := parseRFC3339Time(quota["observed_at"]); !obs.IsZero() {
		latest = obs
	}
	windows, _ := quota["windows"].([]any)
	for _, rawWin := range windows {
		w, ok := rawWin.(map[string]any)
		if !ok {
			continue
		}
		if obs := parseRFC3339Time(w["observed_at"]); obs.After(latest) {
			latest = obs
		}
	}
	return latest
}
