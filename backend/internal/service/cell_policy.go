package service

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"golang.org/x/sync/singleflight"
)

const (
	// DefaultCellStickyEnterPercent aligns with agent-cli's CLH-T09 default
	// Sticky-only soft threshold (configurable within [80%, 85%]).
	DefaultCellStickyEnterPercent = 85.0
	MinCellStickyEnterPercent     = 80.0
	MaxCellStickyEnterPercent     = 85.0

	// DefaultCellStickyExitPercent is the hysteresis clear threshold (< 75%).
	DefaultCellStickyExitPercent = 75.0
	MinCellStickyExitPercent     = 50.0

	// CellStickyResetJitterMin and CellStickyResetJitterMax bound the
	// deterministic per-Cell post-resets_at release window (60s..300s).
	CellStickyResetJitterMin = 60 * time.Second
	CellStickyResetJitterMax = 300 * time.Second

	// CellDuplicateSubjectReason is recorded in ops_error_logs and Cell state
	// when >= 2 distinct (node_id, cell_id) login Cells share an active subject_hash.
	CellDuplicateSubjectReason = "duplicate_subject_fingerprint"

	// CellNonResidentialTestProdReason is recorded when a non_residential_test
	// login Cell is rejected from a production group.
	CellNonResidentialTestProdReason = "non_residential_test_in_prod_group"

	// SettingKeyToolGatewayGroupStickyPolicies stores optional per-group
	// Sticky-only policy overrides in the existing settings table (zero DB migration).
	// JSON format: {"<group_id>":{"enter_percent":80,"exit_percent":75},"default":{...}}
	SettingKeyToolGatewayGroupStickyPolicies = "tool_gateway_group_sticky_policies"

	cellStickyPolicyCacheTTL  = 30 * time.Second
	cellStickyPolicyErrorTTL  = 5 * time.Second
	cellStickyPolicyDBTimeout = 2 * time.Second
)

// CellStickyPolicy configures the Sticky-only utilization soft threshold and
// hysteresis clear threshold for a Cell or ToolGateway group.
type CellStickyPolicy struct {
	EnterPercent float64 `json:"enter_percent"`
	ExitPercent  float64 `json:"exit_percent"`
}

func DefaultCellStickyPolicy() CellStickyPolicy {
	return CellStickyPolicy{
		EnterPercent: DefaultCellStickyEnterPercent,
		ExitPercent:  DefaultCellStickyExitPercent,
	}
}

func isValidCellStickyEnter(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= MinCellStickyEnterPercent && v <= MaxCellStickyEnterPercent
}

func isValidCellStickyExit(v, enter float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= MinCellStickyExitPercent && v < enter
}

// ValidateCellStickyThresholds validates optional enter/exit Sticky-only thresholds.
func ValidateCellStickyThresholds(enter, exit *float64) error {
	effectiveEnter := DefaultCellStickyEnterPercent
	if enter != nil {
		if !isValidCellStickyEnter(*enter) {
			return infraerrors.BadRequest(
				"INVALID_CELL_STICKY_THRESHOLD",
				fmt.Sprintf("sticky_only_enter_percent must be between %.0f and %.0f", MinCellStickyEnterPercent, MaxCellStickyEnterPercent),
			)
		}
		effectiveEnter = *enter
	}
	if exit != nil {
		if !isValidCellStickyExit(*exit, effectiveEnter) {
			return infraerrors.BadRequest(
				"INVALID_CELL_STICKY_THRESHOLD",
				fmt.Sprintf("sticky_only_exit_percent must be >= %.0f and < %.0f", MinCellStickyExitPercent, effectiveEnter),
			)
		}
	}
	return nil
}

// CellStickyResetJitter returns a deterministic duration in [60s, 300s]
// derived from SHA-256("agw-sticky-reset-jitter:" + seed) so multiple Cells
// sharing the same resets_at stagger reopening new-session admission.
func CellStickyResetJitter(seed string) time.Duration {
	sum := sha256.Sum256([]byte("agw-sticky-reset-jitter:" + strings.TrimSpace(seed)))
	span := uint64((CellStickyResetJitterMax - CellStickyResetJitterMin) / time.Second)
	offset := binary.BigEndian.Uint64(sum[:8]) % (span + 1)
	return CellStickyResetJitterMin + time.Duration(offset)*time.Second
}

// NormalizeCellSubjectHash returns the canonical 64-character lowercase hex
// subject_hash when valid, or "" otherwise.
func NormalizeCellSubjectHash(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if len(s) != 64 {
		return ""
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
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

// IsToolGatewayProductionGroup reports whether a group is treated as a
// production group (fail-closed default = true). Only groups explicitly
// labeled as non-production/test/staging/dev/sandbox/lab/qa in their name or
// opted in via description markers are treated as non-production groups.
func IsToolGatewayProductionGroup(name, description string) bool {
	lowerName := strings.ToLower(strings.TrimSpace(name))
	if strings.Contains(lowerName, "non-prod") {
		return false
	}
	tokens := strings.FieldsFunc(lowerName, func(r rune) bool {
		return !((r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'))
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

// ParseCellStickyPolicyFromGroupDescription parses an optional zero-migration
// directive from a group's description, e.g. "[sticky_only:80/75]" or "[sticky_only:82]".
func ParseCellStickyPolicyFromGroupDescription(desc string) *CellStickyPolicy {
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
	if err != nil || !isValidCellStickyEnter(enterVal) {
		return nil
	}
	exitVal := DefaultCellStickyExitPercent
	if len(parts) == 2 {
		parsedExit, err := strconv.ParseFloat(strings.TrimSpace(parts[1]), 64)
		if err != nil || !isValidCellStickyExit(parsedExit, enterVal) {
			return nil
		}
		exitVal = parsedExit
	} else if !isValidCellStickyExit(exitVal, enterVal) {
		return nil
	}
	return &CellStickyPolicy{EnterPercent: enterVal, ExitPercent: exitVal}
}

func extraBoolValue(extra map[string]any, key string) bool {
	if extra == nil {
		return false
	}
	v, _ := extra[key].(bool)
	return v
}

func extraFloatValue(extra map[string]any, keys ...string) (float64, bool) {
	if extra == nil {
		return 0, false
	}
	for _, key := range keys {
		raw, exists := extra[key]
		if !exists || raw == nil {
			continue
		}
		if f, ok := toFloat64Value(raw); ok {
			return f, true
		}
	}
	return 0, false
}

func toFloat64Value(raw any) (float64, bool) {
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

func (a *Account) cellIdentityState() string {
	if a == nil {
		return ""
	}
	if identity := a.GetExtraString("identity_state"); identity != "" {
		return identity
	}
	health, _ := a.Extra["upstream_health"].(map[string]any)
	identity, _ := health["identity_state"].(string)
	return identity
}

// CellSubjectHash returns the normalized 64-hex subject_hash for a Cell account, or "".
func (a *Account) CellSubjectHash() string {
	if a == nil {
		return ""
	}
	return NormalizeCellSubjectHash(a.GetExtraString("subject_hash"))
}

// CellDuplicateSubjectConflict reports whether this Cell is currently blocked
// due to a cross-node duplicate active subject_hash conflict.
func (a *Account) CellDuplicateSubjectConflict() bool {
	return a != nil && extraBoolValue(a.Extra, "duplicate_subject_conflict")
}

// IsCellNonResidentialTestLogin reports whether this Cell is marked as a
// non-residential test login slot (which must be rejected in production groups).
func (a *Account) IsCellNonResidentialTestLogin() bool {
	if a == nil || !a.IsToolGateway() {
		return false
	}
	if !extraBoolValue(a.Extra, "non_residential_test") {
		return false
	}
	return strings.ToLower(strings.TrimSpace(a.GetExtraString("auth_mode"))) != "env"
}

// CellNonResidentialTestBlocked reports whether this Cell was blocked during
// sync because it is a non_residential_test login Cell in a production group.
func (a *Account) CellNonResidentialTestBlocked() bool {
	return a != nil && extraBoolValue(a.Extra, "non_residential_test_blocked")
}

// IsCellLoginSubjectActive reports whether a login Cell is simultaneously active
// and schedulable for cross-node duplicate subject_hash conflict detection.
func (a *Account) IsCellLoginSubjectActive() bool {
	if a == nil || !a.IsToolGateway() || !a.IsActive() || !a.Schedulable || !a.CellNodeSchedulable() {
		return false
	}
	if strings.ToLower(strings.TrimSpace(a.GetExtraString("auth_mode"))) == "env" {
		return false
	}
	if a.cellIdentityState() == "signed_out" {
		return false
	}
	return a.CellSubjectHash() != ""
}

func (a *Account) cellStickySeed() string {
	if a != nil {
		if id := strings.TrimSpace(a.GetExtraString("cell_id")); id != "" {
			return id
		}
		if a.ID > 0 {
			return fmt.Sprintf("account:%d", a.ID)
		}
	}
	return "cell"
}

// ResolveCellStickyPolicy resolves the effective Sticky-only policy with
// precedence: account extra override > group policy > default (85% / 75%).
func (a *Account) ResolveCellStickyPolicy(groupPolicy *CellStickyPolicy) CellStickyPolicy {
	policy := DefaultCellStickyPolicy()
	if groupPolicy != nil {
		if isValidCellStickyEnter(groupPolicy.EnterPercent) {
			policy.EnterPercent = groupPolicy.EnterPercent
		}
		if isValidCellStickyExit(groupPolicy.ExitPercent, policy.EnterPercent) {
			policy.ExitPercent = groupPolicy.ExitPercent
		}
	}
	if a != nil {
		if enter, ok := extraFloatValue(a.Extra, "sticky_only_enter_percent", "sticky_enter_percent"); ok && isValidCellStickyEnter(enter) {
			policy.EnterPercent = enter
			if !isValidCellStickyExit(policy.ExitPercent, policy.EnterPercent) {
				policy.ExitPercent = DefaultCellStickyExitPercent
			}
		}
		if exit, ok := extraFloatValue(a.Extra, "sticky_only_exit_percent", "sticky_exit_percent"); ok && isValidCellStickyExit(exit, policy.EnterPercent) {
			policy.ExitPercent = exit
		}
	}
	return policy
}

// CellStickyOnly evaluates whether this Cell should restrict new-session
// admission (Sticky-only mode) at time now under the effective policy.
//
// Evaluation matches agent-cli's UpstreamHealthTracker.evaluateSticky:
//   - Ignores model_weekly windows.
//   - Enters Sticky-only when any fresh active window utilization >= enter (80%..85%).
//   - Clears Sticky-only with hysteresis only when all active windows are confirmed
//     fresh with utilization < exit (75%).
//   - When a window passes resets_at, holds Sticky-only across a deterministic
//     per-Cell jitter window [resets_at, resets_at + jitter(60s..300s)) unless a
//     fresh post-reset observation already confirmed low utilization.
func (a *Account) CellStickyOnly(now time.Time, groupPolicy *CellStickyPolicy) bool {
	if a == nil {
		return false
	}
	health, _ := a.Extra["upstream_health"].(map[string]any)
	wasSticky := extraBoolValue(health, "sticky_only") || extraBoolValue(a.Extra, "sticky_only_active")

	quota, _ := a.Extra["quota_snapshot"].(map[string]any)
	windows, _ := quota["windows"].([]any)
	if len(windows) == 0 {
		return wasSticky
	}

	policy := a.ResolveCellStickyPolicy(groupPolicy)
	jitter := CellStickyResetJitter(a.cellStickySeed())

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
		util, hasUtil := toFloat64Value(w["utilization"])

		if resetsAt != nil && !resetsAt.After(now) {
			// Window crossed resets_at.
			if !observedAt.IsZero() && !observedAt.Before(*resetsAt) && (freshness == "" || freshness == "fresh") && hasUtil {
				// Fresh observation already recorded at/after resets_at.
				if util > maxUse {
					maxUse = util
				}
				continue
			}
			releaseAt := resetsAt.Add(jitter)
			if now.Before(releaseAt) {
				// Within deterministic [resets_at, resets_at + 60s..300s) release window:
				// keep Sticky-only if this window had triggered or could still be holding it.
				if !hasUtil || util >= policy.EnterPercent || (wasSticky && util >= policy.ExitPercent) {
					jitterHold = true
				}
			}
			// Past resets_at + jitter: pre-reset window expired.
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

// ValidateCellStickyExtraUpdates validates optional Sticky-only threshold keys
// in an account extra update map.
func ValidateCellStickyExtraUpdates(extra map[string]any) error {
	if len(extra) == 0 {
		return nil
	}
	var enterPtr, exitPtr *float64
	for _, key := range []string{"sticky_only_enter_percent", "sticky_enter_percent"} {
		if raw, exists := extra[key]; exists && raw != nil {
			v, ok := toFloat64Value(raw)
			if !ok {
				return infraerrors.BadRequest("INVALID_CELL_STICKY_THRESHOLD", key+" must be a valid number")
			}
			enterPtr = &v
		}
	}
	for _, key := range []string{"sticky_only_exit_percent", "sticky_exit_percent"} {
		if raw, exists := extra[key]; exists && raw != nil {
			v, ok := toFloat64Value(raw)
			if !ok {
				return infraerrors.BadRequest("INVALID_CELL_STICKY_THRESHOLD", key+" must be a valid number")
			}
			exitPtr = &v
		}
	}
	return ValidateCellStickyThresholds(enterPtr, exitPtr)
}

type cachedCellGroupStickyPolicies struct {
	policies  map[string]CellStickyPolicy
	expiresAt int64
}

var (
	cellGroupStickyPoliciesCache atomic.Value
	cellGroupStickyPoliciesSF    singleflight.Group
)

func resetCellGroupStickyPoliciesCache() {
	cellGroupStickyPoliciesSF.Forget(SettingKeyToolGatewayGroupStickyPolicies)
	cellGroupStickyPoliciesCache.Store(&cachedCellGroupStickyPolicies{})
}

func parseCellGroupStickyPoliciesJSON(raw string) map[string]CellStickyPolicy {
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
	out := make(map[string]CellStickyPolicy, len(parsed))
	for key, item := range parsed {
		policy := DefaultCellStickyPolicy()
		if item.EnterPercent != nil {
			if !isValidCellStickyEnter(*item.EnterPercent) {
				continue
			}
			policy.EnterPercent = *item.EnterPercent
		}
		if item.ExitPercent != nil {
			if !isValidCellStickyExit(*item.ExitPercent, policy.EnterPercent) {
				continue
			}
			policy.ExitPercent = *item.ExitPercent
		} else if !isValidCellStickyExit(policy.ExitPercent, policy.EnterPercent) {
			continue
		}
		out[strings.TrimSpace(key)] = policy
	}
	return out
}

// GetToolGatewayGroupStickyPolicy returns the optional per-group (or "default")
// Sticky-only policy from the existing settings table without schema migrations.
func (s *SettingService) GetToolGatewayGroupStickyPolicy(ctx context.Context, groupID int64) *CellStickyPolicy {
	if s == nil || s.settingRepo == nil {
		return nil
	}
	policies := s.loadCellGroupStickyPolicies(ctx)
	if len(policies) == 0 {
		return nil
	}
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
	return nil
}

func (s *SettingService) loadCellGroupStickyPolicies(ctx context.Context) map[string]CellStickyPolicy {
	if cached, ok := cellGroupStickyPoliciesCache.Load().(*cachedCellGroupStickyPolicies); ok && cached != nil {
		if time.Now().UnixNano() < cached.expiresAt {
			return cached.policies
		}
	}
	res, _, _ := cellGroupStickyPoliciesSF.Do(SettingKeyToolGatewayGroupStickyPolicies, func() (any, error) {
		if cached, ok := cellGroupStickyPoliciesCache.Load().(*cachedCellGroupStickyPolicies); ok && cached != nil {
			if time.Now().UnixNano() < cached.expiresAt {
				return cached.policies, nil
			}
		}
		dbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cellStickyPolicyDBTimeout)
		defer cancel()
		raw, err := s.settingRepo.GetValue(dbCtx, SettingKeyToolGatewayGroupStickyPolicies)
		if err != nil {
			if errors.Is(err, ErrSettingNotFound) {
				cellGroupStickyPoliciesCache.Store(&cachedCellGroupStickyPolicies{
					policies:  nil,
					expiresAt: time.Now().Add(cellStickyPolicyCacheTTL).UnixNano(),
				})
				return map[string]CellStickyPolicy(nil), nil
			}
			slog.Warn("failed to load tool_gateway_group_sticky_policies", "error", err)
			cellGroupStickyPoliciesCache.Store(&cachedCellGroupStickyPolicies{
				policies:  nil,
				expiresAt: time.Now().Add(cellStickyPolicyErrorTTL).UnixNano(),
			})
			return map[string]CellStickyPolicy(nil), nil
		}
		policies := parseCellGroupStickyPoliciesJSON(raw)
		cellGroupStickyPoliciesCache.Store(&cachedCellGroupStickyPolicies{
			policies:  policies,
			expiresAt: time.Now().Add(cellStickyPolicyCacheTTL).UnixNano(),
		})
		return policies, nil
	})
	policies, _ := res.(map[string]CellStickyPolicy)
	return policies
}

// ToolGatewaySubjectConflictRepository provides optional transactional helpers
// for checking and clearing cross-node duplicate subject_hash conflicts during
// admin scheduling changes without expanding unrelated AccountRepository stubs.
type ToolGatewaySubjectConflictRepository interface {
	HasActiveDuplicateCellSubject(ctx context.Context, excludeAccountID int64, subjectHash, nodeID, cellID string) (bool, error)
	ClearCellDuplicateSubjectConflict(ctx context.Context, accountID int64) error
}
