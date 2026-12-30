package service

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
)

const (
	DefaultCellStickyEnterPercent = cellgateway.DefaultStickyEnterPercent
	MinCellStickyEnterPercent     = cellgateway.MinStickyEnterPercent
	MaxCellStickyEnterPercent     = cellgateway.MaxStickyEnterPercent

	DefaultCellStickyExitPercent = cellgateway.DefaultStickyExitPercent
	MinCellStickyExitPercent     = cellgateway.MinStickyExitPercent

	CellStickyResetJitterMin = cellgateway.StickyResetJitterMin
	CellStickyResetJitterMax = cellgateway.StickyResetJitterMax

	CellDuplicateSubjectReason       = cellgateway.DuplicateSubjectReason
	CellNonResidentialTestProdReason = cellgateway.NonResidentialTestProdReason

	SettingKeyToolGatewayGroupStickyPolicies = cellgateway.SettingKeyGroupStickyPolicies

	cellStickyPolicyCacheTTL  = 30 * time.Second
	cellStickyPolicyErrorTTL  = 5 * time.Second
	cellStickyPolicyDBTimeout = 2 * time.Second
)

// CellStickyPolicy configures the Sticky-only utilization soft threshold and
// hysteresis clear threshold for a Cell or ToolGateway group.
type CellStickyPolicy = cellgateway.StickyPolicy

func DefaultCellStickyPolicy() CellStickyPolicy {
	return cellgateway.DefaultStickyPolicy()
}

// ValidateCellStickyThresholds validates optional enter/exit Sticky-only thresholds.
func ValidateCellStickyThresholds(enter, exit *float64) error {
	return cellgateway.ValidateStickyThresholds(enter, exit)
}

// CellStickyResetJitter returns a deterministic duration in [60s, 300s]
// derived from SHA-256("agw-sticky-reset-jitter:" + seed).
func CellStickyResetJitter(seed string) time.Duration {
	return cellgateway.StickyResetJitter(seed)
}

// NormalizeCellSubjectHash returns the canonical 64-character lowercase hex
// subject_hash when valid, or "" otherwise.
func NormalizeCellSubjectHash(raw string) string {
	return cellgateway.NormalizeSubjectHash(raw)
}

// IsToolGatewayProductionGroup reports whether a group is treated as a
// production group (fail-closed default = true).
func IsToolGatewayProductionGroup(name, description string) bool {
	return cellgateway.IsProductionGroup(name, description)
}

// ParseCellStickyPolicyFromGroupDescription parses an optional zero-migration
// directive from a group's description, e.g. "[sticky_only:80/75]" or "[sticky_only:90/80]".
func ParseCellStickyPolicyFromGroupDescription(desc string) *CellStickyPolicy {
	return cellgateway.ParseStickyPolicyFromGroupDescription(desc)
}

func extraBoolValue(extra map[string]any, key string) bool {
	return cellgateway.ExtraBool(extra, key)
}

func toFloat64Value(raw any) (float64, bool) {
	return cellgateway.ToFloat64(raw)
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

// ResolveCellStickyPolicy splits into the two explicit B4 queries:
//   - groupPolicy == nil -> Query 1 (Intrinsic lifecycle projection: admin override > node_sticky_only_* > 85/75)
//   - groupPolicy != nil -> Query 2 (Traffic-group admission: admin override > group > node_sticky_only_* > 85/75,
//     clamped to physical Cell floor effectiveEnter=min(resolvedEnter,nodeEnter), effectiveExit=min(resolvedExit,effectiveEnter-1)).
func (a *Account) ResolveCellStickyPolicy(groupPolicy *CellStickyPolicy) CellStickyPolicy {
	var extra map[string]any
	maxMain := 0
	if a != nil {
		extra = a.Extra
		maxMain = a.CellEffectiveMaxMainSessions()
	}
	if groupPolicy == nil {
		return cellgateway.ResolveIntrinsicStickyPolicyWithConcurrency(extra, maxMain)
	}
	return cellgateway.ResolveTrafficGroupStickyPolicyWithConcurrency(extra, maxMain, groupPolicy)
}

// CellStickyOnly evaluates Sticky-only status without an external Redis group latch
// (Query 1 when groupPolicy == nil, Query 2 when groupPolicy != nil).
func (a *Account) CellStickyOnly(now time.Time, groupPolicy *CellStickyPolicy) bool {
	return a.CellStickyOnlyForGroup(now, groupPolicy, false)
}

// CellStickyOnlyForGroup evaluates Sticky-only status incorporating an optional
// per-(account, group) Redis hysteresis latch tg_sticky:<acc>:<grp>.
func (a *Account) CellStickyOnlyForGroup(now time.Time, groupPolicy *CellStickyPolicy, wasGroupSticky bool) bool {
	if a == nil {
		return false
	}
	maxMain := a.CellEffectiveMaxMainSessions()
	if groupPolicy == nil && !wasGroupSticky {
		return cellgateway.EvaluateIntrinsicStickyOnlyWithConcurrency(a.ID, a.Extra, maxMain, now)
	}
	return cellgateway.EvaluateTrafficGroupStickyOnlyWithConcurrency(a.ID, a.Extra, maxMain, now, groupPolicy, wasGroupSticky)
}

// ValidateCellStickyExtraUpdates validates optional Sticky-only threshold keys
// in an admin account extra update map.
func ValidateCellStickyExtraUpdates(extra map[string]any) error {
	return cellgateway.ValidateAdminStickyExtraUpdates(extra)
}

type cachedCellGroupStickyPolicies struct {
	policies  map[string]CellStickyPolicy
	expiresAt int64
}

func parseCellGroupStickyPoliciesJSON(raw string) map[string]CellStickyPolicy {
	return cellgateway.ParseGroupStickyPoliciesJSON(raw)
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
	if cached, ok := s.cellGroupStickyPoliciesCache.Load().(*cachedCellGroupStickyPolicies); ok && cached != nil {
		if time.Now().UnixNano() < cached.expiresAt {
			return cached.policies
		}
	}
	res, _, _ := s.cellGroupStickyPoliciesSF.Do(SettingKeyToolGatewayGroupStickyPolicies, func() (any, error) {
		if cached, ok := s.cellGroupStickyPoliciesCache.Load().(*cachedCellGroupStickyPolicies); ok && cached != nil {
			if time.Now().UnixNano() < cached.expiresAt {
				return cached.policies, nil
			}
		}
		dbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cellStickyPolicyDBTimeout)
		defer cancel()
		raw, err := s.settingRepo.GetValue(dbCtx, SettingKeyToolGatewayGroupStickyPolicies)
		if err != nil {
			if errors.Is(err, ErrSettingNotFound) {
				s.cellGroupStickyPoliciesCache.Store(&cachedCellGroupStickyPolicies{
					policies:  nil,
					expiresAt: time.Now().Add(cellStickyPolicyCacheTTL).UnixNano(),
				})
				return map[string]CellStickyPolicy(nil), nil
			}
			slog.Warn("failed to load tool_gateway_group_sticky_policies", "error", err)
			s.cellGroupStickyPoliciesCache.Store(&cachedCellGroupStickyPolicies{
				policies:  nil,
				expiresAt: time.Now().Add(cellStickyPolicyErrorTTL).UnixNano(),
			})
			return map[string]CellStickyPolicy(nil), nil
		}
		policies := parseCellGroupStickyPoliciesJSON(raw)
		s.cellGroupStickyPoliciesCache.Store(&cachedCellGroupStickyPolicies{
			policies:  policies,
			expiresAt: time.Now().Add(cellStickyPolicyCacheTTL).UnixNano(),
		})
		return policies, nil
	})
	policies, _ := res.(map[string]CellStickyPolicy)
	return policies
}

func (a *Account) toCellGatewayAccount() *cellgateway.CellAccount {
	if a == nil {
		return nil
	}
	proxyURL := ""
	if a.Proxy != nil {
		proxyURL = a.Proxy.URL()
	}
	var groupIDs []int64
	if len(a.GroupIDs) > 0 {
		groupIDs = append([]int64(nil), a.GroupIDs...)
	} else if len(a.AccountGroups) > 0 {
		groupIDs = make([]int64, 0, len(a.AccountGroups))
		for _, ag := range a.AccountGroups {
			groupIDs = append(groupIDs, ag.GroupID)
		}
	}
	return &cellgateway.CellAccount{
		ID:                      a.ID,
		Name:                    a.Name,
		Platform:                a.Platform,
		Type:                    a.Type,
		Status:                  a.Status,
		Schedulable:             a.Schedulable,
		Concurrency:             a.Concurrency,
		Priority:                a.Priority,
		AutoPauseOnExpired:      a.AutoPauseOnExpired,
		ExpiresAt:               a.ExpiresAt,
		RateLimitResetAt:        a.RateLimitResetAt,
		OverloadUntil:           a.OverloadUntil,
		TempUnschedulableUntil:  a.TempUnschedulableUntil,
		TempUnschedulableReason: a.TempUnschedulableReason,
		QuotaExceeded:           a.SupportsAccountQuota() && a.IsQuotaExceeded(),
		ProxyURL:                proxyURL,
		GroupIDs:                groupIDs,
		Credentials:             a.Credentials,
		Extra:                   a.Extra,
	}
}
