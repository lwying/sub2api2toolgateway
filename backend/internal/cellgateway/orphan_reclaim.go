package cellgateway

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	orphanReclaimSettleGrace    = 60 * time.Second
	orphanReclaimSubagentGrace  = 3 * time.Minute
	orphanReclaimMainGrace      = 10 * time.Minute
	orphanReclaimStopCooldown   = 60 * time.Second
	orphanReclaimAccountTimeout = 10 * time.Second
	orphanReclaimMaxTracked     = 256
	orphanReclaimMaxModels      = 16
)

var defaultReclaimModelFamilies = []string{"opus", "sonnet", "haiku"}

// StoppedToolWaitHoldReleaser is an optional ledger extension that releases an
// orphaned tool_wait hold strictly after every active target in the sessionTree
// has confirmed stopped (zero remaining or failed targets), without ever
// touching 30-day sticky session bindings or active run_posts.
type StoppedToolWaitHoldReleaser interface {
	ReleaseStoppedToolWaitHold(ctx context.Context, accountID int64, sessionID string) error
}

// PlatformSchedulingThresholdReader is an optional ledger extension exposing the
// platform-level scheduling threshold fallback (1..100, or 0 when unset).
type PlatformSchedulingThresholdReader interface {
	PlatformSchedulingThreshold(ctx context.Context, platform string) int
}

// OrphanReclaimer is an optional Turnstile extension invoked periodically to
// reclaim EMITTED orphan runs stranded on hard rate-limited / threshold-locked
// Cells past their ADR-0002 grace windows.
type OrphanReclaimer interface {
	ReclaimRateLimitedOrphans(ctx context.Context) error
}

type hardLimitRejectState struct {
	firstRejectedAt          time.Time
	lastRejectedAt           time.Time
	firstObservedHardLimitAt time.Time
	until                    time.Time
	seededFromSync           bool
	models                   map[string]struct{}
}

func cloneModelSet(src map[string]struct{}) map[string]struct{} {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string]struct{}, len(src))
	for k := range src {
		dst[k] = struct{}{}
	}
	return dst
}

func (g *Gateway) recordHardLimitBoundReject(accountID int64, model string, until time.Time, hasInFlight bool, now time.Time) {
	if g == nil || accountID <= 0 || !hasInFlight {
		return
	}
	trimmedModel := strings.TrimSpace(model)
	g.orphanReclaimMu.Lock()
	defer g.orphanReclaimMu.Unlock()
	if g.hardLimitRejects == nil {
		g.hardLimitRejects = make(map[int64]hardLimitRejectState)
	}
	if len(g.hardLimitRejects) > orphanReclaimMaxTracked {
		g.pruneOrphanTrackingLocked(now)
	}
	existing, exists := g.hardLimitRejects[accountID]
	if !exists || existing.seededFromSync || (!existing.until.IsZero() && !existing.until.After(now)) {
		st := hardLimitRejectState{
			firstRejectedAt:          now,
			lastRejectedAt:           now,
			firstObservedHardLimitAt: now,
			until:                    until,
			seededFromSync:           false,
		}
		if trimmedModel != "" {
			st.models = map[string]struct{}{trimmedModel: {}}
		}
		g.hardLimitRejects[accountID] = st
		return
	}
	existing.lastRejectedAt = now
	if existing.firstObservedHardLimitAt.IsZero() {
		existing.firstObservedHardLimitAt = now
	}
	if until.After(existing.until) {
		existing.until = until
	}
	if trimmedModel != "" {
		if existing.models == nil {
			existing.models = make(map[string]struct{})
		}
		if len(existing.models) < orphanReclaimMaxModels {
			existing.models[trimmedModel] = struct{}{}
		}
	}
	g.hardLimitRejects[accountID] = existing
}

func (g *Gateway) seedOrphanReclaimCandidate(accountID int64, now time.Time) {
	if g == nil || accountID <= 0 {
		return
	}
	g.orphanReclaimMu.Lock()
	defer g.orphanReclaimMu.Unlock()
	if g.hardLimitRejects == nil {
		g.hardLimitRejects = make(map[int64]hardLimitRejectState)
	}
	if _, exists := g.hardLimitRejects[accountID]; exists {
		return
	}
	if len(g.hardLimitRejects) > orphanReclaimMaxTracked {
		g.pruneOrphanTrackingLocked(now)
	}
	// Leave firstObservedHardLimitAt zero so the first tick that actually
	// observes a hard limit stamps it and enforces the full 60s settle grace.
	g.hardLimitRejects[accountID] = hardLimitRejectState{
		firstRejectedAt: now,
		lastRejectedAt:  now,
		seededFromSync:  true,
	}
}

func (g *Gateway) stampFirstObservedHardLimit(accountID int64, now time.Time) {
	g.orphanReclaimMu.Lock()
	defer g.orphanReclaimMu.Unlock()
	st, ok := g.hardLimitRejects[accountID]
	if !ok {
		return
	}
	if st.firstObservedHardLimitAt.IsZero() {
		st.firstObservedHardLimitAt = now
		g.hardLimitRejects[accountID] = st
	}
}

func (g *Gateway) reserveOrphanStopCooldown(key string, now time.Time) bool {
	g.orphanReclaimMu.Lock()
	defer g.orphanReclaimMu.Unlock()
	if g.orphanStopCooldowns == nil {
		g.orphanStopCooldowns = make(map[string]time.Time)
	}
	if len(g.orphanStopCooldowns) > orphanReclaimMaxTracked {
		g.pruneOrphanTrackingLocked(now)
	}
	if last, ok := g.orphanStopCooldowns[key]; ok && now.Sub(last) < orphanReclaimStopCooldown {
		return false
	}
	g.orphanStopCooldowns[key] = now
	return true
}

func (g *Gateway) pruneOrphanTrackingLocked(now time.Time) {
	for k, last := range g.orphanStopCooldowns {
		if now.Sub(last) >= orphanReclaimStopCooldown {
			delete(g.orphanStopCooldowns, k)
		}
	}
	for id, st := range g.hardLimitRejects {
		if (!st.until.IsZero() && !st.until.After(now)) || now.Sub(st.lastRejectedAt) > 2*orphanReclaimMainGrace {
			delete(g.hardLimitRejects, id)
		}
	}
}

func (g *Gateway) deleteHardLimitCandidate(accountID int64) {
	g.orphanReclaimMu.Lock()
	defer g.orphanReclaimMu.Unlock()
	delete(g.hardLimitRejects, accountID)
}

func jsonInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case float64:
		return int64(x), true
	case int64:
		return x, true
	case int:
		return int64(x), true
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64)
		return n, err == nil
	default:
		return 0, false
	}
}

func isActiveRateLimitCooldownMap(cd map[string]any, now time.Time) bool {
	if !IsCooldownActive(cd, now) {
		return false
	}
	state, _ := cd["state"].(string)
	reason, _ := cd["reason_code"].(string)
	lowState := strings.ToLower(strings.TrimSpace(state))
	lowReason := strings.ToLower(strings.TrimSpace(reason))
	if lowState == "overloaded" || lowReason == "overloaded" {
		return false
	}
	if lowState == "rate_limited" {
		return true
	}
	return lowState == "cooldown" && (lowReason == "rate_limit" || lowReason == "rate_limited")
}

func accountHasAnyHardRateLimit(acc *CellAccount, recordedModels map[string]struct{}, now time.Time, platformThreshold int) bool {
	if acc == nil {
		return false
	}
	families := make([]string, 0, len(defaultReclaimModelFamilies)+len(recordedModels))
	addFamily := func(fam string) {
		trimmed := strings.ToLower(strings.TrimSpace(fam))
		if trimmed != "" && !slices.Contains(families, trimmed) {
			families = append(families, trimmed)
		}
	}
	for _, fam := range defaultReclaimModelFamilies {
		addFamily(fam)
	}
	for m := range recordedModels {
		for _, fam := range acc.requestedModelFamilies(m) {
			addFamily(fam)
		}
	}
	if quota, ok := acc.Extra["quota_snapshot"].(map[string]any); ok {
		if windows, ok := quota["windows"].([]any); ok {
			for _, rawWin := range windows {
				w, ok := rawWin.(map[string]any)
				if !ok {
					continue
				}
				if strings.EqualFold(strings.TrimSpace(stringFromAny(w["kind"])), "model_weekly") {
					addFamily(modelWeeklyScopeFamily(strings.ToLower(strings.TrimSpace(stringFromAny(w["scope"])))))
				}
			}
		}
	}

	if active, _ := EvaluateSchedulingThresholdCooldown(acc.ID, acc.Credentials, acc.Extra, families, now, platformThreshold); active {
		return true
	}
	if baseState, _ := acc.BaseHardCooldownDetail("", now); baseState == "rate_limited" {
		return true
	}
	for m := range recordedModels {
		if st, _ := acc.BaseHardCooldownDetail(m, now); st == "rate_limited" {
			return true
		}
	}
	if health, ok := acc.Extra["upstream_health"].(map[string]any); ok {
		if models, ok := health["model_cooldowns"].(map[string]any); ok {
			for _, raw := range models {
				if cd, ok := raw.(map[string]any); ok && isActiveRateLimitCooldownMap(cd, now) {
					return true
				}
			}
		}
	}
	if mrl, ok := acc.Extra["model_rate_limits"].(map[string]any); ok {
		for _, raw := range mrl {
			entry, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			rawReset, _ := entry["rate_limit_reset_at"].(string)
			trimmed := strings.TrimSpace(rawReset)
			if trimmed == "" {
				continue
			}
			if resetAt, err := time.Parse(time.RFC3339, trimmed); err == nil && now.Before(resetAt) {
				return true
			}
			if resetAt, err := time.Parse(time.RFC3339Nano, trimmed); err == nil && now.Before(resetAt) {
				return true
			}
		}
	}
	return false
}

// ReclaimRateLimitedOrphans stops EMITTED orphan runs stranded past their
// grace window (3m subagent / 10m main) strictly on Cells currently locked by
// account_scheduling_threshold (account/platform, including model_weekly) or
// rate_limited cooldowns (account or model-level). It enforces a uniform 60s
// settle grace after first observing the hard limit, isolates per-account calls
// with a 10s sub-timeout, and releases tool_wait holds strictly after every
// active target in that session has confirmed stopped. 30-day sticky session
// bindings are never deleted.
func (g *Gateway) ReclaimRateLimitedOrphans(ctx context.Context) error {
	if g == nil || g.ledger == nil || g.transport == nil {
		return nil
	}
	now := g.now()

	g.orphanReclaimMu.Lock()
	if len(g.hardLimitRejects) == 0 {
		g.orphanReclaimMu.Unlock()
		return nil
	}
	candidates := make(map[int64]hardLimitRejectState, len(g.hardLimitRejects))
	for id, st := range g.hardLimitRejects {
		cp := st
		cp.models = cloneModelSet(st.models)
		candidates[id] = cp
	}
	g.orphanReclaimMu.Unlock()

	platformThreshold := 0
	if reader, ok := g.ledger.(PlatformSchedulingThresholdReader); ok {
		platformThreshold = reader.PlatformSchedulingThreshold(ctx, "anthropic")
	}

	releaser, canRelease := g.ledger.(StoppedToolWaitHoldReleaser)

	for accountID, state := range candidates {
		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		g.reclaimAccountOrphans(ctx, accountID, state, now, platformThreshold, releaser, canRelease)
	}
	return nil
}

func (g *Gateway) reclaimAccountOrphans(
	parentCtx context.Context,
	accountID int64,
	state hardLimitRejectState,
	now time.Time,
	platformThreshold int,
	releaser StoppedToolWaitHoldReleaser,
	canRelease bool,
) {
	baseCtx := parentCtx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	accCtx, cancel := context.WithTimeout(baseCtx, orphanReclaimAccountTimeout)
	defer cancel()

	acc, err := g.ledger.GetAccount(accCtx, accountID)
	if err != nil || acc == nil || !acc.IsToolGateway() {
		if acc == nil {
			g.deleteHardLimitCandidate(accountID)
		}
		return
	}
	if !acc.HasControl() {
		return
	}

	if !accountHasAnyHardRateLimit(acc, state.models, now, platformThreshold) {
		g.deleteHardLimitCandidate(accountID)
		return
	}

	// Uniform 60s settle grace for BOTH 429-recorded and SyncNodeBatch-seeded candidates.
	if state.firstObservedHardLimitAt.IsZero() {
		g.stampFirstObservedHardLimit(accountID, now)
		return
	}
	if now.Sub(state.firstObservedHardLimitAt) < orphanReclaimSettleGrace {
		return
	}

	detail, _, err := g.callFleetAction(accCtx, acc, ControlActionHealthDetail, nil, "", "")
	if err != nil {
		slog.Warn("tool_gateway_orphan_reclaim_health_failed",
			"reason", "rate_limited_orphan_reclaim",
			"account_id", accountID,
			"cell_id", acc.ExtraString("cell_id"),
			"err", err,
		)
		return
	}
	measured, _ := detail["active_targets_measured"].(bool)
	if !measured {
		return
	}
	rawTargets, _ := detail["active_run_targets"].([]any)
	if len(rawTargets) == 0 {
		if state.seededFromSync || now.Sub(state.lastRejectedAt) > orphanReclaimMainGrace {
			g.deleteHardLimitCandidate(accountID)
		}
		return
	}

	sessionAnyStopped := make(map[string]bool)
	sessionHasUnstopped := make(map[string]bool)

	for _, rawTarget := range rawTargets {
		if accCtx.Err() != nil {
			return
		}
		target, ok := rawTarget.(map[string]any)
		if !ok {
			continue
		}
		scopeRaw, _ := target["scope"].(map[string]any)
		tenant, _ := scopeRaw["tenant"].(string)
		runtime, _ := scopeRaw["runtime"].(string)
		session, _ := scopeRaw["session"].(string)
		agent, _ := scopeRaw["agent"].(string)
		branch, _ := scopeRaw["branch"].(string)
		owner, _ := target["owner"].(string)
		incarnation, _ := target["incarnation"].(string)
		run, _ := target["run"].(string)
		generation, _ := target["generation"].(string)
		fence, fenceOK := jsonInt64(target["fence"])
		emittedCalls, _ := jsonInt64(target["emitted_calls"])
		approvalWaitMS, _ := jsonInt64(target["approval_wait_ms"])

		if emittedCalls <= 0 ||
			tenant == "" || runtime == "" || session == "" ||
			owner == "" || incarnation == "" || run == "" || generation == "" ||
			!fenceOK || fence <= 0 {
			if session != "" {
				sessionHasUnstopped[session] = true
			}
			continue
		}

		grace := orphanReclaimMainGrace
		if agent != "" {
			grace = orphanReclaimSubagentGrace
		}
		if time.Duration(approvalWaitMS)*time.Millisecond < grace {
			sessionHasUnstopped[session] = true
			continue
		}

		cooldownKey := fmt.Sprintf("%d|%s|%s", accountID, run, generation)
		if !g.reserveOrphanStopCooldown(cooldownKey, now) {
			sessionHasUnstopped[session] = true
			continue
		}

		scopeMap := map[string]any{
			"tenant":  tenant,
			"runtime": runtime,
			"session": session,
		}
		if agent != "" {
			scopeMap["agent"] = agent
		}
		if branch != "" {
			scopeMap["branch"] = branch
		}
		// Do NOT include unknown keys such as "reason": nodeadm stop-run decodes
		// operatorcontrol.StopRequest with DisallowUnknownFields().
		stopBody := map[string]any{
			"scope":        scopeMap,
			"owner":        owner,
			"incarnation":  incarnation,
			"run":          run,
			"fence":        fence,
			"generation":   generation,
			"operation_id": fmt.Sprintf("orphan-reclaim-%s-%d", run, now.UTC().UnixNano()),
		}
		if err := ValidateCellStopRunPayload(stopBody); err != nil {
			sessionHasUnstopped[session] = true
			continue
		}
		_, _, stopErr := g.callFleetAction(accCtx, acc, ControlActionStopRun, stopBody, "", "")
		if stopErr != nil {
			slog.Warn("tool_gateway_orphan_reclaim_stop_failed",
				"reason", "rate_limited_orphan_reclaim",
				"account_id", accountID,
				"cell_id", acc.ExtraString("cell_id"),
				"run", run,
				"err", stopErr,
			)
			sessionHasUnstopped[session] = true
			continue
		}
		slog.Info("tool_gateway_orphan_reclaimed",
			"reason", "rate_limited_orphan_reclaim",
			"account_id", accountID,
			"cell_id", acc.ExtraString("cell_id"),
			"run", run,
			"is_subagent", agent != "",
		)
		sessionAnyStopped[session] = true
	}

	if canRelease {
		for session := range sessionAnyStopped {
			if sessionHasUnstopped[session] {
				continue
			}
			if err := releaser.ReleaseStoppedToolWaitHold(accCtx, accountID, session); err != nil {
				slog.Warn("tool_gateway_orphan_reclaim_hold_release_failed",
					"reason", "rate_limited_orphan_reclaim",
					"account_id", accountID,
					"cell_id", acc.ExtraString("cell_id"),
					"err", err,
				)
			}
		}
	}
}
