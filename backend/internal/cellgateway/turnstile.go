package cellgateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultClientDisconnectDrainTimeout = 90 * time.Second
	defaultSelectionWaitTimeout         = 30 * time.Second
	defaultQueueMaxWaiting              = 100
	maxProfitControlVetoAttempts        = 10
)

var errProfitVetoExhausted = errors.New("all candidates rejected by group profit control")

type failoverCandidateError struct {
	statusCode     int
	headers        http.Header
	body           []byte
	segmentOutcome string
}

func (e *failoverCandidateError) Error() string {
	return "cell candidate refused before start"
}

func (g *Gateway) disconnectDrainTimeout() time.Duration {
	if g != nil && g.drainTimeoutOverride > 0 {
		return g.drainTimeoutOverride
	}
	return defaultClientDisconnectDrainTimeout
}

func (g *Gateway) fallbackMaxWaiting() int {
	if g != nil && g.cfg != nil && g.cfg.Gateway.Scheduling.FallbackMaxWaiting > 0 {
		return g.cfg.Gateway.Scheduling.FallbackMaxWaiting
	}
	return defaultQueueMaxWaiting
}

func (g *Gateway) downstreamRetryAfterMaxSeconds() int {
	if g != nil && g.cfg != nil && g.cfg.Gateway.RetryAfterMaxSeconds > 0 {
		return g.cfg.Gateway.RetryAfterMaxSeconds
	}
	return defaultRetryAfterMaxSeconds
}

func (g *Gateway) now() time.Time {
	if g != nil && g.ledger != nil {
		if cp, ok := g.ledger.(interface{ Now() time.Time }); ok {
			return cp.Now()
		}
	}
	return time.Now()
}

// HandleSegment executes the unified Cell Turnstile data-plane pipeline for
// POST /v1/messages, /v1/messages/*, and /v1/messages/count_tokens.
//
// Non-Cell ordinary groups return handled == false with zero side effects.
// Whenever receipt != nil (even if err != nil), the caller MUST record usage
// via mandatory billing without applying ForceCacheBilling.
func (g *Gateway) HandleSegment(ctx context.Context, req SegmentRequest) (bool, *BillingReceipt, error) {
	if g == nil || g.ledger == nil || req.GroupID == nil || *req.GroupID <= 0 {
		return false, nil, nil
	}
	if req.Header != nil {
		StripInboundSpoofedAGWHeaders(req.Header)
	}
	sessionHeader := ""
	if req.Header != nil {
		sessionHeader = req.Header.Get(ClaudeCodeSessionHeader)
	}

	verdict, err := g.Preflight(ctx, req.GroupID, sessionHeader)
	if err != nil {
		g.writeTurnstileError(req, http.StatusServiceUnavailable, "api_error", ErrCellUnavailable.Error(), nil)
		return true, nil, nil
	}
	if !verdict.Dedicated {
		return false, nil, nil
	}
	ctx = WithPreflightVerdict(ctx, verdict)

	groupID := *req.GroupID
	if req.Hooks.ValidateGroupAndPlatform != nil {
		validatedCtx, vErr := req.Hooks.ValidateGroupAndPlatform(ctx, groupID, req.Model)
		if errors.Is(vErr, ErrClientOSNotAllowed) {
			if req.Hooks.OnClientBusinessLimited != nil {
				req.Hooks.OnClientBusinessLimited("local_policy_denied")
			}
			g.writeTurnstileError(req, http.StatusForbidden, "permission_error", ErrClientOSNotAllowed.Error(), nil)
			return true, nil, nil
		}
		if vErr != nil {
			g.writeTurnstileError(req, http.StatusServiceUnavailable, "api_error", ErrCellUnavailable.Error(), nil)
			return true, nil, nil
		}
		if validatedCtx != nil {
			ctx = validatedCtx
		}
	}

	if req.UserID <= 0 {
		g.writeTurnstileError(req, http.StatusBadRequest, "invalid_request_error", "An explicit valid conversation identifier is required", nil)
		return true, nil, nil
	}

	isSubpath := !req.CountOnly && req.Subpath != ""
	hasSessionHeader := req.Header != nil && len(req.Header.Values(ClaudeCodeSessionHeader)) > 0
	syntheticSession := !req.CountOnly && !hasSessionHeader && (isSubpath || IsStatelessSideRequest(req.Body) || IsEphemeralSideQuery(req.Header, req.Body))
	var sessReq SessionRequest
	if syntheticSession {
		sessReq = SessionRequest{
			ID:          "agw-side-" + NewFenceUUID(),
			SideRequest: true,
		}
	} else {
		sessReq, err = ParseSessionRequest(req.Header, req.Body)
		if err != nil {
			g.writeTurnstileError(req, http.StatusBadRequest, "invalid_request_error", "An explicit valid conversation identifier is required", nil)
			return true, nil, nil
		}
	}

	if err := ValidateRequest(req.Body, req.Model); err != nil {
		g.writeTurnstileError(req, http.StatusBadRequest, "invalid_request_error", err.Error(), nil)
		return true, nil, nil
	}

	var stickyPolicy *StickyPolicy
	if req.Hooks.GroupStickyPolicy != nil {
		stickyPolicy = req.Hooks.GroupStickyPolicy(ctx, groupID)
	}

	var platformThreshold int
	platformThresholdSet := req.Hooks.PlatformSchedulingThreshold != nil
	if platformThresholdSet {
		platformThreshold = req.Hooks.PlatformSchedulingThreshold(ctx)
	}
	post := CellPost{
		Key:                            SessionKey{Group: groupID, User: req.UserID, ID: sessReq.ID},
		Model:                          req.Model,
		CountOnly:                      req.CountOnly,
		SideRequest:                    !req.CountOnly && (isSubpath || sessReq.SideRequest),
		SubScope:                       !req.CountOnly && (isSubpath || IsSubScopePayload(req.Header, req.Body)),
		Continuation:                   sessReq.Continuation,
		HistoryForkSeed:                !req.CountOnly && sessReq.HistoryForkSeed,
		ToolResult:                     !req.CountOnly && sessReq.ToolResult,
		StickyPolicy:                   stickyPolicy,
		PlatformSchedulingThreshold:    platformThreshold,
		PlatformSchedulingThresholdSet: platformThresholdSet,
		ClientEcosystem:                ExtractClientEcosystem(req.Header, req.Body),
	}

	maxSwitches := req.MaxAccountSwitches
	if maxSwitches < 0 || req.CountOnly {
		maxSwitches = 0
	}
	switchCount := 0
	profitVetoCount := 0
	excluded := make(map[int64]struct{})
	var lastFailover *failoverCandidateError

	for {
		if ctx.Err() != nil {
			if req.Hooks.OnClientDisconnectedPreHeader != nil {
				req.Hooks.OnClientDisconnectedPreHeader()
			}
			return true, nil, ctx.Err()
		}

		receipt, wroteResp, attemptErr := g.selectAndRunAttempt(
			ctx,
			req,
			post,
			syntheticSession,
			isSubpath,
			excluded,
			&profitVetoCount,
		)

		var failoverErr *failoverCandidateError
		if errors.As(attemptErr, &failoverErr) {
			lastFailover = failoverErr
			if ctx.Err() != nil {
				if req.Hooks.OnClientDisconnectedPreHeader != nil {
					req.Hooks.OnClientDisconnectedPreHeader()
				}
				return true, receipt, ctx.Err()
			}
			if switchCount >= maxSwitches {
				g.writeFailoverExhausted(req, lastFailover)
				return true, receipt, nil
			}
			switchCount++
			continue
		}

		if attemptErr != nil {
			if ctx.Err() != nil && !wroteResp {
				if req.Hooks.OnClientDisconnectedPreHeader != nil {
					req.Hooks.OnClientDisconnectedPreHeader()
				}
				return true, receipt, attemptErr
			}
			if !wroteResp {
				if lastFailover != nil && isSelectionError(attemptErr) {
					g.writeFailoverExhausted(req, lastFailover)
					return true, receipt, nil
				}
				if errors.Is(attemptErr, errProfitVetoExhausted) {
					if req.Hooks.OnRoutingCapacityLimited != nil {
						req.Hooks.OnRoutingCapacityLimited()
					}
					g.writeTurnstileError(req, http.StatusServiceUnavailable, "api_error", ClientServiceUnavailableMessage, nil)
					return true, receipt, nil
				}
				if isSelectionError(attemptErr) {
					g.writeSelectionError(req, attemptErr)
				} else {
					g.writeTurnstileError(req, http.StatusBadGateway, "upstream_error", "Upstream request failed", nil)
				}
			}
			return true, receipt, attemptErr
		}

		return true, receipt, nil
	}
}

func (g *Gateway) selectAndRunAttempt(
	ctx context.Context,
	req SegmentRequest,
	post CellPost,
	syntheticSession bool,
	isSubpath bool,
	excluded map[int64]struct{},
	profitVetoCount *int,
) (*BillingReceipt, bool, error) {
	waitCtx, cancelWait := context.WithTimeout(ctx, defaultSelectionWaitTimeout)
	defer cancelWait()

	var waiter QueueWaiter
	closeWaiter := func() {
		if waiter != nil {
			waiter.Close()
			waiter = nil
		}
	}
	defer closeWaiter()

	for {
		if ctx.Err() != nil {
			return nil, false, ctx.Err()
		}
		if waitCtx.Err() != nil {
			return nil, false, ErrCellBusy
		}

		if !syntheticSession {
			winner, lookErr := g.ledger.LookupSession(waitCtx, post.Key)
			if (post.SideRequest || post.CountOnly) && errors.Is(lookErr, ErrCellBusy) {
				closeWaiter()
				select {
				case <-waitCtx.Done():
				case <-time.After(250 * time.Millisecond):
				}
				continue
			}
			if lookErr != nil {
				return nil, false, lookErr
			}
			if winner != 0 {
				closeWaiter()
				if len(excluded) > 0 {
					return nil, false, ErrCellUnavailable
				}
				return g.runBoundAttempt(ctx, req, post, winner, isSubpath)
			}
			if post.Continuation && !post.SideRequest && !post.HistoryForkSeed {
				return nil, false, ErrCellSessionOwner
			}
		}

		if waiter == nil {
			var jErr error
			waiter, jErr = g.ledger.JoinQueue(waitCtx, post.Key.Group, g.fallbackMaxWaiting())
			if jErr != nil {
				return nil, false, jErr
			}
		}

		first, fErr := waiter.First(waitCtx)
		if fErr != nil {
			if ctx.Err() == nil && waitCtx.Err() != nil {
				return nil, false, ErrCellBusy
			}
			return nil, false, fErr
		}

		if first {
			candidates, snap, userIntensity, orderMeta, cErr := g.loadOrderedCandidates(waitCtx, req, post)
			if cErr != nil {
				return nil, false, ErrCellUnavailable
			}

			if err := ValidateCandidatesMappedRetirement(candidates, req.Body, req.Model); err != nil {
				g.writeTurnstileError(req, http.StatusBadRequest, "invalid_request_error", err.Error(), nil)
				return nil, true, nil
			}

			waitableCapacity := false
			now := g.now()
			for i := range candidates {
				cand := &candidates[i]
				if _, skip := excluded[cand.ID]; skip {
					continue
				}
				wasSticky := snap != nil && snap.StickyLatches[cand.ID]
				if !g.isCandidateEligible(ctx, req, cand, post, wasSticky, now) {
					continue
				}

				latest, aErr := g.resolveAuthoritativeAccount(waitCtx, req, cand.ID)
				if aErr != nil || latest == nil {
					if aErr != nil {
						return nil, false, aErr
					}
					continue
				}
				if snap == nil || snap.StickyLatches == nil {
					wasSticky, _ = g.ledger.IsGroupStickyLatched(waitCtx, latest.ID, post.Key.Group)
				}
				if !g.isCandidateEligible(ctx, req, latest, post, wasSticky, now) {
					continue
				}
				admitted, admErr := g.ledger.IsAdmitted(waitCtx, latest.ID, latest.TargetDigest())
				if admErr != nil {
					return nil, false, admErr
				}
				if !admitted {
					continue
				}

				// HostAttemptGate Step 3: Account content moderation (before warmup, slot, or hold).
				if req.Hooks.CheckAccountModeration != nil && req.Hooks.CheckAccountModeration(ctx, latest.ID) {
					return nil, true, nil
				}

				// HostAttemptGate Step 4: Root Messages-only Warmup local intercept (zero hold, zero slot).
				if !req.CountOnly && !isSubpath && latest.IsInterceptWarmupEnabled() && req.Hooks.TryInterceptWarmup != nil {
					if req.Hooks.OnAccountSelected != nil {
						req.Hooks.OnAccountSelected(latest)
					}
					if req.Hooks.TryInterceptWarmup(latest) {
						return nil, true, nil
					}
				}

				// HostAttemptGate Step 5: Acquire Redis account concurrency slot STRICTLY on
				// fresh non-CountOnly main sessions (bound sessions, SubScope, and CountTokens acquire 0 slots).
				isFreshSubScope := isSubpath ||
					syntheticSession ||
					IsExplicitSubScopeHeader(req.Header) ||
					(req.Header != nil && strings.TrimSpace(req.Header.Get("X-Claude-Code-Request-Class")) == "auxiliary")
				needSlot := !req.CountOnly && !isFreshSubScope
				var slotRelease func()
				if needSlot && req.Hooks.AcquireAccountSlot != nil {
					acquired, rel, sErr := req.Hooks.AcquireAccountSlot(waitCtx, latest.ID, max(1, latest.Concurrency))
					if sErr != nil {
						return nil, false, sErr
					}
					if !acquired {
						waitableCapacity = true
						continue
					}
					slotRelease = rel
				}

				// HostAttemptGate Step 6: Profit-control veto (fresh session skips candidate; bounded at 10).
				if req.Hooks.CheckProfitVeto != nil {
					if vetoed, _ := req.Hooks.CheckProfitVeto(ctx, latest.ID); vetoed {
						if slotRelease != nil {
							slotRelease()
						}
						excluded[latest.ID] = struct{}{}
						*profitVetoCount++
						if *profitVetoCount >= maxProfitControlVetoAttempts {
							return nil, false, errProfitVetoExhausted
						}
						continue
					}
				}

				freshPost := post
				freshPost.New = true
				freshPost.Account = latest.ID
				freshPost.Target = latest.TargetDigest()

				if slog.Default().Enabled(ctx, slog.LevelDebug) {
					cm := orderMeta[latest.ID]
					slog.Debug("tool_gateway_fresh_candidate_selected",
						"group_id", post.Key.Group,
						"user_id", post.Key.User,
						"user_intensity", userIntensity,
						"selected_account_id", latest.ID,
						"subscription_tier", cm.SubscriptionTier,
						"pressure_bucket", cm.PressureBucket,
						"warm_affinity_honored", cm.WarmAffinityHonored,
						"physically_full", cm.PhysicallyFull,
					)
				}

				if shortWrote, shortErr := g.tryShortCircuitCountTokens(ctx, req, latest, closeWaiter, false); shortWrote || shortErr != nil {
					if slotRelease != nil {
						slotRelease()
					}
					return nil, shortWrote, shortErr
				}

				receipt, wroteResp, leaseEntered, execErr := g.executeLeasedAttempt(
					ctx,
					req,
					freshPost,
					latest,
					true,
					syntheticSession,
					isSubpath,
					slotRelease,
					closeWaiter,
				)
				if !leaseEntered && !wroteResp && (errors.Is(execErr, ErrCellBusy) || errors.Is(execErr, ErrCellUnavailable)) {
					if errors.Is(execErr, ErrCellBusy) {
						waitableCapacity = true
					}
					// Pre-lease Begin contended or candidate became unavailable before entering callback; try next candidate.
					continue
				}
				if errors.As(execErr, new(*failoverCandidateError)) {
					excluded[latest.ID] = struct{}{}
				}
				closeWaiter()
				return receipt, wroteResp, execErr
			}

			if !waitableCapacity {
				if *profitVetoCount > 0 {
					return nil, false, errProfitVetoExhausted
				}
				if len(excluded) == 0 {
					if cdErr := g.findCappedCandidateCooldown(waitCtx, req, post, candidates, snap, now); cdErr != nil {
						return nil, false, cdErr
					}
				}
				return nil, false, ErrCellUnavailable
			}
		}

		if waiter == nil {
			var jErr error
			waiter, jErr = g.ledger.JoinQueue(waitCtx, post.Key.Group, g.fallbackMaxWaiting())
			if jErr != nil {
				return nil, false, jErr
			}
		}
		if wErr := waiter.Wait(waitCtx); wErr != nil {
			if ctx.Err() == nil && waitCtx.Err() != nil {
				return nil, false, ErrCellBusy
			}
			return nil, false, wErr
		}
	}
}

func (g *Gateway) runBoundAttempt(
	ctx context.Context,
	req SegmentRequest,
	post CellPost,
	boundAccountID int64,
	isSubpath bool,
) (*BillingReceipt, bool, error) {
	acc, err := g.resolveAuthoritativeAccount(ctx, req, boundAccountID)
	if err != nil || acc == nil {
		return nil, false, ErrCellUnavailable
	}
	if req.Hooks.OnAccountSelected != nil {
		req.Hooks.OnAccountSelected(acc)
	}
	boundPost := post
	boundPost.New = false
	boundPost.SideRequest = false
	boundPost.Account = acc.ID
	boundPost.Target = acc.TargetDigest()

	now := g.now()
	if !g.isBoundPostEligible(ctx, req, acc, boundPost, now) {
		return nil, false, ErrCellUnavailable
	}
	admitted, admErr := g.ledger.IsAdmitted(ctx, acc.ID, acc.TargetDigest())
	if admErr != nil || !admitted {
		return nil, false, ErrCellUnavailable
	}

	// Unconditional zero-penetration scheduling threshold hard-stop gate (ignores CanCheckCooldownException).
	if threshActive, threshUntil := acc.SchedulingThresholdDetail(boundPost.Model, now, boundPost.PlatformSchedulingThreshold); threshActive {
		g.recordHardLimitBoundReject(acc.ID, boundPost.Model, threshUntil, true, now)
		if req.Hooks.OnClientBusinessLimited != nil {
			req.Hooks.OnClientBusinessLimited("account_scheduling_threshold")
		}
		return nil, false, &CooldownError{State: "rate_limited", Until: threshUntil}
	}

	// Transient base hard cooldown (overloaded / rate_limited) keeps ADR-0010 tool_result settlement exemption.
	if !boundPost.CanCheckCooldownException() {
		if cdState, cdUntil := acc.BaseHardCooldownDetail(boundPost.Model, now); cdState != "" {
			if cdState == "rate_limited" {
				g.recordHardLimitBoundReject(acc.ID, boundPost.Model, cdUntil, true, now)
			}
			if cdState == "rate_limited" || cdState == "overloaded" {
				return nil, false, &CooldownError{State: cdState, Until: cdUntil}
			}
			return nil, false, ErrCellUnavailable
		}
	}

	// 85%..94% Sticky-only brand-new child subagent gate (strictly X-Claude-Code-Agent-Id without Continuation/ToolResult/CountOnly/subpath).
	if !boundPost.CountOnly && !isSubpath && headerHasValue(req.Header, "X-Claude-Code-Agent-Id") && !boundPost.Continuation && !boundPost.ToolResult {
		wasGroupSticky := false
		if boundPost.Key.Group > 0 {
			wasGroupSticky, _ = g.ledger.IsGroupStickyLatched(ctx, acc.ID, boundPost.Key.Group)
		}
		if EvaluateTrafficGroupStickyOnlyWithConcurrency(acc.ID, acc.Extra, acc.Concurrency, now, boundPost.StickyPolicy, wasGroupSticky) {
			if req.Hooks.OnClientBusinessLimited != nil {
				req.Hooks.OnClientBusinessLimited("sticky_only_new_scope")
			}
			stickyUntil := StickyOnlyRetryUntilWithConcurrency(acc.ID, acc.Extra, acc.Concurrency, now, boundPost.StickyPolicy, wasGroupSticky)
			return nil, false, &CooldownError{State: "rate_limited", Until: stickyUntil}
		}
	}

	// HostAttemptGate Step 3: Account content moderation.
	if req.Hooks.CheckAccountModeration != nil && req.Hooks.CheckAccountModeration(ctx, acc.ID) {
		return nil, true, nil
	}

	// HostAttemptGate Step 4: Root Messages-only Warmup local intercept (zero hold, zero slot).
	if !req.CountOnly && !isSubpath && acc.IsInterceptWarmupEnabled() && req.Hooks.TryInterceptWarmup != nil {
		if req.Hooks.TryInterceptWarmup(acc) {
			return nil, true, nil
		}
	}

	// HostAttemptGate Step 5: Bound sessions NEVER acquire Redis account concurrency slots (zero Concurrency=1 deadlock).

	// HostAttemptGate Step 6: Profit-control veto on pinned session returns 503 immediately without switching accounts.
	if req.Hooks.CheckProfitVeto != nil {
		if vetoed, _ := req.Hooks.CheckProfitVeto(ctx, acc.ID); vetoed {
			g.writeTurnstileError(req, http.StatusServiceUnavailable, "api_error", ErrCellUnavailable.Error(), nil)
			return nil, true, nil
		}
	}

	if shortWrote, shortErr := g.tryShortCircuitCountTokens(ctx, req, acc, nil, true); shortWrote || shortErr != nil {
		return nil, shortWrote, shortErr
	}

	receipt, wroteResp, _, execErr := g.executeLeasedAttempt(ctx, req, boundPost, acc, false, false, isSubpath, nil, nil)
	var cdErr *CooldownError
	if errors.As(execErr, &cdErr) {
		if cdErr.State == "rate_limited" {
			g.recordHardLimitBoundReject(acc.ID, boundPost.Model, cdErr.Until, true, g.now())
		}
		if cdErr.Reason != "" && req.Hooks.OnClientBusinessLimited != nil {
			req.Hooks.OnClientBusinessLimited(cdErr.Reason)
		}
	}
	return receipt, wroteResp, execErr
}

// findCappedCandidateCooldown verifies whether all candidates in the group were rejected
// solely by scheduling threshold or rate-limit/overload cooldown (rather than structural
// maintenance, unadmitted status, HistoryForkSeed mismatch, or pure 85%..94% Sticky-only).
func (g *Gateway) findCappedCandidateCooldown(
	ctx context.Context,
	req SegmentRequest,
	post CellPost,
	candidates []CellAccount,
	snap *FleetSnapshot,
	now time.Time,
) *CooldownError {
	freshPost := post
	freshPost.New = true

	seen := make(map[int64]struct{})
	var (
		hasRateLimit            bool
		firstRateLimitAcc       *CellAccount
		firstRateLimitThreshold bool
		earliestRateLimitUntil  time.Time

		hasOverloaded           bool
		firstOverloadedAcc      *CellAccount
		earliestOverloadedUntil time.Time
	)

	inspectID := func(id int64) {
		if id <= 0 {
			return
		}
		if _, dup := seen[id]; dup {
			return
		}
		seen[id] = struct{}{}

		latest, aErr := g.resolveAuthoritativeAccount(ctx, req, id)
		if aErr != nil || latest == nil {
			return
		}
		if !latest.admitsStructuralPost(freshPost, now) {
			return
		}
		if trimmed := strings.TrimSpace(post.Model); trimmed != "" {
			if IsRetiredModel(trimmed) {
				return
			}
			if mapped, ok := latest.ResolveMappedModelNormalized(trimmed); ok && IsRetiredModel(mapped) {
				return
			}
		}
		if !latest.IsModelSupported(post.Model) || g.IsModelNotFoundCooledDown(latest.ID, post.Model, now) {
			return
		}
		if req.Hooks.IsAccountHostEligible != nil && !req.Hooks.IsAccountHostEligible(ctx, latest, post.Key.Group, post.Model, true) {
			return
		}
		admitted, admErr := g.ledger.IsAdmitted(ctx, latest.ID, latest.TargetDigest())
		if admErr != nil || !admitted {
			return
		}

		threshActive, threshUntil := latest.SchedulingThresholdDetail(post.Model, now, post.PlatformSchedulingThreshold)
		baseState, baseUntil := latest.BaseHardCooldownDetail(post.Model, now)

		if threshActive || baseState == "rate_limited" {
			var candUntil time.Time
			switch {
			case threshActive && baseState == "rate_limited":
				candUntil = threshUntil
				if baseUntil.After(candUntil) {
					candUntil = baseUntil
				}
			case threshActive:
				candUntil = threshUntil
			default:
				candUntil = baseUntil
			}
			if !hasRateLimit {
				hasRateLimit = true
				firstRateLimitAcc = latest
				firstRateLimitThreshold = threshActive
			}
			if candUntil.After(now) && (earliestRateLimitUntil.IsZero() || candUntil.Before(earliestRateLimitUntil)) {
				earliestRateLimitUntil = candUntil
			}
			return
		}

		if baseState == "overloaded" {
			if !hasOverloaded {
				hasOverloaded = true
				firstOverloadedAcc = latest
			}
			if baseUntil.After(now) && (earliestOverloadedUntil.IsZero() || baseUntil.Before(earliestOverloadedUntil)) {
				earliestOverloadedUntil = baseUntil
			}
		}
	}

	// Attribute unavailable/capped fallbacks in deterministic (Priority ASC, ID ASC)
	// order so Ops error attribution does not flap across 5-minute hash buckets.
	orderedFallback := make([]CellAccount, len(candidates))
	copy(orderedFallback, candidates)
	sort.SliceStable(orderedFallback, func(i, j int) bool {
		if orderedFallback[i].Priority != orderedFallback[j].Priority {
			return orderedFallback[i].Priority < orderedFallback[j].Priority
		}
		return orderedFallback[i].ID < orderedFallback[j].ID
	})
	for i := range orderedFallback {
		inspectID(orderedFallback[i].ID)
	}
	if snap != nil {
		for i := range snap.Accounts {
			inspectID(snap.Accounts[i].ID)
		}
	}
	// If host candidates were non-empty (so SnapshotFleet was narrowed to CandidateAccountIDs),
	// also check remaining group CellIDs in case rate-limited/overloaded Cells were SQL-prefiltered.
	if post.Key.Group > 0 {
		if allIDs, err := g.ledger.CellIDs(ctx, post.Key.Group); err == nil {
			for _, id := range allIDs {
				inspectID(id)
			}
		}
	}

	if hasRateLimit {
		if !earliestRateLimitUntil.After(now) {
			earliestRateLimitUntil = now.Add(defaultSchedulingThresholdCooldown)
		}
		if req.Hooks.OnAccountSelected != nil && firstRateLimitAcc != nil {
			req.Hooks.OnAccountSelected(firstRateLimitAcc)
		}
		if firstRateLimitThreshold && req.Hooks.OnClientBusinessLimited != nil {
			req.Hooks.OnClientBusinessLimited("account_scheduling_threshold")
		}
		return &CooldownError{State: "rate_limited", Until: earliestRateLimitUntil}
	}
	if hasOverloaded {
		if !earliestOverloadedUntil.After(now) {
			earliestOverloadedUntil = now.Add(defaultSchedulingThresholdCooldown)
		}
		if req.Hooks.OnAccountSelected != nil && firstOverloadedAcc != nil {
			req.Hooks.OnAccountSelected(firstOverloadedAcc)
		}
		return &CooldownError{State: "overloaded", Until: earliestOverloadedUntil}
	}
	return nil
}

func isSubscriptionToolGatewayCell(account *CellAccount) bool {
	return account != nil && account.IsToolGateway() && account.AuthMode() != "env"
}

func writeCountTokensEstimateResponse(w http.ResponseWriter, estimated int) {
	if w == nil {
		return
	}
	StripOutboundAGWHeaders(w.Header())
	b, _ := json.Marshal(struct {
		InputTokens int `json:"input_tokens"`
	}{InputTokens: estimated})
	writeJSONBytes(w, http.StatusOK, "application/json; charset=utf-8", b)
}

func validateCountTokensEnvelope(body []byte) error {
	if len(bytes.TrimSpace(body)) == 0 || !json.Valid(body) {
		return errors.New("invalid JSON request body")
	}
	var env struct {
		Model    string          `json:"model"`
		Messages json.RawMessage `json:"messages"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		return errors.New("invalid JSON request body")
	}
	if strings.TrimSpace(env.Model) == "" {
		return errors.New("model is required")
	}
	trimmedMsgs := bytes.TrimSpace(env.Messages)
	if len(trimmedMsgs) == 0 || trimmedMsgs[0] != '[' {
		return errors.New("messages array is required")
	}
	return nil
}

func (g *Gateway) tryShortCircuitCountTokens(
	ctx context.Context,
	req SegmentRequest,
	account *CellAccount,
	onSelected func(),
	alreadySelected bool,
) (bool, error) {
	if !req.CountOnly || !isSubscriptionToolGatewayCell(account) || req.Hooks.EstimateCountTokens == nil {
		return false, nil
	}
	if onSelected != nil {
		onSelected()
	}
	if !alreadySelected && req.Hooks.OnAccountSelected != nil {
		req.Hooks.OnAccountSelected(account)
	}
	if vErr := ValidateAccountRequest(account, req.Body, req.Model); vErr != nil {
		g.writeTurnstileError(req, http.StatusBadRequest, "invalid_request_error", vErr.Error(), nil)
		return true, nil
	}
	if ctx.Err() != nil {
		if req.Hooks.OnClientDisconnectedPreHeader != nil {
			req.Hooks.OnClientDisconnectedPreHeader()
		}
		return false, ctx.Err()
	}
	if envErr := validateCountTokensEnvelope(req.Body); envErr != nil {
		g.writeTurnstileError(req, http.StatusBadRequest, "invalid_request_error", envErr.Error(), nil)
		return true, nil
	}
	estimated, estErr := req.Hooks.EstimateCountTokens(req.Body)
	if estErr != nil {
		g.writeTurnstileError(req, http.StatusBadRequest, "invalid_request_error", "Invalid count_tokens request", nil)
		return true, nil
	}
	writeCountTokensEstimateResponse(req.Response, estimated)
	return true, nil
}

func (g *Gateway) executeLeasedAttempt(
	ctx context.Context,
	req SegmentRequest,
	post CellPost,
	account *CellAccount,
	isNew bool,
	syntheticSession bool,
	isSubpath bool,
	slotRelease func(),
	onLeaseAcquired func(),
) (*BillingReceipt, bool, bool, error) {
	var (
		receipt      *BillingReceipt
		wroteResp    bool
		innerErr     error
		leaseEntered bool
	)

	// Concurrency slot release and queue Wake are STRICTLY bound to segment terminal
	// settlement AFTER SelectAndLease (and its bounded 90s post-disconnect drain) completes.
	defer func() {
		if slotRelease != nil {
			slotRelease()
		}
		if leaseEntered && (!req.CountOnly || isNew) {
			wakeCtx, cancelWake := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			defer cancelWake()
			_ = g.ledger.WakeQueue(wakeCtx, post.Key.Group)
		}
	}()

	leaseErr := g.ledger.SelectAndLease(ctx, LeaseRequest{
		Post:  post,
		Bound: !isNew,
	}, func(_ context.Context, seg *ProvisionalSegment) (LeaseDisposition, error) {
		leaseEntered = true
		if onLeaseAcquired != nil {
			onLeaseAcquired()
		}
		leasedPost := seg.Post()
		leasedAcc := seg.Account()
		if account != nil && len(account.Credentials) > 0 {
			// Preserve full credential fields if snapshot omitted any.
			if len(leasedAcc.Credentials) == 0 {
				leasedAcc.Credentials = account.Credentials
			}
		}

		now := time.Now()
		if !leasedPost.CountOnly {
			g.RecordEcosystem(leasedAcc.ID, leasedPost.ClientEcosystem, now)
		}
		if isNew && req.Hooks.OnAccountSelected != nil {
			req.Hooks.OnAccountSelected(&leasedAcc)
		}

		if vErr := ValidateAccountRequest(&leasedAcc, req.Body, req.Model); vErr != nil {
			g.writeTurnstileError(req, http.StatusBadRequest, "invalid_request_error", vErr.Error(), nil)
			wroteResp = true
			return seg.AbortBeforeSend(), nil
		}

		clientCanceled := func() bool {
			return ctx.Err() != nil
		}
		if clientCanceled() {
			if req.Hooks.OnClientDisconnectedPreHeader != nil {
				req.Hooks.OnClientDisconnectedPreHeader()
			}
			innerErr = context.Canceled
			return seg.AbortBeforeSend(), nil
		}

		if req.CountOnly {
			disp, wResp, cErr := g.executeCountTokensOnLease(ctx, req, seg, &leasedAcc, leasedPost, syntheticSession)
			wroteResp = wResp
			innerErr = cErr
			return disp, nil
		}

		disp, rec, wResp, mErr := g.executeMessagesOnLease(
			ctx,
			req,
			seg,
			&leasedAcc,
			leasedPost,
			syntheticSession,
			isSubpath,
			clientCanceled,
		)
		receipt = rec
		wroteResp = wResp
		innerErr = mErr
		return disp, nil
	})

	if leaseErr != nil {
		return receipt, wroteResp, leaseEntered, leaseErr
	}
	return receipt, wroteResp, leaseEntered, innerErr
}

func (g *Gateway) executeCountTokensOnLease(
	ctx context.Context,
	req SegmentRequest,
	seg *ProvisionalSegment,
	account *CellAccount,
	post CellPost,
	syntheticSession bool,
) (LeaseDisposition, bool, error) {
	httpReq, prepErr := g.buildIngressHTTPRequest(ctx, req, account, "/v1/messages/count_tokens", post, syntheticSession)
	if prepErr != nil {
		g.writeTurnstileError(req, http.StatusBadGateway, "upstream_error", "Node Ingress request failed", nil)
		return seg.AbortBeforeSend(), true, prepErr
	}

	disp := seg.MarkDispatched()
	resp, err := g.dispatchIngress(ctx, req, account, httpReq)
	if err != nil {
		_, _ = disp.SettleBeforeBind(ctx)
		if ctx.Err() != nil {
			if req.Hooks.OnClientDisconnectedPreHeader != nil {
				req.Hooks.OnClientDisconnectedPreHeader()
			}
			return leaseSettled{}, false, ctx.Err()
		}
		g.writeTurnstileError(req, http.StatusBadGateway, "upstream_error", "Node Ingress request failed", nil)
		return leaseSettled{}, true, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices {
		accSeg, accErr := disp.Accept(ctx)
		if accErr != nil {
			g.writeTurnstileError(req, http.StatusServiceUnavailable, "api_error", ErrCellUnavailable.Error(), nil)
			return leaseSettled{}, true, accErr
		}
		wrote, wErr := g.writeCellJSONResponse(ctx, req, account, resp, nil, "")
		d, _ := accSeg.CompleteTurnTerminal(ctx)
		return d, wrote, wErr
	}

	// Settle provisional count_tokens reservation without writing a 30d sticky binding.
	d, _ := disp.SettleBeforeBind(ctx)

	if shouldFallbackCountTokensLocally(account, resp.StatusCode) && req.Hooks.EstimateCountTokens != nil {
		if estimated, estErr := req.Hooks.EstimateCountTokens(req.Body); estErr == nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
			writeCountTokensEstimateResponse(req.Response, estimated)
			return d, true, nil
		}
	}

	wrote, wErr := g.writeCellJSONResponse(ctx, req, account, resp, nil, "")
	return d, wrote, wErr
}

func shouldFallbackCountTokensLocally(account *CellAccount, statusCode int) bool {
	if !isSubscriptionToolGatewayCell(account) {
		return false
	}
	return statusCode == http.StatusServiceUnavailable || statusCode == http.StatusNotFound
}

func (g *Gateway) executeMessagesOnLease(
	ctx context.Context,
	req SegmentRequest,
	seg *ProvisionalSegment,
	account *CellAccount,
	post CellPost,
	syntheticSession bool,
	isSubpath bool,
	clientCanceled func() bool,
) (LeaseDisposition, *BillingReceipt, bool, error) {
	start := time.Now()
	requestedTier := ResolveRequestedServiceTier(req.Body, req.Model)

	// Once dispatched to a Cell, client HTTP disconnect MUST NOT abort the Cell's run.
	// Detach into context.WithoutCancel and arm a bounded 90s post-disconnect drain window.
	cellCtx, cancelCell := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelCell()

	var drainTimedOut atomic.Bool
	var drainMu sync.Mutex
	var stopDrain func()
	armDrain := func() {
		drainMu.Lock()
		defer drainMu.Unlock()
		if stopDrain == nil {
			onTimeout := func() {
				drainTimedOut.Store(true)
				cancelCell()
			}
			if g != nil && g.drainAfterFunc != nil {
				stopDrain = g.drainAfterFunc(g.disconnectDrainTimeout(), onTimeout)
			} else {
				timer := time.AfterFunc(g.disconnectDrainTimeout(), onTimeout)
				stopDrain = func() { timer.Stop() }
			}
		}
	}
	stopWatch := context.AfterFunc(ctx, armDrain)
	defer stopWatch()
	defer func() {
		drainMu.Lock()
		stop := stopDrain
		drainMu.Unlock()
		if stop != nil {
			stop()
		}
	}()

	targetPath := "/v1/messages"
	if isSubpath && req.Subpath != "" {
		targetPath = "/v1/messages" + req.Subpath
	}

	httpReq, prepErr := g.buildIngressHTTPRequest(cellCtx, req, account, targetPath, post, syntheticSession)
	if prepErr != nil {
		return seg.AbortBeforeSend(), nil, false, prepErr
	}

	disp := seg.MarkDispatched()
	resp, err := g.dispatchIngress(cellCtx, req, account, httpReq)
	if err != nil {
		if errors.Is(err, ErrCellPreSendRejected) {
			d, _ := disp.SettleBeforeBind(cellCtx)
			return d, nil, false, err
		}
		if errors.Is(err, ErrCellDialRefused) {
			d, fErr := disp.SettleBeforeBind(cellCtx)
			if fErr == nil && !clientCanceled() && post.New {
				return d, nil, false, &failoverCandidateError{
					statusCode: http.StatusServiceUnavailable,
					body:       MarshalAnthropicErrorJSON("api_error", "Service temporarily unavailable"),
				}
			}
			return d, nil, false, err
		}
		// Ambiguous transport error after connect: fail-closed keeping provisional hold fenced!
		return disp.LeaveFencedAmbiguous(), nil, false, err
	}
	defer func() { _ = resp.Body.Close() }()

	outcome := strings.TrimSpace(resp.Header.Get(SegmentOutcomeHeader))
	turnTerminal := parseTurnTerminalHeader(resp.Header)
	headerCancelToken := strings.TrimSpace(resp.Header.Get(RunCancelTokenHeader))
	billingHeaders := resp.Header.Clone()
	resp.Header.Del(SegmentOutcomeHeader)
	resp.Header.Del(TurnTerminalHeader)
	resp.Header.Del(RunCancelTokenHeader)

	stateless := post.New && post.SideRequest

	headerBillingReceipt := func() *BillingReceipt {
		billable := parseBillableUsageHeader(account, billingHeaders)
		if billable == nil || !billable.HasObservedTokens() {
			return nil
		}
		elapsed := time.Since(start)
		billedDuration := billingReceiptDuration(elapsed, *billable)
		return &BillingReceipt{
			AccountID:             account.ID,
			SessionID:             post.Key.ID,
			RequestID:             UpstreamCorrelationRequestID(billingHeaders),
			Model:                 post.Model,
			UpstreamModel:         post.Model,
			UpstreamResponseModel: billable.Model,
			ServiceTier:           requestedTier,
			Stream:                req.Stream,
			ClientDisconnect:      clientCanceled(),
			Elapsed:               elapsed,
			Duration:              billedDuration,
			FirstTokenMs:          billingReceiptFirstTokenMs(nil, billedDuration, *billable),
			Usage:                 *billable,
			BillingSource:         BillingSourceAGWBillable,
			TurnTerminal:          turnTerminal != turnTerminalNone,
			ZeroBillable:          false,
			UpstreamHeaders:       billingHeaders.Clone(),
		}
	}

	if resp.StatusCode >= http.StatusMultipleChoices {
		var cached404Body []byte
		var cached404ReadErr error
		isModelNotFound404 := false
		if resp.StatusCode == http.StatusNotFound {
			cached404Body, cached404ReadErr = readResponseBodyBounded(resp.Body, g.cfg)
			if cached404ReadErr == nil {
				if targetPath != "/v1/messages" {
					isModelNotFound404 = IsExplicitModelNotFoundBody(cached404Body)
				} else {
					isModelNotFound404 = IsModelNotFoundBody(cached404Body)
				}
				if isModelNotFound404 {
					g.markModelNotFoundWithCallback(req, account.ID, post.Model)
				}
			}
		}
		readErrorBody := func() ([]byte, error) {
			if resp.StatusCode == http.StatusNotFound {
				return cached404Body, cached404ReadErr
			}
			return readResponseBodyBounded(resp.Body, g.cfg)
		}

		retryableStatus := IsRetryableStatus(resp.StatusCode) || isModelNotFound404
		var disposition LeaseDisposition

		switch outcome {
		case "refused_before_start":
			d, fErr := disp.SettleBeforeBind(cellCtx)
			disposition = d
			refusedRetryable := retryableStatus || resp.StatusCode == http.StatusGatewayTimeout
			if fErr == nil && !clientCanceled() && post.New && refusedRetryable {
				body, rErr := readErrorBody()
				if rErr != nil {
					return disposition, nil, false, rErr
				}
				g.recordUpstreamError(req, account, resp.StatusCode, resp.Header, body, outcome, "failover", "")
				if req.Response != nil {
					StripOutboundAGWHeaders(req.Response.Header())
				}
				return disposition, nil, false, &failoverCandidateError{
					statusCode:     resp.StatusCode,
					headers:        resp.Header,
					body:           body,
					segmentOutcome: outcome,
				}
			}
		case "accepted":
			if turnTerminal == turnTerminalZeroStateTrue && post.New && !stateless {
				d, fErr := disp.SettleBeforeBind(cellCtx)
				disposition = d
				if fErr != nil {
					slog.Warn("cell_fresh_terminal_error_release_failed", "account_id", account.ID)
				} else if !clientCanceled() && retryableStatus {
					body, rErr := readErrorBody()
					if rErr != nil {
						return disposition, nil, false, rErr
					}
					g.recordUpstreamError(req, account, resp.StatusCode, resp.Header, body, outcome, "failover", "")
					if req.Response != nil {
						StripOutboundAGWHeaders(req.Response.Header())
					}
					return disposition, nil, false, &failoverCandidateError{
						statusCode:     resp.StatusCode,
						headers:        resp.Header,
						body:           body,
						segmentOutcome: outcome,
					}
				}
			} else {
				accSeg, accErr := disp.Accept(cellCtx)
				if accErr != nil {
					slog.Warn("cell_error_acceptance_persist_failed", "account_id", account.ID)
					disposition = leaseSettled{}
				} else if turnTerminal == turnTerminalZeroStateTrue || turnTerminal == turnTerminalStateCommitted || stateless {
					d, rErr := accSeg.CompleteTurnTerminal(cellCtx)
					if rErr != nil {
						slog.Warn("cell_terminal_error_hold_release_failed", "account_id", account.ID)
					}
					disposition = d
				} else {
					// Legacy Cell omitting X-AGW-Turn-Terminal or non-terminal 409 session_busy/turn_interrupted:
					// retire this segment's POST fence while strictly preserving active run_holds.
					d, rErr := accSeg.RetainActiveHold(cellCtx)
					if rErr != nil {
						slog.Warn("cell_nonterminal_error_hold_retain_failed", "account_id", account.ID)
					}
					disposition = d
				}
			}
		default:
			// Ambiguous / missing segment outcome (e.g. 502/504/500): fail-closed keeping hold fenced!
			disposition = disp.LeaveFencedAmbiguous()
		}

		partialReceipt := headerBillingReceipt()

		if clientCanceled() {
			if cached404Body == nil {
				_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
			}
			if partialReceipt != nil {
				partialReceipt.ClientDisconnect = true
			}
			if req.Hooks.OnClientDisconnectedPreHeader != nil {
				req.Hooks.OnClientDisconnectedPreHeader()
			}
			return disposition, partialReceipt, false, context.Canceled
		}

		wrote, wErr := g.writeCellJSONResponse(cellCtx, req, account, resp, cached404Body, outcome)
		return disposition, partialReceipt, wrote, wErr
	}

	// 2xx Accepted response
	accSeg, accErr := disp.Accept(cellCtx)
	if accErr != nil {
		partialReceipt := headerBillingReceipt()
		if clientCanceled() {
			if req.Hooks.OnClientDisconnectedPreHeader != nil {
				req.Hooks.OnClientDisconnectedPreHeader()
			}
			return leaseSettled{}, partialReceipt, false, context.Canceled
		}
		g.writeTurnstileError(req, http.StatusServiceUnavailable, "api_error", ErrCellUnavailable.Error(), nil)
		return leaseSettled{}, partialReceipt, true, accErr
	}

	var (
		sinkOut  segmentSinkOutcome
		relayErr error
	)
	if req.Stream {
		sinkOut, relayErr = g.relayStreamingResponse(cellCtx, req, account, resp, start, clientCanceled)
		// Only stateful bound non-anonymous ToolGateway Cell sessions possess
		// a durable root-session carryover ledger exported via /cells/sync.
		// Suppress BillingSourceSSEFallback on post-disconnect >90s drain timeout
		// without : agw-billable-usage to eliminate cross-repo double-billing,
		// while preserving BillingSourceSSEFallback for stateless agw-side-*
		// streams and non-ToolGateway accounts (zero revenue leak).
		hasDurableCarryover := account != nil &&
			account.IsToolGateway() &&
			!stateless &&
			post.Key.ID != "" &&
			!strings.HasPrefix(post.Key.ID, "agw-side-")
		postDisconnectDrainTimedOut := (sinkOut.clientDisconnect || clientCanceled()) &&
			(drainTimedOut.Load() || cellCtx.Err() != nil)
		if hasDurableCarryover && postDisconnectDrainTimedOut && sinkOut.billingSource == BillingSourceSSEFallback {
			sinkOut.billingSource = BillingSourceDeferredCarryover
			sinkOut.hasBillableUsage = false
			slog.Info("cell_disconnect_drain_deferred_carryover",
				"account_id", account.ID,
				"session_id_prefix", RedactSessionIDPrefix(post.Key.ID),
			)
			if req.Hooks.OnDeferredCarryover != nil {
				req.Hooks.OnDeferredCarryover(DeferredCarryoverEvent{
					AccountID:    account.ID,
					SessionID:    post.Key.ID,
					RequestID:    UpstreamCorrelationRequestID(billingHeaders),
					Model:        post.Model,
					Stream:       req.Stream,
					Elapsed:      time.Since(start),
					FirstTokenMs: sinkOut.firstTokenMs,
					RawUsage:     sinkOut.rawUsage,
					StopReason:   sinkOut.stopReason,
					ToolWait:     sinkOut.toolWait,
					TurnTerminal: sinkOut.turnTerminal || sinkOut.agwTurnTerminal,
				})
			}
		}
	} else {
		sinkOut, relayErr = g.relayNonStreamingResponse(cellCtx, req, account, resp, clientCanceled)
	}

	var receipt *BillingReceipt
	if sinkOut.hasBillableUsage && (relayErr == nil || req.Stream) {
		upstreamResponseModel := sinkOut.observer.Model()
		if upstreamResponseModel == "" {
			upstreamResponseModel = sinkOut.usage.Model
		}
		elapsed := time.Since(start)
		billedDuration := billingReceiptDuration(elapsed, sinkOut.usage)
		receipt = &BillingReceipt{
			AccountID:                     account.ID,
			SessionID:                     post.Key.ID,
			RequestID:                     UpstreamCorrelationRequestID(billingHeaders),
			Model:                         post.Model,
			UpstreamModel:                 post.Model,
			UpstreamResponseModel:         upstreamResponseModel,
			UpstreamResponseModelConflict: sinkOut.observer.Conflict(),
			UpstreamResponseServiceTier:   sinkOut.observer.ServiceTier(),
			ServiceTier:                   requestedTier,
			Stream:                        req.Stream,
			ClientDisconnect:              sinkOut.clientDisconnect,
			Elapsed:                       elapsed,
			Duration:                      billedDuration,
			FirstTokenMs:                  billingReceiptFirstTokenMs(sinkOut.firstTokenMs, billedDuration, sinkOut.usage),
			Usage:                         sinkOut.usage,
			RawUsage:                      sinkOut.rawUsage,
			BillingSource:                 sinkOut.billingSource,
			StopReason:                    sinkOut.stopReason,
			ToolWait:                      sinkOut.toolWait,
			TurnTerminal:                  sinkOut.turnTerminal || sinkOut.agwTurnTerminal,
			ZeroBillable:                  sinkOut.zeroBillable,
			UpstreamHeaders:               billingHeaders,
		}
	}

	if stateless {
		d, rErr := accSeg.CompleteTurnTerminal(cellCtx)
		if rErr != nil {
			slog.Warn("cell_side_request_hold_release_failed", "account_id", account.ID)
		}
		if relayErr != nil && req.Stream && sinkOut.wroteToClient && !sinkOut.streamErrorWritten && !sinkOut.clientDisconnect && !clientCanceled() {
			sinkReq := req
			sinkReq.StreamStarted = true
			g.writeTurnstileError(sinkReq, http.StatusBadGateway, "upstream_error", "Upstream request failed", nil)
		}

		if relayErr == nil && clientCanceled() && !sinkOut.wroteToClient {
			if receipt != nil {
				receipt.ClientDisconnect = true
			}
			if req.Hooks.OnClientDisconnectedPreHeader != nil {
				req.Hooks.OnClientDisconnectedPreHeader()
			}
			return d, receipt, false, context.Canceled
		}
		return d, receipt, sinkOut.wroteToClient, relayErr
	}

	if sinkOut.streamModelNotFound {
		g.markModelNotFoundWithCallback(req, account.ID, post.Model)
	}

	subScopeTurnTerminal := post.SubScope && (turnTerminal != turnTerminalNone || sinkOut.agwTurnTerminal)
	// SubScope downstream client disconnect after Cell emitted an authoritative
	// turn-terminal signal releases the SubScope POST fence cleanly (preserving
	// parent holds), whereas an upstream mid-stream crash with a connected client
	// (!sinkOut.clientDisconnect && !clientCanceled()) remains fail-closed per SSC-T03.
	subScopeClientDisconnectedTerminal := subScopeTurnTerminal && relayErr != nil && (sinkOut.clientDisconnect || clientCanceled())
	// Main-session authoritative SSE `: agw-turn-terminal true` (emitted by Cell right before
	// fatal stream errors like ErrToolDeliveryUnknown) releases the hold even if the client
	// disconnects before `event: error`, while strictly preserving SSC-T03's guardrail that
	// main-scope `tool_use` responses ignore stray turn-terminal headers/comments.
	mainScopeStreamTurnTerminal := !post.SubScope && !sinkOut.toolWait && sinkOut.agwTurnTerminal
	compactionSettledParent := sinkOut.compactionSettledParent ||
		strings.EqualFold(strings.TrimSpace(resp.Header.Get(CompactionSettledParentHeader)), "true")
	cancelToken := strings.TrimSpace(sinkOut.runCancelToken)
	if cancelToken == "" {
		cancelToken = headerCancelToken
	}
	zeroDeliveryToolWait := relayErr == nil && sinkOut.toolWait && sinkOut.clientDisconnect && !sinkOut.toolUseDeliveredToClient
	zeroDeliveryDrainTimeout := relayErr != nil && (sinkOut.clientDisconnect || clientCanceled()) && !sinkOut.toolUseDeliveredToClient && (drainTimedOut.Load() || cellCtx.Err() != nil)

	var disposition LeaseDisposition
	switch {
	case relayErr == nil && compactionSettledParent:
		d, tErr := accSeg.CompleteCompactionSettledParent(cellCtx)
		if tErr != nil {
			slog.Warn("cell_compaction_settled_parent_hold_release_failed", "account_id", account.ID)
		}
		disposition = d
	case ((relayErr == nil && subScopeTurnTerminal) || subScopeClientDisconnectedTerminal) && !compactionSettledParent:
		d, tErr := accSeg.CompleteTurnTerminal(cellCtx)
		if tErr != nil {
			slog.Warn("cell_subscope_terminal_hold_release_failed", "account_id", account.ID)
		}
		disposition = d
	case mainScopeStreamTurnTerminal && !compactionSettledParent:
		d, tErr := accSeg.CompleteTurnTerminal(cellCtx)
		if tErr != nil {
			slog.Warn("cell_terminal_hold_release_failed", "account_id", account.ID)
		}
		disposition = d
	case zeroDeliveryToolWait:
		if cancelToken != "" && g.tryDisconnectAbort(req, account, post, syntheticSession, cancelToken) {
			d, tErr := accSeg.CompleteTurnTerminal(cellCtx)
			if tErr != nil {
				slog.Warn("cell_disconnect_abort_hold_release_failed", "account_id", account.ID)
			}
			disposition = d
		} else {
			d, fErr := accSeg.MarkDisconnectFenced(cellCtx)
			if fErr != nil {
				slog.Warn("cell_disconnect_short_fence_failed", "account_id", account.ID)
			}
			disposition = d
		}
	case zeroDeliveryDrainTimeout:
		d, fErr := accSeg.MarkDisconnectFenced(context.Background())
		if fErr != nil {
			slog.Warn("cell_disconnect_drain_short_fence_failed", "account_id", account.ID)
		}
		disposition = d
	case relayErr == nil && sinkOut.toolWait:
		d, tErr := accSeg.CompleteToolWait(cellCtx)
		if tErr != nil {
			slog.Warn("cell_tool_wait_hold_failed", "account_id", account.ID)
		}
		disposition = d
	case (relayErr == nil && sinkOut.turnTerminal) || sinkOut.streamErrorWritten:
		d, tErr := accSeg.CompleteTurnTerminal(cellCtx)
		if tErr != nil {
			slog.Warn("cell_terminal_hold_release_failed", "account_id", account.ID)
		}
		disposition = d
	default:
		// Non-terminal message response, mid-stream crash, or 90s disconnect drain timeout:
		// leave hold fenced in ledger until resumed or pruned.
		disposition = accSeg.LeaveFencedAmbiguous()
	}

	if relayErr != nil && req.Stream && sinkOut.wroteToClient && !sinkOut.streamErrorWritten && !sinkOut.clientDisconnect && !clientCanceled() {
		sinkReq := req
		sinkReq.StreamStarted = true
		g.writeTurnstileError(sinkReq, http.StatusBadGateway, "upstream_error", "Upstream request failed", nil)
	}

	if relayErr == nil && clientCanceled() && !sinkOut.wroteToClient {
		if receipt != nil {
			receipt.ClientDisconnect = true
		}
		if req.Hooks.OnClientDisconnectedPreHeader != nil {
			req.Hooks.OnClientDisconnectedPreHeader()
		}
		return disposition, receipt, false, context.Canceled
	}
	return disposition, receipt, sinkOut.wroteToClient, relayErr
}

const disconnectAbortTimeout = 3 * time.Second

// tryDisconnectAbort asks the Cell to cleanly abort a zero-delivery tool_use
// batch using its opaque cancel token. Any 404/405/non-200/timeout silently
// degrades without invoking OnUpstreamError or tripping account cooldowns.
func (g *Gateway) tryDisconnectAbort(
	req SegmentRequest,
	account *CellAccount,
	post CellPost,
	syntheticSession bool,
	cancelToken string,
) bool {
	if account == nil || cancelToken == "" {
		return false
	}
	origin, err := account.CellOrigin()
	if err != nil {
		return false
	}
	key, err := account.ResolveCellAPIKey(g.cfg)
	if err != nil {
		return false
	}
	payload, err := json.Marshal(struct {
		CancelToken string `json:"cancel_token"`
		OperationID string `json:"operation_id"`
	}{
		CancelToken: cancelToken,
		OperationID: post.Fence,
	})
	if err != nil {
		return false
	}
	abortCtx, cancel := context.WithTimeout(context.Background(), disconnectAbortTimeout)
	defer cancel()
	httpReq, err := http.NewRequestWithContext(abortCtx, http.MethodPost, origin+"/v1/messages/disconnect_abort", bytes.NewReader(payload))
	if err != nil {
		return false
	}
	httpReq.Header = make(http.Header, 6)
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("X-Api-Key", key)
	if post.Key.ID != "" {
		httpReq.Header.Set(ClaudeCodeSessionHeader, post.Key.ID)
	}
	if req.Header != nil {
		for _, h := range []string{"X-Claude-Code-Agent-Id", "X-AGW-Branch"} {
			for _, v := range req.Header.Values(h) {
				httpReq.Header.Add(h, v)
			}
		}
	}
	_ = syntheticSession

	var resp *http.Response
	if req.Hooks.DoIngress != nil {
		resp, err = req.Hooks.DoIngress(abortCtx, account, httpReq)
	} else if tr, ok := g.transport.(interface {
		DoIngress(ctx context.Context, req *http.Request) (*http.Response, error)
	}); ok {
		resp, err = tr.DoIngress(abortCtx, httpReq)
	} else {
		resp, err = http.DefaultClient.Do(httpReq)
	}
	if err != nil {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		return false
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	return resp.StatusCode == http.StatusOK
}

func (g *Gateway) buildIngressHTTPRequest(
	ctx context.Context,
	req SegmentRequest,
	account *CellAccount,
	targetPath string,
	post CellPost,
	syntheticSession bool,
) (*http.Request, error) {
	origin, err := account.CellOrigin()
	if err != nil {
		return nil, err
	}
	key, err := account.ResolveCellAPIKey(g.cfg)
	if err != nil {
		return nil, err
	}
	fullURL := origin + targetPath
	if req.RawQuery != "" {
		fullURL += "?" + req.RawQuery
	} else if req.ForceQuery {
		fullURL += "?"
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, fullURL, bytes.NewReader(req.Body))
	if err != nil {
		return nil, err
	}
	httpReq.Header = BuildIngressHeaders(req.Header, req.Body, post.Key.ID, key, post.New, post.CountOnly, syntheticSession)
	return httpReq, nil
}

func (g *Gateway) dispatchIngress(
	ctx context.Context,
	req SegmentRequest,
	account *CellAccount,
	httpReq *http.Request,
) (*http.Response, error) {
	if req.Hooks.DoIngress != nil {
		return req.Hooks.DoIngress(ctx, account, httpReq)
	}
	type ingressTransport interface {
		DoIngress(ctx context.Context, req *http.Request) (*http.Response, error)
	}
	var resp *http.Response
	var err error
	if tr, ok := g.transport.(ingressTransport); ok {
		resp, err = tr.DoIngress(ctx, httpReq)
	} else {
		resp, err = http.DefaultClient.Do(httpReq)
	}
	if err != nil {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		const reason = "node_ingress_transport_error"
		if req.Hooks.OnUpstreamError != nil {
			req.Hooks.OnUpstreamError(UpstreamErrorEvent{
				AccountID:   account.ID,
				AccountName: account.Name,
				Platform:    account.Platform,
				StatusCode:  0,
				Kind:        "request_error",
				Message:     reason,
			})
		}
		var opErr *net.OpError
		if errors.As(err, &opErr) && opErr.Op == "dial" {
			return nil, ErrCellDialRefused
		}
		return nil, errors.New(reason)
	}
	return resp, nil
}

func (g *Gateway) writeCellJSONResponse(
	ctx context.Context,
	req SegmentRequest,
	account *CellAccount,
	resp *http.Response,
	prefetchedBody []byte,
	segmentOutcome string,
) (bool, error) {
	if resp.StatusCode == http.StatusUnauthorized {
		code := "upstream_auth_unavailable"
		if resp.Header.Get(IngressAuthRefusedHeader) == "cell_key" {
			code = "cell_route_unavailable"
			if g.ledger != nil {
				persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
				defer cancel()
				patch := map[string]any{
					"route_auth_failed":    true,
					"route_auth_failed_at": time.Now().UTC().Format(time.RFC3339Nano),
				}
				if err := g.ledger.UpdateCellProjection(persistCtx, account, patch, "gateway", resp.Header.Get(OperationIDHeader)); err != nil {
					slog.Warn("cell_route_auth_failure_update_failed", "account_id", account.ID)
				}
			}
		}
		g.recordUpstreamError(req, account, http.StatusUnauthorized, resp.Header, nil, segmentOutcome, "http_error", code)
		WriteClientError(req.Response, http.StatusUnauthorized, resp.Header, nil, false, req.Hooks.OnStreamError)
		return true, nil
	}

	var body []byte
	var err error
	if prefetchedBody != nil {
		body = prefetchedBody
	} else {
		body, err = readResponseBodyBounded(resp.Body, g.cfg)
		if err != nil {
			if errors.Is(err, ErrResponseBodyTooLarge) {
				g.recordUpstreamError(req, account, http.StatusBadGateway, resp.Header, nil, segmentOutcome, "http_error", "upstream response too large")
				if req.Response != nil {
					StripOutboundAGWHeaders(req.Response.Header())
					writeJSONBytes(req.Response, http.StatusBadGateway, "application/json", MarshalAnthropicErrorJSON("upstream_error", "Upstream response too large"))
					return true, err
				}
			}
			return false, err
		}
	}

	if resp.StatusCode >= http.StatusBadRequest {
		g.recordUpstreamError(req, account, resp.StatusCode, resp.Header, body, segmentOutcome, "http_error", "")
		WriteClientError(req.Response, resp.StatusCode, resp.Header, body, false, req.Hooks.OnStreamError)
		return true, nil
	}

	if req.Response != nil {
		StripOutboundAGWHeaders(req.Response.Header())
		ApplyClientRequestID(req.Response.Header(), resp.Header)
		for _, name := range []string{"X-Should-Retry", "Retry-After"} {
			if value := resp.Header.Get(name); value != "" {
				req.Response.Header().Set(name, value)
			}
		}
		writeJSONBytes(req.Response, resp.StatusCode, "application/json", body)
	}
	return true, nil
}

func (g *Gateway) loadOrderedCandidates(
	ctx context.Context,
	req SegmentRequest,
	post CellPost,
) ([]CellAccount, *FleetSnapshot, string, map[int64]CandidateOrderMeta, error) {
	var hostCandidates []CellAccount
	var hasHostCandidates bool
	if req.Hooks.ListCandidateAccounts != nil {
		cands, ok, err := req.Hooks.ListCandidateAccounts(ctx, post.Key.Group, post.Model)
		if err != nil {
			return nil, nil, UserIntensityMedium, nil, err
		}
		if ok {
			hostCandidates = cands
			hasHostCandidates = true
		}
	}

	var candIDs []int64
	if hasHostCandidates && len(hostCandidates) > 0 {
		candIDs = make([]int64, len(hostCandidates))
		for i := range hostCandidates {
			candIDs[i] = hostCandidates[i].ID
		}
	}

	// Session binding was already resolved by LookupSession before fresh candidate ordering;
	// omit SessionID here to avoid redundant session queries and concurrent provisional-hold races.
	snap, err := g.ledger.SnapshotFleet(ctx, FleetSnapshotRequest{
		GroupID:             post.Key.Group,
		UserID:              post.Key.User,
		CandidateAccountIDs: candIDs,
	})
	if err != nil {
		if !hasHostCandidates {
			return nil, nil, UserIntensityMedium, nil, err
		}
		snap = nil
	}

	rows := hostCandidates
	if !hasHostCandidates && snap != nil {
		rows = snap.Accounts
	}

	var affinity []int64
	var warmAffinity []WarmAffinityEntry
	var activity map[int64]ActivitySnapshot
	if snap != nil {
		affinity = snap.TenantAffinity
		warmAffinity = snap.WarmAffinity
		activity = snap.Activity
	}

	userIntensity := UserIntensityMedium
	if req.Hooks.ResolveUserIntensity != nil && post.Key.User > 0 && hasLoginCandidate(rows) {
		userIntensity = NormalizeUserIntensity(req.Hooks.ResolveUserIntensity(ctx, post.Key.User))
	}

	now := g.now()
	ordered, orderMeta := OrderCandidatesWithOptions(rows, CandidateOrderOptions{
		UserID:         post.Key.User,
		UserIntensity:  userIntensity,
		RequestedModel: post.Model,
		PreferredIDs:   affinity,
		WarmAffinity:   warmAffinity,
		Activity:       activity,
		EcoLookup: func(id int64) (RecentEcosystem, bool) {
			return g.GetEcosystem(id, now)
		},
		ReqEco: post.ClientEcosystem,
		IsAdmissible: func(a *CellAccount) bool {
			wasSticky := snap != nil && snap.StickyLatches[a.ID]
			return g.isCandidateEligible(ctx, req, a, post, wasSticky, now)
		},
		Now: now,
	})
	return ordered, snap, userIntensity, orderMeta, nil
}

func (g *Gateway) resolveAuthoritativeAccount(
	ctx context.Context,
	req SegmentRequest,
	accountID int64,
) (*CellAccount, error) {
	if req.Hooks.ResolveAuthoritativeAccount != nil {
		acc, ok, err := req.Hooks.ResolveAuthoritativeAccount(ctx, accountID)
		if err != nil {
			return nil, err
		}
		if ok && acc != nil {
			return acc, nil
		}
	}
	return g.ledger.GetAccount(ctx, accountID)
}

func (g *Gateway) isCandidateEligible(
	ctx context.Context,
	req SegmentRequest,
	acc *CellAccount,
	post CellPost,
	wasGroupSticky bool,
	now time.Time,
) bool {
	if acc == nil {
		return false
	}
	p := post
	p.New = true
	if !acc.Admits(p, now, wasGroupSticky) {
		return false
	}
	if !acc.IsModelSupported(post.Model) || g.IsModelNotFoundCooledDown(acc.ID, post.Model, now) {
		return false
	}
	if req.Hooks.IsAccountHostEligible != nil && !req.Hooks.IsAccountHostEligible(ctx, acc, post.Key.Group, post.Model, true) {
		return false
	}
	return true
}

func (g *Gateway) isBoundPostEligible(
	ctx context.Context,
	req SegmentRequest,
	acc *CellAccount,
	post CellPost,
	now time.Time,
) bool {
	if acc == nil {
		return false
	}
	if !acc.admitsPost(post, now, false) {
		return false
	}
	if trimmed := strings.TrimSpace(post.Model); trimmed != "" {
		if IsRetiredModel(trimmed) {
			return false
		}
		if mapped, ok := acc.ResolveMappedModelNormalized(trimmed); ok && IsRetiredModel(mapped) {
			return false
		}
		if len(acc.ModelMapping()) > 0 && !acc.IsModelSupported(trimmed) {
			return false
		}
	}
	if req.Hooks.IsAccountHostEligible != nil && !req.Hooks.IsAccountHostEligible(ctx, acc, post.Key.Group, post.Model, false) {
		return false
	}
	return true
}

func (g *Gateway) markModelNotFoundWithCallback(req SegmentRequest, accountID int64, model string) {
	g.MarkModelNotFound(accountID, model, time.Now())
	if req.Hooks.OnModelNotFound != nil {
		req.Hooks.OnModelNotFound(accountID, model)
	}
}

func (g *Gateway) recordUpstreamError(
	req SegmentRequest,
	account *CellAccount,
	statusCode int,
	headers http.Header,
	body []byte,
	segmentOutcome string,
	kind string,
	overrideMsg string,
) {
	if req.Hooks.OnUpstreamError == nil || statusCode < 400 {
		return
	}
	if segmentOutcome == "" && headers != nil {
		segmentOutcome = strings.TrimSpace(headers.Get(SegmentOutcomeHeader))
	}
	reqID := UpstreamCorrelationRequestID(headers)
	ev := UpstreamErrorEvent{
		StatusCode:     statusCode,
		Headers:        headers,
		Body:           body,
		RequestID:      reqID,
		SegmentOutcome: segmentOutcome,
		Kind:           kind,
		Message:        overrideMsg,
	}
	if account != nil {
		ev.AccountID = account.ID
		ev.AccountName = account.Name
		ev.Platform = account.Platform
	}
	req.Hooks.OnUpstreamError(ev)
}

func (g *Gateway) writeFailoverExhausted(req SegmentRequest, failoverErr *failoverCandidateError) {
	if failoverErr == nil {
		g.writeTurnstileError(req, http.StatusServiceUnavailable, "api_error", ErrCellUnavailable.Error(), nil)
		return
	}
	if req.Hooks.OnUpstreamError != nil && failoverErr.statusCode >= 400 {
		req.Hooks.OnUpstreamError(UpstreamErrorEvent{
			StatusCode:     failoverErr.statusCode,
			Headers:        failoverErr.headers,
			Body:           failoverErr.body,
			RequestID:      UpstreamCorrelationRequestID(failoverErr.headers),
			SegmentOutcome: failoverErr.segmentOutcome,
			Kind:           "failover_exhausted",
		})
	}
	WriteClientError(req.Response, failoverErr.statusCode, failoverErr.headers, failoverErr.body, req.StreamStarted, req.Hooks.OnStreamError)
}

func isSelectionError(err error) bool {
	if err == nil {
		return false
	}
	var cd *CooldownError
	return errors.As(err, &cd) ||
		errors.Is(err, ErrClientOSNotAllowed) ||
		errors.Is(err, ErrInvalidCellSession) ||
		errors.Is(err, ErrCellSessionOwner) ||
		errors.Is(err, ErrCellBusy) ||
		errors.Is(err, ErrCellUnavailable) ||
		errors.Is(err, errProfitVetoExhausted)
}

func (g *Gateway) writeSelectionError(req SegmentRequest, err error) {
	var cooldown *CooldownError
	switch {
	case errors.As(err, &cooldown):
		var hdr http.Header
		if seconds := cooldown.RetryAfterSecondsAt(g.now(), g.downstreamRetryAfterMaxSeconds()); seconds > 0 {
			hdr = http.Header{"Retry-After": {strconv.Itoa(seconds)}}
		}
		if cooldown.State == "overloaded" {
			g.writeTurnstileError(req, 529, "overloaded_error", ClientOverloadedMessage, hdr)
		} else {
			g.writeTurnstileError(req, http.StatusTooManyRequests, "rate_limit_error", ClientRateLimitMessage, hdr)
		}
	case errors.Is(err, ErrClientOSNotAllowed):
		if req.Hooks.OnClientBusinessLimited != nil {
			req.Hooks.OnClientBusinessLimited("local_policy_denied")
		}
		g.writeTurnstileError(req, http.StatusForbidden, "permission_error", ErrClientOSNotAllowed.Error(), nil)
	case errors.Is(err, ErrInvalidCellSession):
		g.writeTurnstileError(req, http.StatusBadRequest, "invalid_request_error", "An explicit valid conversation identifier is required", nil)
	case errors.Is(err, ErrCellSessionOwner):
		g.writeTurnstileError(req, http.StatusBadRequest, "invalid_request_error", "conversation_not_resumable", nil)
	case errors.Is(err, ErrCellBusy):
		g.writeTurnstileError(req, http.StatusServiceUnavailable, "overloaded_error", ErrCellBusy.Error(), nil)
	default:
		g.writeTurnstileError(req, http.StatusServiceUnavailable, "api_error", ErrCellUnavailable.Error(), nil)
	}
}

func (g *Gateway) writeTurnstileError(req SegmentRequest, status int, errType, message string, extraHeaders http.Header) {
	if req.Response == nil {
		return
	}
	StripOutboundAGWHeaders(req.Response.Header())
	for k, vals := range extraHeaders {
		for _, v := range vals {
			req.Response.Header().Set(k, v)
		}
	}
	if req.StreamStarted {
		if req.Hooks.OnStreamError != nil {
			req.Hooks.OnStreamError(errType, message, status)
		}
		if flusher, ok := req.Response.(http.Flusher); ok {
			errorEvent := `data: {"type":"error","error":{"type":` + strconv.Quote(errType) + `,"message":` + strconv.Quote(message) + `}}` + "\n\n"
			_, _ = io.WriteString(req.Response, errorEvent)
			flusher.Flush()
		}
		return
	}
	writeJSONBytes(req.Response, status, "application/json; charset=utf-8", MarshalAnthropicErrorJSON(errType, message))
}

// billingReceiptDuration uses the Cell's cumulative active Run duration_ms when
// positive on a billable settlement row, bounded below by the local segment's
// observed elapsed RTT so single-hop network latency is never underestimated
// and legacy Cells without duration_ms keep exact backward compatibility.
func billingReceiptDuration(elapsed time.Duration, usage BillingUsage) time.Duration {
	if usage.DurationMs > 0 && usage.HasObservedTokens() {
		reported := time.Duration(usage.DurationMs) * time.Millisecond
		if reported > elapsed {
			return reported
		}
	}
	return elapsed
}

// billingReceiptFirstTokenMs prefers AGW's upstream first_token_ms (clamped to
// billedDuration) when AGW reports both positive first_token_ms and duration_ms
// on a billable settlement row (such as deferred multi-hop atomic settlement).
// When omitted or zero, or on zero-billable intermediate hops, the locally
// measured firstTokenMs is preserved unchanged.
func billingReceiptFirstTokenMs(localFirstTokenMs *int, billedDuration time.Duration, usage BillingUsage) *int {
	if usage.FirstTokenMs > 0 && usage.DurationMs > 0 && usage.HasObservedTokens() {
		ft := usage.FirstTokenMs
		if billedMs := int(billedDuration.Milliseconds()); billedMs > 0 && ft > billedMs {
			ft = billedMs
		}
		return &ft
	}
	return localFirstTokenMs
}
