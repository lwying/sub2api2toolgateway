package cellgateway

import (
	"context"
	"strings"
)

// BoundCooldownPrechecker is an optional capability interface implemented by
// *Gateway allowing handlers to fast-reject already-bound Cell sessions whose
// pinned account is deterministically blocked by a hard cooldown or
// account_scheduling_threshold before invoking synchronous external moderation.
type BoundCooldownPrechecker interface {
	PrecheckBoundCooldown(ctx context.Context, req SegmentRequest) (*CooldownError, *CellAccount, string)
	WriteBoundCooldownReject(req SegmentRequest, cdErr *CooldownError, acc *CellAccount, reason string)
}

var _ BoundCooldownPrechecker = (*Gateway)(nil)

// PrecheckBoundCooldown performs a strictly read-only check for an already-bound
// Cell session in a dedicated Cell group. It returns a non-nil *CooldownError
// only when HandleSegment -> runBoundAttempt is guaranteed to locally reject the
// request with HTTP 429/529 CooldownError (zero-penetration
// account_scheduling_threshold, or BaseHardCooldownDetail rate_limited/overloaded
// when ADR-0010 tool_result penetration does not apply).
//
// Security and fail-closed invariants:
//   - Returns (nil, nil, "") for non-Cell groups, CountOnly requests, synthetic
//     or unbound new sessions, invalid request payloads, or cross-user session
//     probes (LookupSession enforces owner == req.UserID).
//   - Returns (nil, nil, "") whenever runBoundAttempt would instead return 400,
//     403, or 503 (e.g., structural ineligibility, unadmitted Cell, or
//     ValidateGroupAndPlatform failure) so callers never mask those errors.
//   - Returns (nil, nil, "") for tool_result continuations under transient
//     BaseHardCooldownDetail (ADR-0010) because those may penetrate cooldown and
//     reach a Cell, so external security_audit must still run.
func (g *Gateway) PrecheckBoundCooldown(
	ctx context.Context,
	req SegmentRequest,
) (*CooldownError, *CellAccount, string) {
	if g == nil || g.ledger == nil || req.CountOnly || req.GroupID == nil || *req.GroupID <= 0 || req.UserID <= 0 {
		return nil, nil, ""
	}

	sessionHeader := ""
	hasSessionHeader := false
	if req.Header != nil {
		sessionHeader = req.Header.Get(ClaudeCodeSessionHeader)
		hasSessionHeader = len(req.Header.Values(ClaudeCodeSessionHeader)) > 0
	}

	verdict, err := g.Preflight(ctx, req.GroupID, sessionHeader)
	if err != nil || !verdict.Dedicated {
		return nil, nil, ""
	}
	ctx = WithPreflightVerdict(ctx, verdict)

	groupID := *req.GroupID
	if req.Hooks.ValidateGroupAndPlatform != nil {
		validatedCtx, vErr := req.Hooks.ValidateGroupAndPlatform(ctx, groupID, req.Model)
		if vErr != nil {
			return nil, nil, ""
		}
		if validatedCtx != nil {
			ctx = validatedCtx
		}
	}

	isSubpath := req.Subpath != ""
	syntheticSession := !hasSessionHeader && (isSubpath || IsStatelessSideRequest(req.Body) || IsEphemeralSideQuery(req.Header, req.Body))
	if syntheticSession {
		return nil, nil, ""
	}

	sessReq, err := ParseSessionRequest(req.Header, req.Body)
	if err != nil || strings.TrimSpace(sessReq.ID) == "" {
		return nil, nil, ""
	}

	if err := ValidateRequest(req.Body, req.Model); err != nil {
		return nil, nil, ""
	}

	// LookupSession enforces session ownership (key.User == owner) and returns
	// ErrCellSessionOwner on cross-user probing, preventing cooldown state leaks.
	key := SessionKey{Group: groupID, User: req.UserID, ID: sessReq.ID}
	boundAccountID, lookErr := g.ledger.LookupSession(ctx, key)
	if lookErr != nil || boundAccountID <= 0 {
		return nil, nil, ""
	}

	acc, err := g.resolveAuthoritativeAccount(ctx, req, boundAccountID)
	if err != nil || acc == nil {
		return nil, nil, ""
	}

	if err := ValidateAccountRequest(acc, req.Body, req.Model); err != nil {
		return nil, nil, ""
	}

	var platformThreshold int
	platformThresholdSet := req.Hooks.PlatformSchedulingThreshold != nil
	if platformThresholdSet {
		platformThreshold = req.Hooks.PlatformSchedulingThreshold(ctx)
	}
	boundPost := CellPost{
		Key:                            key,
		Model:                          req.Model,
		CountOnly:                      false,
		New:                            false,
		SideRequest:                    false,
		SubScope:                       isSubpath || IsSubScopePayload(req.Header, req.Body),
		Continuation:                   sessReq.Continuation,
		HistoryForkSeed:                sessReq.HistoryForkSeed,
		ToolResult:                     sessReq.ToolResult,
		PlatformSchedulingThreshold:    platformThreshold,
		PlatformSchedulingThresholdSet: platformThresholdSet,
		ClientEcosystem:                ExtractClientEcosystem(req.Header, req.Body),
		Account:                        acc.ID,
		Target:                         acc.TargetDigest(),
	}

	now := g.now()
	if !g.isBoundPostEligible(ctx, req, acc, boundPost, now) {
		return nil, nil, ""
	}
	admitted, admErr := g.ledger.IsAdmitted(ctx, acc.ID, acc.TargetDigest())
	if admErr != nil || !admitted {
		return nil, nil, ""
	}

	// Gate 1: Unconditional zero-penetration scheduling threshold hard-stop
	// (ignores CanCheckCooldownException, matching turnstile.go).
	if threshActive, threshUntil := acc.SchedulingThresholdDetail(boundPost.Model, now, boundPost.PlatformSchedulingThreshold); threshActive {
		return &CooldownError{
			State:  "rate_limited",
			Until:  threshUntil,
			Reason: "account_scheduling_threshold",
		}, acc, "account_scheduling_threshold"
	}

	// Gate 2: Transient base hard cooldown (overloaded / rate_limited) preserves
	// ADR-0010 tool_result settlement exemption.
	if !boundPost.CanCheckCooldownException() {
		if cdState, cdUntil := acc.BaseHardCooldownDetail(boundPost.Model, now); cdState != "" {
			if cdState == "rate_limited" || cdState == "overloaded" {
				return &CooldownError{State: cdState, Until: cdUntil}, acc, ""
			}
		}
	}

	return nil, nil, ""
}

// WriteBoundCooldownReject emits the same account attribution, orphan hard-limit
// reject tracking, client business-limited marker, Retry-After header, and
// 429/529 Anthropic JSON error response as HandleSegment -> runBoundAttempt ->
// writeSelectionError.
func (g *Gateway) WriteBoundCooldownReject(
	req SegmentRequest,
	cdErr *CooldownError,
	acc *CellAccount,
	reason string,
) {
	if g == nil || cdErr == nil {
		return
	}
	if acc != nil && req.Hooks.OnAccountSelected != nil {
		req.Hooks.OnAccountSelected(acc)
	}
	if cdErr.State == "rate_limited" && acc != nil {
		g.recordHardLimitBoundReject(acc.ID, req.Model, cdErr.Until, true, g.now())
	}
	effectiveReason := reason
	if effectiveReason == "" {
		effectiveReason = cdErr.Reason
	}
	if effectiveReason != "" && req.Hooks.OnClientBusinessLimited != nil {
		req.Hooks.OnClientBusinessLimited(effectiveReason)
	}
	g.writeSelectionError(req, cdErr)
}
