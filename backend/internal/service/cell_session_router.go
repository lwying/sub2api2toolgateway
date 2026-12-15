package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/google/uuid"
)

var ErrCellUnavailable = errors.New("当前会话绑定的专属运行容器正在维护或网络保护中，请稍后重试或新建对话")
var ErrCellBusy = errors.New("all dedicated cells are busy")
var ErrInvalidCellSession = errors.New("invalid conversation identifier")

type CellCooldownError struct {
	State string
	Until time.Time
}

func (e *CellCooldownError) Error() string { return ErrCellUnavailable.Error() }
func (e *CellCooldownError) Unwrap() error { return ErrCellUnavailable }

func (e *CellCooldownError) RetryAfterSeconds(maxSeconds int) int {
	return ceilRetryAfterSeconds(time.Until(e.Until), maxSeconds)
}

func (s *GatewayService) SetCellPins(store CellPinStore) { s.cellPins = store }

type CellRoute struct {
	Key              CellSessionKey
	Selection        *AccountSelectionResult
	post             CellPost
	syntheticSession bool
	sent             atomic.Bool
}

// CloseCellRoute releases the HTTP slot and cancels an unsent reservation.
// Once sent, a resumable run requires trusted response evidence to clear it.
func (s *GatewayService) CloseCellRoute(ctx context.Context, r *CellRoute) {
	if r == nil {
		return
	}
	if !r.sent.Load() && !(r.post.CountOnly && !r.post.New) {
		_ = s.finishCellPost(ctx, r, true)
	}
	r.Selection.ReleaseFunc()
}

func cellTarget(a *Account) [32]byte {
	id, _ := a.Extra["cell_id"].(string)
	if a.GetCredential("cell_key_ciphertext") != "" && a.GetCredential("api_key") == "" {
		var digest [32]byte
		raw, err := hex.DecodeString(a.GetCredential("cell_target_digest"))
		if err == nil && len(raw) == len(digest) {
			copy(digest[:], raw)
		}
		return digest
	}
	return cellDigest(a.GetCredential("base_url"), id, a.GetCredential("api_key"))
}
func cellDigest(origin, id, key string) [32]byte {
	return sha256.Sum256([]byte(origin + "\x00" + id + "\x00" + key))
}

// Only a route minted for this exact session, operation and destination may dispatch.
func (s *GatewayService) validateCellDispatch(p *ParsedRequest, a *Account, h http.Header, count bool) error {
	if s.cellPins == nil {
		return nil
	}
	r := p.CellRoute
	if r == nil || r.post.Account != a.ID || r.post.Target != cellTarget(a) || r.post.CountOnly != count {
		return ErrCellUnavailable
	}
	if r.syntheticSession {
		if len(h.Values(claudeCodeSessionHeader)) != 0 || !r.post.New || !r.post.SideRequest || count || r.post.Key.ID == "" {
			return ErrCellUnavailable
		}
	} else if len(h.Values(claudeCodeSessionHeader)) != 1 || h.Get(claudeCodeSessionHeader) != r.post.Key.ID {
		return ErrCellUnavailable
	}
	return nil
}
func (s *GatewayService) finishCellPost(ctx context.Context, r *CellRoute, rejected bool) error {
	if r == nil || s.cellPins == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	return s.cellPins.Finish(ctx, r.post, rejected)
}
func (s *GatewayService) retainCellPost(ctx context.Context, r *CellRoute) error {
	if r == nil || s.cellPins == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	return s.cellPins.Retain(ctx, r.post)
}
func (s *GatewayService) toolWaitCellPost(ctx context.Context, r *CellRoute) error {
	if r == nil || s.cellPins == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	return s.cellPins.ToolWait(ctx, r.post)
}
func (s *GatewayService) acceptCellPost(ctx context.Context, r *CellRoute) error {
	if r == nil || s.cellPins == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	return s.cellPins.Accept(ctx, r.post)
}
func (s *GatewayService) HasCellGroup(ctx context.Context, id *int64, session string) (bool, error) {
	if s == nil || s.cellPins == nil || id == nil {
		return false, nil
	}
	mode, err := s.cellPins.GroupMode(ctx, *id, session)
	return mode == CellGroupDedicated, err
}

// Exclude registered Cell accounts from ordinary scheduling, including group
// fallbacks. The final transport guard also catches concurrent reconfiguration.
func (s *GatewayService) ordinaryExclusions(ctx context.Context, gid *int64, prior map[int64]struct{}) (map[int64]struct{}, error) {
	if s.cellPins == nil {
		return prior, nil
	}
	group := int64(0)
	if gid != nil {
		group = *gid
	}
	ids, err := s.cellPins.CellIDs(ctx, group)
	if err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return prior, nil
	}
	out := make(map[int64]struct{}, len(prior)+len(ids))
	for id := range prior {
		out[id] = struct{}{}
	}
	for _, id := range ids {
		out[id] = struct{}{}
	}
	return out, nil
}

// nil route, nil error is reserved for ordinary groups. An ownership, storage,
// health or capacity failure in a Cell group must never reach legacy selection.
func (s *GatewayService) RouteCell(ctx context.Context, key *APIKey, header http.Header, body []byte, rawQuery, model string, count bool, exclusions ...map[int64]struct{}) (*CellRoute, error) {
	if s.cellPins == nil || key == nil || key.GroupID == nil {
		return nil, nil
	}
	groupID := *key.GroupID
	dedicated, err := s.HasCellGroup(ctx, &groupID, header.Get(claudeCodeSessionHeader))
	if err != nil {
		return nil, ErrCellUnavailable
	}
	if !dedicated {
		return nil, nil
	}
	ctx, platform, forced, err := s.resolvePlatform(ctx, key.GroupID, key.Group, model)
	if err != nil || platform != PlatformAnthropic {
		return nil, ErrCellUnavailable
	}
	if key.UserID <= 0 {
		return nil, ErrInvalidCellSession
	}
	syntheticSession := !count && len(header.Values(claudeCodeSessionHeader)) == 0 && isCellStatelessSideRequest(body)
	var req CellSessionRequest
	if syntheticSession {
		req = CellSessionRequest{ID: "agw-side-" + uuid.NewString(), SideRequest: true}
	} else {
		req, err = ParseCellSessionRequest(header, body)
		if err != nil {
			return nil, ErrInvalidCellSession
		}
	}
	k := CellSessionKey{Group: groupID, User: key.UserID, ID: req.ID}
	group, gid, err := s.checkClaudeCodeRestriction(ctx, key.GroupID)
	if err != nil || gid == nil || *gid != groupID {
		return nil, ErrCellUnavailable
	}
	ctx = s.withGatewayProfitControlGate(s.withGroupContext(ctx, group), gid)
	if s.checkChannelPricingRestriction(ctx, gid, model) {
		return nil, ErrCellUnavailable
	}
	post := CellPost{
		Key: k, Model: model, CountOnly: count, SideRequest: !count && req.SideRequest,
		Continuation: req.Continuation, ToolResult: !count && req.ToolResult,
	}
	var excluded map[int64]struct{}
	if len(exclusions) > 0 {
		excluded = exclusions[0]
	}
	if syntheticSession {
		return s.newCell(ctx, post, forced, true)
	}
	waitSameSession := post.SideRequest || count
	winner, err := s.cellPins.Lookup(ctx, k)
	if err != nil && (!waitSameSession || !errors.Is(err, ErrCellBusy)) {
		return nil, err
	}
	if winner != 0 {
		if len(excluded) > 0 {
			return nil, ErrCellUnavailable
		}
		return s.boundCell(ctx, post, winner)
	}
	if err == nil && post.Continuation && !post.SideRequest {
		return nil, ErrCellSessionOwner
	}
	return s.newCell(ctx, post, forced, false, excluded)
}

func (s *GatewayService) eligibleCell(ctx context.Context, k CellSessionKey, a *Account, model string) bool {
	now := time.Now()
	return a != nil && !a.CellHardCooldown(model, now) && s.eligibleCellPost(ctx, a, CellPost{Key: k, Model: model, New: true}, now)
}

func (s *GatewayService) eligibleCellPost(ctx context.Context, a *Account, p CellPost, now time.Time) bool {
	model, k := p.Model, p.Key
	if !a.cellAdmitsPost(p, now) || !s.isAccountInGroup(a, &k.Group) || s.isAccountBlockedBySchedulingThreshold(ctx, a) || !s.isGatewayAccountProfitEligible(ctx, a) || !s.isModelSupportedByAccountWithContext(ctx, a, model) || s.isStickyAccountUpstreamRestricted(ctx, &k.Group, a, model) {
		return false
	}
	if g, ok := ctx.Value(ctxkey.Group).(*Group); ok && g != nil {
		if ids := g.GetRoutingAccountIDs(model); len(ids) > 0 {
			for _, id := range ids {
				if id == a.ID {
					return true
				}
			}
			return false
		}
	}
	return true
}
func (s *GatewayService) cellAccount(ctx context.Context, id int64) (*Account, error) {
	if s.accountRepo != nil {
		return s.accountRepo.GetByID(ctx, id)
	}
	return s.getSchedulableAccount(ctx, id)
}

// CellContinuationSyncReasons lists transient/draining node sync states that
// suspend fresh scheduling while still permitting an already admitted Cell to
// finish the exact owner's already confirmed non-provisional run hold.
var CellContinuationSyncReasons = [...]string{"draining_inflight", "gateway_unready", "role_unhealthy"}

// IsCellContinuationSyncReasonAllowed reports whether reason allows a confirmed
// bound continuation to proceed while fresh admission remains closed.
func IsCellContinuationSyncReasonAllowed(reason string) bool {
	for _, allowed := range CellContinuationSyncReasons {
		if reason == allowed {
			return true
		}
	}
	return false
}

func (s *GatewayService) boundCell(ctx context.Context, p CellPost, id int64) (*CellRoute, error) {
	a, err := s.cellAccount(ctx, id)
	if err != nil || a == nil {
		return nil, ErrCellUnavailable
	}
	p.New, p.SideRequest = false, false
	now := time.Now()
	cooldown, until := a.cellHardCooldown(p.Model, now)
	if !s.eligibleCellPost(ctx, a, p, now) {
		return nil, ErrCellUnavailable
	}
	if cooldown != "" && !p.canCheckCooldownException() {
		if cooldown == "rate_limited" || cooldown == "overloaded" {
			return nil, &CellCooldownError{State: cooldown, Until: until}
		}
		return nil, ErrCellUnavailable
	}
	// Read-only count_tokens and bound same-session continuations/sub-requests
	// must never acquire unbounded (math.MaxInt32) Redis account concurrency
	// slots. Main-session capacity is enforced transactionally by
	// tool_gateway_run_holds in cellPins.Begin (with CountOnly acquiring zero
	// slots and zero run holds).
	return s.reserveCell(ctx, a, func() {}, p)
}

func (r *CellRoute) Admits(a *Account) bool {
	return a != nil && a.ID == r.post.Account && cellTarget(a) == r.post.Target && a.CellAdmits(r.post, time.Now())
}
func (s *GatewayService) reserveCell(ctx context.Context, a *Account, release func(), post CellPost) (*CellRoute, error) {
	post.Account = a.ID
	post.Target = cellTarget(a)
	post.Fence = uuid.NewString()
	if err := s.cellPins.Begin(ctx, &post, !post.New); err != nil {
		release()
		return nil, err
	}
	return &CellRoute{Key: post.Key, post: post, Selection: attachSelectionProfitGate(ctx, &AccountSelectionResult{Account: a, Acquired: true, ReleaseFunc: sync.OnceFunc(func() {
		release()
		if post.CountOnly && !post.New {
			return
		}
		wake, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = s.cellPins.Wake(wake, post.Key.Group)
	})})}, nil
}
func (s *GatewayService) newCell(parent context.Context, post CellPost, forced, syntheticSession bool, exclusions ...map[int64]struct{}) (*CellRoute, error) {
	k, model := post.Key, post.Model
	if !post.CountOnly && s.concurrencyService == nil {
		return nil, ErrCellUnavailable
	}
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	capacity := s.schedulingConfig().FallbackMaxWaiting
	if capacity <= 0 {
		capacity = 100
	} // same default as gateway.scheduling.fallback_max_waiting
	var w CellWaiter
	defer func() {
		if w != nil {
			w.Close()
		}
	}()
	for {
		if parent.Err() != nil {
			return nil, parent.Err()
		}
		if ctx.Err() != nil {
			return nil, ErrCellBusy
		}
		if !syntheticSession {
			winner, err := s.cellPins.Lookup(ctx, k)
			// Wait for the same session outside the shared admission queue.
			if (post.SideRequest || post.CountOnly) && errors.Is(err, ErrCellBusy) {
				if w != nil {
					w.Close()
					w = nil
				}
				select {
				case <-ctx.Done():
				case <-time.After(250 * time.Millisecond):
				}
				continue
			}
			if err != nil {
				return nil, err
			}
			if winner != 0 {
				if len(exclusions) > 0 && len(exclusions[0]) > 0 {
					return nil, ErrCellUnavailable
				}
				return s.boundCell(ctx, post, winner)
			}
			if post.Continuation && !post.SideRequest {
				return nil, ErrCellSessionOwner
			}
		}
		if w == nil {
			var err error
			w, err = s.cellPins.Join(ctx, k.Group, capacity)
			if err != nil {
				return nil, err
			}
		}
		first, err := w.First(ctx)
		if err != nil {
			return nil, err
		}
		if first {
			rows, _, err := s.listSchedulableAccounts(ctx, &k.Group, PlatformAnthropic, forced)
			if err != nil {
				return nil, ErrCellUnavailable
			}
			healthy := false
			for i := range rows {
				a := &rows[i]
				if len(exclusions) > 0 {
					if _, skip := exclusions[0][a.ID]; skip {
						continue
					}
				}
				if !s.eligibleCell(ctx, k, a, model) {
					continue
				}
				// Candidate snapshots deliberately omit some target identity fields.
				// Only the authoritative account is trusted for admission and dispatch.
				latest, err := s.cellAccount(ctx, a.ID)
				if err != nil {
					return nil, err
				}
				if !s.eligibleCell(ctx, k, latest, model) {
					continue
				}
				admitted, err := s.cellPins.Admitted(ctx, latest.ID, cellTarget(latest))
				if err != nil {
					return nil, err
				}
				if !admitted {
					continue
				}
				healthy = true
				release := func() {}
				if !post.CountOnly {
					slot, err := s.concurrencyService.AcquireAccountSlot(ctx, a.ID, max(1, latest.Concurrency))
					if err != nil {
						return nil, err
					}
					if !slot.Acquired {
						continue
					}
					release = slot.ReleaseFunc
				}

				post.New = true
				route, err := s.reserveCell(ctx, latest, release, post)
				if errors.Is(err, ErrCellBusy) {
					continue
				}
				if errors.Is(err, ErrCellUnavailable) {
					continue
				}
				if err == nil {
					route.syntheticSession = syntheticSession
				}
				return route, err
			}
			if !healthy {
				return nil, ErrCellUnavailable
			}
		}
		if err := w.Wait(ctx); err != nil {
			if parent.Err() == nil && ctx.Err() != nil {
				return nil, ErrCellBusy
			}
			return nil, err
		}
	}
}
