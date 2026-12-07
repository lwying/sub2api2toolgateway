package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"math"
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
	if !r.sent.Load() {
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
	if r == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	return s.cellPins.Finish(ctx, r.post, rejected)
}
func (s *GatewayService) acceptCellPost(ctx context.Context, r *CellRoute) error {
	if r == nil {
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
func (s *GatewayService) RouteCell(ctx context.Context, key *APIKey, header http.Header, body []byte, model string, count bool) (*CellRoute, error) {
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
	platform, forced, err := s.resolvePlatform(ctx, key.GroupID, key.Group, model)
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
	sideRequest := !count && req.SideRequest
	if syntheticSession {
		return s.newCell(ctx, k, model, forced, count, sideRequest, req.Continuation, true)
	}
	waitSameSession := sideRequest || count
	winner, err := s.cellPins.Lookup(ctx, k)
	if err != nil && !(waitSameSession && errors.Is(err, ErrCellBusy)) {
		return nil, err
	}
	if winner != 0 {
		return s.boundCell(ctx, k, winner, model, count, req.Continuation)
	}
	if err == nil && req.Continuation && !sideRequest {
		return nil, ErrCellSessionOwner
	}
	return s.newCell(ctx, k, model, forced, count, sideRequest, req.Continuation, false)
}
func (s *GatewayService) eligibleCell(ctx context.Context, k CellSessionKey, a *Account, model string) bool {
	if a == nil || !a.IsToolGateway() || !s.isAccountInGroup(a, &k.Group) || !a.IsSchedulable() || s.isAccountBlockedBySchedulingThreshold(ctx, a) || !s.isGatewayAccountProfitEligible(ctx, a) || !s.isAccountSchedulableForModelSelection(ctx, a, model) || !s.isModelSupportedByAccountWithContext(ctx, a, model) || s.isStickyAccountUpstreamRestricted(ctx, &k.Group, a, model) {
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

func (s *GatewayService) boundCell(ctx context.Context, k CellSessionKey, id int64, model string, count, continuation bool) (*CellRoute, error) {
	a, err := s.cellAccount(ctx, id)
	// Local maintenance or transient gateway readiness blips close fresh admission,
	// not an existing confirmed Run. Begin rechecks the exact non-provisional hold
	// in PostgreSQL, and the Cell gateway enforces its own fixed-exit/continuation
	// fence. Other unavailability, owner, digest, quota and cooldown checks stay intact.
	if err == nil && a != nil && continuation && !count && !a.Schedulable {
		reason, _ := a.Extra["sync_reason"].(string)
		if IsCellContinuationSyncReasonAllowed(reason) {
			candidate := *a
			candidate.Schedulable = true
			a = &candidate
		}
	}
	if err != nil || !s.eligibleCell(ctx, k, a, model) {
		return nil, ErrCellUnavailable
	}
	// Existing owner bypasses the idle-only admission gate, but still counts as
	// active so a different new conversation cannot claim this Cell as idle.
	if s.concurrencyService == nil {
		return nil, ErrCellUnavailable
	}
	slot, err := s.concurrencyService.AcquireAccountSlot(ctx, id, math.MaxInt32)
	if err != nil || !slot.Acquired {
		return nil, ErrCellUnavailable
	}
	return s.reserveCell(ctx, a, slot.ReleaseFunc, CellPost{Key: k, CountOnly: count, Continuation: continuation})
}
func (s *GatewayService) reserveCell(ctx context.Context, a *Account, release func(), post CellPost) (*CellRoute, error) {
	post.Account = a.ID
	post.Target = cellTarget(a)
	post.Fence = uuid.NewString()
	if err := s.cellPins.Begin(ctx, post, !post.New); err != nil {
		release()
		return nil, err
	}
	return &CellRoute{Key: post.Key, post: post, Selection: attachSelectionProfitGate(ctx, &AccountSelectionResult{Account: a, Acquired: true, ReleaseFunc: sync.OnceFunc(func() {
		release()
		wake, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = s.cellPins.Wake(wake, post.Key.Group)
	})})}, nil
}
func (s *GatewayService) newCell(parent context.Context, k CellSessionKey, model string, forced, count, sideRequest, continuation, syntheticSession bool) (*CellRoute, error) {
	if s.concurrencyService == nil {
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
			if (sideRequest || count) && errors.Is(err, ErrCellBusy) {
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
				return s.boundCell(ctx, k, winner, model, count, continuation)
			}
			if continuation && !sideRequest {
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
				slot, err := s.concurrencyService.AcquireAccountSlot(ctx, a.ID, max(1, latest.Concurrency))
				if err != nil {
					return nil, err
				}
				if !slot.Acquired {
					continue
				}

				route, err := s.reserveCell(ctx, latest, slot.ReleaseFunc, CellPost{Key: k, CountOnly: count, New: true, SideRequest: sideRequest})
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
