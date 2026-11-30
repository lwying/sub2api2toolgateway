package service

import (
	"context"
	"errors"
	"math"
	"net/http"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
)

var ErrCellUnavailable = errors.New("当前会话绑定的专属运行容器正在维护或网络保护中，请稍后重试或新建对话")
var ErrCellBusy = errors.New("all dedicated cells are busy")
var ErrInvalidCellSession = errors.New("invalid conversation identifier")

func (s *GatewayService) SetCellPins(store CellPinStore) { s.cellPins = store }

type CellRoute struct {
	Key       CellSessionKey
	Selection *AccountSelectionResult
}

func (s *GatewayService) RenewCellRoute(ctx context.Context, r *CellRoute) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	return s.cellPins.Renew(ctx, r.Key, r.Selection.Account.ID)
}

// nil route, nil error is reserved for ordinary groups. An ownership, storage,
// health or capacity failure in a Cell group must never reach legacy selection.
func (s *GatewayService) RouteCell(ctx context.Context, key *APIKey, header http.Header, body []byte, model string) (*CellRoute, error) {
	if s.cellPins == nil || key == nil || key.GroupID == nil {
		return nil, nil
	}
	groupID := *key.GroupID
	dedicated, err := s.cellPins.IsCellGroup(ctx, groupID)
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
	req, err := ParseCellSessionRequest(header, body)
	if err != nil || key.UserID <= 0 {
		return nil, ErrInvalidCellSession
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
	winner, err := s.cellPins.Lookup(ctx, k)
	if err != nil {
		return nil, err
	}
	if winner != 0 {
		return s.boundCell(ctx, k, winner, model)
	}
	if req.Continuation {
		return nil, ErrCellSessionOwner
	}
	return s.newCell(ctx, k, model, forced)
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
func (s *GatewayService) boundCell(ctx context.Context, k CellSessionKey, id int64, model string) (*CellRoute, error) {
	a, err := s.cellAccount(ctx, id)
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
	return s.cellRoute(ctx, k, a, slot.ReleaseFunc), nil
}
func (s *GatewayService) cellRoute(ctx context.Context, k CellSessionKey, a *Account, release func()) *CellRoute {
	return &CellRoute{k, attachSelectionProfitGate(ctx, &AccountSelectionResult{Account: a, Acquired: true, ReleaseFunc: sync.OnceFunc(func() {
		release()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = s.cellPins.Wake(ctx, k.Group)
	})})}
}
func (s *GatewayService) newCell(parent context.Context, k CellSessionKey, model string, forced bool) (*CellRoute, error) {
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
	w, err := s.cellPins.Join(ctx, k.Group, capacity)
	if err != nil {
		return nil, err
	}
	defer w.Close()
	for {
		if parent.Err() != nil {
			return nil, parent.Err()
		}
		if ctx.Err() != nil {
			return nil, ErrCellBusy
		}
		winner, err := s.cellPins.Lookup(ctx, k)
		if err != nil {
			return nil, err
		}
		if winner != 0 {
			return s.boundCell(ctx, k, winner, model)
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
				healthy = true
				slot, err := s.concurrencyService.AcquireAccountSlot(ctx, a.ID, 1)
				if err != nil {
					return nil, err
				}
				if !slot.Acquired {
					continue
				}
				latest, err := s.cellAccount(ctx, a.ID)
				if err != nil || !s.eligibleCell(ctx, k, latest, model) {
					slot.ReleaseFunc()
					continue
				}
				id, err := s.cellPins.Claim(ctx, k, a.ID)
				if err != nil {
					slot.ReleaseFunc()
					return nil, err
				}
				if id != a.ID {
					slot.ReleaseFunc()
					if id <= 0 {
						return nil, ErrCellUnavailable
					}
					return s.boundCell(ctx, k, id, model)
				}
				return s.cellRoute(ctx, k, latest, slot.ReleaseFunc), nil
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
