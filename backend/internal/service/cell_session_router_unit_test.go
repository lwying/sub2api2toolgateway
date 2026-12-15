//go:build unit

package service

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

type cellRouteTestPins struct {
	boundCellPinStoreStub
	mu           sync.Mutex
	lookup       func(CellSessionKey) (int64, error)
	joins        int
	reservations []CellPost
}

func (*cellRouteTestPins) GroupMode(context.Context, int64, string) (CellGroupMode, error) {
	return CellGroupDedicated, nil
}

func (p *cellRouteTestPins) Lookup(_ context.Context, k CellSessionKey) (int64, error) {
	if p.lookup == nil {
		return 0, nil
	}
	return p.lookup(k)
}

func (p *cellRouteTestPins) Join(context.Context, int64, int) (CellWaiter, error) {
	p.mu.Lock()
	p.joins++
	p.mu.Unlock()
	return readyCellWaiter{}, nil
}

func (*cellRouteTestPins) Admitted(context.Context, int64, [32]byte) (bool, error) {
	return true, nil
}

func (p *cellRouteTestPins) Begin(_ context.Context, post *CellPost, _ bool) error {
	p.mu.Lock()
	p.reservations = append(p.reservations, *post)
	p.mu.Unlock()
	return nil
}

type readyCellWaiter struct{ CellWaiter }

func (readyCellWaiter) First(context.Context) (bool, error) { return true, nil }
func (readyCellWaiter) Close()                              {}

func cellRouteTestService(pins *cellRouteTestPins) (*GatewayService, *APIKey, context.Context) {
	groupID := int64(910)
	account := newAnthropicAPIKeyAccountForTest()
	account.Status = StatusActive
	account.Schedulable = true
	account.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "cell-03"}
	account.AccountGroups = []AccountGroup{{AccountID: account.ID, GroupID: groupID}}
	svc := &GatewayService{
		cfg: testConfig(),
		accountRepo: &mockAccountRepoForPlatform{
			accounts:     []Account{*account},
			accountsByID: map[int64]*Account{account.ID: account},
		},
		concurrencyService: NewConcurrencyService(boundCellConcurrencyStub{}),
		cellPins:           pins,
	}
	key := &APIKey{GroupID: &groupID, UserID: 1}
	return svc, key, context.WithValue(context.Background(), ctxkey.ForcePlatform, PlatformAnthropic)
}

func TestRouteCellSyntheticSideSession(t *testing.T) {
	pins := &cellRouteTestPins{}
	svc, key, ctx := cellRouteTestService(pins)
	const model = "claude-sonnet-5-5"
	body := []byte(`{"messages":[{"role":"user","content":"suggest a title"}]}`)
	for range 2 {
		route, err := svc.RouteCell(ctx, key, nil, body, "", model, false)
		require.NoError(t, err)
		defer svc.CloseCellRoute(ctx, route)
		require.True(t, route.syntheticSession)
		require.True(t, route.post.New)
		require.True(t, route.post.SideRequest)
		require.Equal(t, key.UserID, route.post.Key.User)
		id, ok := strings.CutPrefix(route.Key.ID, "agw-side-")
		require.True(t, ok)
		_, err = uuid.Parse(id)
		require.NoError(t, err)

		req := &ParsedRequest{CellRoute: route}
		account := route.Selection.Account
		require.NoError(t, svc.validateCellDispatch(req, account, nil, false))
		for _, value := range []string{"", route.Key.ID, "some-other-session"} {
			h := http.Header{}
			h.Set(claudeCodeSessionHeader, value)
			require.ErrorIs(t, svc.validateCellDispatch(req, account, h, false), ErrCellUnavailable)
		}
	}
	require.Len(t, pins.reservations, 2)
	require.NotEqual(t, pins.reservations[0].Key.ID, pins.reservations[1].Key.ID)

	for _, invalid := range []string{
		`{"messages":[{"role":"user"}]}`,
		`{"messages":[{"role":"user","content":"hi"},null,{"role":"user","content":"next"}]}`,
		`{"messages":[{"role":"user","content":[null]}]}`,
	} {
		_, err := svc.RouteCell(ctx, key, nil, []byte(invalid), "", model, false)
		require.ErrorIs(t, err, ErrInvalidCellSession, invalid)
	}
	require.Equal(t, 2, pins.joins)

	key.UserID = 0
	_, err := svc.RouteCell(ctx, key, nil, body, "", model, false)
	require.ErrorIs(t, err, ErrInvalidCellSession)
}

func TestRouteCellCountWaitsOutsideAdmissionQueue(t *testing.T) {
	for _, tc := range []struct {
		name   string
		winner int64
	}{
		{"bound", newAnthropicAPIKeyAccountForTest().ID},
		{"rolled back", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			pins := &cellRouteTestPins{lookup: func(CellSessionKey) (int64, error) {
				calls++
				if calls <= 2 {
					return 0, ErrCellBusy
				}
				return tc.winner, nil
			}}
			svc, key, ctx := cellRouteTestService(pins)
			h := http.Header{}
			h.Set(claudeCodeSessionHeader, "provisional-session")
			body := []byte(`{"messages":[{"role":"user","content":"hi"},{"role":"assistant","content":"hello"},{"role":"user","content":"next"}]}`)
			route, err := svc.RouteCell(ctx, key, h, body, "", "claude-sonnet-5-5", true)
			require.Equal(t, 3, calls)
			require.Zero(t, pins.joins)
			if tc.winner == 0 {
				require.ErrorIs(t, err, ErrCellSessionOwner)
				require.Empty(t, pins.reservations)
				return
			}
			require.NoError(t, err)
			defer svc.CloseCellRoute(ctx, route)
			require.Equal(t, tc.winner, route.post.Account)
			require.False(t, route.post.New)
			require.True(t, route.post.CountOnly)
			require.True(t, route.post.Continuation)
		})
	}
}

type trackingCellConcurrencyCache struct {
	ConcurrencyCache
	mu           sync.Mutex
	active       map[int64]map[string]struct{}
	acquireCalls atomic.Int64
	maxSeen      int
}

func newTrackingCellConcurrencyCache() *trackingCellConcurrencyCache {
	return &trackingCellConcurrencyCache{active: make(map[int64]map[string]struct{})}
}

func (c *trackingCellConcurrencyCache) AcquireAccountSlot(_ context.Context, accountID int64, maxConcurrency int, requestID string) (bool, error) {
	c.acquireCalls.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	slots := c.active[accountID]
	if slots == nil {
		slots = make(map[string]struct{})
		c.active[accountID] = slots
	}
	if len(slots) >= maxConcurrency {
		return false, nil
	}
	slots[requestID] = struct{}{}
	if len(slots) > c.maxSeen {
		c.maxSeen = len(slots)
	}
	return true, nil
}

func (c *trackingCellConcurrencyCache) ReleaseAccountSlot(_ context.Context, accountID int64, requestID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if slots := c.active[accountID]; slots != nil {
		delete(slots, requestID)
	}
	return nil
}

func (c *trackingCellConcurrencyCache) Current(accountID int64) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.active[accountID])
}

type clonedCellAccountRepo struct {
	*mockAccountRepoForPlatform
	acct Account
}

func (r clonedCellAccountRepo) GetByID(_ context.Context, id int64) (*Account, error) {
	if r.acct.ID != id {
		return nil, ErrAccountNotFound
	}
	cp := r.acct
	return &cp, nil
}

func TestRouteCellBoundCountTokensBurstAcquiresZeroSlotsAndAllowsNewSession(t *testing.T) {
	groupID := int64(910)
	account := newAnthropicAPIKeyAccountForTest()
	account.ID = 10
	account.Status = StatusActive
	account.Schedulable = true
	account.Concurrency = 3
	account.Extra = map[string]any{
		"tool_gateway_mode": true,
		"cell_id":           "cell-03",
		"max_scopes":        3,
		"max_main_sessions": 3,
	}
	account.AccountGroups = []AccountGroup{{AccountID: account.ID, GroupID: groupID}}

	pins := &cellRouteTestPins{
		lookup: func(k CellSessionKey) (int64, error) {
			if k.ID == "bound-session-1" {
				return account.ID, nil
			}
			return 0, nil
		},
	}
	cache := newTrackingCellConcurrencyCache()
	svc := &GatewayService{
		cfg: testConfig(),
		accountRepo: clonedCellAccountRepo{
			mockAccountRepoForPlatform: &mockAccountRepoForPlatform{
				accounts:     []Account{*account},
				accountsByID: map[int64]*Account{account.ID: account},
			},
			acct: *account,
		},
		concurrencyService: NewConcurrencyService(cache),
		cellPins:           pins,
	}
	key := &APIKey{GroupID: &groupID, UserID: 1}
	ctx := context.WithValue(context.Background(), ctxkey.ForcePlatform, PlatformAnthropic)

	// Simulate 1 active main session already occupying 1 of 3 slots.
	existingMain, err := svc.concurrencyService.AcquireAccountSlot(ctx, account.ID, 3)
	require.NoError(t, err)
	require.True(t, existingMain.Acquired)
	defer existingMain.ReleaseFunc()
	baseAcquires := cache.acquireCalls.Load()

	// Fire 20 concurrent CountOnly requests on the bound session and keep them all open.
	const burst = 20
	countBody := []byte(`{"messages":[{"role":"user","content":"hi"},{"role":"assistant","content":"ok"},{"role":"user","content":"count"}]}`)
	routes := make([]*CellRoute, burst)
	var wg sync.WaitGroup
	errs := make([]error, burst)
	for i := range burst {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			h := http.Header{}
			h.Set(claudeCodeSessionHeader, "bound-session-1")
			routes[idx], errs[idx] = svc.RouteCell(ctx, key, h, countBody, "", "claude-sonnet-5-5", true)
		}(i)
	}
	wg.Wait()
	for i := range burst {
		require.NoError(t, errs[i])
		require.NotNil(t, routes[i])
		require.True(t, routes[i].post.CountOnly)
		require.False(t, routes[i].post.New)
		defer svc.CloseCellRoute(ctx, routes[i])
	}

	// All 20 CountOnly requests must acquire ZERO account concurrency slots.
	require.Equal(t, baseAcquires, cache.acquireCalls.Load(), "bound CountOnly requests must not call AcquireAccountSlot")
	require.Equal(t, 1, cache.Current(account.ID), "account concurrency must remain 1 (<= max_main_sessions=3) during 20x count_tokens burst")

	// Bound same-session continuation/sub-request must also not inflate account concurrency with math.MaxInt32.
	contHeader := http.Header{}
	contHeader.Set(claudeCodeSessionHeader, "bound-session-1")
	contBody := []byte(`{"messages":[{"role":"user","content":"hi"},{"role":"assistant","content":[{"type":"tool_use","id":"tu_1","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu_1","content":"ok"}]}]}`)
	contRoute, err := svc.RouteCell(ctx, key, contHeader, contBody, "", "claude-sonnet-5-5", false)
	require.NoError(t, err)
	defer svc.CloseCellRoute(ctx, contRoute)
	require.Equal(t, baseAcquires, cache.acquireCalls.Load(), "bound same-session continuation must not call AcquireAccountSlot")
	require.Equal(t, 1, cache.Current(account.ID))

	// While all 20 CountOnly requests remain open, a brand-new conversation (newCell) must immediately be admitted.
	newCtx, cancelNew := context.WithTimeout(ctx, 2*time.Second)
	defer cancelNew()
	newHeader := http.Header{}
	newHeader.Set(claudeCodeSessionHeader, "brand-new-session-2")
	newBody := []byte(`{"messages":[{"role":"user","content":"start new chat"}]}`)
	newRoute, err := svc.RouteCell(newCtx, key, newHeader, newBody, "", "claude-sonnet-5-5", false)
	require.NoError(t, err, "newCell must not be starved by concurrent CountOnly burst")
	require.NotNil(t, newRoute)
	require.True(t, newRoute.post.New)
	require.Equal(t, account.ID, newRoute.post.Account)
	require.Equal(t, 2, cache.Current(account.ID))
	svc.CloseCellRoute(ctx, newRoute)
	require.Equal(t, 1, cache.Current(account.ID))

	// Unbound CountOnly routed via newCell must also acquire zero Redis concurrency slots.
	acquiresBeforeUnboundCount := cache.acquireCalls.Load()
	unboundCountHeader := http.Header{}
	unboundCountHeader.Set(claudeCodeSessionHeader, "unbound-count-session-3")
	unboundCountRoute, err := svc.RouteCell(ctx, key, unboundCountHeader, newBody, "", "claude-sonnet-5-5", true)
	require.NoError(t, err)
	defer svc.CloseCellRoute(ctx, unboundCountRoute)
	require.Equal(t, acquiresBeforeUnboundCount, cache.acquireCalls.Load(), "unbound CountOnly must not acquire Redis concurrency slot")
	require.Equal(t, 1, cache.Current(account.ID))
}
