//go:build unit

package service

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

type routerUnitTestLedger struct {
	*cellgateway.MemCellLedgerAdapter
	joins  atomic.Int32
	lookup func(cellgateway.SessionKey) (int64, error)
}

func (l *routerUnitTestLedger) JoinQueue(ctx context.Context, groupID int64, maxWaiting int) (cellgateway.QueueWaiter, error) {
	l.joins.Add(1)
	return l.MemCellLedgerAdapter.JoinQueue(ctx, groupID, maxWaiting)
}

func (l *routerUnitTestLedger) LookupSession(ctx context.Context, key cellgateway.SessionKey) (int64, error) {
	if l.lookup != nil {
		return l.lookup(key)
	}
	return l.MemCellLedgerAdapter.LookupSession(ctx, key)
}

func cellRouteTestService(t *testing.T, customLookup func(cellgateway.SessionKey) (int64, error)) (*GatewayService, *routerUnitTestLedger, *APIKey, *[]string, context.Context) {
	t.Helper()
	groupID := int64(910)
	grp := &Group{ID: groupID, Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true}
	account := newAnthropicAPIKeyAccountForTest()
	account.Status = StatusActive
	account.Schedulable = true
	account.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "cell-03", "auth_mode": "env"}
	account.AccountGroups = []AccountGroup{{AccountID: account.ID, GroupID: groupID}}

	seenSessions := &[]string{}
	base := newServiceTestMemLedger(t, grp, account)
	wrapped := &routerUnitTestLedger{
		MemCellLedgerAdapter: base,
		lookup:               customLookup,
	}
	svc := &GatewayService{
		cfg: testConfig(),
		accountRepo: &mockAccountRepoForPlatform{
			accounts:     []Account{*account},
			accountsByID: map[int64]*Account{account.ID: account},
		},
		concurrencyService: NewConcurrencyService(boundCellConcurrencyStub{}),
		httpUpstream: funcHTTPUpstream{fn: func(req *http.Request) (*http.Response, error) {
			*seenSessions = append(*seenSessions, req.Header.Get(claudeCodeSessionHeader))
			if req.URL.Path == "/v1/messages/count_tokens" {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"input_tokens":18}`)),
				}, nil
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"accepted"}},
				Body:       io.NopCloser(strings.NewReader(`{"id":"msg_ok","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)),
			}, nil
		}},
	}
	wireServiceTestTurnstile(svc, wrapped, account)
	key := &APIKey{ID: 1, GroupID: &groupID, UserID: 1, Group: grp}
	ctx := context.WithValue(context.Background(), ctxkey.ForcePlatform, PlatformAnthropic)
	ctx = context.WithValue(ctx, ctxkey.Group, grp)
	return svc, wrapped, key, seenSessions, ctx
}

func TestRouteCellSyntheticSideSession(t *testing.T) {
	svc, ledger, key, seenSessions, ctx := cellRouteTestService(t, nil)
	const model = "claude-sonnet-5-5"
	body := []byte(`{"model":"claude-sonnet-5-5","messages":[{"role":"user","content":"suggest a title"}]}`)

	for range 2 {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		handled, _, _, err := runServiceTurnstile(ctx, svc, c, key, body, model, false, false, 0)
		require.True(t, handled)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, rec.Code)
	}
	require.Len(t, *seenSessions, 2)
	for _, sid := range *seenSessions {
		rawUUID, ok := strings.CutPrefix(sid, "agw-side-")
		require.True(t, ok)
		_, err := uuid.Parse(rawUUID)
		require.NoError(t, err)
	}
	require.NotEqual(t, (*seenSessions)[0], (*seenSessions)[1])
	require.Zero(t, ledger.TotalBindings(), "synthetic stateless side session must never create 30d binding")
	require.Zero(t, ledger.TotalActiveHolds())
	require.Equal(t, int32(2), ledger.joins.Load())

	for _, invalid := range []string{
		`{"messages":[{"role":"user"}]}`,
		`{"messages":[{"role":"user","content":"hi"},null,{"role":"user","content":"next"}]}`,
		`{"messages":[{"role":"user","content":[null]}]}`,
	} {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		handled, _, _, _ := runServiceTurnstile(ctx, svc, c, key, []byte(invalid), model, false, false, 0)
		require.True(t, handled)
		require.Equal(t, http.StatusBadRequest, rec.Code, invalid)
	}
	require.Equal(t, int32(2), ledger.joins.Load(), "malformed headerless payloads must reject before joining queue")

	badKey := *key
	badKey.UserID = 0
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	handled, _, _, _ := runServiceTurnstile(ctx, svc, c, &badKey, body, model, false, false, 0)
	require.True(t, handled)
	require.Equal(t, http.StatusBadRequest, rec.Code)
}

func TestRouteCellCountWaitsOutsideAdmissionQueue(t *testing.T) {
	defaultAccID := newAnthropicAPIKeyAccountForTest().ID
	for _, tc := range []struct {
		name   string
		winner int64
	}{
		{"bound", defaultAccID},
		{"rolled back", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			var ledgerRef *routerUnitTestLedger
			svc, ledger, key, seenSessions, ctx := cellRouteTestService(t, func(sk cellgateway.SessionKey) (int64, error) {
				if calls.Add(1) <= 2 {
					return 0, ErrCellBusy
				}
				if tc.winner > 0 && ledgerRef != nil {
					ledgerRef.SeedSessionBinding(sk.Group, sk.User, sk.ID, tc.winner)
				}
				return tc.winner, nil
			})
			ledgerRef = ledger

			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages/count_tokens", nil)
			c.Request.Header.Set(claudeCodeSessionHeader, "provisional-session")
			body := []byte(`{"model":"claude-sonnet-5-5","messages":[{"role":"user","content":"hi"},{"role":"assistant","content":"hello"},{"role":"user","content":"next"}]}`)

			handled, _, _, err := runServiceTurnstile(ctx, svc, c, key, body, "claude-sonnet-5-5", false, true, 0)
			require.True(t, handled)
			require.Equal(t, int32(3), calls.Load())
			require.Zero(t, ledger.joins.Load(), "provisional same-session wait must not join group admission queue")
			if tc.winner == 0 {
				require.ErrorIs(t, err, ErrCellSessionOwner)
				require.Equal(t, http.StatusBadRequest, rec.Code)
				require.Contains(t, rec.Body.String(), "conversation_not_resumable")
				require.Empty(t, *seenSessions)
				return
			}
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			require.Len(t, *seenSessions, 1)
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
	grp := &Group{ID: groupID, Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true}
	account := newAnthropicAPIKeyAccountForTest()
	account.ID = 10
	account.Status = StatusActive
	account.Schedulable = true
	account.Concurrency = 3
	account.Extra = map[string]any{
		"tool_gateway_mode": true,
		"cell_id":           "cell-03",
		"auth_mode":         "env",
		"max_scopes":        3,
		"max_main_sessions": 3,
	}
	account.AccountGroups = []AccountGroup{{AccountID: account.ID, GroupID: groupID}}

	ledger := newServiceTestMemLedger(t, grp, account)
	ledger.SeedActiveParentHold(groupID, 1, "bound-session-1", account.ID, true)

	const burst = 20
	var countInFlight atomic.Int32
	allCountInFlight := make(chan struct{})
	releaseCountBurst := make(chan struct{})

	newStarted := make(chan struct{})
	releaseNew := make(chan struct{})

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
		httpUpstream: funcHTTPUpstream{fn: func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/v1/messages/count_tokens" && req.Header.Get(claudeCodeSessionHeader) == "bound-session-1" {
				if countInFlight.Add(1) == burst {
					close(allCountInFlight)
				}
				<-releaseCountBurst
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"input_tokens":24}`)),
				}, nil
			}
			if req.URL.Path == "/v1/messages/count_tokens" {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"input_tokens":11}`)),
				}, nil
			}
			if req.Header.Get(claudeCodeSessionHeader) == "brand-new-session-2" {
				close(newStarted)
				<-releaseNew
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"accepted"}},
				Body:       io.NopCloser(strings.NewReader(`{"id":"msg_ok","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)),
			}, nil
		}},
	}
	wireServiceTestTurnstile(svc, ledger, account)
	key := &APIKey{ID: 1, GroupID: &groupID, UserID: 1, Group: grp}
	ctx := context.WithValue(context.Background(), ctxkey.ForcePlatform, PlatformAnthropic)
	ctx = context.WithValue(ctx, ctxkey.Group, grp)

	// Simulate 1 active main session already occupying 1 of 3 slots.
	existingMain, err := svc.concurrencyService.AcquireAccountSlot(ctx, account.ID, 3)
	require.NoError(t, err)
	require.True(t, existingMain.Acquired)
	defer existingMain.ReleaseFunc()
	baseAcquires := cache.acquireCalls.Load()

	// Fire 20 concurrent CountOnly requests on the bound session and hold them open.
	countBody := []byte(`{"model":"claude-sonnet-5-5","messages":[{"role":"user","content":"hi"},{"role":"assistant","content":"ok"},{"role":"user","content":"count"}]}`)
	var wg sync.WaitGroup
	codes := make([]int, burst)
	for i := range burst {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages/count_tokens", nil)
			c.Request.Header.Set(claudeCodeSessionHeader, "bound-session-1")
			_, _, _, _ = runServiceTurnstile(ctx, svc, c, key, countBody, "claude-sonnet-5-5", false, true, 0)
			codes[idx] = rec.Code
		}(i)
	}
	<-allCountInFlight

	// All 20 CountOnly requests must acquire ZERO account concurrency slots.
	require.Equal(t, baseAcquires, cache.acquireCalls.Load(), "bound CountOnly requests must not call AcquireAccountSlot")
	require.Equal(t, 1, cache.Current(account.ID), "account concurrency must remain 1 (<= max_main_sessions=3) during 20x count_tokens burst")

	// Bound same-session continuation/sub-request must also acquire ZERO account concurrency slots.
	contBody := []byte(`{"model":"claude-sonnet-5-5","messages":[{"role":"user","content":"hi"},{"role":"assistant","content":[{"type":"tool_use","id":"tu_1","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu_1","content":"ok"}]}]}`)
	contRec := httptest.NewRecorder()
	contC, _ := gin.CreateTestContext(contRec)
	contC.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	contC.Request.Header.Set(claudeCodeSessionHeader, "bound-session-1")
	_, _, _, err = runServiceTurnstile(ctx, svc, contC, key, contBody, "claude-sonnet-5-5", false, false, 0)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, contRec.Code)
	require.Equal(t, baseAcquires, cache.acquireCalls.Load(), "bound same-session continuation must not call AcquireAccountSlot")
	require.Equal(t, 1, cache.Current(account.ID))

	// While all 20 CountOnly requests remain open, a brand-new conversation must immediately be admitted and hold 1 slot.
	newDone := make(chan int, 1)
	go func() {
		newCtx, cancelNew := context.WithTimeout(ctx, 2*time.Second)
		defer cancelNew()
		newRec := httptest.NewRecorder()
		newC, _ := gin.CreateTestContext(newRec)
		newC.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		newC.Request.Header.Set(claudeCodeSessionHeader, "brand-new-session-2")
		newBody := []byte(`{"model":"claude-sonnet-5-5","tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"start new chat"}]}`)
		_, _, _, _ = runServiceTurnstile(newCtx, svc, newC, key, newBody, "claude-sonnet-5-5", false, false, 0)
		newDone <- newRec.Code
	}()
	<-newStarted
	require.Equal(t, 2, cache.Current(account.ID), "fresh main session acquires 1 concurrency slot")
	close(releaseNew)
	require.Equal(t, http.StatusOK, <-newDone)
	require.Equal(t, 1, cache.Current(account.ID), "fresh main session releases slot upon completion")

	// Unbound CountOnly must also acquire zero Redis concurrency slots.
	acquiresBeforeUnboundCount := cache.acquireCalls.Load()
	unboundRec := httptest.NewRecorder()
	unboundC, _ := gin.CreateTestContext(unboundRec)
	unboundC.Request = httptest.NewRequest(http.MethodPost, "/v1/messages/count_tokens", nil)
	unboundC.Request.Header.Set(claudeCodeSessionHeader, "unbound-count-session-3")
	_, _, _, err = runServiceTurnstile(ctx, svc, unboundC, key, []byte(`{"model":"claude-sonnet-5-5","messages":[{"role":"user","content":"hi"}]}`), "claude-sonnet-5-5", false, true, 0)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, unboundRec.Code)
	require.Equal(t, acquiresBeforeUnboundCount, cache.acquireCalls.Load(), "unbound CountOnly must not acquire Redis concurrency slot")
	require.Equal(t, 1, cache.Current(account.ID))

	close(releaseCountBurst)
	wg.Wait()
	for i := range burst {
		require.Equal(t, http.StatusOK, codes[i])
	}
}
