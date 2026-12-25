//go:build unit

package service

import (
	"context"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type toolGatewayPoolCallRecord struct {
	path        string
	accountID   int64
	concurrency int
	profile     HTTPUpstreamProfile
}

type toolGatewayPoolRecordingUpstream struct {
	mu      sync.Mutex
	records []toolGatewayPoolCallRecord
	handler func(req *http.Request) (*http.Response, error)
}

func (u *toolGatewayPoolRecordingUpstream) Do(req *http.Request, _ string, accountID int64, accountConcurrency int) (*http.Response, error) {
	u.mu.Lock()
	u.records = append(u.records, toolGatewayPoolCallRecord{
		path:        req.URL.Path,
		accountID:   accountID,
		concurrency: accountConcurrency,
		profile:     HTTPUpstreamProfileFromContext(req.Context()),
	})
	u.mu.Unlock()
	if u.handler != nil {
		return u.handler(req)
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(strings.NewReader(`{"data":[{"id":"claude-sonnet-5-5"}]}`)),
	}, nil
}

func (u *toolGatewayPoolRecordingUpstream) DoWithTLS(req *http.Request, proxyURL string, accountID int64, accountConcurrency int, _ *tlsfingerprint.Profile) (*http.Response, error) {
	return u.Do(req, proxyURL, accountID, accountConcurrency)
}

func (u *toolGatewayPoolRecordingUpstream) snapshot() []toolGatewayPoolCallRecord {
	u.mu.Lock()
	defer u.mu.Unlock()
	out := make([]toolGatewayPoolCallRecord, len(u.records))
	copy(out, u.records)
	return out
}

func TestAccountToolGatewayTransportConcurrencyFormula(t *testing.T) {
	cases := []struct {
		name        string
		account     *Account
		wantConcurr int
	}{
		{
			name:        "nil_account_uses_floor_32",
			account:     nil,
			wantConcurr: 32,
		},
		{
			name:        "zero_concurrency_and_unset_scopes_uses_floor_32",
			account:     &Account{Concurrency: 0},
			wantConcurr: 32,
		},
		{
			name:        "concurrency_3_and_unset_scopes_uses_floor_32",
			account:     &Account{Concurrency: 3},
			wantConcurr: 32,
		},
		{
			name:        "concurrency_3_and_max_scopes_9_returns_36",
			account:     &Account{Concurrency: 3, Extra: map[string]any{"max_scopes": 9}},
			wantConcurr: 36,
		},
		{
			name:        "json_float64_max_scopes_9_returns_36",
			account:     &Account{Concurrency: 3, Extra: map[string]any{"max_scopes": float64(9)}},
			wantConcurr: 36,
		},
		{
			name:        "concurrency_higher_than_scopes_wins",
			account:     &Account{Concurrency: 12, Extra: map[string]any{"max_scopes": 9}},
			wantConcurr: 48,
		},
		{
			name:        "max_scopes_64_returns_256_before_repository_cap",
			account:     &Account{Concurrency: 3, Extra: map[string]any{"max_scopes": 64}},
			wantConcurr: 256,
		},
		{
			name:        "negative_values_use_floor_32",
			account:     &Account{Concurrency: -5, Extra: map[string]any{"max_scopes": -10}},
			wantConcurr: 32,
		},
		{
			name:        "overflow_guard_clamps_to_max_int",
			account:     &Account{Concurrency: 3, Extra: map[string]any{"max_scopes": int64(math.MaxInt64)}},
			wantConcurr: math.MaxInt,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.wantConcurr, tc.account.ToolGatewayTransportConcurrency())
		})
	}
}

func TestToolGatewayUnifiedTransportConcurrencyAcrossAllFourCallers(t *testing.T) {
	account := newAnthropicAPIKeyAccountForTest()
	account.ID = 777
	account.Status = StatusActive
	account.Schedulable = true
	account.Concurrency = 3
	account.Credentials = map[string]any{
		"base_url": "https://cell-ingress.example.com",
		"api_key":  "cell-secret-token",
	}
	account.Extra = map[string]any{
		"tool_gateway_mode": true,
		"cell_id":           "cell-01",
		"auth_mode":         "env",
		"max_scopes":        9,
		"max_main_sessions": 3,
	}

	recorder := &toolGatewayPoolRecordingUpstream{
		handler: func(req *http.Request) (*http.Response, error) {
			switch req.URL.Path {
			case "/v1/models":
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"data":[{"id":"claude-sonnet-5-5"}]}`)),
				}, nil
			case "/v1/messages":
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"text/event-stream"}},
					Body: io.NopCloser(strings.NewReader(
						"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"type\":\"message\",\"role\":\"assistant\"}}\n\n" +
							"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"OK\"}}\n\n" +
							"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
					)),
				}, nil
			default:
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"ok":true}`)),
				}, nil
			}
		},
	}

	cfg := testConfig()
	cfg.Security.URLAllowlist = config.URLAllowlistConfig{Enabled: false}

	// 1. Data-plane caller: cell_session_router.doCellIngress (/v1/messages, count_tokens, disconnect_abort)
	gwSvc := &GatewayService{
		cfg:          cfg,
		httpUpstream: recorder,
	}
	for _, path := range []string{"/v1/messages", "/v1/messages/count_tokens", "/v1/messages/disconnect_abort"} {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "https://cell-ingress.example.com"+path, strings.NewReader(`{}`))
		require.NoError(t, err)
		resp, err := gwSvc.doCellIngress(context.Background(), nil, account, req)
		require.NoError(t, err)
		_, _ = io.ReadAll(resp.Body)
		_ = resp.Body.Close()
	}

	// 2. Management-plane caller: account_test_service.testToolGatewayAccount (Stage 1 /v1/models + Stage 2 /v1/messages)
	testSvc := &AccountTestService{
		cfg:          cfg,
		httpUpstream: recorder,
	}
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/777/test", nil)
	err := testSvc.testToolGatewayAccountConnection(c, account, "claude-sonnet-5-5", "Reply OK")
	require.NoError(t, err)

	// 3. Management-plane caller: upstream_models.readUpstreamModelsResponse (GET /v1/models)
	modelReq, err := testSvc.buildToolGatewayUpstreamModelsRequest(context.Background(), account)
	require.NoError(t, err)
	_, err = testSvc.readUpstreamModelsResponse(modelReq, account)
	require.NoError(t, err)

	records := recorder.snapshot()
	// Expected: 3 doCellIngress + 2 testToolGatewayAccount (Stage1+Stage2) + 1 upstream_models = 6 calls
	require.Len(t, records, 6)

	// Formula: max(32, max(Account.Concurrency=3, syncedMaxScopes=9) * 4) = max(32, 36) = 36
	const wantTransportConcurrency = 36
	for i, r := range records {
		require.Equal(t, account.ID, r.accountID, "call %d (%s) accountID mismatch", i, r.path)
		require.Equal(t, HTTPUpstreamProfileToolGateway, r.profile, "call %d (%s) profile mismatch", i, r.path)
		require.Equal(t, wantTransportConcurrency, r.concurrency,
			"call %d (%s) must pass unified transport concurrency %d (got %d) so poolKey never churns",
			i, r.path, wantTransportConcurrency, r.concurrency)
	}
}

type blockingSlotConcurrencyCache struct {
	boundCellConcurrencyStub
	mu      sync.Mutex
	active  map[int64]int
	maxSeen int
}

func (c *blockingSlotConcurrencyCache) AcquireAccountSlot(_ context.Context, accountID int64, maxConcurrency int, _ string) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.active == nil {
		c.active = make(map[int64]int)
	}
	if maxConcurrency > c.maxSeen {
		c.maxSeen = maxConcurrency
	}
	if c.active[accountID] >= maxConcurrency {
		return false, nil
	}
	c.active[accountID]++
	return true, nil
}

func (c *blockingSlotConcurrencyCache) ReleaseAccountSlot(_ context.Context, accountID int64, _ string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.active[accountID] > 0 {
		c.active[accountID]--
	}
	return nil
}

func (c *blockingSlotConcurrencyCache) GetAccountConcurrency(_ context.Context, accountID int64) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.active[accountID], nil
}

func (c *blockingSlotConcurrencyCache) GetAccountConcurrencyBatch(_ context.Context, accountIDs []int64) (map[int64]int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[int64]int, len(accountIDs))
	for _, id := range accountIDs {
		out[id] = c.active[id]
	}
	return out, nil
}

type toolGatewayConcurrentAccountRepo struct {
	AccountRepository
	mu      sync.RWMutex
	account *Account
}

func (r *toolGatewayConcurrentAccountRepo) GetByID(_ context.Context, id int64) (*Account, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.account != nil && r.account.ID == id {
		cp := *r.account
		return &cp, nil
	}
	return nil, ErrAccountNotFound
}

func (r *toolGatewayConcurrentAccountRepo) ListSchedulableByGroupIDAndPlatform(_ context.Context, _ int64, _ string) ([]Account, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.account == nil {
		return nil, nil
	}
	return []Account{*r.account}, nil
}

func (r *toolGatewayConcurrentAccountRepo) ListSchedulableByPlatform(_ context.Context, _ string) ([]Account, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.account == nil {
		return nil, nil
	}
	return []Account{*r.account}, nil
}

func TestToolGatewayMainSessionAdmissionPreservedWhileSubagentsFlow(t *testing.T) {
	groupID := int64(920)
	grp := &Group{ID: groupID, Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true}
	account := newAnthropicAPIKeyAccountForTest()
	account.ID = 888
	account.Status = StatusActive
	account.Schedulable = true
	account.Concurrency = 3
	account.Extra = map[string]any{
		"tool_gateway_mode": true,
		"cell_id":           "cell-09",
		"auth_mode":         "env",
		"max_scopes":        9,
		"max_main_sessions": 3,
	}
	account.AccountGroups = []AccountGroup{{AccountID: account.ID, GroupID: groupID}}

	slotCache := &blockingSlotConcurrencyCache{}
	releaseMain := make(chan struct{})
	var releaseMainOnce sync.Once
	closeReleaseMain := func() { releaseMainOnce.Do(func() { close(releaseMain) }) }
	defer closeReleaseMain()
	mainStarted := make(chan struct{}, 3)
	var blockBoundMain atomic.Bool

	recorder := &toolGatewayPoolRecordingUpstream{
		handler: func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/v1/messages/count_tokens" {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"input_tokens":42}`)),
				}, nil
			}
			sid := req.Header.Get(claudeCodeSessionHeader)
			isMainTurn := req.Header.Get("X-Claude-Code-Agent-Id") == "" && req.URL.Path == "/v1/messages"
			if isMainTurn && (strings.HasPrefix(sid, "main-busy-") || (sid == "main-sess-bound" && blockBoundMain.Load())) {
				// Active main sessions block on upstream slow thinking
				mainStarted <- struct{}{}
				select {
				case <-releaseMain:
				case <-req.Context().Done():
					return nil, req.Context().Err()
				}
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"accepted"}},
				Body:       io.NopCloser(strings.NewReader(`{"id":"msg_ok","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)),
			}, nil
		},
	}

	ledger := newServiceTestMemLedger(t, grp, account)
	svc := &GatewayService{
		cfg:                testConfig(),
		accountRepo:        &toolGatewayConcurrentAccountRepo{account: account},
		concurrencyService: NewConcurrencyService(slotCache),
		httpUpstream:       recorder,
	}
	wireServiceTestTurnstile(svc, ledger, account)

	key := &APIKey{ID: 1, GroupID: &groupID, UserID: 1, Group: grp}
	baseCtx := context.WithValue(context.Background(), ctxkey.ForcePlatform, PlatformAnthropic)
	baseCtx = context.WithValue(baseCtx, ctxkey.Group, grp)

	const model = "claude-sonnet-5-5"
	mainBody := []byte(`{"model":"claude-sonnet-5-5","messages":[{"role":"user","content":"start"}],"tools":[{"name":"Read","input_schema":{"type":"object"}}]}`)

	// Bind main-sess-bound first (Turn 1 completes and establishes the sticky session binding).
	boundRec := httptest.NewRecorder()
	cBound, _ := gin.CreateTestContext(boundRec)
	cBound.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	cBound.Request.Header.Set(claudeCodeSessionHeader, "main-sess-bound")
	handledBound, _, _, errBound := runServiceTurnstile(baseCtx, svc, cBound, key, mainBody, model, false, false, 0)
	require.True(t, handledBound)
	require.NoError(t, errBound)
	require.Equal(t, http.StatusOK, boundRec.Code)

	// Occupy all 3 business main-session slots: main-sess-bound (Turn 2, bound & non-provisional hold)
	// plus 2 fresh independent main sessions (main-busy-1, main-busy-2).
	blockBoundMain.Store(true)
	var mainWG sync.WaitGroup
	for _, sid := range []string{"main-sess-bound", "main-busy-1", "main-busy-2"} {
		mainWG.Add(1)
		go func(sessionID string) {
			defer mainWG.Done()
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
			c.Request.Header.Set(claudeCodeSessionHeader, sessionID)
			_, _, _, _ = runServiceTurnstile(baseCtx, svc, c, key, mainBody, model, false, false, 0)
		}(sid)
	}

	for range 3 {
		select {
		case <-mainStarted:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for 3 main sessions to occupy business slots")
		}
	}

	// Verify 4th independent main session is still blocked/limited by Account.Concurrency=3 / max_main_sessions=3.
	fourthCtx, fourthCancel := context.WithTimeout(baseCtx, 500*time.Millisecond)
	defer fourthCancel()
	rec4 := httptest.NewRecorder()
	c4, _ := gin.CreateTestContext(rec4)
	c4.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil).WithContext(fourthCtx)
	c4.Request.Header.Set(claudeCodeSessionHeader, "main-busy-4")
	handled4, _, _, err4 := runServiceTurnstile(fourthCtx, svc, c4, key, mainBody, model, false, false, 0)
	require.True(t, handled4)
	if err4 == nil {
		require.NotEqual(t, http.StatusOK, rec4.Code, "4th independent main session must not bypass Account.Concurrency=3")
	}

	// Verify multiple subagent requests and count_tokens on already-bound active main-sess-bound
	// flow through doCellIngress using decoupled transport concurrency (36), not Account.Concurrency (3).
	for _, agentID := range []string{"subagent-4", "subagent-5", "subagent-6"} {
		subRec := httptest.NewRecorder()
		cSub, _ := gin.CreateTestContext(subRec)
		cSub.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		cSub.Request.Header.Set(claudeCodeSessionHeader, "main-sess-bound")
		cSub.Request.Header.Set("X-Claude-Code-Agent-Id", agentID)
		handledSub, _, _, errSub := runServiceTurnstile(baseCtx, svc, cSub, key, mainBody, model, false, false, 0)
		require.True(t, handledSub)
		require.NoError(t, errSub)
		require.Equal(t, http.StatusOK, subRec.Code)
	}

	ctRec := httptest.NewRecorder()
	cCT, _ := gin.CreateTestContext(ctRec)
	cCT.Request = httptest.NewRequest(http.MethodPost, "/v1/messages/count_tokens", nil)
	cCT.Request.Header.Set(claudeCodeSessionHeader, "main-sess-bound")
	handledCT, _, _, errCT := runServiceTurnstile(baseCtx, svc, cCT, key, mainBody, model, false, true, 0)
	require.True(t, handledCT)
	require.NoError(t, errCT)
	require.Equal(t, http.StatusOK, ctRec.Code)

	// Verify AcquireAccountSlot itself remains strictly capped at Account.Concurrency=3:
	// when 3 slots are occupied (2 active fresh sessions + 1 more), a 4th slot is denied.
	res3, err3 := svc.concurrencyService.AcquireAccountSlot(context.Background(), account.ID, account.Concurrency)
	require.NoError(t, err3)
	require.True(t, res3.Acquired, "3rd account concurrency slot should succeed")
	defer res3.ReleaseFunc()

	res4, err4Slot := svc.concurrencyService.AcquireAccountSlot(context.Background(), account.ID, account.Concurrency)
	require.NoError(t, err4Slot)
	require.False(t, res4.Acquired, "4th independent main-session slot must be denied at Account.Concurrency=3")

	// Business slot concurrency cap must remain strictly Account.Concurrency (3).
	slotCache.mu.Lock()
	maxSlotCap := slotCache.maxSeen
	slotCache.mu.Unlock()
	require.LessOrEqual(t, maxSlotCap, 3, "AcquireAccountSlot must stay strictly bounded by Account.Concurrency=3")

	// Transport pool concurrency passed to httpUpstream must be decoupled (36).
	records := recorder.snapshot()
	require.NotEmpty(t, records)
	for _, r := range records {
		require.Equal(t, 36, r.concurrency, "transport pool concurrency must be 36, decoupled from business slot cap 3")
	}

	closeReleaseMain()
	mainWG.Wait()
}

func TestCSRT08SyncedLegacyCellAlignsTurnstileAndPreservesTransportPool(t *testing.T) {
	adminSvc, ledger := newTestSyncAdminService(t)
	groupID := int64(7)
	grp := &Group{ID: groupID, Name: "toolgateway-login-prod", Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true}
	authEnv := "env"
	ready := true

	// 1. Sync un-upgraded legacy Node Admin payload {Concurrency: 8, MaxScopes: 12, MaxMainSessions: 3}.
	syncRes, err := adminSvc.SyncToolGatewayCells(t.Context(), &ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         "node-csrt08",
		IngressBaseURL: "https://node-csrt08.example",
		TargetGroupID:  groupID,
		Cells: []ToolGatewaySyncCellInput{{
			CellID:           "cell-20x",
			Name:             "node-csrt08/cell-20x",
			APIKey:           "agw_csrt08_20x_secret",
			Concurrency:      8,
			MaxScopes:        12,
			MaxMainSessions:  3,
			AuthMode:         &authEnv,
			NodeSchedulable:  &ready,
			FreshEmptyVolume: true,
		}},
	})
	require.NoError(t, err)
	require.Len(t, syncRes.Items, 1)
	accID := syncRes.Items[0].AccountID

	syncedCellAcc, err := ledger.GetAccount(t.Context(), accID)
	require.NoError(t, err)
	require.Equal(t, 3, syncedCellAcc.Concurrency, "synced Account.Concurrency must normalize to effective max_main_sessions=3, not legacy MaxActive=8")

	account := &Account{
		ID:            syncedCellAcc.ID,
		Name:          syncedCellAcc.Name,
		Platform:      PlatformAnthropic,
		Type:          AccountTypeAPIKey,
		Status:        StatusActive,
		Schedulable:   true,
		Concurrency:   syncedCellAcc.Concurrency,
		Credentials:   syncedCellAcc.Credentials,
		Extra:         syncedCellAcc.Extra,
		AccountGroups: []AccountGroup{{AccountID: syncedCellAcc.ID, GroupID: groupID}},
	}
	// Verify CSR-T01 transport pool stays decoupled at max(32, 12*4) = 48!
	require.Equal(t, 48, account.ToolGatewayTransportConcurrency())

	slotCache := &blockingSlotConcurrencyCache{}
	releaseMain := make(chan struct{})
	var releaseMainOnce sync.Once
	closeReleaseMain := func() { releaseMainOnce.Do(func() { close(releaseMain) }) }
	defer closeReleaseMain()
	mainStarted := make(chan struct{}, 4)
	var blockBoundMain atomic.Bool
	var observedMu sync.Mutex
	observedMainSessions := make(map[string]int)

	recorder := &toolGatewayPoolRecordingUpstream{
		handler: func(req *http.Request) (*http.Response, error) {
			sid := req.Header.Get(claudeCodeSessionHeader)
			isMainTurn := req.Header.Get("X-Claude-Code-Agent-Id") == "" && req.URL.Path == "/v1/messages"
			if isMainTurn && sid != "" {
				observedMu.Lock()
				observedMainSessions[sid]++
				observedMu.Unlock()
			}
			if isMainTurn && (sid == "csrt08-main-1" || sid == "csrt08-main-2" || (sid == "csrt08-bound" && blockBoundMain.Load())) {
				mainStarted <- struct{}{}
				select {
				case <-releaseMain:
				case <-req.Context().Done():
					return nil, req.Context().Err()
				}
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"accepted"}},
				Body:       io.NopCloser(strings.NewReader(`{"id":"msg_ok","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)),
			}, nil
		},
	}

	gwSvc := &GatewayService{
		cfg:                adminSvc.cfg,
		accountRepo:        &toolGatewayConcurrentAccountRepo{account: account},
		concurrencyService: NewConcurrencyService(slotCache),
		httpUpstream:       recorder,
	}
	gwSvc.SetCellGateway(adminSvc.cellGateway)

	key := &APIKey{ID: 1, GroupID: &groupID, UserID: 1, Group: grp}
	baseCtx := context.WithValue(context.Background(), ctxkey.ForcePlatform, PlatformAnthropic)
	baseCtx = context.WithValue(baseCtx, ctxkey.Group, grp)
	const model = "claude-sonnet-5-5"
	mainBody := []byte(`{"model":"claude-sonnet-5-5","messages":[{"role":"user","content":"start"}],"tools":[{"name":"Read","input_schema":{"type":"object"}}]}`)

	// Bind csrt08-bound first.
	boundRec := httptest.NewRecorder()
	cBound, _ := gin.CreateTestContext(boundRec)
	cBound.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	cBound.Request.Header.Set(claudeCodeSessionHeader, "csrt08-bound")
	handledBound, _, _, errBound := runServiceTurnstile(baseCtx, gwSvc, cBound, key, mainBody, model, false, false, 0)
	require.True(t, handledBound)
	require.NoError(t, errBound)
	require.Equal(t, http.StatusOK, boundRec.Code)

	// Occupy all 3 main sessions (csrt08-bound + 2 fresh independent sessions).
	blockBoundMain.Store(true)
	var mainWG sync.WaitGroup
	for _, sid := range []string{"csrt08-bound", "csrt08-main-1", "csrt08-main-2"} {
		mainWG.Add(1)
		go func(sessionID string) {
			defer mainWG.Done()
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
			c.Request.Header.Set(claudeCodeSessionHeader, sessionID)
			_, _, _, _ = runServiceTurnstile(baseCtx, gwSvc, c, key, mainBody, model, false, false, 0)
		}(sid)
	}
	for range 3 {
		select {
		case <-mainStarted:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for 3 main sessions")
		}
	}

	// 4th independent main session MUST be blocked at limit 3 and never reach upstream Cell.
	fourthCtx, fourthCancel := context.WithTimeout(baseCtx, 350*time.Millisecond)
	defer fourthCancel()
	rec4 := httptest.NewRecorder()
	c4, _ := gin.CreateTestContext(rec4)
	c4.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil).WithContext(fourthCtx)
	c4.Request.Header.Set(claudeCodeSessionHeader, "csrt08-main-4")
	handled4, _, _, err4 := runServiceTurnstile(fourthCtx, gwSvc, c4, key, mainBody, model, false, false, 0)
	require.True(t, handled4)
	if err4 == nil {
		require.NotEqual(t, http.StatusOK, rec4.Code)
	}
	observedMu.Lock()
	fourthCalls := observedMainSessions["csrt08-main-4"]
	observedMu.Unlock()
	require.Zero(t, fourthCalls, "4th independent main session must never penetrate to upstream Cell")
	require.Zero(t, len(mainStarted), "no 4th main session may enter blocked upstream handler")

	// Subagent on bound main session flows smoothly through transport pool of 48.
	subRec := httptest.NewRecorder()
	cSub, _ := gin.CreateTestContext(subRec)
	cSub.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	cSub.Request.Header.Set(claudeCodeSessionHeader, "csrt08-bound")
	cSub.Request.Header.Set("X-Claude-Code-Agent-Id", "subagent-1")
	handledSub, _, _, errSub := runServiceTurnstile(baseCtx, gwSvc, cSub, key, mainBody, model, false, false, 0)
	require.True(t, handledSub)
	require.NoError(t, errSub)
	require.Equal(t, http.StatusOK, subRec.Code)

	slotCache.mu.Lock()
	maxSlotCap := slotCache.maxSeen
	slotCache.mu.Unlock()
	require.Equal(t, 3, maxSlotCap, "Turnstile AcquireAccountSlot cap must strictly equal synced max_main_sessions=3")

	for _, r := range recorder.snapshot() {
		require.Equal(t, 48, r.concurrency, "CSR-T01 transport pool must stay at max(32, 12*4)=48")
	}

	closeReleaseMain()
	mainWG.Wait()

	// 2. Legacy blank MaxMainSessions=0 with MaxScopes=9, Concurrency=3 -> normalizes to 9 & transport pool 36.
	blankRes, err := adminSvc.SyncToolGatewayCells(t.Context(), &ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         "node-csrt08",
		IngressBaseURL: "https://node-csrt08.example",
		TargetGroupID:  groupID,
		Cells: []ToolGatewaySyncCellInput{{
			CellID:          "cell-blank",
			Name:            "node-csrt08/cell-blank",
			APIKey:          "agw_csrt08_blank_secret",
			Concurrency:     3,
			MaxScopes:       9,
			MaxMainSessions: 0,
			AuthMode:        &authEnv,
			NodeSchedulable: &ready,
		}},
	})
	require.NoError(t, err)
	blankAcc, err := ledger.GetAccount(t.Context(), blankRes.Items[0].AccountID)
	require.NoError(t, err)
	require.Equal(t, 9, blankAcc.Concurrency)
	svcBlank := &Account{Concurrency: blankAcc.Concurrency, Extra: blankAcc.Extra}
	require.Equal(t, 36, svcBlank.ToolGatewayTransportConcurrency())
}
