//go:build unit

package handler

import (
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type sqdT05Fixture struct {
	router   *gin.Engine
	handler  *GatewayHandler
	key      *service.APIKey
	accounts []*service.Account
	ledger   *cellgateway.MemCellLedgerAdapter
}

func makeSQDT05QuotaWindow(kind string, util float64, observedAt, resetsAt time.Time) map[string]any {
	return map[string]any{
		"kind":        kind,
		"utilization": util,
		"freshness":   "fresh",
		"observed_at": observedAt.UTC().Format(time.RFC3339Nano),
		"resets_at":   resetsAt.UTC().Format(time.RFC3339Nano),
	}
}

func newSQDT05Fixture(
	t *testing.T,
	accounts []*service.Account,
	reply func(*http.Request) (*http.Response, error),
) sqdT05Fixture {
	t.Helper()
	gin.SetMode(gin.TestMode)
	setupOpsErrorLogTestQueue(t, 16)

	cfg := &config.Config{}
	cfg.RunMode = config.RunModeSimple
	cfg.Default.RateMultiplier = 1

	group := &service.Group{
		ID:             960,
		Hydrated:       true,
		Name:           "tg-sqd-t05",
		Platform:       service.PlatformAnthropic,
		Status:         service.StatusActive,
		RateMultiplier: 1,
	}
	for _, acc := range accounts {
		acc.GroupIDs = []int64{group.ID}
		acc.AccountGroups = []service.AccountGroup{{AccountID: acc.ID, GroupID: group.ID}}
	}

	snap := service.NewSchedulerSnapshotService(&fakeSchedulerCache{accounts: accounts}, nil, nil, nil, nil)
	usage := &openAIWSUsageHandlerUsageLogRepoStub{created: make(chan *service.UsageLog, 20)}
	charges := &compatStreamUsageBillingRepo{}
	slots := service.NewConcurrencyService(&fakeConcurrencyCache{})

	gw := service.NewGatewayService(
		nil, &fakeGroupRepo{group: group}, usage, charges, nil, nil, nil, &stickyWritebackCache{},
		cfg, snap, slots, service.NewBillingService(cfg, nil), nil, nil, nil,
		nodeIngressStub{reply}, &service.DeferredService{}, nil, nil, nil, nil,
		nil, nil, nil, nil, nil, nil, nil,
	)
	ledger := newAdmittedMemLedger(t, group, accounts...)
	gw.SetCellLedger(ledger)

	billingCache := service.NewBillingCacheService(newHandlerInflightCache(100), nil, nil, nil, nil, nil, cfg, nil)
	t.Cleanup(billingCache.Stop)

	h := &GatewayHandler{
		gatewayService:      gw,
		billingCacheService: billingCache,
		cfg:                 cfg,
		maxAccountSwitches:  len(accounts),
		concurrencyHelper:   NewConcurrencyHelper(slots, SSEPingFormatClaude, 0),
	}
	key := &service.APIKey{
		ID:      962,
		UserID:  963,
		Name:    "sqd-t05-key",
		Key:     "sk-test-sqd-t05-962",
		GroupID: &group.ID,
		Group:   group,
		User:    &service.User{ID: 963, Email: "sqd-t05@example.com", Balance: 100},
	}

	ops := service.NewOpsService(&ingressRejectOpsRepo{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	router := gin.New()
	router.Use(OpsErrorLoggerMiddleware(ops))
	router.Use(func(c *gin.Context) {
		c.Set(string(middleware.ContextKeyAPIKey), key)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: key.UserID, Concurrency: 4})
		c.Next()
	})
	router.POST("/v1/messages", h.Messages)
	router.POST("/v1/messages/count_tokens", h.CountTokens)

	return sqdT05Fixture{
		router:   router,
		handler:  h,
		key:      key,
		accounts: accounts,
		ledger:   ledger,
	}
}

func newSQDT05CellAccount(id int64, cellID string, util float64, threshold int, now, resetAt time.Time) *service.Account {
	creds := map[string]any{
		"api_key":  "dummy-cell-key-" + cellID,
		"base_url": "https://" + cellID + ".internal.example:8443",
	}
	if threshold > 0 {
		creds["account_scheduling_threshold"] = threshold
	}
	return &service.Account{
		ID:          id,
		Name:        cellID,
		Platform:    service.PlatformAnthropic,
		Type:        service.AccountTypeAPIKey,
		Status:      service.StatusActive,
		Schedulable: true,
		Concurrency: 2,
		Credentials: creds,
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"cell_id":           cellID,
			"auth_mode":         "login",
			"quota_snapshot": map[string]any{
				"windows": []any{
					makeSQDT05QuotaWindow("five_hour", util, now, resetAt),
				},
			},
		},
	}
}

func (f sqdT05Fixture) syncAccounts() {
	gid := *f.key.GroupID
	for _, acc := range f.accounts {
		f.ledger.SyncAccountState(toCellGatewayAccountForTest(acc, gid))
	}
}

func (f sqdT05Fixture) postThroughOps(
	t *testing.T,
	path string,
	sessionID string,
	body string,
	extraHeaders map[string]string,
) (*httptest.ResponseRecorder, *service.OpsInsertErrorLogInput) {
	t.Helper()
	f.syncAccounts()

	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Anthropic-Version", "2023-06-01")
	req.Header.Set("User-Agent", "claude-cli/2.1.354")
	if sessionID != "" {
		req.Header.Set(cellgateway.ClaudeCodeSessionHeader, sessionID)
	}
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
	}

	rec := httptest.NewRecorder()
	f.router.ServeHTTP(rec, req)

	if OpsErrorLogQueueLength() == 0 {
		return rec, nil
	}
	require.Equal(t, int64(1), OpsErrorLogQueueLength(), "expected exactly one ops_error_logs entry")
	job := <-opsErrorLogQueue
	return rec, job.entry
}

func assertNoAGWHeaders(t *testing.T, h http.Header) {
	t.Helper()
	for k := range h {
		require.False(t, strings.HasPrefix(strings.ToLower(k), "x-agw-"), "must strip outbound internal header %s", k)
	}
}

func assertCanonicalRateLimit429(t *testing.T, rec *httptest.ResponseRecorder) {
	t.Helper()
	require.Equal(t, http.StatusTooManyRequests, rec.Code, "body=%s", rec.Body.String())
	assertNoAGWHeaders(t, rec.Header())
	var payload struct {
		Type  string `json:"type"`
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &payload), "body=%s", rec.Body.String())
	require.Equal(t, "error", payload.Type)
	require.Equal(t, "rate_limit_error", payload.Error.Type)
	require.Equal(t, cellgateway.ClientRateLimitMessage, payload.Error.Message)
}

func assertOpsPolicyRoutingP3(t *testing.T, entry *service.OpsInsertErrorLogInput, wantAccountID int64) {
	t.Helper()
	require.NotNil(t, entry, "expected ops_error_logs row for policy 429")
	require.Equal(t, http.StatusTooManyRequests, entry.StatusCode)
	require.NotNil(t, entry.AccountID, "ops_error_logs must record non-null AccountID")
	require.Equal(t, wantAccountID, *entry.AccountID)
	require.Equal(t, "routing", entry.ErrorPhase, "gateway policy 429 must be routing phase (never auth or upstream)")
	require.True(t, entry.IsBusinessLimited, "gateway policy 429 must set IsBusinessLimited=true")
	require.Equal(t, "platform", entry.ErrorOwner, "gateway policy 429 must attribute owner=platform")
	require.Equal(t, "gateway", entry.ErrorSource, "gateway policy 429 must attribute source=gateway")
	require.Equal(t, "P3", entry.Severity, "gateway policy 429 must be severity P3 (never P1)")
	require.Nil(t, entry.UpstreamStatusCode, "gateway policy 429 must not populate UpstreamStatusCode")
	require.Empty(t, entry.UpstreamErrors, "gateway policy 429 must not populate ops_upstream_errors")
	require.Nil(t, entry.UpstreamErrorsJSON, "gateway policy 429 must not populate UpstreamErrorsJSON")
}

func TestSQDT05_Bound95PercentThreshold429_OpsRoutingP3Attribution(t *testing.T) {
	now := time.Now().UTC()
	resetAt := now.Add(45 * time.Minute)

	const (
		userTurnBody       = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"continue"}]}`
		toolResultBody     = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"run tool"},{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok"}]}]}`
		autoClassifierBody = `{"model":"claude-sonnet-5-5","max_tokens":16,"stream":false,"messages":[{"role":"user","content":"Classify whether this tool call is safe."}]}`
	)

	cases := []struct {
		name      string
		sessionID string
		body      string
		headers   map[string]string
		toolWait  bool
	}{
		{
			name:      "bound_tool_result_with_active_tool_wait",
			sessionID: "sess-t05-bound-tw",
			body:      toolResultBody,
			toolWait:  true,
		},
		{
			name:      "bound_auto_mode_classifier",
			sessionID: "sess-t05-bound-cls",
			body:      autoClassifierBody,
			headers:   map[string]string{"X-Claude-Code-Request-Class": "auxiliary"},
		},
		{
			name:      "bound_new_user_turn",
			sessionID: "sess-t05-bound-turn",
			body:      userTurnBody,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var cellCalls atomic.Int32
			acc := newSQDT05CellAccount(9601, "cell-t05-95", 95.4, 95, now, resetAt)
			f := newSQDT05Fixture(t, []*service.Account{acc}, func(*http.Request) (*http.Response, error) {
				cellCalls.Add(1)
				t.Fatal("95% scheduling threshold must reject locally with zero upstream Cell calls")
				return nil, nil
			})
			if tc.toolWait {
				f.ledger.SeedActiveParentHold(*f.key.GroupID, f.key.UserID, tc.sessionID, acc.ID, true)
			} else {
				f.ledger.SeedSessionBinding(*f.key.GroupID, f.key.UserID, tc.sessionID, acc.ID)
			}

			rec, entry := f.postThroughOps(t, "/v1/messages", tc.sessionID, tc.body, tc.headers)
			require.Zero(t, cellCalls.Load())
			assertCanonicalRateLimit429(t, rec)
			raSec, err := strconv.Atoi(rec.Header().Get("Retry-After"))
			require.NoError(t, err)
			require.Greater(t, raSec, 0)
			assertOpsPolicyRoutingP3(t, entry, acc.ID)
		})
	}
}

func TestSQDT05_FreshAllCandidatesCapped95Percent429_OpsRoutingP3Attribution(t *testing.T) {
	now := time.Now().UTC()
	resetAt := now.Add(40 * time.Minute)
	const (
		freshTurnBody     = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"start fresh"}]}`
		statelessSideBody = `{"model":"claude-haiku-4-5-20251001","max_tokens":64,"stream":false,"messages":[{"role":"user","content":"Generate a short title"}]}`
	)

	t.Run("single_cell_capped_fresh_session", func(t *testing.T) {
		var cellCalls atomic.Int32
		acc := newSQDT05CellAccount(9611, "cell-t05-single-95", 95.6, 95, now, resetAt)
		f := newSQDT05Fixture(t, []*service.Account{acc}, func(*http.Request) (*http.Response, error) {
			cellCalls.Add(1)
			t.Fatal("capped single Cell must reject locally without calling Cell")
			return nil, nil
		})

		rec, entry := f.postThroughOps(t, "/v1/messages", "sess-t05-fresh-single", freshTurnBody, nil)
		require.Zero(t, cellCalls.Load())
		assertCanonicalRateLimit429(t, rec)
		assertOpsPolicyRoutingP3(t, entry, acc.ID)
	})

	t.Run("multi_cell_all_capped_fresh_session", func(t *testing.T) {
		var cellCalls atomic.Int32
		accA := newSQDT05CellAccount(9612, "cell-t05-all-a", 96.0, 95, now, resetAt)
		accB := newSQDT05CellAccount(9613, "cell-t05-all-b", 97.2, 95, now, resetAt.Add(10*time.Minute))
		f := newSQDT05Fixture(t, []*service.Account{accA, accB}, func(*http.Request) (*http.Response, error) {
			cellCalls.Add(1)
			t.Fatal("all-capped group must reject locally without calling Cell")
			return nil, nil
		})

		rec, entry := f.postThroughOps(t, "/v1/messages", "sess-t05-fresh-multi", freshTurnBody, nil)
		require.Zero(t, cellCalls.Load())
		assertCanonicalRateLimit429(t, rec)
		require.NotNil(t, entry)
		require.NotNil(t, entry.AccountID)
		require.Contains(t, []int64{accA.ID, accB.ID}, *entry.AccountID)
		assertOpsPolicyRoutingP3(t, entry, *entry.AccountID)
	})

	t.Run("single_cell_capped_stateless_side_request", func(t *testing.T) {
		var cellCalls atomic.Int32
		acc := newSQDT05CellAccount(9614, "cell-t05-side-95", 95.1, 95, now, resetAt)
		f := newSQDT05Fixture(t, []*service.Account{acc}, func(*http.Request) (*http.Response, error) {
			cellCalls.Add(1)
			t.Fatal("capped single Cell must reject stateless side request locally")
			return nil, nil
		})

		rec, entry := f.postThroughOps(t, "/v1/messages", "", statelessSideBody, nil)
		require.Zero(t, cellCalls.Load())
		assertCanonicalRateLimit429(t, rec)
		assertOpsPolicyRoutingP3(t, entry, acc.ID)
	})
}

func TestSQDT05_Local85PercentStickyOnlyNewSubagent429_OpsRoutingP3Attribution(t *testing.T) {
	now := time.Now().UTC()
	resetAt := now.Add(50 * time.Minute)
	const subagentStartBody = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"spawn subagent task"}]}`

	var cellCalls atomic.Int32
	acc := newSQDT05CellAccount(9621, "cell-t05-sticky-88", 88.0, 95, now, resetAt)
	f := newSQDT05Fixture(t, []*service.Account{acc}, func(*http.Request) (*http.Response, error) {
		cellCalls.Add(1)
		t.Fatal("85% sticky-only brand-new child subagent must be rejected locally")
		return nil, nil
	})
	f.ledger.SeedSessionBinding(*f.key.GroupID, f.key.UserID, "sess-t05-sticky-main", acc.ID)

	rec, entry := f.postThroughOps(
		t,
		"/v1/messages",
		"sess-t05-sticky-main",
		subagentStartBody,
		map[string]string{"X-Claude-Code-Agent-Id": "subagent-new-01"},
	)
	require.Zero(t, cellCalls.Load())
	assertCanonicalRateLimit429(t, rec)
	raSec, err := strconv.Atoi(rec.Header().Get("Retry-After"))
	require.NoError(t, err)
	require.Greater(t, raSec, 0)
	assertOpsPolicyRoutingP3(t, entry, acc.ID)
}

func TestSQDT05_DefenceInDepthCell429StickyOnlyNewScope_StripsAGWAndLogsRoutingP3(t *testing.T) {
	now := time.Now().UTC()
	resetAt := now.Add(50 * time.Minute)
	const subagentStartBody = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"spawn subagent"}]}`

	makeCellSticky429 := func() *http.Response {
		h := http.Header{}
		h.Set("Content-Type", "application/json")
		h.Set("Retry-After", "45")
		h.Set(cellgateway.ErrorCodeHeader, "sticky_only_new_scope")
		h.Set(cellgateway.SegmentOutcomeHeader, cellgateway.SegmentOutcomeRefusedBeforeStart)
		h.Set(cellgateway.OperationIDHeader, "op-sticky-defence-429")
		return &http.Response{
			StatusCode: http.StatusTooManyRequests,
			Header:     h,
			Body:       io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"rate_limit_error","message":"sticky_only_new_scope"}}`)),
		}
	}

	t.Run("bound_session_cell_defence_in_depth_429", func(t *testing.T) {
		var cellCalls atomic.Int32
		// Stale Gateway snapshot at 70% allows request through; Cell enforces 85% Sticky-only defence-in-depth.
		acc := newSQDT05CellAccount(9631, "cell-t05-did-bound", 70.0, 95, now, resetAt)
		f := newSQDT05Fixture(t, []*service.Account{acc}, func(*http.Request) (*http.Response, error) {
			cellCalls.Add(1)
			return makeCellSticky429(), nil
		})
		f.ledger.SeedSessionBinding(*f.key.GroupID, f.key.UserID, "sess-t05-did-bound", acc.ID)

		rec, entry := f.postThroughOps(
			t,
			"/v1/messages",
			"sess-t05-did-bound",
			subagentStartBody,
			map[string]string{"X-Claude-Code-Agent-Id": "subagent-did-1"},
		)
		require.Equal(t, int32(1), cellCalls.Load())
		assertCanonicalRateLimit429(t, rec)
		require.Equal(t, "45", rec.Header().Get("Retry-After"))
		require.Empty(t, rec.Header().Get(cellgateway.ErrorCodeHeader))
		require.Empty(t, rec.Header().Get(cellgateway.SegmentOutcomeHeader))
		require.NotContains(t, rec.Body.String(), "sticky_only_new_scope")
		assertOpsPolicyRoutingP3(t, entry, acc.ID)
	})

	t.Run("fresh_session_failover_exhausted_cell_defence_in_depth_429", func(t *testing.T) {
		var cellCalls atomic.Int32
		acc := newSQDT05CellAccount(9632, "cell-t05-did-fresh", 70.0, 95, now, resetAt)
		f := newSQDT05Fixture(t, []*service.Account{acc}, func(*http.Request) (*http.Response, error) {
			cellCalls.Add(1)
			return makeCellSticky429(), nil
		})

		rec, entry := f.postThroughOps(t, "/v1/messages", "sess-t05-did-fresh", subagentStartBody, nil)
		require.Equal(t, int32(1), cellCalls.Load())
		assertCanonicalRateLimit429(t, rec)
		require.Equal(t, "45", rec.Header().Get("Retry-After"))
		require.Empty(t, rec.Header().Get(cellgateway.ErrorCodeHeader))
		require.Empty(t, rec.Header().Get(cellgateway.SegmentOutcomeHeader))
		require.NotContains(t, rec.Body.String(), "sticky_only_new_scope")
		assertOpsPolicyRoutingP3(t, entry, acc.ID)
	})
}

func TestSQDT05_GenuineUpstream100Percent429_PreservesUpstreamProviderP1(t *testing.T) {
	now := time.Now().UTC()
	resetAt := now.Add(50 * time.Minute)
	const (
		jsonTurnBody = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hello"}]}`
		sseTurnBody  = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":true,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hello stream"}]}`
	)

	for _, outcome := range []string{"accepted", cellgateway.SegmentOutcomeRefusedBeforeStart} {
		t.Run("json_upstream_rate_limited_"+outcome, func(t *testing.T) {
			acc := newSQDT05CellAccount(9641, "cell-t05-up-json", 70.0, 95, now, resetAt)
			f := newSQDT05Fixture(t, []*service.Account{acc}, func(*http.Request) (*http.Response, error) {
				h := http.Header{}
				h.Set("Content-Type", "application/json")
				h.Set("Retry-After", "60")
				h.Set(cellgateway.ErrorCodeHeader, "upstream_rate_limited")
				h.Set(cellgateway.SegmentOutcomeHeader, outcome)
				h.Set(cellgateway.TurnTerminalHeader, cellgateway.TurnTerminalValueTrue)
				h.Set(cellgateway.OperationIDHeader, "op-up-429-json")
				return &http.Response{
					StatusCode: http.StatusTooManyRequests,
					Header:     h,
					Body:       io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"rate_limit_error","message":"upstream_rate_limited"}}`)),
				}, nil
			})
			f.ledger.SeedSessionBinding(*f.key.GroupID, f.key.UserID, "sess-t05-up-json-"+outcome, acc.ID)

			rec, entry := f.postThroughOps(t, "/v1/messages", "sess-t05-up-json-"+outcome, jsonTurnBody, nil)
			assertCanonicalRateLimit429(t, rec)
			require.NotNil(t, entry)
			require.Equal(t, http.StatusTooManyRequests, entry.StatusCode)
			require.NotNil(t, entry.AccountID)
			require.Equal(t, acc.ID, *entry.AccountID)
			require.Equal(t, "upstream", entry.ErrorPhase)
			require.False(t, entry.IsBusinessLimited)
			require.Equal(t, "provider", entry.ErrorOwner)
			require.Equal(t, "upstream_http", entry.ErrorSource)
			require.Equal(t, "P1", entry.Severity)
			require.NotNil(t, entry.UpstreamStatusCode)
			require.Equal(t, http.StatusTooManyRequests, *entry.UpstreamStatusCode)
			require.NotNil(t, entry.UpstreamErrorsJSON)
			require.Contains(t, *entry.UpstreamErrorsJSON, "upstream_rate_limited")
		})
	}

	t.Run("sse_inband_rate_limit_error", func(t *testing.T) {
		acc := newSQDT05CellAccount(9642, "cell-t05-up-sse", 70.0, 95, now, resetAt)
		f := newSQDT05Fixture(t, []*service.Account{acc}, func(*http.Request) (*http.Response, error) {
			sse := strings.Join([]string{
				`event: error`,
				`data: {"type":"error","error":{"type":"rate_limit_error","message":"upstream_rate_limited"}}`,
				``,
				``,
			}, "\n")
			sseHeaders := make(http.Header)
			sseHeaders.Set("Content-Type", "text/event-stream")
			sseHeaders.Set(cellgateway.OperationIDHeader, "op-up-429-sse")
			sseHeaders.Set(cellgateway.TurnTerminalHeader, cellgateway.TurnTerminalValueTrue)
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     sseHeaders,
				Body:       io.NopCloser(strings.NewReader(sse)),
			}, nil
		})
		f.ledger.SeedSessionBinding(*f.key.GroupID, f.key.UserID, "sess-t05-up-sse", acc.ID)

		rec, entry := f.postThroughOps(t, "/v1/messages", "sess-t05-up-sse", sseTurnBody, nil)
		require.Equal(t, http.StatusOK, rec.Code)
		assertNoAGWHeaders(t, rec.Header())
		require.Contains(t, rec.Body.String(), cellgateway.ClientRateLimitMessage)
		require.NotContains(t, rec.Body.String(), "upstream_rate_limited")

		require.NotNil(t, entry)
		require.Equal(t, http.StatusTooManyRequests, entry.StatusCode)
		require.NotNil(t, entry.AccountID)
		require.Equal(t, acc.ID, *entry.AccountID)
		require.Equal(t, "upstream", entry.ErrorPhase)
		require.False(t, entry.IsBusinessLimited)
		require.Equal(t, "provider", entry.ErrorOwner)
		require.Equal(t, "upstream_http", entry.ErrorSource)
		require.Equal(t, "P1", entry.Severity)
	})

	t.Run("failover_from_cell_a_sticky_only_to_cell_b_genuine_sse_rate_limit_preserves_p1", func(t *testing.T) {
		accA := newSQDT05CellAccount(9643, "cell-t05-fo-a", 70.0, 95, now, resetAt)
		accA.Priority = 1
		accB := newSQDT05CellAccount(9644, "cell-t05-fo-b", 70.0, 95, now, resetAt)
		accB.Priority = 2

		var hits atomic.Int32
		f := newSQDT05Fixture(t, []*service.Account{accA, accB}, func(r *http.Request) (*http.Response, error) {
			hits.Add(1)
			if strings.Contains(r.URL.Host, "cell-t05-fo-a") {
				h := http.Header{}
				h.Set("Content-Type", "application/json")
				h.Set("Retry-After", "30")
				h.Set(cellgateway.ErrorCodeHeader, "sticky_only_new_scope")
				h.Set(cellgateway.SegmentOutcomeHeader, cellgateway.SegmentOutcomeRefusedBeforeStart)
				return &http.Response{
					StatusCode: http.StatusTooManyRequests,
					Header:     h,
					Body:       io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"rate_limit_error","message":"sticky_only_new_scope"}}`)),
				}, nil
			}
			sse := strings.Join([]string{
				`event: error`,
				`data: {"type":"error","error":{"type":"rate_limit_error","message":"upstream_rate_limited"}}`,
				``,
				``,
			}, "\n")
			sseHeaders := make(http.Header)
			sseHeaders.Set("Content-Type", "text/event-stream")
			sseHeaders.Set(cellgateway.OperationIDHeader, "op-fo-b-sse")
			sseHeaders.Set(cellgateway.TurnTerminalHeader, cellgateway.TurnTerminalValueTrue)
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     sseHeaders,
				Body:       io.NopCloser(strings.NewReader(sse)),
			}, nil
		})

		rec, entry := f.postThroughOps(t, "/v1/messages", "sess-t05-fo-sticky-to-sse", sseTurnBody, nil)
		require.Equal(t, int32(2), hits.Load(), "must fail over from Cell A to Cell B")
		require.Equal(t, http.StatusOK, rec.Code)
		assertNoAGWHeaders(t, rec.Header())

		require.NotNil(t, entry)
		require.Equal(t, http.StatusTooManyRequests, entry.StatusCode)
		require.NotNil(t, entry.AccountID)
		require.Equal(t, accB.ID, *entry.AccountID, "must attribute genuine SSE 429 to Cell B")
		require.Equal(t, "upstream", entry.ErrorPhase, "Cell A's sticky_only marker must not pollute Cell B's genuine SSE 429")
		require.False(t, entry.IsBusinessLimited)
		require.Equal(t, "provider", entry.ErrorOwner)
		require.Equal(t, "upstream_http", entry.ErrorSource)
		require.Equal(t, "P1", entry.Severity)
	})
}

func TestSQDT05_ClassifyOpsPolicyRateLimit_EdgeCasesAndPreservation(t *testing.T) {
	gin.SetMode(gin.TestMode)

	t.Run("requires_active_marker_and_policy_reason", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Set(service.OpsClientBusinessLimitedReasonKey, service.OpsClientBusinessLimitedReasonStickyOnlyNewScope)

		phase, limited, owner, source := classifyOpsErrorLog(c, "rate_limit_error", cellgateway.ClientRateLimitMessage, "", http.StatusTooManyRequests)
		require.Equal(t, "upstream", phase)
		require.False(t, limited)
		require.Equal(t, "provider", owner)
		require.Equal(t, "upstream_http", source)
		require.Equal(t, "P1", classifyOpsSeverityForContext(c, "rate_limit_error", http.StatusTooManyRequests))
	})

	t.Run("genuine_upstream_error_context_takes_precedence_over_policy_reason", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		service.MarkOpsClientBusinessLimited(c, service.OpsClientBusinessLimitedReasonStickyOnlyNewScope)
		c.Set(service.OpsUpstreamStatusCodeKey, http.StatusTooManyRequests)

		phase, limited, owner, source := classifyOpsErrorLog(c, "rate_limit_error", cellgateway.ClientRateLimitMessage, "", http.StatusTooManyRequests)
		require.Equal(t, "upstream", phase)
		require.False(t, limited)
		require.Equal(t, "provider", owner)
		require.Equal(t, "upstream_http", source)
		require.Equal(t, "P1", classifyOpsSeverityForContext(c, "rate_limit_error", http.StatusTooManyRequests))
	})

	t.Run("other_business_limited_reasons_preserve_existing_auth_and_p1_semantics", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		service.MarkOpsClientBusinessLimited(c, service.OpsClientBusinessLimitedReasonLocalPolicyDenied)

		phase, limited, owner, source := classifyOpsErrorLog(c, "rate_limit_error", "custom policy", "", http.StatusTooManyRequests)
		require.Equal(t, "auth", phase)
		require.True(t, limited)
		require.Equal(t, "client", owner)
		require.Equal(t, "client_request", source)
		require.Equal(t, "P1", classifyOpsSeverityForContext(c, "rate_limit_error", http.StatusTooManyRequests))
	})

	t.Run("stream_started_inband_gateway_policy_429_preserves_routing_p3_and_nil_upstream_status", func(t *testing.T) {
		setupOpsErrorLogTestQueue(t, 4)
		ops := service.NewOpsService(&ingressRejectOpsRepo{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		router := gin.New()
		router.Use(OpsErrorLoggerMiddleware(ops))
		router.POST("/v1/messages", func(c *gin.Context) {
			setOpsSelectedAccount(c, 9655, service.PlatformAnthropic)
			service.MarkOpsClientBusinessLimited(c, service.OpsClientBusinessLimitedReasonAccountSchedulingThreshold)
			c.Header("Content-Type", "text/event-stream")
			c.Status(http.StatusOK)
			cellgateway.WriteClientError(c.Writer, http.StatusTooManyRequests, nil, nil, true, func(errType, message string, statusCode int) {
				service.MarkOpsStreamError(c, errType, message, statusCode)
			})
		})

		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/messages", nil))
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, int64(1), OpsErrorLogQueueLength())
		job := <-opsErrorLogQueue
		assertOpsPolicyRoutingP3(t, job.entry, 9655)
	})

	t.Run("stale_sticky_only_marker_on_non_429_preserves_502_400_and_inband_502_classification", func(t *testing.T) {
		c502, _ := gin.CreateTestContext(httptest.NewRecorder())
		service.MarkOpsClientBusinessLimited(c502, service.OpsClientBusinessLimitedReasonStickyOnlyNewScope)
		phase, limited, owner, source := classifyOpsErrorLog(c502, "upstream_error", "Upstream request failed", "", http.StatusBadGateway)
		require.Equal(t, "upstream", phase)
		require.False(t, limited)
		require.Equal(t, "provider", owner)
		require.Equal(t, "upstream_http", source)
		require.Equal(t, "P1", classifyOpsSeverityForContext(c502, "upstream_error", http.StatusBadGateway))

		c400, _ := gin.CreateTestContext(httptest.NewRecorder())
		service.MarkOpsClientBusinessLimited(c400, service.OpsClientBusinessLimitedReasonStickyOnlyNewScope)
		phase400, limited400, owner400, source400 := classifyOpsErrorLog(c400, "invalid_request_error", "invalid request payload", "", http.StatusBadRequest)
		require.Equal(t, "request", phase400)
		require.False(t, limited400)
		require.Equal(t, "client", owner400)
		require.Equal(t, "client_request", source400)
		require.Equal(t, "P3", classifyOpsSeverityForContext(c400, "invalid_request_error", http.StatusBadRequest))

		setupOpsErrorLogTestQueue(t, 4)
		ops := service.NewOpsService(&ingressRejectOpsRepo{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		router := gin.New()
		router.Use(OpsErrorLoggerMiddleware(ops))
		router.POST("/v1/messages", func(c *gin.Context) {
			setOpsSelectedAccount(c, 9656, service.PlatformAnthropic)
			service.MarkOpsClientBusinessLimited(c, service.OpsClientBusinessLimitedReasonStickyOnlyNewScope)
			c.Header("Content-Type", "text/event-stream")
			c.Status(http.StatusOK)
			service.MarkOpsStreamError(c, "upstream_error", "Upstream request failed", http.StatusBadGateway)
			_, _ = io.WriteString(c.Writer, `data: {"type":"error","error":{"type":"upstream_error","message":"Upstream request failed"}}`+"\n\n")
			c.Writer.Flush()
		})

		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/messages", nil))
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, int64(1), OpsErrorLogQueueLength())
		job := <-opsErrorLogQueue
		require.NotNil(t, job.entry)
		require.Equal(t, http.StatusBadGateway, job.entry.StatusCode)
		require.NotNil(t, job.entry.UpstreamStatusCode)
		require.Equal(t, http.StatusBadGateway, *job.entry.UpstreamStatusCode)
		require.NotNil(t, job.entry.UpstreamErrorMessage)
		require.Equal(t, "upstream", job.entry.ErrorPhase)
		require.False(t, job.entry.IsBusinessLimited)
		require.Equal(t, "provider", job.entry.ErrorOwner)
		require.Equal(t, "upstream_http", job.entry.ErrorSource)
		require.Equal(t, "P1", job.entry.Severity)
	})

	t.Run("failover_after_cell_a_dial_refused_to_cell_b_sticky_only_429_preserves_upstream_provider_p1", func(t *testing.T) {
		now := time.Now().UTC()
		resetAt := now.Add(50 * time.Minute)
		const freshBody = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"dial then sticky"}]}`

		accA := newSQDT05CellAccount(9657, "cell-t05-dial-a", 70.0, 95, now, resetAt)
		accA.Priority = 1
		accB := newSQDT05CellAccount(9658, "cell-t05-dial-b", 70.0, 95, now, resetAt)
		accB.Priority = 2

		var hits atomic.Int32
		f := newSQDT05Fixture(t, []*service.Account{accA, accB}, func(r *http.Request) (*http.Response, error) {
			hits.Add(1)
			if strings.Contains(r.URL.Host, "cell-t05-dial-a") {
				return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
			}
			h := make(http.Header)
			h.Set("Content-Type", "application/json")
			h.Set("Retry-After", "30")
			h.Set(cellgateway.ErrorCodeHeader, "sticky_only_new_scope")
			h.Set(cellgateway.SegmentOutcomeHeader, cellgateway.SegmentOutcomeRefusedBeforeStart)
			return &http.Response{
				StatusCode: http.StatusTooManyRequests,
				Header:     h,
				Body:       io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"rate_limit_error","message":"sticky_only_new_scope"}}`)),
			}, nil
		})

		rec, entry := f.postThroughOps(t, "/v1/messages", "sess-t05-dial-then-sticky", freshBody, nil)
		require.Equal(t, int32(2), hits.Load(), "must attempt Cell A dial then fail over to Cell B")
		assertCanonicalRateLimit429(t, rec)
		require.NotNil(t, entry)
		require.Equal(t, http.StatusTooManyRequests, entry.StatusCode)
		require.Equal(t, "upstream", entry.ErrorPhase)
		require.False(t, entry.IsBusinessLimited)
		require.Equal(t, "provider", entry.ErrorOwner)
		require.Equal(t, "upstream_http", entry.ErrorSource)
		require.Equal(t, "P1", entry.Severity)
		require.NotNil(t, entry.UpstreamErrorMessage)
		require.Equal(t, "node_ingress_transport_error", *entry.UpstreamErrorMessage)
	})
}
