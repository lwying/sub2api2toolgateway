//go:build unit

package handler

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type nodeIngressStub struct {
	reply func(*http.Request) (*http.Response, error)
}

func (n nodeIngressStub) Do(r *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
	return n.reply(r)
}
func (n nodeIngressStub) DoWithTLS(r *http.Request, _ string, _ int64, _ int, _ *tlsfingerprint.Profile) (*http.Response, error) {
	return n.reply(r)
}

type cellGatewayFixture struct {
	handler *GatewayHandler
	key     *service.APIKey
	usage   *openAIWSUsageHandlerUsageLogRepoStub
	charges *compatStreamUsageBillingRepo
	account *service.Account
	ledger  *cellgateway.MemCellLedgerAdapter
}

func toCellGatewayAccountForTest(a *service.Account, defaultGroupID int64) cellgateway.CellAccount {
	if a == nil {
		return cellgateway.CellAccount{}
	}
	var gids []int64
	gids = append(gids, a.GroupIDs...)
	for _, ag := range a.AccountGroups {
		if ag.GroupID > 0 {
			gids = append(gids, ag.GroupID)
		}
	}
	if len(gids) == 0 && defaultGroupID > 0 {
		gids = []int64{defaultGroupID}
	}
	return cellgateway.CellAccount{
		ID:                     a.ID,
		Name:                   a.Name,
		Platform:               a.Platform,
		Type:                   a.Type,
		Status:                 a.Status,
		Schedulable:            a.Schedulable,
		Concurrency:            a.Concurrency,
		Priority:               a.Priority,
		AutoPauseOnExpired:     a.AutoPauseOnExpired,
		ExpiresAt:              a.ExpiresAt,
		RateLimitResetAt:       a.RateLimitResetAt,
		OverloadUntil:          a.OverloadUntil,
		TempUnschedulableUntil: a.TempUnschedulableUntil,
		GroupIDs:               gids,
		Credentials:            a.Credentials,
		Extra:                  a.Extra,
	}
}

func newAdmittedMemLedger(t *testing.T, group *service.Group, accounts ...*service.Account) *cellgateway.MemCellLedgerAdapter {
	t.Helper()
	ledger := cellgateway.NewMemCellLedgerAdapter()
	var gid int64
	if group != nil {
		gid = group.ID
		ledger.PutGroup(cellgateway.MemGroup{
			ID:          group.ID,
			Name:        group.Name,
			Description: group.Description,
			Platform:    group.Platform,
		})
	}
	for _, acc := range accounts {
		if acc == nil {
			continue
		}
		ca := toCellGatewayAccountForTest(acc, gid)
		ledger.PutAccount(ca)
		ledger.BindAccountGroups(ca.ID, ca.GroupIDs)
		if ca.IsToolGateway() {
			_, err := ledger.AdmitCell(context.Background(), ca.ID)
			require.NoError(t, err)
		}
	}
	return ledger
}

func cellGateway(t *testing.T, reply func(*http.Request) (*http.Response, error)) cellGatewayFixture {
	t.Helper()
	cfg := &config.Config{}
	group := &service.Group{ID: 910, Hydrated: true, Platform: service.PlatformAnthropic, Status: service.StatusActive, RateMultiplier: 2}
	account := &service.Account{ID: 911, Platform: service.PlatformAnthropic, Type: service.AccountTypeAPIKey, Status: service.StatusActive, Schedulable: true, Concurrency: 1, Credentials: map[string]any{"api_key": "dummy-cell-key", "base_url": "https://node.example:8443", "intercept_warmup_requests": true}, Extra: map[string]any{"tool_gateway_mode": true, "cell_id": "cell-01", "auth_mode": "env"}, AccountGroups: []service.AccountGroup{{AccountID: 911, GroupID: group.ID}}}
	snap := service.NewSchedulerSnapshotService(&fakeSchedulerCache{accounts: []*service.Account{account}}, nil, nil, nil, nil)
	usage := &openAIWSUsageHandlerUsageLogRepoStub{created: make(chan *service.UsageLog, 10)}
	charges := &compatStreamUsageBillingRepo{}
	slots := service.NewConcurrencyService(&fakeConcurrencyCache{})
	gw := service.NewGatewayService(nil, &fakeGroupRepo{group: group}, usage, charges, nil, nil, nil, &stickyWritebackCache{}, cfg, snap, slots, service.NewBillingService(cfg, nil), nil, nil, nil, nodeIngressStub{reply}, &service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	ledger := newAdmittedMemLedger(t, group, account)
	gw.SetCellLedger(ledger)
	cache := service.NewBillingCacheService(newHandlerInflightCache(100), nil, nil, nil, nil, nil, cfg, nil)
	t.Cleanup(cache.Stop)
	return cellGatewayFixture{
		handler: &GatewayHandler{gatewayService: gw, billingCacheService: cache, cfg: cfg, maxAccountSwitches: 1, concurrencyHelper: NewConcurrencyHelper(slots, SSEPingFormatClaude, 0)},
		key:     &service.APIKey{ID: 912, UserID: 913, GroupID: &group.ID, Group: group, User: &service.User{ID: 913, Balance: 100}},
		usage:   usage,
		charges: charges,
		account: account,
		ledger:  ledger,
	}
}

func (f cellGatewayFixture) syncAccount() {
	if f.ledger == nil || f.account == nil {
		return
	}
	var gid int64
	if f.key != nil && f.key.Group != nil {
		gid = f.key.Group.ID
	}
	f.ledger.SyncAccountState(toCellGatewayAccountForTest(f.account, gid))
}

func (f cellGatewayFixture) post(path, body string) *httptest.ResponseRecorder {
	f.syncAccount()
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", path, strings.NewReader(body))
	c.Request.Header = http.Header{"Content-Type": {"application/json"}, "Authorization": {"Bearer customer"}, "X-Api-Key": {"customer"}, "Cookie": {"private"}, "X-Session-Id": {"other-protocol-session"}, "X-Claude-Code-Session-Id": {"s3-session"}, "X-Claude-Code-Agent-Id": {"agent"}, "X-Claude-Code-Parent-Agent-Id": {"parent-agent"}, "X-Claude-Code-Request-Class": {"auxiliary"}, "X-Agw-Branch": {"branch"}, "Anthropic-Version": {"2023-06-01"}, "Anthropic-Beta": {"a,b"}}
	c.Set(string(middleware.ContextKeyAPIKey), f.key)
	c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 1})
	if strings.HasPrefix(path, "/v1/messages/count_tokens") {
		f.handler.CountTokens(c)
	} else {
		f.handler.Messages(c)
	}
	return w
}

const cellRequest = `{ "model":"claude-sonnet-4.5", "max_tokens":64, "tools":[{"name":"Read","input_schema":{"type":"object"},"defer_loading":true,"cache_control":{"type":"ephemeral"}}],"messages":[{"role":"user","content":"hello"},{"role":"system","content":"context"}] }` + "\n"

func TestCellBoundCooldownHTTPStatus(t *testing.T) {
	for _, tt := range []struct {
		state, reason, errorType string
		status                   int
		deadline                 bool
	}{
		{"rate_limited", "", "rate_limit_error", http.StatusTooManyRequests, true},
		{"overloaded", "", "overloaded_error", 529, true},
		{"overloaded", "", "overloaded_error", 529, false},
		{"cooldown", "overloaded", "overloaded_error", 529, true},
		{"action_required", "", "api_error", http.StatusServiceUnavailable, false},
	} {
		t.Run(tt.state+tt.reason, func(t *testing.T) {
			fixture := cellGateway(t, func(*http.Request) (*http.Response, error) {
				t.Fatal("cooling Cell must not forward upstream")
				return nil, nil
			})
			health := map[string]any{"state": tt.state, "reason_code": tt.reason}
			if tt.deadline {
				health["until"] = time.Now().Add(time.Hour).Format(time.RFC3339Nano)
			}
			fixture.account.Extra["upstream_health"] = health
			fixture.syncAccount()
			fixture.ledger.SeedSessionBinding(fixture.key.Group.ID, fixture.key.UserID, "s3-session", fixture.account.ID)
			response := fixture.post("/v1/messages", cellRequest)
			require.Equal(t, tt.status, response.Code)
			require.Contains(t, response.Body.String(), `"type":"`+tt.errorType+`"`)
			if tt.deadline {
				require.Equal(t, "300", response.Header().Get("Retry-After"))
			} else {
				require.Empty(t, response.Header().Get("Retry-After"))
			}
		})
	}
}

func TestToolGatewayToolRoundSettlesEachSegment(t *testing.T) {
	segments := []struct {
		input, output  string
		reason, costID string
		wantCost       float64
	}{{"20", "5", "tool_use", "segment-1", 0.000306}, {"30", "7", "end_turn", "segment-2", 0.000426}}
	n := 0
	f := cellGateway(t, func(r *http.Request) (*http.Response, error) {
		seg := segments[n]
		n++
		sse := `data: {"type":"message_start","message":{"usage":{"input_tokens":` + seg.input + `,"cache_creation_input_tokens":4,"cache_read_input_tokens":10}}}` + "\n\n" + `data: {"type":"message_delta","delta":{"stop_reason":"` + seg.reason + `"},"usage":{"output_tokens":` + seg.output + `}}` + "\n\ndata: {\"type\":\"message_stop\"}\n\n"
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}, "X-Request-Id": {seg.costID}}, Body: io.NopCloser(strings.NewReader(sse))}, nil
	})
	for i, seg := range segments {
		body := strings.Replace(cellRequest, `"max_tokens":64`, `"stream":true,"max_tokens":64`, 1)
		if i == 1 {
			body = strings.Replace(body, `"content":"context"}]`, `"content":"context"},{"role":"user","content":[{"type":"tool_result","tool_use_id":"tool-1","content":"ok"}]}]`, 1)
		}
		w := f.post("/v1/messages", body)
		require.Equal(t, 200, w.Code)
		require.True(t, w.Flushed)
		require.Contains(t, w.Body.String(), seg.reason)
		require.Len(t, f.usage.created, 1)
		row := <-f.usage.created
		require.NotNil(t, row.SessionID)
		require.Equal(t, "s3-session", *row.SessionID)
		require.Equal(t, 20+10*i, row.InputTokens)
		require.Equal(t, 5+2*i, row.OutputTokens)
		require.Equal(t, 4, row.CacheCreationTokens)
		require.Equal(t, 10, row.CacheReadTokens)
		require.InDelta(t, seg.wantCost, row.ActualCost, 1e-12)
		require.Len(t, f.charges.commands, i+1)
		require.InDelta(t, seg.wantCost, f.charges.commands[i].BalanceCost, 1e-12)
	}
}

func TestToolGatewayDoesNotInterceptWarmup(t *testing.T) {
	calls := 0
	f := cellGateway(t, func(*http.Request) (*http.Response, error) {
		calls++
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"type":"message"}`))}, nil
	})
	f.account.Credentials["intercept_warmup_requests"] = false
	w := f.post("/v1/messages", `{"model":"claude-sonnet-4.5","max_tokens":16,"messages":[{"role":"user","content":[{"type":"text","text":"Warmup"}]}]}`)
	require.Equal(t, 200, w.Code)
	require.Equal(t, 1, calls)
}

func TestToolGatewayExpectedResponses(t *testing.T) {
	for _, tc := range []struct {
		path   string
		status int
	}{{"/v1/messages", 400}, {"/v1/messages", 409}, {"/v1/messages/count_tokens", 503}} {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			calls := 0
			const payload = `{ "error": {"type":"cell_state"} }`
			f := cellGateway(t, func(r *http.Request) (*http.Response, error) {
				calls++
				require.Equal(t, tc.path, r.URL.Path)
				hdr := http.Header{"Content-Type": {"application/json"}, "X-Agw-Operation-Id": {"op-error"}}
				if tc.path == "/v1/messages" {
					hdr.Set("X-AGW-Segment-Outcome", "refused_before_start")
				}
				return &http.Response{StatusCode: tc.status, Header: hdr, Body: io.NopCloser(strings.NewReader(payload))}, nil
			})
			if tc.path == "/v1/messages/count_tokens" {
				f.account.Extra["auth_mode"] = "env"
			}
			for i := 1; i <= 3; i++ {
				w := f.post(tc.path+"?beta=true", cellRequest)
				require.Equal(t, tc.status, w.Code, w.Body.String())
				if tc.status == http.StatusServiceUnavailable {
					require.Contains(t, w.Body.String(), "Service temporarily unavailable")
				} else {
					require.Equal(t, payload, w.Body.String())
				}
				require.Empty(t, w.Header().Get("X-AGW-Operation-Id"))
				require.Equal(t, "req_op-error", w.Header().Get("x-request-id"))
				require.Equal(t, i, calls)
			}
			require.Empty(t, f.charges.commands)
			require.Empty(t, f.usage.created)
		})
	}
}

func TestToolGatewayPreservesModelSelector(t *testing.T) {
	body := strings.Replace(cellRequest, "claude-sonnet-4.5", "claude-sonnet-4.5[1m]", 1)
	f := cellGateway(t, func(r *http.Request) (*http.Response, error) {
		got, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.Equal(t, body, string(got))
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"type":"message"}`))}, nil
	})
	for _, path := range []string{"/v1/messages", "/v1/messages/count_tokens"} {
		w := f.post(path, body)
		require.Equal(t, 200, w.Code)
	}
}

func TestToolGatewayQueueOverflowStillBills(t *testing.T) {
	pool := service.NewUsageRecordWorkerPoolWithOptions(service.UsageRecordWorkerPoolOptions{WorkerCount: 1, QueueSize: 1, TaskTimeout: time.Minute, OverflowPolicy: config.UsageRecordOverflowPolicyDrop})
	t.Cleanup(pool.Stop)
	block := make(chan struct{})
	defer close(block)
	started := make(chan struct{})
	pool.Submit(func(context.Context) { close(started); <-block })
	<-started
	pool.Submit(func(context.Context) { <-block })
	f := cellGateway(t, func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"type":"message","usage":{"input_tokens":1}}`))}, nil
	})
	f.handler.usageRecordWorkerPool = pool
	w := f.post("/v1/messages", cellRequest)
	require.Equal(t, 200, w.Code)
	require.Len(t, f.charges.commands, 1)
}

type cellContendedUserSlot struct {
	fakeConcurrencyCache
	acquired bool
}

func (slot *cellContendedUserSlot) AcquireUserSlot(context.Context, int64, int, string) (bool, error) {
	if !slot.acquired {
		slot.acquired = true
		return false, nil
	}
	return true, nil
}
func TestToolGatewayWaitPreservesHTTPStatus(t *testing.T) {
	const payload = `{"error":"busy"}`
	f := cellGateway(t, func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 409, Header: http.Header{"X-Agw-Operation-Id": {"op-busy"}}, Body: io.NopCloser(strings.NewReader(payload))}, nil
	})
	f.handler.concurrencyHelper = NewConcurrencyHelper(service.NewConcurrencyService(&cellContendedUserSlot{}), SSEPingFormatClaude, time.Millisecond)
	w := f.post("/v1/messages", strings.Replace(cellRequest, `"max_tokens":64`, `"max_tokens":64,"stream":true`, 1))
	require.Equal(t, 409, w.Code)
	require.JSONEq(t, `{"type":"error","error":{"type":"conflict_error","message":"Another request is currently in progress for this conversation. Please wait a moment and retry."}}`, w.Body.String())
	require.Empty(t, w.Result().Header.Get("X-AGW-Operation-Id"))
	require.Equal(t, "req_op-busy", w.Result().Header.Get("x-request-id"))
}

func TestToolGatewayWireContract(t *testing.T) {
	var got *http.Request
	var received []byte
	f := cellGateway(t, func(r *http.Request) (*http.Response, error) {
		got = r
		received, _ = io.ReadAll(r.Body)
		return &http.Response{StatusCode: 200, Header: http.Header{"X-Agw-Operation-Id": {"op-1"}}, Body: io.NopCloser(strings.NewReader(`{"type":"message","usage":{"input_tokens":1,"output_tokens":1}}`))}, nil
	})
	w := f.post("/v1/messages?beta=true&x=a%2Fb", cellRequest)
	require.Equal(t, 200, w.Code, w.Body.String())
	require.NotNil(t, got)
	require.Equal(t, sha256.Sum256([]byte(cellRequest)), sha256.Sum256(received))
	require.Equal(t, "https://node.example:8443/v1/messages?beta=true&x=a%2Fb", got.URL.String())
	for k, v := range map[string]string{"X-Claude-Code-Session-Id": "s3-session", "X-Claude-Code-Agent-Id": "agent", "X-Claude-Code-Parent-Agent-Id": "parent-agent", "X-Claude-Code-Request-Class": "auxiliary", "X-AGW-Branch": "branch", "Anthropic-Version": "2023-06-01", "Anthropic-Beta": "a,b", "X-Api-Key": "dummy-cell-key", "Authorization": "", "Cookie": ""} {
		require.Equal(t, v, got.Header.Get(k), k)
	}
	require.Empty(t, w.Header().Get("X-AGW-Operation-Id"))
	require.Equal(t, "req_op-1", w.Header().Get("x-request-id"))
}

func TestToolGatewaySubscopeTerminalRetainsParentHold(t *testing.T) {
	f := cellGateway(t, func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: 200,
			Header:     http.Header{"Content-Type": {"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"type":"message","stop_reason":"end_turn","usage":{"input_tokens":4,"output_tokens":2}}`)),
		}, nil
	})
	account := &service.Account{
		ID: 911, Platform: service.PlatformAnthropic, Type: service.AccountTypeAPIKey,
		Status: service.StatusActive, Schedulable: true, Concurrency: 4,
		Credentials:   map[string]any{"api_key": "dummy-cell-key", "base_url": "https://node.example:8443"},
		Extra:         map[string]any{"tool_gateway_mode": true, "cell_id": "cell-01", "auth_mode": "env", "max_scopes": 12},
		AccountGroups: []service.AccountGroup{{AccountID: 911, GroupID: 910}},
	}
	f.handler.gatewayService = service.NewGatewayService(
		nil,
		&fakeGroupRepo{group: f.key.Group},
		f.usage, f.charges, nil, nil, nil, &stickyWritebackCache{}, f.handler.cfg,
		service.NewSchedulerSnapshotService(&fakeSchedulerCache{accounts: []*service.Account{account}}, nil, nil, nil, nil),
		service.NewConcurrencyService(&fakeConcurrencyCache{}),
		service.NewBillingService(f.handler.cfg, nil),
		nil, nil, nil,
		nodeIngressStub{reply: func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: 200,
				Header:     http.Header{"Content-Type": {"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"type":"message","stop_reason":"end_turn","usage":{"input_tokens":4,"output_tokens":2}}`)),
			}, nil
		}},
		&service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
	)
	ledger := newAdmittedMemLedger(t, f.key.Group, account)
	f.handler.gatewayService.SetCellLedger(ledger)

	sendWithHeaders := func(hdr http.Header, body string) int {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/v1/messages", strings.NewReader(body))
		c.Request.Header = hdr
		c.Set(string(middleware.ContextKeyAPIKey), f.key)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 4})
		f.handler.Messages(c)
		return w.Code
	}

	// Seed an active non-terminal parent hold on Cell 911.
	ledger.SeedActiveParentHold(910, f.key.UserID, "s3-session", 911, false)

	// 1. Subagent end_turn retains the parent session hold.
	code := sendWithHeaders(http.Header{
		"Content-Type":                {"application/json"},
		"X-Claude-Code-Session-Id":    {"s3-session"},
		"X-Claude-Code-Agent-Id":      {"agent-sub-1"},
		"X-Claude-Code-Request-Class": {"subagent"},
	}, cellRequest)
	require.Equal(t, 200, code)
	exists, provisional, _, _, terminalSeen, toolWait := ledger.InspectHoldView(911, "s3-session")
	require.True(t, exists)
	require.False(t, provisional)
	require.False(t, terminalSeen)
	require.False(t, toolWait)
	require.Zero(t, ledger.TotalActivePosts())

	// 2. Bound in-turn auxiliary (WebFetch/WebSearch) end_turn retains the hold.
	code = sendWithHeaders(http.Header{
		"Content-Type":                {"application/json"},
		"X-Claude-Code-Session-Id":    {"s3-session"},
		"X-Claude-Code-Request-Class": {"auxiliary"},
	}, cellRequest)
	require.Equal(t, 200, code)
	exists, _, _, _, terminalSeen, toolWait = ledger.InspectHoldView(911, "s3-session")
	require.True(t, exists)
	require.False(t, terminalSeen)
	require.False(t, toolWait)
	require.Zero(t, ledger.TotalActivePosts())

	// 3. Main session end_turn finishes and releases the session hold.
	code = sendWithHeaders(http.Header{
		"Content-Type":             {"application/json"},
		"X-Claude-Code-Session-Id": {"s3-session"},
	}, cellRequest)
	require.Equal(t, 200, code)
	require.Zero(t, ledger.TotalActiveHolds())
	require.Zero(t, ledger.TotalActivePosts())
}

func TestToolGatewayHandlerBillsAbortedStreamNon2xxAndSkipsReplayDoubleCharge(t *testing.T) {
	t.Run("22_36_07 aborted SSE stream bills partial usage without duplicate error frame", func(t *testing.T) {
		f := cellGateway(t, func(*http.Request) (*http.Response, error) {
			sse := strings.Join([]string{
				`event: message_start`,
				`data: {"type":"message_start","message":{"id":"msg_abort","type":"message","role":"assistant","model":"claude-sonnet-4.5","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":0,"output_tokens":0}}}`,
				``,
				`: agw-billable-usage {"input_tokens":4,"output_tokens":1115,"cache_read_input_tokens":0,"cache_creation_input_tokens":126686}`,
				``,
				`event: error`,
				`data: {"type":"error","error":{"type":"api_error","message":"turn_interrupted"}}`,
				``,
				``,
			}, "\n")
			return &http.Response{
				StatusCode: 200,
				Header:     http.Header{"Content-Type": {"text/event-stream"}, "X-Request-Id": {"req-2236"}},
				Body:       io.NopCloser(strings.NewReader(sse)),
			}, nil
		})
		body := strings.Replace(cellRequest, `"max_tokens":64`, `"stream":true,"max_tokens":64`, 1)
		w := f.post("/v1/messages", body)
		require.Equal(t, 200, w.Code)
		out := w.Body.String()
		require.NotContains(t, out, "agw-billable-usage")
		require.NotContains(t, out, "Upstream request failed", "must not append duplicate fallback SSE error after Cell error")
		require.Contains(t, out, `"type":"error"`)
		require.Contains(t, out, "Service temporarily unavailable")
		require.NotContains(t, out, "turn_interrupted", "must sanitize internal api_error machine codes in SSE error frames")
		require.Len(t, f.usage.created, 1)
		row := <-f.usage.created
		require.Equal(t, 4, row.InputTokens)
		require.Equal(t, 1115, row.OutputTokens)
		require.Equal(t, 0, row.CacheReadTokens)
		require.Equal(t, 126686, row.CacheCreationTokens)
		require.Greater(t, row.ActualCost, 0.9)
		require.Len(t, f.charges.commands, 1)
	})

	t.Run("non-2xx Cell error with X-AGW-Billable-Usage bills spent tokens", func(t *testing.T) {
		f := cellGateway(t, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: 409,
				Header: http.Header{
					"Content-Type":         {"application/json"},
					"X-Agw-Billable-Usage": {`{"input_tokens":4,"output_tokens":600,"cache_read_input_tokens":12000,"cache_creation_input_tokens":500}`},
				},
				Body: io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"invalid_request_error","message":"turn_interrupted"}}`)),
			}, nil
		})
		w := f.post("/v1/messages", cellRequest)
		require.Equal(t, 409, w.Code)
		require.Empty(t, w.Header().Get("X-Agw-Billable-Usage"))
		require.Len(t, f.usage.created, 1)
		row := <-f.usage.created
		require.Equal(t, 4, row.InputTokens)
		require.Equal(t, 600, row.OutputTokens)
		require.Equal(t, 12000, row.CacheReadTokens)
		require.Equal(t, 500, row.CacheCreationTokens)
		require.Len(t, f.charges.commands, 1)
	})

	t.Run("idempotent replay with explicit zero X-AGW-Billable-Usage bills zero despite body context usage", func(t *testing.T) {
		f := cellGateway(t, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: 200,
				Header: http.Header{
					"Content-Type":         {"application/json"},
					"X-Agw-Billable-Usage": {`{"input_tokens":0,"output_tokens":0,"cache_read_input_tokens":0,"cache_creation_input_tokens":0}`},
				},
				Body: io.NopCloser(strings.NewReader(`{"id":"msg_replay","type":"message","role":"assistant","model":"claude-sonnet-4.5","content":[{"type":"text","text":"cached"}],"stop_reason":"end_turn","usage":{"input_tokens":4,"output_tokens":900,"cache_read_input_tokens":50000,"cache_creation_input_tokens":1000}}`)),
			}, nil
		})
		w := f.post("/v1/messages", cellRequest)
		require.Equal(t, 200, w.Code)
		require.Contains(t, w.Body.String(), `"cache_read_input_tokens":50000`)
		require.Len(t, f.usage.created, 1)
		row := <-f.usage.created
		require.Equal(t, 0, row.InputTokens)
		require.Equal(t, 0, row.OutputTokens)
		require.Equal(t, 0, row.CacheReadTokens)
		require.Equal(t, 0, row.CacheCreationTokens)
		require.Equal(t, 0.0, row.ActualCost)
	})
}

func TestToolGatewayClientDisconnectPreHeaderDrainsAndBills(t *testing.T) {
	t.Run("stateless non-streaming side request drains after client 499 and bills X-AGW-Billable-Usage", func(t *testing.T) {
		dispatched := make(chan struct{})
		releaseCell := make(chan struct{})
		f := cellGateway(t, func(r *http.Request) (*http.Response, error) {
			close(dispatched)
			<-releaseCell
			if r.Context().Err() != nil {
				return nil, r.Context().Err()
			}
			return &http.Response{
				StatusCode: 200,
				Header: http.Header{
					"Content-Type":         {"application/json"},
					"X-AGW-Operation-Id":   {"op-side-499"},
					"X-Agw-Billable-Usage": {`{"input_tokens":1,"output_tokens":241,"cache_read_input_tokens":3525,"cache_creation_input_tokens":3220}`},
				},
				Body: io.NopCloser(strings.NewReader(`{"id":"msg_side_499","type":"message","role":"assistant","model":"claude-sonnet-4.5","content":[{"type":"text","text":"title"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":241,"cache_read_input_tokens":3525,"cache_creation_input_tokens":3220}}`)),
			}, nil
		})

		reqCtx, cancelReq := context.WithCancel(context.Background())
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		body := `{"model":"claude-sonnet-4.5","max_tokens":64,"stream":false,"messages":[{"role":"user","content":"Generate title"}]}`
		c.Request = httptest.NewRequest("POST", "/v1/messages", strings.NewReader(body)).WithContext(reqCtx)
		c.Request.Header = http.Header{"Content-Type": {"application/json"}, "Anthropic-Version": {"2023-06-01"}}
		c.Set(string(middleware.ContextKeyAPIKey), f.key)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 1})

		done := make(chan struct{})
		go func() {
			defer close(done)
			f.handler.Messages(c)
		}()
		<-dispatched
		cancelReq()
		// Give client cancellation a moment to propagate before Cell completes.
		time.Sleep(20 * time.Millisecond)
		close(releaseCell)
		<-done

		require.Equal(t, 499, c.Writer.Status(), "disconnected client must observe 499 status")
		require.False(t, c.Writer.Written(), "must not commit headers to already-disconnected client")
		require.Empty(t, w.Body.String(), "must not write body to already-disconnected client")
		require.Len(t, f.usage.created, 1, "drained Cell billable usage must be recorded")
		row := <-f.usage.created
		require.Equal(t, 1, row.InputTokens)
		require.Equal(t, 241, row.OutputTokens)
		require.Equal(t, 3525, row.CacheReadTokens)
		require.Equal(t, 3220, row.CacheCreationTokens)
		require.Len(t, f.charges.commands, 1)
		require.Zero(t, f.ledger.TotalActiveHolds(), "stateless hold must be released once drained")
		require.Zero(t, f.ledger.TotalActivePosts(), "stateless post must be released once drained")
	})

	t.Run("streaming request drains after pre-header client 499 and bills agw-billable-usage", func(t *testing.T) {
		dispatched := make(chan struct{})
		releaseCell := make(chan struct{})
		f := cellGateway(t, func(r *http.Request) (*http.Response, error) {
			close(dispatched)
			<-releaseCell
			if r.Context().Err() != nil {
				return nil, r.Context().Err()
			}
			sse := strings.Join([]string{
				`event: message_start`,
				`data: {"type":"message_start","message":{"id":"msg_ws_499","type":"message","role":"assistant","model":"claude-sonnet-4.5","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":0,"output_tokens":0}}}`,
				``,
				`: agw-billable-usage {"input_tokens":8668,"output_tokens":865,"cache_read_input_tokens":8810,"cache_creation_input_tokens":7979}`,
				``,
				`event: message_delta`,
				`data: {"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":865}}`,
				``,
				`event: message_stop`,
				`data: {"type":"message_stop"}`,
				``,
				``,
			}, "\n")
			return &http.Response{
				StatusCode: 200,
				Header:     http.Header{"Content-Type": {"text/event-stream"}},
				Body:       io.NopCloser(strings.NewReader(sse)),
			}, nil
		})

		reqCtx, cancelReq := context.WithCancel(context.Background())
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		body := strings.Replace(cellRequest, `"max_tokens":64`, `"stream":true,"max_tokens":64`, 1)
		c.Request = httptest.NewRequest("POST", "/v1/messages", strings.NewReader(body)).WithContext(reqCtx)
		c.Request.Header = http.Header{"Content-Type": {"application/json"}, "X-Claude-Code-Session-Id": {"s-ws-499"}, "Anthropic-Version": {"2023-06-01"}}
		c.Set(string(middleware.ContextKeyAPIKey), f.key)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 1})

		done := make(chan struct{})
		go func() {
			defer close(done)
			f.handler.Messages(c)
		}()
		<-dispatched
		cancelReq()
		time.Sleep(20 * time.Millisecond)
		close(releaseCell)
		<-done

		require.Equal(t, 499, c.Writer.Status())
		require.False(t, c.Writer.Written())
		require.Empty(t, w.Body.String())
		require.Len(t, f.usage.created, 1)
		row := <-f.usage.created
		require.Equal(t, 8668, row.InputTokens)
		require.Equal(t, 865, row.OutputTokens)
		require.Equal(t, 8810, row.CacheReadTokens)
		require.Equal(t, 7979, row.CacheCreationTokens)
		require.Zero(t, f.ledger.TotalActiveHolds())
		require.Zero(t, f.ledger.TotalActivePosts())
	})

	t.Run("non-2xx Cell error with X-AGW-Billable-Usage after client 499 still bills without writing response", func(t *testing.T) {
		dispatched := make(chan struct{})
		releaseCell := make(chan struct{})
		f := cellGateway(t, func(r *http.Request) (*http.Response, error) {
			close(dispatched)
			<-releaseCell
			if r.Context().Err() != nil {
				return nil, r.Context().Err()
			}
			return &http.Response{
				StatusCode: 409,
				Header: http.Header{
					"Content-Type":          {"application/json"},
					"X-AGW-Segment-Outcome": {"accepted"},
					"X-Agw-Billable-Usage":  {`{"input_tokens":4,"output_tokens":310,"cache_read_input_tokens":5000,"cache_creation_input_tokens":200}`},
				},
				Body: io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"invalid_request_error","message":"turn_interrupted"}}`)),
			}, nil
		})
		reqCtx, cancelReq := context.WithCancel(context.Background())
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/v1/messages", strings.NewReader(cellRequest)).WithContext(reqCtx)
		c.Request.Header = http.Header{"Content-Type": {"application/json"}, "X-Claude-Code-Session-Id": {"s-err-499"}, "Anthropic-Version": {"2023-06-01"}}
		c.Set(string(middleware.ContextKeyAPIKey), f.key)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 1})

		done := make(chan struct{})
		go func() {
			defer close(done)
			f.handler.Messages(c)
		}()
		<-dispatched
		cancelReq()
		time.Sleep(20 * time.Millisecond)
		close(releaseCell)
		<-done

		require.Equal(t, 499, c.Writer.Status())
		require.False(t, c.Writer.Written())
		require.Empty(t, w.Body.String())
		require.Len(t, f.usage.created, 1)
		row := <-f.usage.created
		require.Equal(t, 4, row.InputTokens)
		require.Equal(t, 310, row.OutputTokens)
		require.Equal(t, 5000, row.CacheReadTokens)
		require.Equal(t, 200, row.CacheCreationTokens)
	})

	t.Run("pre-dispatch client cancel fails fast without calling Cell or billing", func(t *testing.T) {
		var calls int
		f := cellGateway(t, func(*http.Request) (*http.Response, error) {
			calls++
			t.Fatal("must not call Cell when client context is already canceled before dispatch")
			return nil, nil
		})

		reqCtx, cancelReq := context.WithCancel(context.Background())
		cancelReq()
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/v1/messages", strings.NewReader(cellRequest)).WithContext(reqCtx)
		c.Request.Header = http.Header{"Content-Type": {"application/json"}, "X-Claude-Code-Session-Id": {"s-pre-cancel"}, "Anthropic-Version": {"2023-06-01"}}
		c.Set(string(middleware.ContextKeyAPIKey), f.key)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 1})

		f.handler.Messages(c)
		require.Zero(t, calls)
		require.Empty(t, f.usage.created)
	})
}

func TestToolGatewayFreshFirstTurnTerminalErrorFailsOverToHealthyCellB(t *testing.T) {
	f := cellGateway(t, func(*http.Request) (*http.Response, error) {
		return nil, nil
	})
	cellA := &service.Account{
		ID: 911, Name: "cell-a", Platform: service.PlatformAnthropic, Type: service.AccountTypeAPIKey,
		Status: service.StatusActive, Schedulable: true, Concurrency: 3, Priority: 1,
		Credentials:   map[string]any{"api_key": "key-cell-a", "base_url": "https://node.example:8443"},
		Extra:         map[string]any{"tool_gateway_mode": true, "cell_id": "cell-a", "auth_mode": "env", "max_scopes": 12},
		AccountGroups: []service.AccountGroup{{AccountID: 911, GroupID: 910}},
	}
	cellB := &service.Account{
		ID: 912, Name: "cell-b", Platform: service.PlatformAnthropic, Type: service.AccountTypeAPIKey,
		Status: service.StatusActive, Schedulable: true, Concurrency: 3, Priority: 2,
		Credentials:   map[string]any{"api_key": "key-cell-b", "base_url": "https://node.example:8443"},
		Extra:         map[string]any{"tool_gateway_mode": true, "cell_id": "cell-b", "auth_mode": "env", "max_scopes": 12},
		AccountGroups: []service.AccountGroup{{AccountID: 912, GroupID: 910}},
	}
	var seenKeys []string
	f.handler.gatewayService = service.NewGatewayService(
		nil,
		&fakeGroupRepo{group: f.key.Group},
		f.usage, f.charges, nil, nil, nil, &stickyWritebackCache{}, f.handler.cfg,
		service.NewSchedulerSnapshotService(&fakeSchedulerCache{accounts: []*service.Account{cellA, cellB}}, nil, nil, nil, nil),
		service.NewConcurrencyService(&fakeConcurrencyCache{}),
		service.NewBillingService(f.handler.cfg, nil),
		nil, nil, nil,
		nodeIngressStub{reply: func(r *http.Request) (*http.Response, error) {
			key := r.Header.Get("X-Api-Key")
			seenKeys = append(seenKeys, key)
			if key == "key-cell-a" {
				hdr := make(http.Header)
				hdr.Set("Content-Type", "application/json")
				hdr.Set("X-AGW-Operation-Id", "op-cell-a")
				hdr.Set("X-AGW-Segment-Outcome", "accepted")
				hdr.Set("X-AGW-Turn-Terminal", "true")
				return &http.Response{
					StatusCode: http.StatusServiceUnavailable,
					Header:     hdr,
					Body:       io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"api_error","message":"upstream_server_error"}}`)),
				}, nil
			}
			hdr := make(http.Header)
			hdr.Set("Content-Type", "application/json")
			hdr.Set("X-AGW-Operation-Id", "op-cell-b")
			hdr.Set("X-AGW-Segment-Outcome", "accepted")
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     hdr,
				Body:       io.NopCloser(strings.NewReader(`{"id":"msg_b","type":"message","role":"assistant","model":"claude-sonnet-4.5","content":[{"type":"text","text":"ok from cell-b"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)),
			}, nil
		}},
		&service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
	)
	ledger := newAdmittedMemLedger(t, f.key.Group, cellA, cellB)
	f.handler.gatewayService.SetCellLedger(ledger)

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/v1/messages", strings.NewReader(cellRequest))
	c.Request.Header = http.Header{
		"Content-Type":             {"application/json"},
		"X-Claude-Code-Session-Id": {"fresh-failover-session"},
		"Anthropic-Version":        {"2023-06-01"},
	}
	c.Set(string(middleware.ContextKeyAPIKey), f.key)
	c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 4})

	f.handler.Messages(c)

	require.Equal(t, http.StatusOK, w.Code, "body=%s", w.Body.String())
	require.Contains(t, w.Body.String(), "ok from cell-b")
	require.Equal(t, []string{"key-cell-a", "key-cell-b"}, seenKeys)
	// Cell A: provisional hold settled before bind and NEVER dead-pinned; Cell B: accepted, pinned, and cleanly finished after end_turn.
	boundID, ok := ledger.InspectBinding(910, "fresh-failover-session")
	require.True(t, ok)
	require.Equal(t, int64(912), boundID)
	require.Zero(t, ledger.TotalActiveHolds())
	require.Zero(t, ledger.TotalActivePosts())
	// Internal Cell headers must never leak to end clients.
	require.Empty(t, w.Header().Get("X-AGW-Segment-Outcome"))
	require.Empty(t, w.Header().Get("X-AGW-Turn-Terminal"))
	require.Empty(t, w.Header().Get("X-AGW-Operation-Id"))
	require.Equal(t, "req_op-cell-b", w.Header().Get("x-request-id"))
}

func TestToolGatewayMessagesAntiCorrelationSchedulingAndWirePassthrough(t *testing.T) {
	gin.SetMode(gin.TestMode)

	makeLoginAccount := func(id int64, priority int, cellID string, extra map[string]any) *service.Account {
		ex := map[string]any{
			"tool_gateway_mode": true,
			"cell_id":           cellID,
			"auth_mode":         "login",
			"subscription_type": "max",
			"max_scopes":        4,
			"max_main_sessions": 4,
		}
		for k, v := range extra {
			ex[k] = v
		}
		return &service.Account{
			ID:            id,
			Name:          cellID,
			Platform:      service.PlatformAnthropic,
			Type:          service.AccountTypeAPIKey,
			Status:        service.StatusActive,
			Schedulable:   true,
			Concurrency:   4,
			Priority:      priority,
			Credentials:   map[string]any{"api_key": "key-" + cellID, "base_url": "https://node.example:8443"},
			Extra:         ex,
			AccountGroups: []service.AccountGroup{{AccountID: id, GroupID: 950}},
		}
	}

	okReply := func(hitKeys *[]string, wireHashes *[][32]byte) func(*http.Request) (*http.Response, error) {
		return func(r *http.Request) (*http.Response, error) {
			raw, err := io.ReadAll(r.Body)
			if err != nil {
				return nil, err
			}
			*hitKeys = append(*hitKeys, r.Header.Get("X-Api-Key"))
			*wireHashes = append(*wireHashes, sha256.Sum256(raw))
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"accepted"}},
				Body:       io.NopCloser(strings.NewReader(`{"id":"msg_ok","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)),
			}, nil
		}
	}

	postAsUser := func(h *GatewayHandler, group *service.Group, userID int64, sessionID, userAgent, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body))
		c.Request.Header = http.Header{
			"Content-Type":             {"application/json"},
			"X-Claude-Code-Session-Id": {sessionID},
			"Anthropic-Version":        {"2023-06-01"},
		}
		if userAgent != "" {
			c.Request.Header.Set("User-Agent", userAgent)
		}
		key := &service.APIKey{
			ID:      9500 + userID,
			UserID:  userID,
			GroupID: &group.ID,
			Group:   group,
			User:    &service.User{ID: userID, Balance: 100},
		}
		c.Set(string(middleware.ContextKeyAPIKey), key)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: userID, Concurrency: 4})
		h.Messages(c)
		return w
	}

	seedMaxMainSessionsBusy := func(ledger *cellgateway.MemCellLedgerAdapter, groupID, accountID int64) {
		for k := 0; k < 4; k++ {
			ledger.SeedActiveParentHold(groupID, 8000+accountID*10+int64(k), fmt.Sprintf("busy-hold-%d-%d", accountID, k), accountID, false)
		}
	}

	group := &service.Group{ID: 950, Name: "toolgateway-login-prod", Hydrated: true, Platform: service.PlatformAnthropic, Status: service.StatusActive, RateMultiplier: 1}

	winDesktopBody := `{ "model":"claude-sonnet-5-5", "max_tokens":64, "system":[{"type":"text","text":"# Environment\n - Primary working directory: C:\\Users\\dev\\workspace\n - Platform: win32"}], "tools":[{"name":"mcp__ccd_turn__update_plan","input_schema":{"type":"object"}},{"name":"Read","input_schema":{"type":"object"}}], "messages":[{"role":"user","content":"windows desktop task"}] }` + "\n"
	macCLIBody := `{ "model":"claude-sonnet-5-5", "max_tokens":64, "tools":[{"name":"Read","input_schema":{"type":"object"}}], "messages":[{"role":"user","content":"<system-reminder>\nPrimary working directory: /Users/alice/app\n</system-reminder>\nmac cli task"}] }` + "\n"

	t.Run("AC1+AC2+AC5: pure idle priority, tenant soft affinity, OS/surface affinity, graceful fallback, and exact wire SHA-256 passthrough", func(t *testing.T) {
		cellA := makeLoginAccount(951, 1, "cell-a", nil)
		cellB := makeLoginAccount(952, 1, "cell-b", nil)
		ledger := newAdmittedMemLedger(t, group, cellA, cellB)
		var hitKeys []string
		var wireHashes [][32]byte
		h, _ := newCellRoutingTestHandler(t, group, []*service.Account{cellA, cellB}, ledger, okReply(&hitKeys, &wireHashes))

		// 1. User 1 (Windows Desktop) takes whichever pure-idle Priority=1 Cell wins the 5-minute SHA-256 hash bucket.
		w := postAsUser(h, group, 1, "u1-sess-1", "claude-cli/2.1.76 (external, claude-desktop)", winDesktopBody)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		firstKey := hitKeys[len(hitKeys)-1]
		require.Contains(t, []string{"key-cell-a", "key-cell-b"}, firstKey)
		var firstID, otherID int64
		var otherKey string
		if firstKey == "key-cell-a" {
			firstID, otherKey, otherID = cellA.ID, "key-cell-b", cellB.ID
		} else {
			firstID, otherKey, otherID = cellB.ID, "key-cell-a", cellA.ID
		}
		require.NotEqual(t, firstID, otherID)
		require.Equal(t, sha256.Sum256([]byte(winDesktopBody)), wireHashes[len(wireHashes)-1], "forwarded body SHA-256 must match inbound bytes")

		// 2. Returning User 1 starts a 2nd new session -> MUST stay on firstKey (not steal pure-idle otherKey).
		w = postAsUser(h, group, 1, "u1-sess-2", "claude-cli/2.1.76 (external, claude-desktop)", winDesktopBody)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, firstKey, hitKeys[len(hitKeys)-1], "returning User 1 must stay on own Cell")

		// 3. Brand-new User 2 (macOS CLI) -> MUST route 100% to pure-idle otherKey.
		w = postAsUser(h, group, 2, "u2-sess-1", "claude-cli/2.1.76 (external, cli)", macCLIBody)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, otherKey, hitKeys[len(hitKeys)-1], "brand-new User 2 must route to pure-idle sibling Cell")
		require.Equal(t, sha256.Sum256([]byte(macCLIBody)), wireHashes[len(wireHashes)-1], "forwarded macOS body SHA-256 must match inbound bytes")

		// Now BOTH firstKey (windows+desktop, 1 user) and otherKey (macos+cli, 1 user) have recent activity (no pure-idle cells left).
		// 4. Brand-new User 3 (macOS CLI) -> prefers macOS otherKey over Windows firstKey.
		w = postAsUser(h, group, 3, "u3-sess-1", "claude-cli/2.1.76 (external, cli)", macCLIBody)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, otherKey, hitKeys[len(hitKeys)-1], "macOS request must prefer macOS Cell")

		// 5. Brand-new User 4 (Windows Desktop) -> prefers Windows Desktop firstKey over macOS otherKey.
		w = postAsUser(h, group, 4, "u4-sess-1", "claude-cli/2.1.76 (external, claude-desktop)", winDesktopBody)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, firstKey, hitKeys[len(hitKeys)-1], "Windows Desktop request must prefer Windows Desktop Cell")

		// 6. When otherID is at max_main_sessions (ErrCellBusy), brand-new User 5 (macOS) smoothly falls back to firstKey (200 OK, zero false rejection).
		seedMaxMainSessionsBusy(ledger, group.ID, otherID)
		w = postAsUser(h, group, 5, "u5-sess-1", "claude-cli/2.1.76 (external, cli)", macCLIBody)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, firstKey, hitKeys[len(hitKeys)-1], "busy Cell must gracefully fall back to sibling Cell with 200 OK")
	})

	t.Run("AC3+AC4: five_hour low-watermark balancing and strict cross-Priority primary/standby ordering", func(t *testing.T) {
		futureReset := time.Now().Add(2 * time.Hour).Format(time.RFC3339Nano)
		obs := time.Now().Add(-time.Minute).Format(time.RFC3339Nano)
		cellHigh := makeLoginAccount(961, 1, "cell-high-62", map[string]any{
			"quota_snapshot": map[string]any{
				"windows": []any{
					map[string]any{"kind": "five_hour", "utilization": 62.0, "freshness": "fresh", "observed_at": obs, "resets_at": futureReset},
				},
			},
		})
		cellLow := makeLoginAccount(962, 1, "cell-low-15", map[string]any{
			"quota_snapshot": map[string]any{
				"windows": []any{
					map[string]any{"kind": "five_hour", "utilization": 15.0, "freshness": "fresh", "observed_at": obs, "resets_at": futureReset},
				},
			},
		})
		cellStandby := makeLoginAccount(963, 10, "cell-standby-0", map[string]any{
			"quota_snapshot": map[string]any{
				"windows": []any{
					map[string]any{"kind": "five_hour", "utilization": 0.0, "freshness": "fresh", "observed_at": obs, "resets_at": futureReset},
				},
			},
		})
		ledger := newAdmittedMemLedger(t, group, cellStandby, cellHigh, cellLow)
		// Mark both Priority=1 cells as having 1 recent user while Standby (Priority=10) is pure idle (0 users).
		ledger.SeedSessionBinding(group.ID, 100, "u100-sess", cellHigh.ID)
		ledger.SeedSessionBinding(group.ID, 101, "u101-sess", cellLow.ID)

		var hitKeys []string
		var wireHashes [][32]byte
		h, _ := newCellRoutingTestHandler(t, group, []*service.Account{cellStandby, cellHigh, cellLow}, ledger, okReply(&hitKeys, &wireHashes))

		// New user must NOT jump to Priority=10 pure-idle standby; among Priority=1 peers, lower 5h utilization (15%) wins over 62%.
		w := postAsUser(h, group, 200, "u200-sess-1", "", `{"model":"claude-sonnet-5-5","max_tokens":64,"messages":[{"role":"user","content":"balance test"}]}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, "key-cell-low-15", hitKeys[len(hitKeys)-1], "Priority=1 low-utilization Cell (15%) must beat 62% and must never skip to Priority=10 standby")

		// Even if Priority=1 cellLow becomes busy, Priority=1 cellHigh (62%) STILL beats Priority=10 pure-idle standby!
		seedMaxMainSessionsBusy(ledger, group.ID, cellLow.ID)
		w = postAsUser(h, group, 201, "u201-sess-1", "", `{"model":"claude-sonnet-5-5","max_tokens":64,"messages":[{"role":"user","content":"primary before standby"}]}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, "key-cell-high-62", hitKeys[len(hitKeys)-1], "healthy Priority=1 Cell (62%) must still beat Priority=10 standby")

		// Only when ALL Priority=1 cells are busy/Sticky-only does Priority=10 standby activate.
		seedMaxMainSessionsBusy(ledger, group.ID, cellHigh.ID)
		w = postAsUser(h, group, 202, "u202-sess-1", "", `{"model":"claude-sonnet-5-5","max_tokens":64,"messages":[{"role":"user","content":"activate standby"}]}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, "key-cell-standby-0", hitKeys[len(hitKeys)-1], "Priority=10 standby must activate once all Priority=1 cells are unavailable")
	})
}
