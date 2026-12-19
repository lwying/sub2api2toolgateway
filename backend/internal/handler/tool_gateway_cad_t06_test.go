//go:build unit

package handler

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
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

// TestToolGatewayConcurrencyOneBoundSubScopeNoDeadlock verifies CAD-T06 §1.2 / §4(1):
// While a Concurrency=1 Cell has an active main turn holding its single Redis
// account concurrency slot, concurrent bound SubScope requests (subagent with
// X-Claude-Code-Agent-Id, auxiliary side request, /v1/messages/count_tokens) and
// mid-turn headerless /v1/messages/evaluate_safeguards sub-scope requests acquire
// ZERO extra Redis account concurrency slots and complete immediately without
// self-deadlocking on Concurrency=1.
func TestToolGatewayConcurrencyOneBoundSubScopeNoDeadlock(t *testing.T) {
	cfg := &config.Config{}
	group := &service.Group{
		ID:             910,
		Hydrated:       true,
		Platform:       service.PlatformAnthropic,
		Status:         service.StatusActive,
		RateMultiplier: 1,
	}
	account := &service.Account{
		ID:          911,
		Name:        "cell-c1",
		Platform:    service.PlatformAnthropic,
		Type:        service.AccountTypeAPIKey,
		Status:      service.StatusActive,
		Schedulable: true,
		Concurrency: 1,
		Credentials: map[string]any{
			"api_key":  "key-cell-c1",
			"base_url": "https://node.example:8443",
		},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"cell_id":           "cell-c1",
			"auth_mode":         "env",
			"max_scopes":        4,
			"max_main_sessions": 2,
		},
		AccountGroups: []service.AccountGroup{{AccountID: 911, GroupID: group.ID}},
	}

	concCache := newTrackingConcurrencyCache()
	slots := service.NewConcurrencyService(concCache)
	usage := &openAIWSUsageHandlerUsageLogRepoStub{created: make(chan *service.UsageLog, 16)}
	charges := &compatStreamUsageBillingRepo{}

	mainStarted := make(chan struct{})
	releaseMain := make(chan struct{})
	var safeguardCalls atomic.Int32
	var subagentCalls atomic.Int32
	var countCalls atomic.Int32

	ingress := nodeIngressStub{reply: func(r *http.Request) (*http.Response, error) {
		switch {
		case r.URL.Path == "/v1/messages/count_tokens":
			countCalls.Add(1)
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"input_tokens":42}`)),
			}, nil
		case r.URL.Path == "/v1/messages/evaluate_safeguards":
			safeguardCalls.Add(1)
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: http.Header{
					"Content-Type":          {"application/json"},
					"X-AGW-Segment-Outcome": {"accepted"},
					"X-AGW-Turn-Terminal":   {"true"},
					"X-AGW-Billable-Usage":  {`{"input_tokens":15,"output_tokens":5}`},
				},
				Body: io.NopCloser(strings.NewReader(`{"decision":"allow"}`)),
			}, nil
		case r.Header.Get("X-Claude-Code-Agent-Id") != "":
			subagentCalls.Add(1)
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: http.Header{
					"Content-Type":          {"application/json"},
					"X-AGW-Segment-Outcome": {"accepted"},
					"X-AGW-Turn-Terminal":   {"true"},
					"X-AGW-Billable-Usage":  {`{"input_tokens":25,"output_tokens":10}`},
				},
				Body: io.NopCloser(strings.NewReader(`{"id":"msg_sub","type":"message","role":"assistant","model":"claude-sonnet-4.5","content":[{"type":"text","text":"subagent ok"}],"stop_reason":"end_turn","usage":{"input_tokens":25,"output_tokens":10}}`)),
			}, nil
		default:
			pr, pw := io.Pipe()
			go func() {
				_, _ = fmt.Fprint(pw, "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_main\",\"model\":\"claude-sonnet-4.5\",\"usage\":{\"input_tokens\":50}}}\n\n")
				close(mainStarted)
				<-releaseMain
				_, _ = fmt.Fprint(pw, ": agw-billable-usage {\"input_tokens\":50,\"output_tokens\":12}\n\n")
				_, _ = fmt.Fprint(pw, "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"hello\"}}\n\n")
				_, _ = fmt.Fprint(pw, "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":12}}\n\n")
				_, _ = fmt.Fprint(pw, "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
				_ = pw.Close()
			}()
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: http.Header{
					"Content-Type":          {"text/event-stream"},
					"X-AGW-Segment-Outcome": {"accepted"},
				},
				Body: pr,
			}, nil
		}
	}}

	snap := service.NewSchedulerSnapshotService(&fakeSchedulerCache{accounts: []*service.Account{account}}, nil, nil, nil, nil)
	gw := service.NewGatewayService(nil, &fakeGroupRepo{group: group}, usage, charges, nil, nil, nil, &stickyWritebackCache{}, cfg, snap, slots, service.NewBillingService(cfg, nil), nil, nil, nil, ingress, &service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	gw.SetCellLedger(newAdmittedMemLedger(t, group, account))
	cache := service.NewBillingCacheService(newHandlerInflightCache(100), nil, nil, nil, nil, nil, cfg, nil)
	t.Cleanup(cache.Stop)

	h := &GatewayHandler{
		gatewayService:      gw,
		billingCacheService: cache,
		cfg:                 cfg,
		maxAccountSwitches:  1,
		concurrencyHelper:   NewConcurrencyHelper(slots, SSEPingFormatClaude, 0),
	}
	apiKey := &service.APIKey{ID: 912, UserID: 913, GroupID: &group.ID, Group: group, User: &service.User{ID: 913, Balance: 100}}

	const sessionID = "sess-c1-active"
	mainStreamBody := strings.Replace(cellRequest, `"max_tokens":64`, `"stream":true,"max_tokens":64`, 1)

	var mainWG sync.WaitGroup
	var mainRec *httptest.ResponseRecorder
	mainWG.Add(1)
	go func() {
		defer mainWG.Done()
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(mainStreamBody))
		c.Request.Header = http.Header{
			"Content-Type":             {"application/json"},
			"Anthropic-Version":        {"2023-06-01"},
			"X-Claude-Code-Session-Id": {sessionID},
		}
		c.Set(string(middleware.ContextKeyAPIKey), apiKey)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: apiKey.UserID, Concurrency: 8})
		h.Messages(c)
		mainRec = w
	}()

	select {
	case <-mainStarted:
	case <-time.After(3 * time.Second):
		close(releaseMain)
		t.Fatal("timed out waiting for main turn stream to start")
	}
	// Give finishAnthropicPassthrough / SegmentSink a moment to flush message_start and commit Accept().
	time.Sleep(30 * time.Millisecond)

	concCache.mu.Lock()
	activeWhileMainOpen := len(concCache.activeAccountSlots)
	acquiresBeforeChildren := concCache.accountAcquires
	concCache.mu.Unlock()
	require.Equal(t, 1, activeWhileMainOpen, "active main turn must occupy the single Concurrency=1 account slot")

	sendChild := func(path string, headers map[string]string, body string, isCount bool) *httptest.ResponseRecorder {
		ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
		defer cancel()
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)).WithContext(ctx)
		req.Header = http.Header{
			"Content-Type":      {"application/json"},
			"Anthropic-Version": {"2023-06-01"},
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		c.Request = req
		c.Set(string(middleware.ContextKeyAPIKey), apiKey)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: apiKey.UserID, Concurrency: 8})
		if isCount {
			h.CountTokens(c)
		} else {
			h.Messages(c)
		}
		return w
	}

	// 1. Bound SubScope with X-Claude-Code-Agent-Id on the active session.
	subRec := sendChild("/v1/messages", map[string]string{
		"X-Claude-Code-Session-Id": sessionID,
		"X-Claude-Code-Agent-Id":   "subagent-1",
	}, cellRequest, false)
	require.Equal(t, http.StatusOK, subRec.Code, "bound subagent SubScope must not deadlock: %s", subRec.Body.String())

	// 2. Bound CountTokens on the active session.
	cntRec := sendChild("/v1/messages/count_tokens", map[string]string{
		"X-Claude-Code-Session-Id": sessionID,
	}, cellRequest, true)
	require.Equal(t, http.StatusOK, cntRec.Code, "bound CountTokens must not deadlock: %s", cntRec.Body.String())

	// 3. Mid-turn headerless /v1/messages/evaluate_safeguards SubScope while Concurrency=1 is held.
	sgRec := sendChild("/v1/messages/evaluate_safeguards", nil, `{"model":"claude-sonnet-4.5","max_tokens":32,"messages":[{"role":"user","content":"check safety"}]}`, false)
	require.Equal(t, http.StatusOK, sgRec.Code, "mid-turn /v1/messages/evaluate_safeguards SubScope must not deadlock on Concurrency=1: %s", sgRec.Body.String())

	concCache.mu.Lock()
	acquiresAfterChildren := concCache.accountAcquires
	concCache.mu.Unlock()
	require.Equal(t, acquiresBeforeChildren, acquiresAfterChildren, "SubScope and CountTokens must acquire ZERO Redis account concurrency slots")

	close(releaseMain)
	mainWG.Wait()
	require.Equal(t, http.StatusOK, mainRec.Code)
	require.Equal(t, int32(1), subagentCalls.Load())
	require.Equal(t, int32(1), countCalls.Load())
	require.Equal(t, int32(1), safeguardCalls.Load())

	concCache.mu.Lock()
	finalActive := len(concCache.activeAccountSlots)
	concCache.mu.Unlock()
	require.Equal(t, 0, finalActive, "main turn slot must be released after stream completes")
}

// TestToolGatewayFailoverZeroForceCacheBillingLeak verifies CAD-T06 §1.3 / §4(2):
// When a fresh Cell request fails over from Cell A (503 refused_before_start) to
// Cell B (even when ForceCacheBilling is present in context or failover state),
// BillingReceipt NEVER applies ForceCacheBilling (0% rewrite of input_tokens into
// cache_read_input_tokens in both UsageLog and JSON body) while faithfully
// carrying speed="fast" ServiceTier metadata.
func TestToolGatewayFailoverZeroForceCacheBillingLeak(t *testing.T) {
	f, _, seen := newTwoCellFixture(t, cellAResp(http.StatusServiceUnavailable, map[string]string{
		"X-AGW-Segment-Outcome": "refused_before_start",
		"X-AGW-Operation-Id":    "op-cell-a-refused",
	}))

	// Override ingress so Cell B returns 10,000 input_tokens and 0 cache_read_input_tokens
	// on a fast-mode capable Opus 4.6 request.
	mk := func(id int64, name string, prio int) *service.Account {
		return &service.Account{
			ID: id, Name: name, Platform: service.PlatformAnthropic, Type: service.AccountTypeAPIKey,
			Status: service.StatusActive, Schedulable: true, Concurrency: 3, Priority: prio,
			Credentials:   map[string]any{"api_key": "key-" + name, "base_url": "https://node.example:8443"},
			Extra:         map[string]any{"tool_gateway_mode": true, "cell_id": name, "auth_mode": "env", "max_scopes": 12},
			AccountGroups: []service.AccountGroup{{AccountID: id, GroupID: 910}},
		}
	}
	a, b := mk(911, "cell-a", 1), mk(912, "cell-b", 2)
	ledger := newAdmittedMemLedger(t, f.key.Group, a, b)
	f.handler.gatewayService = service.NewGatewayService(
		nil,
		&fakeGroupRepo{group: f.key.Group},
		f.usage, f.charges, nil, nil, nil, &stickyWritebackCache{}, f.handler.cfg,
		service.NewSchedulerSnapshotService(&fakeSchedulerCache{accounts: []*service.Account{a, b}}, nil, nil, nil, nil),
		service.NewConcurrencyService(&fakeConcurrencyCache{}),
		service.NewBillingService(f.handler.cfg, nil),
		nil, nil, nil,
		nodeIngressStub{reply: func(r *http.Request) (*http.Response, error) {
			key := r.Header.Get("X-Api-Key")
			*seen = append(*seen, key)
			if key == "key-cell-a" {
				return cellAResp(http.StatusServiceUnavailable, map[string]string{
					"X-AGW-Segment-Outcome": "refused_before_start",
					"X-AGW-Operation-Id":    "op-cell-a-refused",
				})()
			}
			hdr := make(http.Header)
			hdr.Set("Content-Type", "application/json")
			hdr.Set("X-AGW-Operation-Id", "op-cell-b-ok")
			hdr.Set("X-AGW-Segment-Outcome", "accepted")
			hdr.Set("X-AGW-Turn-Terminal", "true")
			hdr.Set("X-AGW-Billable-Usage", `{"input_tokens":10000,"output_tokens":100,"cache_read_input_tokens":0,"cache_creation_input_tokens":0}`)
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     hdr,
				Body: io.NopCloser(strings.NewReader(
					`{"id":"msg_b","type":"message","role":"assistant","model":"claude-opus-5-5","content":[{"type":"text","text":"ok from cell-b"}],"stop_reason":"end_turn","usage":{"input_tokens":10000,"output_tokens":100,"cache_read_input_tokens":0,"speed":"fast"}}`,
				)),
			}, nil
		}},
		&service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
	)
	f.handler.gatewayService.SetCellLedger(ledger)

	reqBody := `{"model":"claude-opus-5-5","speed":"fast","max_tokens":64,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hello"}]}`
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	// Inject WithForceCacheBilling on context to prove Cell dataplane strictly ignores
	// ForceCacheBilling across failover and never leaks a 90% cache-read discount.
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(reqBody))
	req = req.WithContext(service.WithForceCacheBilling(req.Context()))
	req.Header = http.Header{
		"Content-Type":             {"application/json"},
		"Anthropic-Version":        {"2023-06-01"},
		"X-Claude-Code-Session-Id": {"failover-zero-fcb-session"},
	}
	c.Request = req
	c.Set(string(middleware.ContextKeyAPIKey), f.key)
	c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 4})

	f.handler.Messages(c)

	require.Equal(t, http.StatusOK, w.Code, "body=%s", w.Body.String())
	require.Equal(t, []string{"key-cell-a", "key-cell-b"}, *seen)
	require.Contains(t, w.Body.String(), `"input_tokens":10000`, "client JSON usage must never be rewritten by ForceCacheBilling")
	require.Contains(t, w.Body.String(), `"cache_read_input_tokens":0`)

	require.Len(t, f.usage.created, 1)
	row := <-f.usage.created
	require.Equal(t, 10000, row.InputTokens, "InputTokens must NOT be converted to CacheReadTokens after failover")
	require.Equal(t, 0, row.CacheReadTokens, "CacheReadTokens must remain 0 (zero 90% discount leak)")
	require.Equal(t, 100, row.OutputTokens)
	require.NotNil(t, row.ServiceTier, "speed=fast must populate ServiceTier on BillingReceipt")
	require.Equal(t, "fast", *row.ServiceTier)
}

// TestToolGatewayDisconnectDrainHoldsConcurrencySlotAndBillsMandatory verifies
// CAD-T06 §1.2 / §1.3 / §4(3):
// When a client disconnects mid-flight (canceling c.Request.Context() and
// triggering the bounded 90s post-disconnect drain), the Redis account
// concurrency slot MUST remain held until the drain finishes (never released
// 90s early by wrapReleaseOnDone(c.Request.Context())), and once the drained
// response settles (even with internal err == context.Canceled and a saturated
// drop-overflow UsageRecordWorkerPool), submitMandatoryUsageRecordTask MUST
// record the billable usage.
func TestToolGatewayDisconnectDrainHoldsConcurrencySlotAndBillsMandatory(t *testing.T) {
	cfg := &config.Config{}
	group := &service.Group{
		ID:             910,
		Hydrated:       true,
		Platform:       service.PlatformAnthropic,
		Status:         service.StatusActive,
		RateMultiplier: 1,
	}
	account := &service.Account{
		ID:          911,
		Name:        "cell-drain",
		Platform:    service.PlatformAnthropic,
		Type:        service.AccountTypeAPIKey,
		Status:      service.StatusActive,
		Schedulable: true,
		Concurrency: 1,
		Credentials: map[string]any{
			"api_key":  "key-cell-drain",
			"base_url": "https://node.example:8443",
		},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"cell_id":           "cell-drain",
			"auth_mode":         "env",
			"max_scopes":        2,
			"max_main_sessions": 2,
		},
		AccountGroups: []service.AccountGroup{{AccountID: 911, GroupID: group.ID}},
	}

	concCache := newTrackingConcurrencyCache()
	slots := service.NewConcurrencyService(concCache)
	usage := &openAIWSUsageHandlerUsageLogRepoStub{created: make(chan *service.UsageLog, 10)}
	charges := &compatStreamUsageBillingRepo{}

	// Saturate a drop-overflow UsageRecordWorkerPool so non-mandatory tasks drop.
	pool := service.NewUsageRecordWorkerPoolWithOptions(service.UsageRecordWorkerPoolOptions{
		WorkerCount:    1,
		QueueSize:      1,
		TaskTimeout:    time.Minute,
		OverflowPolicy: config.UsageRecordOverflowPolicyDrop,
	})
	t.Cleanup(pool.Stop)
	blockPool := make(chan struct{})
	defer close(blockPool)
	poolWorkerStarted := make(chan struct{})
	pool.Submit(func(context.Context) { close(poolWorkerStarted); <-blockPool })
	<-poolWorkerStarted
	pool.Submit(func(context.Context) { <-blockPool })

	onWire := make(chan struct{})
	allowFinishDrain := make(chan struct{})

	ingress := nodeIngressStub{reply: func(*http.Request) (*http.Response, error) {
		close(onWire)
		<-allowFinishDrain
		hdr := make(http.Header)
		hdr.Set("Content-Type", "application/json")
		hdr.Set("X-AGW-Operation-Id", "op-drain-1")
		hdr.Set("X-AGW-Segment-Outcome", "accepted")
		hdr.Set("X-AGW-Turn-Terminal", "true")
		hdr.Set("X-AGW-Billable-Usage", `{"input_tokens":320,"output_tokens":45}`)
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     hdr,
			Body: io.NopCloser(strings.NewReader(
				`{"id":"msg_drain","type":"message","role":"assistant","model":"claude-sonnet-4.5","content":[{"type":"text","text":"drained"}],"stop_reason":"end_turn","usage":{"input_tokens":320,"output_tokens":45}}`,
			)),
		}, nil
	}}

	snap := service.NewSchedulerSnapshotService(&fakeSchedulerCache{accounts: []*service.Account{account}}, nil, nil, nil, nil)
	gw := service.NewGatewayService(nil, &fakeGroupRepo{group: group}, usage, charges, nil, nil, nil, &stickyWritebackCache{}, cfg, snap, slots, service.NewBillingService(cfg, nil), nil, nil, nil, ingress, &service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	gw.SetCellLedger(newAdmittedMemLedger(t, group, account))
	cache := service.NewBillingCacheService(newHandlerInflightCache(100), nil, nil, nil, nil, nil, cfg, nil)
	t.Cleanup(cache.Stop)

	h := &GatewayHandler{
		gatewayService:        gw,
		billingCacheService:   cache,
		cfg:                   cfg,
		maxAccountSwitches:    1,
		concurrencyHelper:     NewConcurrencyHelper(slots, SSEPingFormatClaude, 0),
		usageRecordWorkerPool: pool,
	}
	apiKey := &service.APIKey{ID: 912, UserID: 913, GroupID: &group.ID, Group: group, User: &service.User{ID: 913, Balance: 100}}

	reqCtx, cancelClient := context.WithCancel(context.Background())
	defer cancelClient()

	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(cellRequest)).WithContext(reqCtx)
		req.Header = http.Header{
			"Content-Type":             {"application/json"},
			"Anthropic-Version":        {"2023-06-01"},
			"X-Claude-Code-Session-Id": {"drain-sess-1"},
		}
		c.Request = req
		c.Set(string(middleware.ContextKeyAPIKey), apiKey)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: apiKey.UserID, Concurrency: 4})
		h.Messages(c)
		done <- w
	}()

	<-onWire
	// Disconnect client while Node Ingress is still executing inside the 90s drain window.
	cancelClient()
	// Give any broken context.AfterFunc(c.Request.Context(), release) time to fire.
	time.Sleep(60 * time.Millisecond)

	concCache.mu.Lock()
	slotsDuringDrain := len(concCache.activeAccountSlots)
	concCache.mu.Unlock()

	// Complete the upstream Cell response during the post-disconnect drain.
	close(allowFinishDrain)
	<-done

	require.Equal(t, 1, slotsDuringDrain, "Redis account concurrency slot MUST remain held throughout the 90s post-disconnect drain")

	concCache.mu.Lock()
	slotsAfterSettle := len(concCache.activeAccountSlots)
	concCache.mu.Unlock()
	require.Equal(t, 0, slotsAfterSettle, "Redis account concurrency slot MUST be released after post-disconnect drain settlement")

	require.Len(t, usage.created, 1, "drained segment MUST bill via submitMandatoryUsageRecordTask even on client disconnect")
	row := <-usage.created
	require.Equal(t, 320, row.InputTokens)
	require.Equal(t, 45, row.OutputTokens)
	require.Len(t, charges.commands, 1)
}

type groupModeCountingLedger struct {
	*cellgateway.MemCellLedgerAdapter
	groupModeCalls atomic.Int32
}

func (l *groupModeCountingLedger) GroupMode(ctx context.Context, groupID int64, sessionID string) (cellgateway.GroupMode, error) {
	l.groupModeCalls.Add(1)
	return l.MemCellLedgerAdapter.GroupMode(ctx, groupID, sessionID)
}

// TestToolGatewayPreflightMemoizesGroupModeAndFailsClosedNonMessagesRoutes verifies
// CAD-T06 §1.1: router-mounted PreflightMiddleware memoizes GroupMode once in ctx
// across the entire request pipeline (cutting 3-4 queries per request down to 1),
// fails closed with 503 on non-Messages protocol routes targeting dedicated Cell
// groups, and leaves non-Cell ordinary groups completely untouched.
func TestToolGatewayPreflightMemoizesGroupModeAndFailsClosedNonMessagesRoutes(t *testing.T) {
	gin.SetMode(gin.TestMode)
	f := cellGateway(t, func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/v1/messages/count_tokens" {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"input_tokens":12}`)),
			}, nil
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header: http.Header{
				"Content-Type":          {"application/json"},
				"X-AGW-Segment-Outcome": {"accepted"},
			},
			Body: io.NopCloser(strings.NewReader(`{"id":"msg_pf","type":"message","role":"assistant","model":"claude-sonnet-4.5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":10,"output_tokens":5}}`)),
		}, nil
	})
	counting := &groupModeCountingLedger{MemCellLedgerAdapter: f.ledger}
	f.handler.SetCellGateway(cellgateway.New(f.handler.cfg, counting, nil))
	f.handler.gatewayService.SetCellLedger(counting)

	var nonMessagesHandlerReached atomic.Int32
	injectAuth := func(key *service.APIKey) gin.HandlerFunc {
		return func(c *gin.Context) {
			c.Set(string(middleware.ContextKeyAPIKey), key)
			c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: key.UserID, Concurrency: 4})
			c.Next()
		}
	}

	buildRouter := func(key *service.APIKey) *gin.Engine {
		r := gin.New()
		v1 := r.Group("/v1")
		v1.Use(injectAuth(key), f.handler.PreflightMiddleware())
		v1.POST("/messages", f.handler.Messages)
		v1.POST("/messages/count_tokens", f.handler.CountTokens)
		v1.POST("/responses", func(c *gin.Context) {
			nonMessagesHandlerReached.Add(1)
			c.JSON(http.StatusOK, gin.H{"ok": true})
		})
		v1.POST("/chat/completions", func(c *gin.Context) {
			nonMessagesHandlerReached.Add(1)
			c.JSON(http.StatusOK, gin.H{"ok": true})
		})
		return r
	}

	cellRouter := buildRouter(f.key)

	// 1. POST /v1/messages executes GroupMode ONCE across PreflightMiddleware + PreSelection + WaitStream + Turnstile.
	counting.groupModeCalls.Store(0)
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(cellRequest))
	req.Header = http.Header{
		"Content-Type":             {"application/json"},
		"Anthropic-Version":        {"2023-06-01"},
		"X-Claude-Code-Session-Id": {"preflight-sess-1"},
	}
	w := httptest.NewRecorder()
	cellRouter.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, int32(1), counting.groupModeCalls.Load(), "Preflight memoization must cut GroupMode queries down to 1 per request")

	// 2. POST /v1/messages/count_tokens executes GroupMode ONCE across PreflightMiddleware + Turnstile.
	counting.groupModeCalls.Store(0)
	req = httptest.NewRequest(http.MethodPost, "/v1/messages/count_tokens", strings.NewReader(cellRequest))
	req.Header = http.Header{
		"Content-Type":             {"application/json"},
		"Anthropic-Version":        {"2023-06-01"},
		"X-Claude-Code-Session-Id": {"preflight-sess-1"},
	}
	w = httptest.NewRecorder()
	cellRouter.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, int32(1), counting.groupModeCalls.Load(), "CountTokens must reuse memoized PreflightVerdict")

	// 3. Dedicated Cell group fails closed with 503 on non-Messages protocol routes before queuing/handler execution.
	for _, blockedPath := range []string{"/v1/responses", "/v1/chat/completions"} {
		counting.groupModeCalls.Store(0)
		req = httptest.NewRequest(http.MethodPost, blockedPath, strings.NewReader(`{"model":"gpt-5"}`))
		req.Header.Set("Content-Type", "application/json")
		w = httptest.NewRecorder()
		cellRouter.ServeHTTP(w, req)
		require.Equal(t, http.StatusServiceUnavailable, w.Code, "path=%s body=%s", blockedPath, w.Body.String())
		require.Zero(t, nonMessagesHandlerReached.Load(), "blocked protocol handler must never be entered on dedicated Cell group")
		require.Equal(t, int32(1), counting.groupModeCalls.Load())
	}

	// 4. Ordinary non-Cell group passes straight through PreflightMiddleware to /v1/responses without 503.
	ordGroupID := int64(999)
	ordGroup := &service.Group{ID: ordGroupID, Platform: service.PlatformOpenAI, Status: service.StatusActive}
	ordKey := &service.APIKey{ID: 998, UserID: 913, GroupID: &ordGroupID, Group: ordGroup, User: &service.User{ID: 913, Balance: 100}}
	ordRouter := buildRouter(ordKey)
	req = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"gpt-5"}`))
	req.Header.Set("Content-Type", "application/json")
	w = httptest.NewRecorder()
	ordRouter.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, int32(1), nonMessagesHandlerReached.Load())
}
