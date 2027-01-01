//go:build unit

package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type plrT01LogCaptureSink struct {
	mu     sync.Mutex
	events []*logger.LogEvent
}

func (s *plrT01LogCaptureSink) WriteLogEvent(ev *logger.LogEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, ev)
}

func (s *plrT01LogCaptureSink) list() []*logger.LogEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*logger.LogEvent, len(s.events))
	copy(out, s.events)
	return out
}

func initPLRT01HandlerTestLogger(t *testing.T) *plrT01LogCaptureSink {
	t.Helper()
	require.NoError(t, logger.Init(logger.InitOptions{
		Level:       "info",
		Format:      "json",
		ServiceName: "sub2api",
		Environment: "test",
		Output:      logger.OutputOptions{ToStdout: false, ToFile: false},
	}))
	sink := &plrT01LogCaptureSink{}
	logger.SetSink(sink)
	t.Cleanup(func() { logger.SetSink(nil) })
	return sink
}

type plrT01StreamFlushRecorder struct {
	mu         sync.Mutex
	header     http.Header
	statusCode int
	buf        bytes.Buffer
	firstFlush chan struct{}
	flushOnce  sync.Once
}

func newPLRT01StreamFlushRecorder() *plrT01StreamFlushRecorder {
	return &plrT01StreamFlushRecorder{
		header:     make(http.Header),
		firstFlush: make(chan struct{}),
	}
}

func (r *plrT01StreamFlushRecorder) Header() http.Header { return r.header }
func (r *plrT01StreamFlushRecorder) WriteHeader(code int) {
	r.mu.Lock()
	if r.statusCode == 0 {
		r.statusCode = code
	}
	r.mu.Unlock()
}
func (r *plrT01StreamFlushRecorder) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.buf.Write(p)
}
func (r *plrT01StreamFlushRecorder) Flush() {
	r.flushOnce.Do(func() { close(r.firstFlush) })
}

func newPLRT01LongContextCellFixture(
	t *testing.T,
	reply func(*http.Request) (*http.Response, error),
	cacheTTLTarget string,
) (cellGatewayFixture, *cellgateway.Gateway) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	cfg := &config.Config{}
	pricingSvc := service.NewPricingService(cfg, nil)
	require.NoError(t, pricingSvc.Initialize())
	billingSvc := service.NewBillingService(cfg, pricingSvc)
	resolver := service.NewModelPricingResolver(nil, billingSvc)

	group := &service.Group{
		ID:                        920,
		Hydrated:                  true,
		Platform:                  service.PlatformAnthropic,
		Status:                    service.StatusActive,
		RateMultiplier:            1.0,
		LongContextPricingEnabled: true,
	}
	extra := map[string]any{
		"tool_gateway_mode": true,
		"cell_id":           "cell-plr-t01",
		"auth_mode":         "login",
		"max_scopes":        4,
		"max_main_sessions": 2,
	}
	if cacheTTLTarget != "" {
		extra["cache_ttl_override_enabled"] = true
		extra["cache_ttl_override_target"] = cacheTTLTarget
	}
	account := &service.Account{
		ID:          921,
		Platform:    service.PlatformAnthropic,
		Type:        service.AccountTypeAPIKey,
		Status:      service.StatusActive,
		Schedulable: true,
		Concurrency: 2,
		Credentials: map[string]any{"api_key": "dummy-cell-key", "base_url": "https://node.example:8443"},
		Extra:       extra,
		AccountGroups: []service.AccountGroup{{
			AccountID: 921,
			GroupID:   group.ID,
		}},
	}
	snap := service.NewSchedulerSnapshotService(&fakeSchedulerCache{accounts: []*service.Account{account}}, nil, nil, nil, nil)
	usage := &openAIWSUsageHandlerUsageLogRepoStub{created: make(chan *service.UsageLog, 10)}
	charges := &compatStreamUsageBillingRepo{}
	slots := service.NewConcurrencyService(&fakeConcurrencyCache{})
	gw := service.NewGatewayService(
		nil, &fakeGroupRepo{group: group}, usage, charges, nil, nil, nil,
		&stickyWritebackCache{}, cfg, snap, slots, billingSvc, nil, nil, nil,
		nodeIngressStub{reply}, &service.DeferredService{}, nil, nil, nil, nil,
		nil, nil, nil, resolver, nil, nil, nil,
	)
	ledger := newAdmittedMemLedger(t, group, account)
	cellGw := cellgateway.NewGateway(cfg, ledger, nil)
	gw.SetCellLedger(ledger)
	gw.SetCellGateway(cellGw)

	cache := service.NewBillingCacheService(newHandlerInflightCache(100), nil, nil, nil, nil, nil, cfg, nil)
	t.Cleanup(cache.Stop)
	h := &GatewayHandler{
		gatewayService:      gw,
		billingCacheService: cache,
		cfg:                 cfg,
		maxAccountSwitches:  1,
		concurrencyHelper:   NewConcurrencyHelper(slots, SSEPingFormatClaude, 0),
	}
	h.SetCellGateway(cellGw)

	return cellGatewayFixture{
		handler: h,
		key:     &service.APIKey{ID: 922, UserID: 923, GroupID: &group.ID, Group: group, User: &service.User{ID: 923, Balance: 100}},
		usage:   usage,
		charges: charges,
		account: account,
		ledger:  ledger,
	}, cellGw
}

func TestPLRT01_GatewaySeam_DisconnectDrainAndCallTiers(t *testing.T) {
	t.Run("stateful_bound_cell_disconnect_drain_timeout_zero_sse_fallback", func(t *testing.T) {
		sink := initPLRT01HandlerTestLogger(t)
		f, cellGw := newPLRT01LongContextCellFixture(t, func(r *http.Request) (*http.Response, error) {
			pr, pw := io.Pipe()
			go func() {
				defer pw.Close()
				_, _ = io.WriteString(pw, "event: message_start\n"+
					`data: {"type":"message_start","message":{"id":"msg_stall","type":"message","role":"assistant","model":"claude-haiku-5-5","content":[],"usage":{"input_tokens":15000,"output_tokens":1}}}`+"\n\n")
				<-r.Context().Done()
				_ = pw.CloseWithError(r.Context().Err())
			}()
			h := http.Header{
				"Content-Type":                   {"text/event-stream"},
				cellgateway.SegmentOutcomeHeader: {"accepted"},
				"X-Request-Id":                   {"req-bound-drain-1"},
			}
			return &http.Response{StatusCode: http.StatusOK, Header: h, Body: pr}, nil
		}, "")
		cellGw.SetDisconnectDrainAfterFuncForTest(func(_ time.Duration, onTimeout func()) func() {
			go onTimeout()
			return func() {}
		})

		reqCtx, cancelReq := context.WithCancel(context.Background())
		defer cancelReq()
		rec := newPLRT01StreamFlushRecorder()
		go func() {
			<-rec.firstFlush
			cancelReq()
		}()

		const fullSessionID = "sess-plr01-http-bound"
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(
			`{"model":"claude-haiku-5-5","stream":true,"max_tokens":128,"tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"long task"}]}`,
		)).WithContext(reqCtx)
		c.Request.Header = http.Header{
			"Content-Type":                      {"application/json"},
			cellgateway.ClaudeCodeSessionHeader: {fullSessionID},
			"Anthropic-Version":                 {"2023-06-01"},
		}
		c.Set(string(middleware.ContextKeyAPIKey), f.key)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 2})

		f.handler.Messages(c)

		require.Empty(t, f.charges.commands, "stateful bound Cell disconnect drain timeout must emit ZERO BillingSourceSSEFallback charges")
		select {
		case anchor := <-f.usage.created:
			require.Equal(t, f.key.UserID, anchor.UserID)
			require.Equal(t, f.key.ID, anchor.APIKeyID)
			require.Equal(t, f.account.ID, anchor.AccountID)
			require.NotNil(t, anchor.GroupID)
			require.Equal(t, *f.key.GroupID, *anchor.GroupID)
			require.NotNil(t, anchor.SessionID)
			require.Equal(t, fullSessionID, *anchor.SessionID)
			require.Zero(t, anchor.InputTokens)
			require.Zero(t, anchor.OutputTokens)
			require.Zero(t, anchor.CacheReadTokens)
			require.Zero(t, anchor.CacheCreationTokens)
			require.Zero(t, anchor.ActualCost)
			require.Zero(t, anchor.TotalCost)
			require.Equal(t, service.BillingTypeBalance, anchor.BillingType)
		default:
			t.Fatal("expected 0-token deferred-carryover attribution anchor row in usage_logs")
		}
		require.Empty(t, f.usage.created, "must write exactly one 0-token anchor row and no second usage row")

		var billingEv *logger.LogEvent
		for _, ev := range sink.list() {
			if ev != nil && ev.Component == "toolgateway.billing" && ev.Message == "toolgateway billing settled" {
				billingEv = ev
				break
			}
		}
		require.NotNil(t, billingEv, "expected structured toolgateway.billing deferred_carryover log")
		require.Equal(t, cellgateway.BillingSourceDeferredCarryover, billingEv.Fields["billing_source"])
		require.Equal(t, true, billingEv.Fields["zero_billable"])
		require.EqualValues(t, 0, billingEv.Fields["billed_input_tokens"])
		require.EqualValues(t, 0, billingEv.Fields["billed_output_tokens"])
		require.EqualValues(t, 15000, billingEv.Fields["raw_input_tokens"])
		require.Equal(t, "sess-plr", billingEv.Fields["session_id_prefix"])
		encoded, err := json.Marshal(billingEv.Fields)
		require.NoError(t, err)
		require.NotContains(t, string(encoded), fullSessionID)

		exists, provisional, _, _, terminalSeen, toolWait := f.ledger.InspectHoldView(f.account.ID, fullSessionID)
		require.True(t, exists)
		require.False(t, provisional)
		require.True(t, terminalSeen)
		require.False(t, toolWait)
	})

	t.Run("stateless_agw_side_disconnect_drain_timeout_keeps_sse_fallback", func(t *testing.T) {
		f, cellGw := newPLRT01LongContextCellFixture(t, func(r *http.Request) (*http.Response, error) {
			pr, pw := io.Pipe()
			go func() {
				defer pw.Close()
				_, _ = io.WriteString(pw, "event: message_start\n"+
					`data: {"type":"message_start","message":{"id":"msg_side_stall","type":"message","role":"assistant","model":"claude-haiku-5-5","content":[],"usage":{"input_tokens":12000,"output_tokens":1}}}`+"\n\n")
				<-r.Context().Done()
				_ = pw.CloseWithError(r.Context().Err())
			}()
			h := http.Header{
				"Content-Type":                   {"text/event-stream"},
				cellgateway.SegmentOutcomeHeader: {"accepted"},
				"X-Request-Id":                   {"req-side-drain-1"},
			}
			return &http.Response{StatusCode: http.StatusOK, Header: h, Body: pr}, nil
		}, "")
		cellGw.SetDisconnectDrainAfterFuncForTest(func(_ time.Duration, onTimeout func()) func() {
			go onTimeout()
			return func() {}
		})

		reqCtx, cancelReq := context.WithCancel(context.Background())
		defer cancelReq()
		rec := newPLRT01StreamFlushRecorder()
		go func() {
			<-rec.firstFlush
			cancelReq()
		}()

		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(
			`{"model":"claude-haiku-5-5","stream":true,"max_tokens":64,"messages":[{"role":"user","content":"title"}]}`,
		)).WithContext(reqCtx)
		c.Request.Header = http.Header{
			"Content-Type":      {"application/json"},
			"Anthropic-Version": {"2023-06-01"},
		}
		c.Set(string(middleware.ContextKeyAPIKey), f.key)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 2})

		f.handler.Messages(c)

		require.Len(t, f.charges.commands, 1, "stateless agw-side-* stream MUST keep BillingSourceSSEFallback")
		row := <-f.usage.created
		require.Equal(t, 12000, row.InputTokens)
	})

	t.Run("live_agw_billable_call_tiers_and_cache_ttl_override_on_long_context_group", func(t *testing.T) {
		// 2 buckets with mixed 5m/1h cache creation; account overrides cache TTL to 5m.
		// Bucket 1 (max_total_input=100000 <= 100k -> 1x): in=2000, out=1500, cr=190000, cw=10000 (orig 5m=4000, 1h=6000 -> overridden 5m=10000, 1h=0)
		// Bucket 2 (max_total_input=125000 >  100k -> 5x): in=1000, out=1000, cr=120000, cw=5000  (orig 5m=0,    1h=5000 -> overridden 5m=5000,  1h=0)
		sse := strings.Join([]string{
			`event: message_start`,
			`data: {"type":"message_start","message":{"id":"msg_tiers","type":"message","role":"assistant","model":"claude-haiku-5-5","content":[],"usage":{"input_tokens":100,"output_tokens":1}}}`,
			``,
			`: agw-billable-usage {"input_tokens":3000,"output_tokens":2500,"cache_read_input_tokens":310000,"cache_creation_input_tokens":15000,"cache_creation":{"ephemeral_5m_input_tokens":4000,"ephemeral_1h_input_tokens":11000},"call_count":4,"max_call_input_tokens":125000,"call_tiers":[{"max_total_input":100000,"input_tokens":2000,"output_tokens":1500,"cache_read_input_tokens":190000,"cache_creation_input_tokens":10000,"cache_creation_5m_tokens":4000,"cache_creation_1h_tokens":6000},{"max_total_input":125000,"input_tokens":1000,"output_tokens":1000,"cache_read_input_tokens":120000,"cache_creation_input_tokens":5000,"cache_creation_5m_tokens":0,"cache_creation_1h_tokens":5000}]}`,
			``,
			`event: message_delta`,
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":25}}`,
			``,
			`event: message_stop`,
			`data: {"type":"message_stop"}`,
			``,
		}, "\n")

		f, _ := newPLRT01LongContextCellFixture(t, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: http.Header{
					"Content-Type":                   {"text/event-stream"},
					cellgateway.SegmentOutcomeHeader: {"accepted"},
					"X-Request-Id":                   {"req-tiers-live-1"},
				},
				Body: io.NopCloser(strings.NewReader(sse)),
			}, nil
		}, "5m")

		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(
			`{"model":"claude-haiku-5-5","stream":true,"max_tokens":128,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"go"}]}`,
		))
		c.Request.Header = http.Header{
			"Content-Type":                      {"application/json"},
			cellgateway.ClaudeCodeSessionHeader: {"sess-plr01-live-tiers"},
			"Anthropic-Version":                 {"2023-06-01"},
		}
		c.Set(string(middleware.ContextKeyAPIKey), f.key)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 2})

		f.handler.Messages(c)
		require.Equal(t, http.StatusOK, w.Code)
		require.Len(t, f.charges.commands, 1)
		row := <-f.usage.created

		// Expected: both buckets use 5m rate ($0.125/M = 0.125e-6) after ApplyCacheTTLOverride("5m").
		bucket1 := 2000*0.1e-6 + 1500*0.5e-6 + 190000*0.01e-6 + 10000*0.125e-6
		bucket2 := 5.0 * (1000*0.1e-6 + 1000*0.5e-6 + 120000*0.01e-6 + 5000*0.125e-6)
		wantCost := bucket1 + bucket2
		require.True(t, row.CacheTTLOverridden)
		require.True(t, row.LongContextBillingApplied)
		require.Equal(t, 15000, row.CacheCreation5mTokens)
		require.Equal(t, 0, row.CacheCreation1hTokens)
		require.InDelta(t, wantCost, row.ActualCost, 1e-12)
		require.InDelta(t, wantCost, f.charges.commands[0].BalanceCost, 1e-12)
	})

	t.Run("live_agw_billable_haiku_5x30k_and_legacy_unsplit_vs_single_call", func(t *testing.T) {
		for _, tc := range []struct {
			name            string
			billableJSON    string
			wantLongContext bool
			wantMult        float64
		}{
			{
				name:            "5x30k_with_call_tiers_bills_1x",
				billableJSON:    `{"input_tokens":5000,"output_tokens":1000,"cache_read_input_tokens":145000,"call_count":5,"max_call_input_tokens":30000,"call_tiers":[{"max_total_input":30000,"input_tokens":5000,"output_tokens":1000,"cache_read_input_tokens":145000}]}`,
				wantLongContext: false,
				wantMult:        1.0,
			},
			{
				name:            "legacy_unsplit_call_count_0_exempts_aggregate_5x",
				billableJSON:    `{"input_tokens":5000,"output_tokens":1000,"cache_read_input_tokens":145000}`,
				wantLongContext: false,
				wantMult:        1.0,
			},
			{
				name:            "explicit_single_call_count_1_applies_5x",
				billableJSON:    `{"input_tokens":5000,"output_tokens":1000,"cache_read_input_tokens":145000,"call_count":1}`,
				wantLongContext: true,
				wantMult:        5.0,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				sse := strings.Join([]string{
					`event: message_start`,
					`data: {"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","model":"claude-haiku-5-5","content":[],"usage":{"input_tokens":10,"output_tokens":1}}}`,
					``,
					`: agw-billable-usage ` + tc.billableJSON,
					``,
					`event: message_delta`,
					`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":10}}`,
					``,
					`event: message_stop`,
					`data: {"type":"message_stop"}`,
					``,
				}, "\n")
				f, _ := newPLRT01LongContextCellFixture(t, func(*http.Request) (*http.Response, error) {
					return &http.Response{
						StatusCode: http.StatusOK,
						Header: http.Header{
							"Content-Type":                   {"text/event-stream"},
							cellgateway.SegmentOutcomeHeader: {"accepted"},
							"X-Request-Id":                   {"req-" + tc.name},
						},
						Body: io.NopCloser(strings.NewReader(sse)),
					}, nil
				}, "")

				w := httptest.NewRecorder()
				c, _ := gin.CreateTestContext(w)
				c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(
					`{"model":"claude-haiku-5-5","stream":true,"max_tokens":128,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"go"}]}`,
				))
				c.Request.Header = http.Header{
					"Content-Type":                      {"application/json"},
					cellgateway.ClaudeCodeSessionHeader: {"sess-" + tc.name},
					"Anthropic-Version":                 {"2023-06-01"},
				}
				c.Set(string(middleware.ContextKeyAPIKey), f.key)
				c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 2})

				f.handler.Messages(c)
				require.Equal(t, http.StatusOK, w.Code)
				require.Len(t, f.charges.commands, 1)
				row := <-f.usage.created

				base1x := 5000*0.1e-6 + 1000*0.5e-6 + 145000*0.01e-6
				require.Equal(t, tc.wantLongContext, row.LongContextBillingApplied)
				require.InDelta(t, base1x*tc.wantMult, row.ActualCost, 1e-12)
			})
		}
	})

	t.Run("non_toolgateway_direct_account_disconnect_keeps_partial_sse_billing", func(t *testing.T) {
		gin.SetMode(gin.TestMode)
		cfg := &config.Config{}
		pricingSvc := service.NewPricingService(cfg, nil)
		require.NoError(t, pricingSvc.Initialize())
		billingSvc := service.NewBillingService(cfg, pricingSvc)
		resolver := service.NewModelPricingResolver(nil, billingSvc)

		group := &service.Group{
			ID:             930,
			Hydrated:       true,
			Platform:       service.PlatformAnthropic,
			Status:         service.StatusActive,
			RateMultiplier: 1.0,
		}
		directAcc := &service.Account{
			ID:          931,
			Platform:    service.PlatformAnthropic,
			Type:        service.AccountTypeAPIKey,
			Status:      service.StatusActive,
			Schedulable: true,
			Concurrency: 2,
			Credentials: map[string]any{"api_key": "sk-ant-direct", "base_url": "https://api.anthropic.com"},
			Extra:       map[string]any{}, // NOT tool_gateway_mode
			AccountGroups: []service.AccountGroup{{
				AccountID: 931,
				GroupID:   group.ID,
			}},
		}
		snap := service.NewSchedulerSnapshotService(&fakeSchedulerCache{accounts: []*service.Account{directAcc}}, nil, nil, nil, nil)
		usage := &openAIWSUsageHandlerUsageLogRepoStub{created: make(chan *service.UsageLog, 10)}
		charges := &compatStreamUsageBillingRepo{}
		slots := service.NewConcurrencyService(&fakeConcurrencyCache{})
		reqCtx, cancelReq := context.WithCancel(context.Background())
		defer cancelReq()
		rec := newPLRT01StreamFlushRecorder()
		go func() {
			<-rec.firstFlush
			cancelReq()
		}()

		gw := service.NewGatewayService(
			nil, &fakeGroupRepo{group: group}, usage, charges, nil, nil, nil,
			&stickyWritebackCache{}, cfg, snap, slots, billingSvc, nil, nil, nil,
			nodeIngressStub{reply: func(_ *http.Request) (*http.Response, error) {
				pr, pw := io.Pipe()
				go func() {
					defer pw.Close()
					_, _ = io.WriteString(pw, "event: message_start\n"+
						`data: {"type":"message_start","message":{"id":"msg_direct","type":"message","role":"assistant","model":"claude-haiku-5-5","content":[],"usage":{"input_tokens":8000,"output_tokens":1}}}`+"\n\n")
					<-reqCtx.Done()
					_ = pw.CloseWithError(context.DeadlineExceeded)
				}()
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"text/event-stream"}, "Request-Id": {"req-direct-disconnect-1"}},
					Body:       pr,
				}, nil
			}},
			&service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil, resolver, nil, nil, nil,
		)
		// Empty ordinary ledger so Turnstile declines handling (non-ToolGateway direct path).
		ordinaryLedger := cellgateway.NewMemCellLedgerAdapter()
		gw.SetCellLedger(ordinaryLedger)
		cellGw := cellgateway.NewGateway(cfg, ordinaryLedger, nil)
		gw.SetCellGateway(cellGw)

		cache := service.NewBillingCacheService(newHandlerInflightCache(100), nil, nil, nil, nil, nil, cfg, nil)
		t.Cleanup(cache.Stop)
		h := &GatewayHandler{
			gatewayService:      gw,
			billingCacheService: cache,
			cfg:                 cfg,
			maxAccountSwitches:  1,
			concurrencyHelper:   NewConcurrencyHelper(slots, SSEPingFormatClaude, 0),
		}
		h.SetCellGateway(cellGw)

		apiKey := &service.APIKey{ID: 932, UserID: 933, GroupID: &group.ID, Group: group, User: &service.User{ID: 933, Balance: 100}}
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(
			`{"model":"claude-haiku-5-5","stream":true,"max_tokens":64,"messages":[{"role":"user","content":"hello"}]}`,
		)).WithContext(reqCtx)
		c.Request.Header = http.Header{"Content-Type": {"application/json"}, "Anthropic-Version": {"2023-06-01"}}
		c.Set(string(middleware.ContextKeyAPIKey), apiKey)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: apiKey.UserID, Concurrency: 2})

		h.Messages(c)

		require.Len(t, charges.commands, 1, "non-ToolGateway direct account MUST keep partial SSE billing on disconnect")
		row := <-usage.created
		require.Equal(t, 8000, row.InputTokens)
	})
}
