//go:build unit

package handler

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type trackingConcurrencyCache struct {
	fakeConcurrencyCache
	mu                 sync.Mutex
	activeAccountSlots map[string]struct{}
	activeUserSlots    map[string]struct{}
	accountAcquires    int
	accountReleases    int
	userAcquires       int
	userReleases       int
}

func newTrackingConcurrencyCache() *trackingConcurrencyCache {
	return &trackingConcurrencyCache{
		activeAccountSlots: make(map[string]struct{}),
		activeUserSlots:    make(map[string]struct{}),
	}
}

func (t *trackingConcurrencyCache) AcquireAccountSlot(_ context.Context, _ int64, maxConcurrency int, requestID string) (bool, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if maxConcurrency > 0 && len(t.activeAccountSlots) >= maxConcurrency {
		return false, nil
	}
	t.activeAccountSlots[requestID] = struct{}{}
	t.accountAcquires++
	return true, nil
}

func (t *trackingConcurrencyCache) ReleaseAccountSlot(_ context.Context, _ int64, requestID string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.activeAccountSlots, requestID)
	t.accountReleases++
	return nil
}

func (t *trackingConcurrencyCache) AcquireUserSlot(_ context.Context, _ int64, maxConcurrency int, requestID string) (bool, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if maxConcurrency > 0 && len(t.activeUserSlots) >= maxConcurrency {
		return false, nil
	}
	t.activeUserSlots[requestID] = struct{}{}
	t.userAcquires++
	return true, nil
}

func (t *trackingConcurrencyCache) ReleaseUserSlot(_ context.Context, _ int64, requestID string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.activeUserSlots, requestID)
	t.userReleases++
	return nil
}

type emptySettingRepoStub struct {
	service.SettingRepository
}

func (emptySettingRepoStub) GetMultiple(_ context.Context, _ []string) (map[string]string, error) {
	return map[string]string{}, nil
}

func (emptySettingRepoStub) GetValue(_ context.Context, _ string) (string, error) {
	return "", service.ErrSettingNotFound
}

func build39ToolsJSON() string {
	var b strings.Builder
	b.WriteByte('[')
	for i := 0; i < 39; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `{"name":"Tool%02d","description":"tool %d","input_schema":{"type":"object","properties":{"q":{"type":"string"}}}}`, i+1, i+1)
	}
	b.WriteByte(']')
	return b.String()
}

func TestToolGatewayCountTokensLoginLocalFallbackAndEnvPreservation(t *testing.T) {
	const countReqBody = `{"model":"claude-sonnet-5-5","system":[{"type":"text","text":"You are a helpful coding assistant."}],"messages":[{"role":"user","content":"Estimate the input tokens for this conversation."}]}`

	t.Run("login mode short-circuits locally before ingress with zero ops error and zero run holds", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			authMode string
		}{
			{"login auth_mode", "login"},
			{"default subscription empty auth_mode", ""},
		} {
			t.Run(tc.name, func(t *testing.T) {
				calls := 0
				f := cellGateway(t, func(r *http.Request) (*http.Response, error) {
					calls++
					return nil, fmt.Errorf("unexpected ingress call %s for login count_tokens", r.URL.Path)
				})
				if tc.authMode != "" {
					f.account.Extra["auth_mode"] = tc.authMode
				} else {
					delete(f.account.Extra, "auth_mode")
				}
				f.syncAccount()

				w := httptest.NewRecorder()
				c, _ := gin.CreateTestContext(w)
				c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages/count_tokens", strings.NewReader(countReqBody))
				c.Request.Header = http.Header{
					"Content-Type":             {"application/json"},
					"X-Claude-Code-Session-Id": {"sess-ct-login"},
					"Anthropic-Version":        {"2023-06-01"},
				}
				c.Set(string(middleware.ContextKeyAPIKey), f.key)
				c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 1})

				f.handler.CountTokens(c)

				require.Equal(t, 0, calls, "RBO-T04: subscription login count_tokens must short-circuit locally without dialing Node Ingress")
				require.Equal(t, http.StatusOK, w.Code, "body=%s", w.Body.String())
				var resp struct {
					InputTokens int `json:"input_tokens"`
				}
				require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
				require.Greater(t, resp.InputTokens, 0, "local estimate must return positive input_tokens")
				require.Empty(t, w.Header().Get("Retry-After"))
				require.Empty(t, w.Header().Get("X-Should-Retry"))
				require.Empty(t, c.GetString("ops_upstream_error_message"), "local short-circuit must not record ops upstream error")
				require.Equal(t, 0, c.GetInt("ops_upstream_error_status_code"), "local short-circuit must not record ops upstream status")
				require.Zero(t, f.ledger.TotalBindings(), "count_tokens short-circuit must not create 30d sticky binding")
				require.Zero(t, f.ledger.TotalActivePosts(), "short-circuit must not create run_posts")
				require.Zero(t, f.ledger.TotalActiveHolds(), "short-circuit must not create run_holds")
			})
		}
	})

	t.Run("env mode 503 preserves Retry-After and X-Should-Retry without local fallback", func(t *testing.T) {
		const payload = `{"type":"error","error":{"type":"api_error","message":"runtime_unavailable"}}`
		f := cellGateway(t, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Header: http.Header{
					"Content-Type":   {"application/json"},
					"Retry-After":    {"7"},
					"X-Should-Retry": {"true"},
				},
				Body: io.NopCloser(strings.NewReader(payload)),
			}, nil
		})
		f.account.Extra["auth_mode"] = "env"

		w := f.post("/v1/messages/count_tokens", countReqBody)
		require.Equal(t, http.StatusServiceUnavailable, w.Code)
		require.Contains(t, w.Body.String(), "Service temporarily unavailable")
		require.NotContains(t, w.Body.String(), "runtime_unavailable")
		require.Equal(t, "7", w.Header().Get("Retry-After"))
		require.Equal(t, "true", w.Header().Get("X-Should-Retry"))
	})

	t.Run("401 cell_key refusal on env mode and 400 validation errors never fall back locally", func(t *testing.T) {
		t.Run("env mode 401 cell_key refusal", func(t *testing.T) {
			f := cellGateway(t, func(*http.Request) (*http.Response, error) {
				hdr := make(http.Header)
				hdr.Set("Content-Type", "application/json")
				hdr.Set("X-AGW-Ingress-Auth-Refused", "cell_key")
				return &http.Response{
					StatusCode: http.StatusUnauthorized,
					Header:     hdr,
					Body:       io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"authentication_error","message":"bad key"}}`)),
				}, nil
			})
			f.account.Extra["auth_mode"] = "env"
			f.syncAccount()
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages/count_tokens", strings.NewReader(countReqBody))
			c.Request.Header = http.Header{"Content-Type": {"application/json"}, "X-Claude-Code-Session-Id": {"s3-session"}, "Anthropic-Version": {"2023-06-01"}}
			c.Set(string(middleware.ContextKeyAPIKey), f.key)
			c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 1})
			f.handler.CountTokens(c)
			require.Equal(t, http.StatusServiceUnavailable, w.Code)
			require.Contains(t, w.Body.String(), "Service temporarily unavailable")
			require.NotContains(t, w.Body.String(), "cell_route_unavailable")
			require.Equal(t, "cell_route_unavailable", c.GetString(service.OpsUpstreamErrorMessageKey))
		})

		t.Run("env mode 400 invalid_request_error from ingress", func(t *testing.T) {
			const payload = `{"type":"error","error":{"type":"invalid_request_error","message":"bad messages"}}`
			f := cellGateway(t, func(*http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusBadRequest,
					Header:     http.Header{"Content-Type": {"application/json"}},
					Body:       io.NopCloser(strings.NewReader(payload)),
				}, nil
			})
			f.account.Extra["auth_mode"] = "env"
			w := f.post("/v1/messages/count_tokens", countReqBody)
			require.Equal(t, http.StatusBadRequest, w.Code)
			require.Equal(t, payload, w.Body.String())
		})

		t.Run("login mode invalid payload rejected locally with 400 before short-circuit", func(t *testing.T) {
			calls := 0
			f := cellGateway(t, func(*http.Request) (*http.Response, error) {
				calls++
				return nil, fmt.Errorf("unexpected ingress call on invalid login count_tokens")
			})
			f.account.Extra["auth_mode"] = "login"
			f.syncAccount()
			w := f.post("/v1/messages/count_tokens", `{"model":"claude-sonnet-5-5"}`)
			require.Equal(t, http.StatusBadRequest, w.Code)
			require.Equal(t, 0, calls)
		})
	})
}

func TestToolGatewayInterceptWarmupAtomicCellRouteAndSlotRelease(t *testing.T) {
	tools39 := build39ToolsJSON()

	makeFixture := func(t *testing.T, interceptEnabled bool, upstreamCalls *int) (cellGatewayFixture, *cellgateway.MemCellLedgerAdapter, *trackingConcurrencyCache) {
		t.Helper()
		cfg := &config.Config{}
		group := &service.Group{ID: 910, Hydrated: true, Platform: service.PlatformAnthropic, Status: service.StatusActive, RateMultiplier: 1}
		account := &service.Account{
			ID: 911, Platform: service.PlatformAnthropic, Type: service.AccountTypeAPIKey,
			Status: service.StatusActive, Schedulable: true, Concurrency: 1,
			Credentials: map[string]any{
				"api_key":                   "dummy-cell-key",
				"base_url":                  "https://node.example:8443",
				"intercept_warmup_requests": interceptEnabled,
			},
			Extra:         map[string]any{"tool_gateway_mode": true, "cell_id": "cell-01", "auth_mode": "login"},
			AccountGroups: []service.AccountGroup{{AccountID: 911, GroupID: group.ID}},
		}
		snap := service.NewSchedulerSnapshotService(&fakeSchedulerCache{accounts: []*service.Account{account}}, nil, nil, nil, nil)
		usage := &openAIWSUsageHandlerUsageLogRepoStub{created: make(chan *service.UsageLog, 10)}
		charges := &compatStreamUsageBillingRepo{}
		concCache := newTrackingConcurrencyCache()
		slots := service.NewConcurrencyService(concCache)
		gw := service.NewGatewayService(nil, &fakeGroupRepo{group: group}, usage, charges, nil, nil, nil, &stickyWritebackCache{}, cfg, snap, slots, service.NewBillingService(cfg, nil), nil, nil, nil, nodeIngressStub{reply: func(*http.Request) (*http.Response, error) {
			*upstreamCalls++
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"id":"msg_upstream","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"real"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)),
			}, nil
		}}, &service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		ledger := newAdmittedMemLedger(t, group, account)
		gw.SetCellLedger(ledger)
		cache := service.NewBillingCacheService(newHandlerInflightCache(100), nil, nil, nil, nil, nil, cfg, nil)
		t.Cleanup(cache.Stop)
		f := cellGatewayFixture{
			handler: &GatewayHandler{
				gatewayService:      gw,
				billingCacheService: cache,
				settingService:      service.NewSettingService(emptySettingRepoStub{}, cfg),
				cfg:                 cfg,
				maxAccountSwitches:  1,
				concurrencyHelper:   NewConcurrencyHelper(slots, SSEPingFormatClaude, 0),
			},
			key:     &service.APIKey{ID: 912, UserID: 913, GroupID: &group.ID, Group: group, User: &service.User{ID: 913, Balance: 100}},
			usage:   usage,
			charges: charges,
			account: account,
			ledger:  ledger,
		}
		return f, ledger, concCache
	}

	send := func(f cellGatewayFixture, sessionID, ua, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body))
		c.Request.Header = http.Header{
			"Content-Type":      {"application/json"},
			"Anthropic-Version": {"2023-06-01"},
		}
		if sessionID != "" {
			c.Request.Header.Set("X-Claude-Code-Session-Id", sessionID)
		}
		if ua != "" {
			c.Request.Header.Set("User-Agent", ua)
		}
		c.Set(string(middleware.ContextKeyAPIKey), f.key)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 1})
		f.handler.Messages(c)
		return w
	}

	requestPayloads := func(stream bool) []struct {
		name           string
		ua             string
		body           string
		freshBody      string
		wantSubstring  string
		wantStopReason string
	} {
		streamVal := "false"
		if stream {
			streamVal = "true"
		}
		return []struct {
			name           string
			ua             string
			body           string
			freshBody      string
			wantSubstring  string
			wantStopReason string
		}{
			{
				name:           "warmup",
				body:           fmt.Sprintf(`{"model":"claude-sonnet-5-5","max_tokens":16,"stream":%s,"messages":[{"role":"user","content":[{"type":"text","text":"Warmup"}]}]}`, streamVal),
				freshBody:      fmt.Sprintf(`{"model":"claude-sonnet-5-5","max_tokens":16,"stream":%s,"messages":[{"role":"user","content":[{"type":"text","text":"Warmup"}]}]}`, streamVal),
				wantSubstring:  "Conversation",
				wantStopReason: "end_turn",
			},
			{
				name:           "auto_title",
				body:           fmt.Sprintf(`{"model":"claude-haiku-4-5-20251001","max_tokens":64,"stream":%s,"system":[{"type":"text","text":"Analyze if this message indicates a new conversation topic. If it does, extract a 2-3 word title."}],"messages":[{"role":"user","content":[{"type":"text","text":"hello world"}]}]}`, streamVal),
				freshBody:      fmt.Sprintf(`{"model":"claude-haiku-4-5-20251001","max_tokens":64,"stream":%s,"system":[{"type":"text","text":"Analyze if this message indicates a new conversation topic. If it does, extract a 2-3 word title."}],"messages":[{"role":"user","content":[{"type":"text","text":"hello world"}]}]}`, streamVal),
				wantSubstring:  "Conversation",
				wantStopReason: "end_turn",
			},
			{
				name:           "max_tokens_1_haiku_probe",
				ua:             "claude-cli/2.1.330 (external, cli)",
				body:           fmt.Sprintf(`{"model":"claude-haiku-4-5-20251001","max_tokens":1,"stream":%s,"messages":[{"role":"user","content":[{"type":"text","text":"hi"}]}]}`, streamVal),
				freshBody:      fmt.Sprintf(`{"model":"claude-haiku-4-5-20251001","max_tokens":1,"stream":%s,"messages":[{"role":"user","content":[{"type":"text","text":"hi"}]}]}`, streamVal),
				wantSubstring:  "#",
				wantStopReason: "max_tokens",
			},
			{
				name:           "suggestion_mode_39_tools",
				body:           fmt.Sprintf(`{"model":"claude-sonnet-5-5","max_tokens":128,"stream":%s,"system":"You are Claude Code.","tools":%s,"messages":[{"role":"user","content":"hello"},{"role":"assistant","content":[{"type":"text","text":"hi there"}]},{"role":"user","content":[{"type":"text","text":"[SUGGESTION MODE: Suggest what the user might naturally type next.]"}]}]}`, streamVal, tools39),
				freshBody:      fmt.Sprintf(`{"model":"claude-sonnet-5-5","max_tokens":128,"stream":%s,"system":"You are Claude Code.","tools":%s,"messages":[{"role":"user","content":[{"type":"text","text":"[SUGGESTION MODE: Suggest what the user might naturally type next.]"}]}]}`, streamVal, tools39),
				wantSubstring:  `""`,
				wantStopReason: "end_turn",
			},
		}
	}

	for _, stream := range []bool{false, true} {
		mode := "nonstream"
		if stream {
			mode = "stream"
		}
		for _, tc := range requestPayloads(stream) {
			t.Run(mode+"/"+tc.name+"/fresh_session", func(t *testing.T) {
				upstreamCalls := 0
				f, ledger, conc := makeFixture(t, true, &upstreamCalls)

				w := send(f, "fresh-sess-"+mode+"-"+tc.name, tc.ua, tc.freshBody)

				require.Equal(t, http.StatusOK, w.Code, "body=%s", w.Body.String())
				require.Equal(t, 0, upstreamCalls, "Node Ingress must receive 0 requests on local intercept")
				require.Contains(t, w.Body.String(), tc.wantSubstring)
				require.Contains(t, w.Body.String(), tc.wantStopReason)
				require.Zero(t, ledger.TotalBindings(), "fresh intercepted session must never create 30d sticky binding")
				require.Zero(t, ledger.TotalActivePosts(), "fresh intercepted session must leave 0 run_posts")
				require.Zero(t, ledger.TotalActiveHolds(), "fresh intercepted session must leave 0 run_holds")
				require.Zero(t, conc.accountAcquires, "warmup intercept runs before concurrency slot acquisition")
				require.Empty(t, conc.activeAccountSlots, "account concurrency slot must be clean")
				require.Empty(t, conc.activeUserSlots, "user concurrency slot must be released")
				require.Empty(t, f.usage.created, "local intercept must not record billable usage")
			})

			t.Run(mode+"/"+tc.name+"/bound_active_parent_hold_preserved", func(t *testing.T) {
				upstreamCalls := 0
				f, ledger, conc := makeFixture(t, true, &upstreamCalls)
				const sid = "bound-active-parent"
				ledger.SeedActiveParentHold(910, f.key.UserID, sid, f.account.ID, false)

				w := send(f, sid, tc.ua, tc.body)

				require.Equal(t, http.StatusOK, w.Code, "body=%s", w.Body.String())
				require.Equal(t, 0, upstreamCalls, "Node Ingress must receive 0 requests on local intercept")
				require.Contains(t, w.Body.String(), tc.wantSubstring)
				boundID, hasBind := ledger.InspectBinding(910, sid)
				require.True(t, hasBind)
				require.Equal(t, f.account.ID, boundID, "existing session binding must remain intact")
				require.Zero(t, ledger.TotalActivePosts(), "intercepted child request must leave 0 run_posts")
				exists, provisional, _, acceptedOrder, terminalSeen, _ := ledger.InspectHoldView(f.account.ID, sid)
				require.True(t, exists, "active parent run_hold must NOT be deleted when child request is intercepted")
				require.False(t, provisional)
				require.False(t, terminalSeen, "parent run_hold must remain non-terminal")
				require.Equal(t, int64(1), acceptedOrder, "parent acceptedOrder must remain intact")
				require.Zero(t, conc.accountAcquires)
				require.Empty(t, conc.activeAccountSlots)
				require.Empty(t, conc.activeUserSlots)
			})
		}
	}

	t.Run("five consecutive post-turn SUGGESTION MODE requests on bound idle session leave zero posts and zero holds", func(t *testing.T) {
		upstreamCalls := 0
		f, ledger, conc := makeFixture(t, true, &upstreamCalls)
		const sid = "bound-idle-after-turn1"
		ledger.SeedSessionBinding(910, f.key.UserID, sid, f.account.ID)
		body := fmt.Sprintf(`{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":%s,"messages":[{"role":"user","content":"hello"},{"role":"assistant","content":"world"},{"role":"user","content":[{"type":"text","text":"[SUGGESTION MODE: next prompt]"}]}]}`, tools39)

		for i := 0; i < 5; i++ {
			w := send(f, sid, "", body)
			require.Equal(t, http.StatusOK, w.Code)
		}
		require.Equal(t, 0, upstreamCalls)
		require.Zero(t, ledger.TotalActivePosts())
		require.Zero(t, ledger.TotalActiveHolds())
		require.Equal(t, 1, ledger.TotalBindings())
		boundID, ok := ledger.InspectBinding(910, sid)
		require.True(t, ok)
		require.Equal(t, f.account.ID, boundID)
		require.Zero(t, conc.accountAcquires)
		require.Empty(t, conc.activeAccountSlots)
		require.Empty(t, conc.activeUserSlots)
	})

	t.Run("disabled switch preserves 100% passthrough to Node Ingress", func(t *testing.T) {
		upstreamCalls := 0
		f, ledger, _ := makeFixture(t, false, &upstreamCalls)
		w := send(f, "fresh-warmup-disabled", "", `{"model":"claude-sonnet-5-5","max_tokens":16,"messages":[{"role":"user","content":[{"type":"text","text":"Warmup"}]}]}`)
		require.Equal(t, http.StatusOK, w.Code)
		require.Equal(t, 1, upstreamCalls)
		require.Contains(t, w.Body.String(), `"real"`)
		require.Zero(t, ledger.TotalActivePosts())
	})
}

func TestToolGatewayCacheTTLOverrideEndToEndRecordUsage(t *testing.T) {
	const billableJSON = `{"input_tokens":4,"output_tokens":492,"cache_read_input_tokens":50724,"cache_creation_input_tokens":11554,"cache_creation":{"ephemeral_5m_input_tokens":554,"ephemeral_1h_input_tokens":11000}}`
	const msgModel = "claude-sonnet-5-5"
	const msgReqNonStream = `{"model":"claude-sonnet-5-5","max_tokens":64,"stream":false,"messages":[{"role":"user","content":"hi"}]}`
	const msgReqStream = `{"model":"claude-sonnet-5-5","max_tokens":64,"stream":true,"messages":[{"role":"user","content":"hi"}]}`

	for _, tc := range []struct {
		name           string
		overrideEnable bool
		overrideTarget string
		want5m         int
		want1h         int
	}{
		{"disabled keeps raw 5m and 1h split", false, "", 554, 11000},
		{"enabled 5m merges 1h into 5m", true, "5m", 11554, 0},
		{"enabled 1h merges 5m into 1h", true, "1h", 0, 11554},
	} {
		t.Run("streaming_sse_comment/"+tc.name, func(t *testing.T) {
			f := cellGateway(t, func(*http.Request) (*http.Response, error) {
				sse := strings.Join([]string{
					`: agw-billable-usage ` + billableJSON,
					``,
					`event: message_start`,
					`data: {"type":"message_start","message":{"id":"msg_ttl_s","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":4,"output_tokens":492,"cache_read_input_tokens":50724,"cache_creation_input_tokens":11554,"cache_creation":{"ephemeral_5m_input_tokens":554,"ephemeral_1h_input_tokens":11000}}}}`,
					``,
					`event: message_delta`,
					`data: {"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":492}}`,
					``,
					`event: message_stop`,
					`data: {"type":"message_stop"}`,
					``,
					``,
				}, "\n")
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"text/event-stream"}},
					Body:       io.NopCloser(strings.NewReader(sse)),
				}, nil
			})
			f.account.Extra["cache_ttl_override_enabled"] = tc.overrideEnable
			if tc.overrideTarget != "" {
				f.account.Extra["cache_ttl_override_target"] = tc.overrideTarget
			}
			w := f.post("/v1/messages", msgReqStream)
			require.Equal(t, http.StatusOK, w.Code)
			require.Len(t, f.usage.created, 1)
			row := <-f.usage.created
			require.Equal(t, 11554, row.CacheCreationTokens)
			require.Equal(t, tc.want5m, row.CacheCreation5mTokens)
			require.Equal(t, tc.want1h, row.CacheCreation1hTokens)
		})

		t.Run("nonstreaming_header/"+tc.name, func(t *testing.T) {
			f := cellGateway(t, func(*http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header: http.Header{
						"Content-Type":         {"application/json"},
						"X-Agw-Billable-Usage": {billableJSON},
					},
					Body: io.NopCloser(strings.NewReader(`{"id":"msg_ttl_ns","type":"message","role":"assistant","model":"` + msgModel + `","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":4,"output_tokens":492,"cache_read_input_tokens":50724,"cache_creation_input_tokens":11554}}`)),
				}, nil
			})
			f.account.Extra["cache_ttl_override_enabled"] = tc.overrideEnable
			if tc.overrideTarget != "" {
				f.account.Extra["cache_ttl_override_target"] = tc.overrideTarget
			}
			w := f.post("/v1/messages", msgReqNonStream)
			require.Equal(t, http.StatusOK, w.Code)
			require.Len(t, f.usage.created, 1)
			row := <-f.usage.created
			require.Equal(t, 11554, row.CacheCreationTokens)
			require.Equal(t, tc.want5m, row.CacheCreation5mTokens)
			require.Equal(t, tc.want1h, row.CacheCreation1hTokens)
		})

		t.Run("non2xx_partial_header/"+tc.name, func(t *testing.T) {
			f := cellGateway(t, func(*http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusConflict,
					Header: http.Header{
						"Content-Type":         {"application/json"},
						"X-Agw-Billable-Usage": {billableJSON},
					},
					Body: io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"invalid_request_error","message":"turn_interrupted"}}`)),
				}, nil
			})
			f.account.Extra["cache_ttl_override_enabled"] = tc.overrideEnable
			if tc.overrideTarget != "" {
				f.account.Extra["cache_ttl_override_target"] = tc.overrideTarget
			}
			w := f.post("/v1/messages", msgReqNonStream)
			require.Equal(t, http.StatusConflict, w.Code)
			require.Len(t, f.usage.created, 1)
			row := <-f.usage.created
			require.Equal(t, 11554, row.CacheCreationTokens)
			require.Equal(t, tc.want5m, row.CacheCreation5mTokens)
			require.Equal(t, tc.want1h, row.CacheCreation1hTokens)
		})

		t.Run("aborted_stream_partial_sse_comment/"+tc.name, func(t *testing.T) {
			f := cellGateway(t, func(*http.Request) (*http.Response, error) {
				sse := strings.Join([]string{
					`event: message_start`,
					`data: {"type":"message_start","message":{"id":"msg_ttl_abort","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":0,"output_tokens":0}}}`,
					``,
					`: agw-billable-usage ` + billableJSON,
					``,
					`event: error`,
					`data: {"type":"error","error":{"type":"api_error","message":"turn_interrupted"}}`,
					``,
					``,
				}, "\n")
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"text/event-stream"}},
					Body:       io.NopCloser(strings.NewReader(sse)),
				}, nil
			})
			f.account.Extra["cache_ttl_override_enabled"] = tc.overrideEnable
			if tc.overrideTarget != "" {
				f.account.Extra["cache_ttl_override_target"] = tc.overrideTarget
			}
			w := f.post("/v1/messages", msgReqStream)
			require.Equal(t, http.StatusOK, w.Code)
			require.Len(t, f.usage.created, 1)
			row := <-f.usage.created
			require.Equal(t, 11554, row.CacheCreationTokens)
			require.Equal(t, tc.want5m, row.CacheCreation5mTokens)
			require.Equal(t, tc.want1h, row.CacheCreation1hTokens)
		})
	}

	t.Run("pre_header_client_disconnect_drains_and_applies_5m_override", func(t *testing.T) {
		dispatched := make(chan struct{})
		releaseCell := make(chan struct{})
		f := cellGateway(t, func(r *http.Request) (*http.Response, error) {
			close(dispatched)
			<-releaseCell
			if r.Context().Err() != nil {
				return nil, r.Context().Err()
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: http.Header{
					"Content-Type":         {"application/json"},
					"X-Agw-Billable-Usage": {billableJSON},
				},
				Body: io.NopCloser(strings.NewReader(`{"id":"msg_499_ttl","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":4,"output_tokens":492,"cache_read_input_tokens":50724,"cache_creation_input_tokens":11554}}`)),
			}, nil
		})
		f.account.Extra["cache_ttl_override_enabled"] = true
		f.account.Extra["cache_ttl_override_target"] = "5m"
		f.syncAccount()

		reqCtx, cancelReq := context.WithCancel(context.Background())
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(msgReqNonStream)).WithContext(reqCtx)
		c.Request.Header = http.Header{"Content-Type": {"application/json"}, "X-Claude-Code-Session-Id": {"s-499-ttl"}, "Anthropic-Version": {"2023-06-01"}}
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

		require.Len(t, f.usage.created, 1)
		row := <-f.usage.created
		require.Equal(t, 11554, row.CacheCreationTokens)
		require.Equal(t, 11554, row.CacheCreation5mTokens)
		require.Equal(t, 0, row.CacheCreation1hTokens)
	})
}
