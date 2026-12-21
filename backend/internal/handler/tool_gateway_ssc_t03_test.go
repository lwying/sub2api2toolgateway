//go:build unit

package handler

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func newSSCT03Fixture(
	t *testing.T,
	pricingJSON string,
	reply func(*http.Request) (*http.Response, error),
) cellGatewayFixture {
	t.Helper()
	gin.SetMode(gin.TestMode)

	cfg := &config.Config{}
	var pricingSvc *service.PricingService
	if pricingJSON != "" {
		dir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(dir, "model_pricing.json"), []byte(pricingJSON), 0o600))
		cfg.Pricing.DataDir = dir
		cfg.Pricing.UpdateIntervalHours = 100000
		cfg.Default.RateMultiplier = 1
		pricingSvc = service.NewPricingService(cfg, nil)
		require.NoError(t, pricingSvc.Initialize())
	}

	group := &service.Group{
		ID:             910,
		Hydrated:       true,
		Platform:       service.PlatformAnthropic,
		Status:         service.StatusActive,
		RateMultiplier: 1,
	}
	account := &service.Account{
		ID:          911,
		Name:        "cell-ssc-t03",
		Platform:    service.PlatformAnthropic,
		Type:        service.AccountTypeAPIKey,
		Status:      service.StatusActive,
		Schedulable: true,
		Concurrency: 4,
		Credentials: map[string]any{
			"api_key":  "key-cell-ssc-t03",
			"base_url": "https://node.example:8443",
		},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"cell_id":           "cell-ssc-t03",
			"auth_mode":         "env",
			"max_scopes":        8,
			"max_main_sessions": 4,
		},
		AccountGroups: []service.AccountGroup{{AccountID: 911, GroupID: group.ID}},
	}
	snap := service.NewSchedulerSnapshotService(&fakeSchedulerCache{accounts: []*service.Account{account}}, nil, nil, nil, nil)
	usage := &openAIWSUsageHandlerUsageLogRepoStub{created: make(chan *service.UsageLog, 16)}
	charges := &compatStreamUsageBillingRepo{}
	slots := service.NewConcurrencyService(&fakeConcurrencyCache{})
	gw := service.NewGatewayService(
		nil,
		&fakeGroupRepo{group: group},
		usage,
		charges,
		nil,
		nil,
		nil,
		&stickyWritebackCache{},
		cfg,
		snap,
		slots,
		service.NewBillingService(cfg, pricingSvc),
		nil,
		nil,
		nil,
		nodeIngressStub{reply: reply},
		&service.DeferredService{},
		nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
	)
	ledger := newAdmittedMemLedger(t, group, account)
	gw.SetCellLedger(ledger)
	cache := service.NewBillingCacheService(newHandlerInflightCache(100), nil, nil, nil, nil, nil, cfg, nil)
	t.Cleanup(cache.Stop)

	return cellGatewayFixture{
		handler: &GatewayHandler{
			gatewayService:      gw,
			billingCacheService: cache,
			cfg:                 cfg,
			maxAccountSwitches:  1,
			concurrencyHelper:   NewConcurrencyHelper(slots, SSEPingFormatClaude, 0),
		},
		key: &service.APIKey{
			ID:      912,
			UserID:  913,
			GroupID: &group.ID,
			Group:   group,
			User:    &service.User{ID: 913, Balance: 100},
		},
		usage:   usage,
		charges: charges,
		account: account,
		ledger:  ledger,
	}
}

func canonicalHeaders(kv map[string]string) http.Header {
	h := make(http.Header, len(kv))
	for k, v := range kv {
		h.Set(k, v)
	}
	return h
}

func sendSSCT03Messages(
	f cellGatewayFixture,
	headers map[string]string,
	body string,
	forceCacheBilling bool,
) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body))
	if forceCacheBilling {
		req = req.WithContext(service.WithForceCacheBilling(req.Context()))
	}
	req.Header = canonicalHeaders(headers)
	if req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if req.Header.Get("Anthropic-Version") == "" {
		req.Header.Set("Anthropic-Version", "2023-06-01")
	}
	c.Request = req
	c.Set(string(middleware.ContextKeyAPIKey), f.key)
	c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 4})
	f.handler.Messages(c)
	return w
}

func assertNoAGWLeaks(t *testing.T, w *httptest.ResponseRecorder) {
	t.Helper()
	for k := range w.Header() {
		require.False(t, strings.HasPrefix(strings.ToLower(k), "x-agw-"), "leaked internal header %q", k)
	}
	body := w.Body.String()
	require.NotContains(t, body, ": agw-turn-terminal")
	require.NotContains(t, body, ": agw-billable-usage")
	require.NotContains(t, body, ": agw-")
	require.NotContains(t, body, "\n\n\n", "stripped internal SSE comments must not leave extra blank separator lines")
}

// TestToolGatewaySSCT03SubScopeTurnTerminalReleasesFenceAndPreservesParentHold verifies
// SSC-T03 Seam 3 dual-channel SubScope turn-terminal signal recognition (streaming SSE
// `: agw-turn-terminal true` and non-streaming `X-AGW-Turn-Terminal: true`), immediate
// SubScope fence/hold release, strict parent hold + 30d binding preservation, outbound
// sanitization, and fail-closed guardrails.
func TestToolGatewaySSCT03SubScopeTurnTerminalReleasesFenceAndPreservesParentHold(t *testing.T) {
	const subagentStreamReq = `{"model":"claude-sonnet-5-5","max_tokens":64,"stream":true,"tools":[{"name":"SubagentHandback","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"explore repository"}]}`
	const subagentJSONReq = `{"model":"claude-sonnet-5-5","max_tokens":64,"stream":false,"tools":[{"name":"SubagentHandback","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"explore repository"}]}`

	t.Run("streaming_sse_subscope_tool_use_with_agw_turn_terminal_trailer_while_parent_idle", func(t *testing.T) {
		const sessID = "sess-ssc-t03-stream-idle"
		f := newSSCT03Fixture(t, "", func(*http.Request) (*http.Response, error) {
			sse := strings.Join([]string{
				`event: message_start`,
				`data: {"type":"message_start","message":{"id":"msg_sub_1","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[],"stop_reason":null,"usage":{"input_tokens":0,"output_tokens":0}}}`,
				``,
				`event: content_block_start`,
				`data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_hb_1","name":"SubagentHandback","input":{}}}`,
				``,
				`event: message_delta`,
				`data: {"type":"message_delta","delta":{"stop_reason":"tool_use","stop_sequence":null},"usage":{"output_tokens":25}}`,
				``,
				`event: message_stop`,
				`data: {"type":"message_stop"}`,
				``,
				`: agw-billable-usage {"input_tokens":80,"output_tokens":25,"cache_read_input_tokens":1200,"cache_creation_input_tokens":0}`,
				``,
				`: agw-turn-terminal true`,
				``,
				``,
			}, "\n")
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: canonicalHeaders(map[string]string{
					"Content-Type":          "text/event-stream",
					"X-AGW-Segment-Outcome": "accepted",
					"X-AGW-Operation-Id":    "op-sub-stream-1",
				}),
				Body: io.NopCloser(strings.NewReader(sse)),
			}, nil
		})
		f.ledger.SeedSessionBinding(f.key.Group.ID, f.key.UserID, sessID, f.account.ID)

		w := sendSSCT03Messages(f, map[string]string{
			"X-Claude-Code-Session-Id":    sessID,
			"X-Claude-Code-Agent-Id":      "sub-explore-1",
			"X-Claude-Code-Request-Class": "subagent",
		}, subagentStreamReq, false)

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Contains(t, w.Body.String(), `"SubagentHandback"`)
		require.Contains(t, w.Body.String(), `"stop_reason":"tool_use"`)
		require.Equal(t, "req_op-sub-stream-1", w.Header().Get("x-request-id"))
		assertNoAGWLeaks(t, w)

		// SubScope turn-terminal yield MUST release its created hold & post fence immediately
		// (zero zombie ToolWait hold) while keeping the 30-day session binding intact.
		require.Zero(t, f.ledger.TotalActivePosts(), "sub-scope POST fence must be cleared immediately")
		require.Zero(t, f.ledger.TotalActiveHolds(), "sub-scope turn-terminal yield must not leave a zombie toolWait hold")
		boundID, ok := f.ledger.InspectBinding(f.key.Group.ID, sessID)
		require.True(t, ok)
		require.Equal(t, f.account.ID, boundID)

		require.Len(t, f.usage.created, 1)
		row := <-f.usage.created
		require.Equal(t, 80, row.InputTokens)
		require.Equal(t, 25, row.OutputTokens)
		require.Equal(t, 1200, row.CacheReadTokens)
	})

	t.Run("streaming_sse_subscope_tool_use_with_http_header_turn_terminal", func(t *testing.T) {
		const sessID = "sess-ssc-t03-stream-hdr"
		f := newSSCT03Fixture(t, "", func(*http.Request) (*http.Response, error) {
			sse := strings.Join([]string{
				`event: message_start`,
				`data: {"type":"message_start","message":{"id":"msg_sub_hdr","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[],"stop_reason":null,"usage":{"input_tokens":30,"output_tokens":0}}}`,
				``,
				`event: message_delta`,
				`data: {"type":"message_delta","delta":{"stop_reason":"tool_use","stop_sequence":null},"usage":{"output_tokens":10}}`,
				``,
				`event: message_stop`,
				`data: {"type":"message_stop"}`,
				``,
				``,
			}, "\n")
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: canonicalHeaders(map[string]string{
					"Content-Type":          "text/event-stream",
					"X-AGW-Segment-Outcome": "accepted",
					"X-AGW-Turn-Terminal":   "true",
				}),
				Body: io.NopCloser(strings.NewReader(sse)),
			}, nil
		})
		f.ledger.SeedSessionBinding(f.key.Group.ID, f.key.UserID, sessID, f.account.ID)

		w := sendSSCT03Messages(f, map[string]string{
			"X-Claude-Code-Session-Id":    sessID,
			"X-Claude-Code-Agent-Id":      "sub-explore-hdr",
			"X-Claude-Code-Request-Class": "subagent",
		}, subagentStreamReq, false)

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assertNoAGWLeaks(t, w)
		require.Zero(t, f.ledger.TotalActivePosts())
		require.Zero(t, f.ledger.TotalActiveHolds())
		boundID, ok := f.ledger.InspectBinding(f.key.Group.ID, sessID)
		require.True(t, ok)
		require.Equal(t, f.account.ID, boundID)
	})

	t.Run("streaming_sse_subscope_tool_use_with_agw_turn_terminal_preserves_active_parent_hold", func(t *testing.T) {
		const sessID = "sess-ssc-t03-stream-active"
		f := newSSCT03Fixture(t, "", func(r *http.Request) (*http.Response, error) {
			if r.Header.Get("X-Claude-Code-Agent-Id") != "" {
				// Emit `: agw-turn-terminal true` BEFORE message_delta/message_stop to verify
				// ordering independence from stop_reason parsing.
				sse := strings.Join([]string{
					`event: message_start`,
					`data: {"type":"message_start","message":{"id":"msg_sub_2","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[],"stop_reason":null,"usage":{"input_tokens":0,"output_tokens":0}}}`,
					``,
					`: agw-turn-terminal true`,
					``,
					`: agw-billable-usage {"input_tokens":40,"output_tokens":15,"cache_read_input_tokens":500,"cache_creation_input_tokens":0}`,
					``,
					`event: content_block_start`,
					`data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_hb_2","name":"SubagentHandback","input":{}}}`,
					``,
					`event: message_delta`,
					`data: {"type":"message_delta","delta":{"stop_reason":"tool_use","stop_sequence":null},"usage":{"output_tokens":15}}`,
					``,
					`event: message_stop`,
					`data: {"type":"message_stop"}`,
					``,
					``,
				}, "\n")
				return &http.Response{
					StatusCode: http.StatusOK,
					Header: canonicalHeaders(map[string]string{
						"Content-Type":          "text/event-stream",
						"X-AGW-Segment-Outcome": "accepted",
					}),
					Body: io.NopCloser(strings.NewReader(sse)),
				}, nil
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: canonicalHeaders(map[string]string{
					"Content-Type":          "application/json",
					"X-AGW-Segment-Outcome": "accepted",
					"X-AGW-Turn-Terminal":   "true",
				}),
				Body: io.NopCloser(strings.NewReader(`{"id":"msg_parent_end","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"done"}],"stop_reason":"end_turn","usage":{"input_tokens":10,"output_tokens":5}}`)),
			}, nil
		})

		f.ledger.SeedActiveParentHold(f.key.Group.ID, f.key.UserID, sessID, f.account.ID, false)
		existsBefore, provBefore, fenceBefore, orderBefore, termBefore, waitBefore := f.ledger.InspectHoldView(f.account.ID, sessID)
		require.True(t, existsBefore)
		require.False(t, provBefore)
		require.False(t, termBefore)
		require.False(t, waitBefore)

		w := sendSSCT03Messages(f, map[string]string{
			"X-Claude-Code-Session-Id":    sessID,
			"X-Claude-Code-Agent-Id":      "sub-explore-2",
			"X-Claude-Code-Request-Class": "subagent",
		}, subagentStreamReq, false)

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assertNoAGWLeaks(t, w)
		require.Zero(t, f.ledger.TotalActivePosts(), "joined sub-scope POST fence must be cleared immediately")

		existsAfter, provAfter, fenceAfter, orderAfter, termAfter, waitAfter := f.ledger.InspectHoldView(f.account.ID, sessID)
		require.True(t, existsAfter, "active parent run_hold must remain 100% intact")
		require.False(t, provAfter)
		require.Equal(t, fenceBefore, fenceAfter)
		require.Equal(t, orderBefore, orderAfter)
		require.False(t, termAfter)
		require.False(t, waitAfter)

		boundID, ok := f.ledger.InspectBinding(f.key.Group.ID, sessID)
		require.True(t, ok)
		require.Equal(t, f.account.ID, boundID)

		// Main session subsequent end_turn still cleanly releases the parent hold.
		wMain := sendSSCT03Messages(f, map[string]string{
			"X-Claude-Code-Session-Id": sessID,
		}, cellRequest, false)
		require.Equal(t, http.StatusOK, wMain.Code, wMain.Body.String())
		require.Zero(t, f.ledger.TotalActiveHolds())
		require.Zero(t, f.ledger.TotalActivePosts())
	})

	t.Run("non_streaming_json_subscope_tool_use_with_turn_terminal_header", func(t *testing.T) {
		for _, withActiveParent := range []bool{false, true} {
			name := "parent_idle"
			if withActiveParent {
				name = "parent_active_hold"
			}
			t.Run(name, func(t *testing.T) {
				sessID := "sess-ssc-t03-json-" + name
				f := newSSCT03Fixture(t, "", func(*http.Request) (*http.Response, error) {
					return &http.Response{
						StatusCode: http.StatusOK,
						Header: canonicalHeaders(map[string]string{
							"Content-Type":          "application/json",
							"X-AGW-Segment-Outcome": "accepted",
							"X-AGW-Turn-Terminal":   "true",
							"X-AGW-Operation-Id":    "op-sub-json-1",
							"X-AGW-Billable-Usage":  `{"input_tokens":60,"output_tokens":20,"cache_read_input_tokens":900,"cache_creation_input_tokens":0}`,
						}),
						Body: io.NopCloser(strings.NewReader(`{"id":"msg_sub_json","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"tool_use","id":"toolu_hb_json","name":"SubagentHandback","input":{"summary":"done"}}],"stop_reason":"tool_use","usage":{"input_tokens":60,"output_tokens":20}}`)),
					}, nil
				})
				var parentFence string
				var parentOrder int64
				if withActiveParent {
					f.ledger.SeedActiveParentHold(f.key.Group.ID, f.key.UserID, sessID, f.account.ID, false)
					_, _, parentFence, parentOrder, _, _ = f.ledger.InspectHoldView(f.account.ID, sessID)
				} else {
					f.ledger.SeedSessionBinding(f.key.Group.ID, f.key.UserID, sessID, f.account.ID)
				}

				w := sendSSCT03Messages(f, map[string]string{
					"X-Claude-Code-Session-Id":    sessID,
					"X-Claude-Code-Agent-Id":      "sub-json-1",
					"X-Claude-Code-Request-Class": "subagent",
				}, subagentJSONReq, false)

				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				require.Equal(t, "req_op-sub-json-1", w.Header().Get("x-request-id"))
				assertNoAGWLeaks(t, w)
				require.Zero(t, f.ledger.TotalActivePosts())

				if withActiveParent {
					exists, prov, fence, order, termSeen, toolWait := f.ledger.InspectHoldView(f.account.ID, sessID)
					require.True(t, exists, "parent hold must be preserved when joined SubScope completes")
					require.False(t, prov)
					require.Equal(t, parentFence, fence)
					require.Equal(t, parentOrder, order)
					require.False(t, termSeen)
					require.False(t, toolWait)
				} else {
					require.Zero(t, f.ledger.TotalActiveHolds(), "idle-parent SubScope turn-terminal JSON must clear hold immediately")
				}

				boundID, ok := f.ledger.InspectBinding(f.key.Group.ID, sessID)
				require.True(t, ok)
				require.Equal(t, f.account.ID, boundID)
			})
		}
	})

	t.Run("subscope_tool_use_without_turn_terminal_or_false_preserves_tool_wait", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			comment string
		}{
			{name: "legacy_no_comment", comment: ""},
			{name: "explicit_false_comment", comment: ": agw-turn-terminal false\n\n"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				sessID := "sess-ssc-t03-sub-wait-" + tc.name
				f := newSSCT03Fixture(t, "", func(*http.Request) (*http.Response, error) {
					sse := strings.Join([]string{
						`event: message_start`,
						`data: {"type":"message_start","message":{"id":"msg_sub_bash","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[],"stop_reason":null,"usage":{"input_tokens":10,"output_tokens":0}}}`,
						``,
						`event: message_delta`,
						`data: {"type":"message_delta","delta":{"stop_reason":"tool_use","stop_sequence":null},"usage":{"output_tokens":8}}`,
						``,
						`event: message_stop`,
						`data: {"type":"message_stop"}`,
						``,
					}, "\n") + "\n" + tc.comment
					return &http.Response{
						StatusCode: http.StatusOK,
						Header: canonicalHeaders(map[string]string{
							"Content-Type":          "text/event-stream",
							"X-AGW-Segment-Outcome": "accepted",
						}),
						Body: io.NopCloser(strings.NewReader(sse)),
					}, nil
				})
				f.ledger.SeedSessionBinding(f.key.Group.ID, f.key.UserID, sessID, f.account.ID)

				w := sendSSCT03Messages(f, map[string]string{
					"X-Claude-Code-Session-Id":    sessID,
					"X-Claude-Code-Agent-Id":      "sub-bash-1",
					"X-Claude-Code-Request-Class": "subagent",
				}, subagentStreamReq, false)

				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				assertNoAGWLeaks(t, w)
				require.Zero(t, f.ledger.TotalActivePosts())
				exists, _, _, _, termSeen, toolWait := f.ledger.InspectHoldView(f.account.ID, sessID)
				require.True(t, exists, "non-terminal subagent tool_use must preserve toolWait hold")
				require.False(t, termSeen)
				require.True(t, toolWait)
			})
		}
	})

	t.Run("subscope_midstream_crash_after_turn_terminal_comment_fails_closed", func(t *testing.T) {
		const sessID = "sess-ssc-t03-crash"
		f := newSSCT03Fixture(t, "", func(*http.Request) (*http.Response, error) {
			// Truncated stream without message_stop -> relayStreamingResponse returns error.
			sse := strings.Join([]string{
				`event: message_start`,
				`data: {"type":"message_start","message":{"id":"msg_crash","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[],"stop_reason":null,"usage":{"input_tokens":10,"output_tokens":0}}}`,
				``,
				`: agw-turn-terminal true`,
				``,
			}, "\n")
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: canonicalHeaders(map[string]string{
					"Content-Type":          "text/event-stream",
					"X-AGW-Segment-Outcome": "accepted",
				}),
				Body: io.NopCloser(strings.NewReader(sse)),
			}, nil
		})
		f.ledger.SeedSessionBinding(f.key.Group.ID, f.key.UserID, sessID, f.account.ID)

		w := sendSSCT03Messages(f, map[string]string{
			"X-Claude-Code-Session-Id":    sessID,
			"X-Claude-Code-Agent-Id":      "sub-crash-1",
			"X-Claude-Code-Request-Class": "subagent",
		}, subagentStreamReq, false)

		require.Equal(t, http.StatusOK, w.Code)
		assertNoAGWLeaks(t, w)
		require.Equal(t, 1, f.ledger.TotalActiveHolds(), "mid-stream crash must fail closed leaving hold fenced")
		require.Equal(t, 1, f.ledger.TotalActivePosts(), "mid-stream crash must fail closed leaving post fenced")
	})
}

// TestToolGatewaySSCT03MainScopeGuardrailsAndSuggestionMode verifies SSC-T03 guardrails:
// ordinary main-scope `tool_use` responses ALWAYS preserve `CompleteToolWait` even if a
// stray `X-AGW-Turn-Terminal: true` header or `: agw-turn-terminal true` SSE comment is
// present (while still stripping the internal markers), and `[SUGGESTION MODE]` `end_turn`
// responses with `X-AGW-Turn-Terminal: true` complete cleanly without deleting bindings.
func TestToolGatewaySSCT03MainScopeGuardrailsAndSuggestionMode(t *testing.T) {
	mainStreamReq := strings.Replace(cellRequest, `"max_tokens":64`, `"stream":true,"max_tokens":64`, 1)

	t.Run("main_scope_non_streaming_tool_use_ignores_stray_turn_terminal_header", func(t *testing.T) {
		const sessID = "sess-ssc-t03-main-json-toolwait"
		f := newSSCT03Fixture(t, "", func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: canonicalHeaders(map[string]string{
					"Content-Type":          "application/json",
					"X-AGW-Segment-Outcome": "accepted",
					"X-AGW-Turn-Terminal":   "true",
				}),
				Body: io.NopCloser(strings.NewReader(`{"id":"msg_main_tool","type":"message","role":"assistant","model":"claude-sonnet-4.5","content":[{"type":"tool_use","id":"toolu_read","name":"Read","input":{"file_path":"a.go"}}],"stop_reason":"tool_use","usage":{"input_tokens":30,"output_tokens":12}}`)),
			}, nil
		})

		w := sendSSCT03Messages(f, map[string]string{
			"X-Claude-Code-Session-Id": sessID,
		}, cellRequest, false)

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assertNoAGWLeaks(t, w)
		require.Zero(t, f.ledger.TotalActivePosts())
		exists, prov, _, _, termSeen, toolWait := f.ledger.InspectHoldView(f.account.ID, sessID)
		require.True(t, exists, "main-scope tool_use must retain active hold in tool_wait state")
		require.False(t, prov)
		require.False(t, termSeen)
		require.True(t, toolWait)
	})

	t.Run("main_scope_streaming_tool_use_ignores_stray_agw_turn_terminal_comment_and_strips_it", func(t *testing.T) {
		const sessID = "sess-ssc-t03-main-sse-toolwait"
		f := newSSCT03Fixture(t, "", func(*http.Request) (*http.Response, error) {
			sse := strings.Join([]string{
				`event: message_start`,
				`data: {"type":"message_start","message":{"id":"msg_main_sse","type":"message","role":"assistant","model":"claude-sonnet-4.5","content":[],"stop_reason":null,"usage":{"input_tokens":20,"output_tokens":0}}}`,
				``,
				`event: message_delta`,
				`data: {"type":"message_delta","delta":{"stop_reason":"tool_use","stop_sequence":null},"usage":{"output_tokens":10}}`,
				``,
				`event: message_stop`,
				`data: {"type":"message_stop"}`,
				``,
				`: agw-turn-terminal true`,
				``,
				``,
			}, "\n")
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: canonicalHeaders(map[string]string{
					"Content-Type":          "text/event-stream",
					"X-AGW-Segment-Outcome": "accepted",
				}),
				Body: io.NopCloser(strings.NewReader(sse)),
			}, nil
		})

		w := sendSSCT03Messages(f, map[string]string{
			"X-Claude-Code-Session-Id": sessID,
		}, mainStreamReq, false)

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assertNoAGWLeaks(t, w)
		require.Zero(t, f.ledger.TotalActivePosts())
		exists, prov, _, _, termSeen, toolWait := f.ledger.InspectHoldView(f.account.ID, sessID)
		require.True(t, exists, "main-scope streaming tool_use must keep CompleteToolWait even if stray comment appears")
		require.False(t, prov)
		require.False(t, termSeen)
		require.True(t, toolWait)
	})

	t.Run("main_scope_suggestion_mode_end_turn_completes_without_deleting_binding", func(t *testing.T) {
		const sessID = "sess-ssc-t03-suggestion"
		const suggestionReq = `{"model":"claude-sonnet-5-5","max_tokens":64,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hello"},{"role":"assistant","content":"hi"},{"role":"user","content":[{"type":"text","text":"[SUGGESTION MODE: Suggest what the user might naturally type next into Claude Code.]"}]}]}`
		f := newSSCT03Fixture(t, "", func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: canonicalHeaders(map[string]string{
					"Content-Type":          "application/json",
					"X-AGW-Segment-Outcome": "accepted",
					"X-AGW-Turn-Terminal":   "true",
					"X-AGW-Billable-Usage":  `{"input_tokens":5,"output_tokens":12,"cache_read_input_tokens":42000,"cache_creation_input_tokens":0}`,
				}),
				Body: io.NopCloser(strings.NewReader(`{"id":"msg_sugg","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"Run the tests"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":12,"cache_read_input_tokens":42000}}`)),
			}, nil
		})
		f.ledger.SeedSessionBinding(f.key.Group.ID, f.key.UserID, sessID, f.account.ID)

		w := sendSSCT03Messages(f, map[string]string{
			"X-Claude-Code-Session-Id": sessID,
		}, suggestionReq, false)

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assertNoAGWLeaks(t, w)
		require.Zero(t, f.ledger.TotalActiveHolds())
		require.Zero(t, f.ledger.TotalActivePosts())
		boundID, ok := f.ledger.InspectBinding(f.key.Group.ID, sessID)
		require.True(t, ok, "30-day session binding must remain intact after [SUGGESTION MODE] end_turn")
		require.Equal(t, f.account.ID, boundID)
	})
}

// TestToolGatewaySSCT03Classifier5mCacheBillingReceiptExact6Decimals verifies Seam 3 C3
// billing accuracy: `claude-sonnet-5` Auto-Mode safety classifier responses carrying
// `X-AGW-Billable-Usage` with `input_tokens`, `ephemeral_5m_input_tokens` (1.25x),
// `cache_read_input_tokens` (0.05x), and `output_tokens` produce exact 6-decimal
// BillingReceipt / UsageLog / balance charges with zero ForceCacheBilling distortion.
func TestToolGatewaySSCT03Classifier5mCacheBillingReceiptExact6Decimals(t *testing.T) {
	// Independent pricing truth for claude-sonnet-5:
	//   input:      $2.00 / MTok  (2e-6 / token)
	//   5m write:   $2.50 / MTok  (2.5e-6 / token = 1.25x)
	//   1h write:   $4.00 / MTok  (4e-6 / token   = 2.00x)
	//   cache read: $0.10 / MTok  (0.1e-6 / token = 0.05x)
	//   output:     $10.00 / MTok (10e-6 / token)
	const sonnet5PricingJSON = `{
		"claude-sonnet-5": {
			"litellm_provider": "anthropic",
			"mode": "chat",
			"input_cost_per_token": 2e-6,
			"output_cost_per_token": 10e-6,
			"cache_creation_input_token_cost": 2.5e-6,
			"cache_creation_input_token_cost_above_1hr": 4e-6,
			"cache_read_input_token_cost": 0.1e-6,
			"supports_prompt_caching": true
		}
	}`

	const classifierReqBody = `{
		"model": "claude-sonnet-5",
		"max_tokens": 64,
		"stream": false,
		"stop_sequences": ["</block>"],
		"system": [{"type":"text","text":"You are a security monitor for autonomous AI coding agents. Decide <block>yes</block> or <block>no</block>.","cache_control":{"type":"ephemeral","ttl":"5m"}}],
		"messages": [
			{"role":"user","content":[{"type":"text","text":"Evaluate Bash: go test ./...","cache_control":{"type":"ephemeral","ttl":"5m"}}]},
			{"role":"assistant","content":"<block>"}
		]
	}`

	responses := []struct {
		name         string
		billableJSON string
		body         string
		wantInput    int
		wantOutput   int
		wantCW       int
		wantCW5m     int
		wantCW1h     int
		wantCR       int
		wantCost     float64
		wantCost6    string
	}{
		{
			name:         "round1_5m_cache_write_1.25x",
			billableJSON: `{"input_tokens":120,"output_tokens":18,"cache_read_input_tokens":0,"cache_creation_input_tokens":50000,"cache_creation":{"ephemeral_5m_input_tokens":50000,"ephemeral_1h_input_tokens":0}}`,
			body:         `{"id":"msg_cls_1","type":"message","role":"assistant","model":"claude-sonnet-5","content":[{"type":"text","text":"no"}],"stop_reason":"stop_sequence","usage":{"input_tokens":120,"output_tokens":18,"cache_read_input_tokens":0,"cache_creation_input_tokens":50000,"cache_creation":{"ephemeral_5m_input_tokens":50000,"ephemeral_1h_input_tokens":0}}}`,
			wantInput:    120,
			wantOutput:   18,
			wantCW:       50000,
			wantCW5m:     50000,
			wantCW1h:     0,
			wantCR:       0,
			// 120*2e-6 (0.000240) + 50000*2.5e-6 (0.125000) + 18*10e-6 (0.000180) = 0.125420
			wantCost:  0.125420,
			wantCost6: "0.125420",
		},
		{
			name:         "round2_cache_read_0.05x",
			billableJSON: `{"input_tokens":150,"output_tokens":20,"cache_read_input_tokens":50000,"cache_creation_input_tokens":0,"cache_creation":{"ephemeral_5m_input_tokens":0,"ephemeral_1h_input_tokens":0}}`,
			body:         `{"id":"msg_cls_2","type":"message","role":"assistant","model":"claude-sonnet-5","content":[{"type":"text","text":"no"}],"stop_reason":"stop_sequence","usage":{"input_tokens":150,"output_tokens":20,"cache_read_input_tokens":50000,"cache_creation_input_tokens":0}}`,
			wantInput:    150,
			wantOutput:   20,
			wantCW:       0,
			wantCW5m:     0,
			wantCW1h:     0,
			wantCR:       50000,
			// 150*2e-6 (0.000300) + 50000*0.1e-6 (0.005000) + 20*10e-6 (0.000200) = 0.005500
			wantCost:  0.005500,
			wantCost6: "0.005500",
		},
	}

	callIdx := 0
	f := newSSCT03Fixture(t, sonnet5PricingJSON, func(*http.Request) (*http.Response, error) {
		tc := responses[callIdx]
		callIdx++
		return &http.Response{
			StatusCode: http.StatusOK,
			Header: canonicalHeaders(map[string]string{
				"Content-Type":          "application/json",
				"X-AGW-Segment-Outcome": "accepted",
				"X-AGW-Turn-Terminal":   "true",
				"X-AGW-Billable-Usage":  tc.billableJSON,
			}),
			Body: io.NopCloser(strings.NewReader(tc.body)),
		}, nil
	})

	const sessID = "sess-ssc-t03-classifier"
	f.ledger.SeedActiveParentHold(f.key.Group.ID, f.key.UserID, sessID, f.account.ID, false)

	for i, tc := range responses {
		t.Run(tc.name, func(t *testing.T) {
			// Inject ForceCacheBilling into request context to verify Cell BillingReceipt
			// strictly rejects ForceCacheBilling distortion.
			w := sendSSCT03Messages(f, map[string]string{
				"X-Claude-Code-Session-Id": sessID,
			}, classifierReqBody, true)

			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			assertNoAGWLeaks(t, w)
			require.Zero(t, f.ledger.TotalActivePosts())
			exists, _, _, _, termSeen, toolWait := f.ledger.InspectHoldView(f.account.ID, sessID)
			require.True(t, exists, "classifier auxiliary sub-scope must retain active parent hold")
			require.False(t, termSeen)
			require.False(t, toolWait)

			require.Len(t, f.usage.created, 1)
			row := <-f.usage.created
			require.Equal(t, tc.wantInput, row.InputTokens, "zero ForceCacheBilling rewrite of InputTokens")
			require.Equal(t, tc.wantOutput, row.OutputTokens)
			require.Equal(t, tc.wantCW, row.CacheCreationTokens)
			require.Equal(t, tc.wantCW5m, row.CacheCreation5mTokens)
			require.Equal(t, tc.wantCW1h, row.CacheCreation1hTokens)
			require.Equal(t, tc.wantCR, row.CacheReadTokens)
			require.InDelta(t, tc.wantCost, row.TotalCost, 1e-9)
			require.InDelta(t, tc.wantCost, row.ActualCost, 1e-9)
			require.Equal(t, tc.wantCost6, fmt.Sprintf("%.6f", row.TotalCost))
			require.Equal(t, tc.wantCost6, fmt.Sprintf("%.6f", row.ActualCost))

			require.Len(t, f.charges.commands, i+1)
			require.InDelta(t, tc.wantCost, f.charges.commands[i].BalanceCost, 1e-9)
			require.Equal(t, tc.wantCost6, fmt.Sprintf("%.6f", f.charges.commands[i].BalanceCost))
		})
	}
}
