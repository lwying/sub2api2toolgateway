//go:build unit

package handler

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/Wei-Shaw/sub2api/internal/testutil"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type c56T05Fixture struct {
	handler *GatewayHandler
	key     *service.APIKey
	account *service.Account
	ledger  *cellgateway.MemCellLedgerAdapter
	modRepo *captureModerationRepo
	usage   *openAIWSUsageHandlerUsageLogRepoStub
}

func newC56T05Fixture(
	t *testing.T,
	settings map[string]string,
	reply func(*http.Request) (*http.Response, error),
) c56T05Fixture {
	t.Helper()
	gin.SetMode(gin.TestMode)

	mergedSettings := map[string]string{
		service.SettingKeyRiskControlEnabled:          "true",
		service.SettingKeyCyberSessionBlockEnabled:    "true",
		service.SettingKeyCyberSessionBlockTTLSeconds: "120",
	}
	for k, v := range settings {
		mergedSettings[k] = v
	}

	settingRepo := &staticHandlerSettingRepo{values: mergedSettings}
	settingSvc := service.NewSettingService(settingRepo, nil)
	modRepo := &captureModerationRepo{}
	cmSvc := service.NewContentModerationService(settingRepo, modRepo, nil, nil, nil, nil, nil, nil)
	t.Cleanup(cmSvc.Stop)

	gatewayCache := testutil.NewRedisGatewayCache(t)
	cfg := &config.Config{}
	cfg.RunMode = config.RunModeSimple
	cfg.Default.RateMultiplier = 1

	group := &service.Group{
		ID:             950,
		Hydrated:       true,
		Platform:       service.PlatformAnthropic,
		Status:         service.StatusActive,
		RateMultiplier: 1,
	}
	account := &service.Account{
		ID:          951,
		Name:        "c56-t05-cell",
		Platform:    service.PlatformAnthropic,
		Type:        service.AccountTypeAPIKey,
		Status:      service.StatusActive,
		Schedulable: true,
		Concurrency: 2,
		Credentials: map[string]any{
			"api_key":  "dummy-cell-secret-c56-t05",
			"base_url": "https://private-cell.internal:8443",
		},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"cell_id":           "cell-sg-01",
			"auth_mode":         "env",
		},
		AccountGroups: []service.AccountGroup{{AccountID: 951, GroupID: group.ID}},
	}
	snap := service.NewSchedulerSnapshotService(&fakeSchedulerCache{accounts: []*service.Account{account}}, nil, nil, nil, nil)
	usage := &openAIWSUsageHandlerUsageLogRepoStub{created: make(chan *service.UsageLog, 20)}
	charges := &compatStreamUsageBillingRepo{}
	slots := service.NewConcurrencyService(&fakeConcurrencyCache{})

	gw := service.NewGatewayService(
		nil, &fakeGroupRepo{group: group}, usage, charges, nil, nil, nil, gatewayCache,
		cfg, snap, slots, service.NewBillingService(cfg, nil), nil, nil, nil,
		nodeIngressStub{reply}, &service.DeferredService{}, nil, nil, nil, nil,
		settingSvc, nil, nil, nil, nil, nil, nil,
	)
	ledger := newAdmittedMemLedger(t, group, account)
	gw.SetCellLedger(ledger)

	billingCache := service.NewBillingCacheService(newHandlerInflightCache(100), nil, nil, nil, nil, nil, cfg, nil)
	t.Cleanup(billingCache.Stop)

	h := &GatewayHandler{
		gatewayService:           gw,
		settingService:           settingSvc,
		contentModerationService: cmSvc,
		billingCacheService:      billingCache,
		cfg:                      cfg,
		maxAccountSwitches:       1,
		concurrencyHelper:        NewConcurrencyHelper(slots, SSEPingFormatClaude, 0),
	}
	key := &service.APIKey{
		ID:      952,
		UserID:  953,
		Name:    "sg-test-key",
		Key:     "sk-test-sg-952",
		GroupID: &group.ID,
		Group:   group,
		User:    &service.User{ID: 953, Email: "sg@example.com", Balance: 100},
	}
	return c56T05Fixture{
		handler: h,
		key:     key,
		account: account,
		ledger:  ledger,
		modRepo: modRepo,
		usage:   usage,
	}
}

func (f c56T05Fixture) postMessages(sessionID, body string) *httptest.ResponseRecorder {
	f.ledger.SyncAccountState(toCellGatewayAccountForTest(f.account, *f.key.GroupID))
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body))
	c.Request.Header = http.Header{
		"Content-Type":             {"application/json"},
		"Anthropic-Version":        {"2023-06-01"},
		"X-Claude-Code-Session-Id": {sessionID},
		"User-Agent":               {"claude-cli/2.1.354"},
	}
	c.Set(string(middleware.ContextKeyAPIKey), f.key)
	c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 2})
	f.handler.Messages(c)
	return w
}

func TestC56T05_Cell400SafeguardRefused_SanitizesClientAuditsAndBlocksSession(t *testing.T) {
	var cellHits atomic.Int32
	var forwardedBody []byte
	reqBody := `{"model":"claude-sonnet-5-6","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"probe https://target.example.com/admin?token=tok_secret_xyz"}]}`

	f := newC56T05Fixture(t, nil, func(r *http.Request) (*http.Response, error) {
		cellHits.Add(1)
		forwardedBody, _ = io.ReadAll(r.Body)
		if cellHits.Load() == 1 {
			h := http.Header{}
			h.Set("Content-Type", "application/json")
			h.Set("X-AGW-Operation-Id", "op-sg-400")
			h.Set("X-AGW-Segment-Outcome", "accepted")
			h.Set("X-AGW-Turn-Terminal", "true")
			h.Set("X-Should-Retry", "false")
			return &http.Response{
				StatusCode: http.StatusBadRequest,
				Header:     h,
				Body:       io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"invalid_request_error","message":"upstream_safeguard_refused"}}`)),
			}, nil
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"application/json"}, "X-AGW-Turn-Terminal": {"true"}},
			Body:       io.NopCloser(strings.NewReader(`{"id":"msg_ok","type":"message","role":"assistant","model":"claude-sonnet-5-6","stop_reason":"end_turn","content":[{"type":"text","text":"ok"}],"usage":{"input_tokens":10,"output_tokens":5}}`)),
		}, nil
	})

	// 1. First request hits Cell and receives 400 upstream_safeguard_refused.
	w1 := f.postMessages("sess-sg-400", reqBody)
	require.Equal(t, http.StatusBadRequest, w1.Code, "body=%s", w1.Body.String())
	require.Equal(t, []byte(reqBody), forwardedBody, "request bytes forwarded to Cell must remain byte-identical")
	require.NotContains(t, w1.Body.String(), "upstream_safeguard_refused", "must never leak internal safeguard enum")
	require.Equal(t, "false", w1.Header().Get("X-Should-Retry"))
	for k := range w1.Header() {
		require.False(t, strings.HasPrefix(strings.ToLower(k), "x-agw-"), "must strip X-AGW header %s", k)
	}
	var errResp struct {
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(w1.Body.Bytes(), &errResp))
	require.Equal(t, "invalid_request_error", errResp.Error.Type)
	require.Equal(t, "Request blocked by safety policy", errResp.Error.Message)

	// Moderation audit log must record claude_safeguard with redacted URL token and zero Cell internals.
	require.Eventually(t, func() bool {
		return len(f.modRepo.snapshot()) == 1
	}, 2*time.Second, 10*time.Millisecond)
	logRow := f.modRepo.snapshot()[0]
	require.Equal(t, service.ContentModerationActionClaudeSafeguard, logRow.Action)
	require.Contains(t, logRow.InputExcerpt, "https://target.example.com/admin?token=[已脱敏]")
	require.NotContains(t, logRow.InputExcerpt, "tok_secret_xyz")
	require.NotContains(t, logRow.Error, "private-cell.internal")
	require.NotContains(t, logRow.Error, "dummy-cell-secret-c56-t05")

	// Zero-cost cyber-blocked usage row (request_type=4) recorded.
	select {
	case ulog := <-f.usage.created:
		require.Equal(t, service.RequestTypeCyberBlocked, ulog.RequestType)
	case <-time.After(2 * time.Second):
		t.Fatal("expected request_type=4 usage log row for 400 safeguard refusal")
	}

	// 2. Second request on the SAME session is blocked pre-dispatch: 0 Cell calls, 0 Turnstile holds.
	w2 := f.postMessages("sess-sg-400", reqBody)
	require.GreaterOrEqual(t, w2.Code, 400)
	require.Equal(t, int32(1), cellHits.Load(), "blocked session must make zero downstream Cell calls")
	require.Zero(t, f.ledger.TotalActiveHolds())
	require.Zero(t, f.ledger.TotalActivePosts())

	// 3. Different session with a clean prompt on the same API key is NOT blocked and reaches Cell.
	cleanBody := `{"model":"claude-sonnet-5-6","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hello from clean session"}]}`
	w3 := f.postMessages("sess-other-clean", cleanBody)
	require.Equal(t, http.StatusOK, w3.Code, "body=%s", w3.Body.String())
	require.Equal(t, int32(2), cellHits.Load())
}

func TestC56T05_Cell200JSONAndSSERefusal_AuditsBlocksAndBillsOnce(t *testing.T) {
	t.Run("200_json_refusal_audits_blocks_and_dedups_billing", func(t *testing.T) {
		var cellHits atomic.Int32
		reqBody := `{"model":"claude-sonnet-5-6","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"json refusal test"}]}`

		f := newC56T05Fixture(t, nil, func(r *http.Request) (*http.Response, error) {
			cellHits.Add(1)
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: http.Header{
					"Content-Type":         {"application/json"},
					"X-AGW-Operation-Id":   {"op-ref-json"},
					"X-AGW-Turn-Terminal":  {"true"},
					"X-AGW-Billable-Usage": {`{"input_tokens":80,"output_tokens":15}`},
				},
				Body: io.NopCloser(strings.NewReader(`{"id":"msg_ref_1","type":"message","role":"assistant","model":"claude-sonnet-5-6","stop_reason":"refusal","stop_details":{"type":"refusal","category":"cyber","explanation":null},"content":[{"type":"text","text":"Cannot assist."}],"usage":{"input_tokens":80,"output_tokens":15}}`)),
			}, nil
		})

		w1 := f.postMessages("sess-ref-json", reqBody)
		require.Equal(t, http.StatusOK, w1.Code, "body=%s", w1.Body.String())
		for k := range w1.Header() {
			require.False(t, strings.HasPrefix(strings.ToLower(k), "x-agw-"))
		}

		require.Eventually(t, func() bool {
			return len(f.modRepo.snapshot()) == 1
		}, 2*time.Second, 10*time.Millisecond)
		logRow := f.modRepo.snapshot()[0]
		require.Equal(t, service.ContentModerationActionClaudeSafeguard, logRow.Action)
		require.Equal(t, "refusal:cyber", logRow.HighestCategory)

		// Exactly one usage row from *BillingReceipt (no duplicate RecordCyberPolicyUsageLog).
		select {
		case ulog := <-f.usage.created:
			require.Equal(t, 80, ulog.InputTokens)
			require.Equal(t, 15, ulog.OutputTokens)
		case <-time.After(2 * time.Second):
			t.Fatal("expected exactly one BillingReceipt usage log")
		}
		time.Sleep(100 * time.Millisecond)
		require.Empty(t, f.usage.created, "must not double-bill or emit duplicate usage row")

		// Subsequent request on same session blocked before Cell dispatch.
		w2 := f.postMessages("sess-ref-json", reqBody)
		require.GreaterOrEqual(t, w2.Code, 400)
		require.Equal(t, int32(1), cellHits.Load())
		require.Zero(t, f.ledger.TotalActiveHolds())
	})

	t.Run("200_sse_refusal_audits_blocks_and_dedups_billing", func(t *testing.T) {
		var cellHits atomic.Int32
		reqBody := `{"model":"claude-sonnet-5-6","max_tokens":128,"stream":true,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"sse refusal test"}]}`

		f := newC56T05Fixture(t, nil, func(r *http.Request) (*http.Response, error) {
			cellHits.Add(1)
			sse := strings.Join([]string{
				`event: message_start`,
				`data: {"type":"message_start","message":{"id":"msg_ref_sse","type":"message","role":"assistant","content":[],"model":"claude-sonnet-5-6","usage":{"input_tokens":60,"output_tokens":0}}}`,
				``,
				`event: message_delta`,
				`data: {"type":"message_delta","delta":{"stop_reason":"refusal","stop_details":{"type":"refusal","category":"bio","explanation":null}},"usage":{"output_tokens":9}}`,
				``,
				`: agw-billable-usage {"input_tokens":60,"output_tokens":9}`,
				``,
				`: agw-turn-terminal true`,
				``,
				`event: message_stop`,
				`data: {"type":"message_stop"}`,
				``,
			}, "\n")
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: http.Header{
					"Content-Type":       {"text/event-stream"},
					"X-AGW-Operation-Id": {"op-ref-sse"},
				},
				Body: io.NopCloser(strings.NewReader(sse)),
			}, nil
		})

		w1 := f.postMessages("sess-ref-sse", reqBody)
		require.Equal(t, http.StatusOK, w1.Code)
		require.Contains(t, w1.Body.String(), `"stop_reason":"refusal"`)
		for k := range w1.Header() {
			require.False(t, strings.HasPrefix(strings.ToLower(k), "x-agw-"))
		}

		require.Eventually(t, func() bool {
			return len(f.modRepo.snapshot()) == 1
		}, 2*time.Second, 10*time.Millisecond)
		logRow := f.modRepo.snapshot()[0]
		require.Equal(t, service.ContentModerationActionClaudeSafeguard, logRow.Action)
		require.Equal(t, "refusal:bio", logRow.HighestCategory)

		select {
		case ulog := <-f.usage.created:
			require.Equal(t, 60, ulog.InputTokens)
			require.Equal(t, 9, ulog.OutputTokens)
		case <-time.After(2 * time.Second):
			t.Fatal("expected single BillingReceipt usage log for SSE refusal")
		}
		time.Sleep(100 * time.Millisecond)
		require.Empty(t, f.usage.created, "must not double-bill SSE refusal")

		w2 := f.postMessages("sess-ref-sse", reqBody)
		require.GreaterOrEqual(t, w2.Code, 400)
		require.Equal(t, int32(1), cellHits.Load())
	})

	t.Run("200_sse_inband_safeguard_error_rewritten_and_audited", func(t *testing.T) {
		reqBody := `{"model":"claude-sonnet-5-6","max_tokens":128,"stream":true,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"sse inband safeguard"}]}`
		f := newC56T05Fixture(t, nil, func(r *http.Request) (*http.Response, error) {
			sse := strings.Join([]string{
				`event: error`,
				`data: {"type":"error","error":{"type":"invalid_request_error","message":"upstream_safeguard_refused"}}`,
				``,
			}, "\n")
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {"text/event-stream"}},
				Body:       io.NopCloser(strings.NewReader(sse)),
			}, nil
		})

		w := f.postMessages("sess-sse-inband", reqBody)
		require.Equal(t, http.StatusOK, w.Code)
		require.NotContains(t, w.Body.String(), "upstream_safeguard_refused", "must rewrite in-band SSE safeguard error")
		require.Contains(t, w.Body.String(), "Request blocked by safety policy")

		require.Eventually(t, func() bool {
			return len(f.modRepo.snapshot()) == 1
		}, 2*time.Second, 10*time.Millisecond)
		require.Equal(t, service.ContentModerationActionClaudeSafeguard, f.modRepo.snapshot()[0].Action)
	})
}

func TestC56T05_NegativeControls_OrdinaryErrorsAndLogOnlyAndAllowlist(t *testing.T) {
	reqBody := `{"model":"claude-sonnet-5-6","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"normal prompt"}]}`

	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"400_ordinary", http.StatusBadRequest, `{"type":"error","error":{"type":"invalid_request_error","message":"upstream_invalid_request"}}`},
		{"413_too_large", http.StatusRequestEntityTooLarge, `{"type":"error","error":{"type":"request_too_large","message":"too large"}}`},
		{"429_rate_limit", http.StatusTooManyRequests, `{"type":"error","error":{"type":"rate_limit_error","message":"rate limited"}}`},
		{"529_overloaded", 529, `{"type":"error","error":{"type":"overloaded_error","message":"overloaded"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var hits atomic.Int32
			f := newC56T05Fixture(t, nil, func(r *http.Request) (*http.Response, error) {
				hits.Add(1)
				h := http.Header{}
				h.Set("Content-Type", "application/json")
				h.Set("X-AGW-Segment-Outcome", "accepted")
				h.Set("X-AGW-Turn-Terminal", "true")
				return &http.Response{
					StatusCode: tc.status,
					Header:     h,
					Body:       io.NopCloser(strings.NewReader(tc.body)),
				}, nil
			})
			_ = f.postMessages("sess-neg-"+tc.name, reqBody)
			_ = f.postMessages("sess-neg-"+tc.name, reqBody)
			time.Sleep(80 * time.Millisecond)
			require.Equal(t, int32(2), hits.Load(), "ordinary %s must never block session", tc.name)
			require.Empty(t, f.modRepo.snapshot(), "ordinary %s must never create safeguard log", tc.name)
		})
	}

	t.Run("log_only_records_audit_without_blocking_session", func(t *testing.T) {
		var hits atomic.Int32
		f := newC56T05Fixture(t, map[string]string{
			service.SettingKeyCyberSessionBlockEnabled: "false",
		}, func(r *http.Request) (*http.Response, error) {
			hits.Add(1)
			h := http.Header{}
			h.Set("Content-Type", "application/json")
			h.Set("X-AGW-Segment-Outcome", "accepted")
			h.Set("X-AGW-Turn-Terminal", "true")
			return &http.Response{
				StatusCode: http.StatusBadRequest,
				Header:     h,
				Body:       io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"invalid_request_error","message":"upstream_safeguard_refused"}}`)),
			}, nil
		})
		_ = f.postMessages("sess-log-only", reqBody)
		require.Eventually(t, func() bool { return len(f.modRepo.snapshot()) == 1 }, 2*time.Second, 10*time.Millisecond)
		_ = f.postMessages("sess-log-only", reqBody)
		require.Equal(t, int32(2), hits.Load(), "log-only mode must not block second request")
	})

	t.Run("allowlisted_user_records_audit_without_blocking_session", func(t *testing.T) {
		var hits atomic.Int32
		f := newC56T05Fixture(t, map[string]string{
			service.SettingKeyCyberPolicyUserAllowlist: "953",
		}, func(r *http.Request) (*http.Response, error) {
			hits.Add(1)
			h := http.Header{}
			h.Set("Content-Type", "application/json")
			h.Set("X-AGW-Segment-Outcome", "accepted")
			h.Set("X-AGW-Turn-Terminal", "true")
			return &http.Response{
				StatusCode: http.StatusBadRequest,
				Header:     h,
				Body:       io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"invalid_request_error","message":"upstream_safeguard_refused"}}`)),
			}, nil
		})
		_ = f.postMessages("sess-allowlist", reqBody)
		require.Eventually(t, func() bool { return len(f.modRepo.snapshot()) == 1 }, 2*time.Second, 10*time.Millisecond)
		_ = f.postMessages("sess-allowlist", reqBody)
		require.Equal(t, int32(2), hits.Load(), "allowlisted user must not be session-blocked")
	})
}
