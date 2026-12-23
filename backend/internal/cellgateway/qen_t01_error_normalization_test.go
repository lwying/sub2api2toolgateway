//go:build unit

package cellgateway

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func containsHan(s string) bool {
	for _, r := range s {
		if unicode.Is(unicode.Han, r) {
			return true
		}
	}
	return false
}

func assertNoAGWHeaders(t *testing.T, h http.Header) {
	t.Helper()
	for k := range h {
		require.False(t, strings.HasPrefix(strings.ToLower(k), "x-agw-"), "leaked internal header %q", k)
	}
}

func makeQENT01Header(kv ...string) http.Header {
	h := make(http.Header)
	for i := 0; i+1 < len(kv); i += 2 {
		h.Set(kv[i], kv[i+1])
	}
	return h
}

func newQENT01CellAccount(id int64, cellID, apiKey string, gid int64) CellAccount {
	return CellAccount{
		ID:          id,
		Name:        "node-qen/" + cellID,
		Platform:    "anthropic",
		Type:        AccountTypeAPIKey,
		Status:      StatusActive,
		Schedulable: true,
		Concurrency: 4,
		Credentials: map[string]any{
			"api_key":  apiKey,
			"base_url": "https://cell.internal:8443",
		},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"cell_id":           cellID,
			"auth_mode":         "login",
			"max_scopes":        4,
			"max_main_sessions": 4,
		},
		GroupIDs: []int64{gid},
	}
}

func newQENT01Fixture(t *testing.T, accounts ...CellAccount) (*Gateway, *MemCellLedgerAdapter, int64) {
	t.Helper()
	ctx := context.Background()
	const gid int64 = 9901
	ledger := NewMemCellLedgerAdapter()
	ledger.PutGroup(MemGroup{ID: gid, Name: "tg-qen-t01", Platform: "anthropic"})
	for _, acc := range accounts {
		acc.GroupIDs = []int64{gid}
		ledger.PutAccount(acc)
		ledger.BindAccountGroups(acc.ID, []int64{gid})
		_, err := ledger.AdmitCell(ctx, acc.ID)
		require.NoError(t, err)
	}
	return NewGateway(&config.Config{}, ledger, nil), ledger, gid
}

func dispatchQENT01(
	t *testing.T,
	gw *Gateway,
	gid int64,
	sessionID string,
	stream bool,
	body string,
	hooks SegmentHooks,
) (*httptest.ResponseRecorder, bool, *BillingReceipt, error) {
	t.Helper()
	w := httptest.NewRecorder()
	hdr := http.Header{
		"Content-Type":          {"application/json"},
		"Anthropic-Version":     {"2023-06-01"},
		ClaudeCodeSessionHeader: {sessionID},
	}
	handled, receipt, err := gw.HandleSegment(context.Background(), SegmentRequest{
		GroupID:            &gid,
		UserID:             99010,
		Path:               "/v1/messages",
		Model:              "claude-sonnet-5-5",
		Stream:             stream,
		Header:             hdr,
		Body:               []byte(body),
		Response:           w,
		MaxAccountSwitches: 3,
		Hooks:              hooks,
	})
	return w, handled, receipt, err
}

func TestQENT01_UnifiedEnglishPrompts_429_529_503_AndCooldownClock(t *testing.T) {
	const (
		wantRateLimit   = "Current account has reached its rate limit. Please try starting a new conversation."
		wantOverloaded  = "Upstream service is temporarily overloaded. Please retry later."
		wantUnavailable = "Service temporarily unavailable. Please retry later or start a new conversation."
		userReq         = `{"model":"claude-sonnet-5-5","max_tokens":64,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hello"}]}`
	)

	t.Run("CooldownError_Unwrap_Error_And_RetryAfterSecondsAt", func(t *testing.T) {
		baseNow := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
		cdRate := &CooldownError{State: "rate_limited", Until: baseNow.Add(42*time.Second + 100*time.Millisecond)}
		require.ErrorIs(t, cdRate, ErrCellUnavailable, "CooldownError.Unwrap() must preserve ErrCellUnavailable for fresh-session failover")
		require.Equal(t, wantRateLimit, cdRate.Error())
		require.Equal(t, 43, cdRate.RetryAfterSecondsAt(baseNow, 300))
		require.Equal(t, 10, cdRate.RetryAfterSecondsAt(baseNow, 10))
		require.Equal(t, 0, cdRate.RetryAfterSecondsAt(baseNow.Add(60*time.Second), 300))

		cdOver := &CooldownError{State: "overloaded", Until: baseNow.Add(15 * time.Second)}
		require.ErrorIs(t, cdOver, ErrCellUnavailable)
		require.Equal(t, wantOverloaded, cdOver.Error())
		require.Equal(t, 15, cdOver.RetryAfterSecondsAt(baseNow, 300))

		require.Equal(t, wantUnavailable, ErrCellUnavailable.Error())
		require.False(t, containsHan(ErrCellUnavailable.Error()))
	})

	t.Run("bound_cooldown_rate_limited_and_overloaded_and_503_unavailable", func(t *testing.T) {
		acc := newQENT01CellAccount(99011, "cell-a", "key-a", 9901)
		gw, ledger, gid := newQENT01Fixture(t, acc)
		const sid = "sess-qen-t01-bound"

		// Pin session first.
		w1, handled, _, err := dispatchQENT01(t, gw, gid, sid, false, userReq, SegmentHooks{
			DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header: makeQENT01Header(
						"Content-Type", "application/json",
						SegmentOutcomeHeader, "accepted",
						TurnTerminalHeader, "true",
					),
					Body: io.NopCloser(strings.NewReader(`{"id":"msg_1","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)),
				}, nil
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, http.StatusOK, w1.Code)

		// 1. Bound rate_limited cooldown -> 429 rate_limit_error + unified English + Retry-After.
		untilRL := time.Now().Add(45 * time.Second)
		accRL := acc
		accRL.RateLimitResetAt = &untilRL
		ledger.PutAccount(accRL)
		wRL, handled, _, _ := dispatchQENT01(t, gw, gid, sid, false, userReq, SegmentHooks{})
		require.True(t, handled)
		require.Equal(t, http.StatusTooManyRequests, wRL.Code, wRL.Body.String())
		require.NotEmpty(t, wRL.Header().Get("Retry-After"))
		require.False(t, containsHan(wRL.Body.String()))
		require.JSONEq(t, `{"type":"error","error":{"type":"rate_limit_error","message":"`+wantRateLimit+`"}}`, wRL.Body.String())

		// 2. Bound overloaded cooldown -> 529 overloaded_error + unified English + Retry-After.
		untilOV := time.Now().Add(20 * time.Second)
		accOV := acc
		accOV.OverloadUntil = &untilOV
		ledger.PutAccount(accOV)
		wOV, handled, _, _ := dispatchQENT01(t, gw, gid, sid, false, userReq, SegmentHooks{})
		require.True(t, handled)
		require.Equal(t, 529, wOV.Code, wOV.Body.String())
		require.NotEmpty(t, wOV.Header().Get("Retry-After"))
		require.False(t, containsHan(wOV.Body.String()))
		require.JSONEq(t, `{"type":"error","error":{"type":"overloaded_error","message":"`+wantOverloaded+`"}}`, wOV.Body.String())

		// 3. Bound Cell disabled -> 503 api_error + clean English (zero Chinese).
		accOff := acc
		accOff.Schedulable = false
		ledger.PutAccount(accOff)
		w503, handled, _, _ := dispatchQENT01(t, gw, gid, sid, false, userReq, SegmentHooks{})
		require.True(t, handled)
		require.Equal(t, http.StatusServiceUnavailable, w503.Code, w503.Body.String())
		require.False(t, containsHan(w503.Body.String()))
		require.JSONEq(t, `{"type":"error","error":{"type":"api_error","message":"`+wantUnavailable+`"}}`, w503.Body.String())
	})

	t.Run("fresh_failover_exhausted_429_and_direct_429_use_unified_English", func(t *testing.T) {
		acc := newQENT01CellAccount(99012, "cell-single", "key-single", 9901)
		gw, _, gid := newQENT01Fixture(t, acc)

		w, handled, _, _ := dispatchQENT01(t, gw, gid, "sess-qen-t01-exhaust-429", false, userReq, SegmentHooks{
			DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusTooManyRequests,
					Header: makeQENT01Header(
						"Content-Type", "application/json",
						SegmentOutcomeHeader, "refused_before_start",
						ErrorCodeHeader, "upstream_rate_limited",
						"Retry-After", "27",
					),
					Body: io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"rate_limit_error","message":"upstream_rate_limited"}}`)),
				}, nil
			},
		})
		require.True(t, handled)
		require.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
		assertNoAGWHeaders(t, w.Header())
		require.Equal(t, "27", w.Header().Get("Retry-After"))
		require.JSONEq(t, `{"type":"error","error":{"type":"rate_limit_error","message":"`+wantRateLimit+`"}}`, w.Body.String())
	})
}

func TestQENT01_SSEInBandErrorSanitization_TerminalAndBilling(t *testing.T) {
	const (
		wantRateLimit  = "Current account has reached its rate limit. Please try starting a new conversation."
		wantOverloaded = "Upstream service is temporarily overloaded. Please retry later."
		streamReq      = `{"model":"claude-sonnet-5-5","max_tokens":64,"stream":true,"messages":[{"role":"user","content":"stream"}]}`
	)

	cases := []struct {
		name               string
		sseLines           []string
		wantErr            bool
		wantOutType        string
		wantOutMsg         string
		wantNotContain     []string
		wantStreamErrCode  int
		wantBillableInput  int
		wantBillableOutput int
	}{
		{
			name: "mislabelled_api_error_upstream_rate_limited_overwrites_type_and_sanitizes",
			sseLines: []string{
				`event: message_start`,
				`data: {"type":"message_start","message":{"id":"msg_rl","model":"claude-sonnet-5-5","usage":{"input_tokens":50,"output_tokens":1}}}`,
				``,
				`: agw-billable-usage {"input_tokens":50,"output_tokens":12}`,
				``,
				`event: error`,
				`data: {"type":"error","error":{"type":"api_error","message":"upstream_rate_limited"}}`,
				``,
			},
			wantErr:            false,
			wantOutType:        "rate_limit_error",
			wantOutMsg:         wantRateLimit,
			wantNotContain:     []string{"upstream_rate_limited", `"type":"api_error"`},
			wantStreamErrCode:  http.StatusTooManyRequests,
			wantBillableInput:  50,
			wantBillableOutput: 12,
		},
		{
			name: "mislabelled_api_error_upstream_overloaded_overwrites_type_and_sanitizes",
			sseLines: []string{
				`event: error`,
				`data: {"type":"error","error":{"type":"api_error","message":"upstream_overloaded"}}`,
				``,
			},
			wantErr:           false,
			wantOutType:       "overloaded_error",
			wantOutMsg:        wantOverloaded,
			wantNotContain:    []string{"upstream_overloaded", `"type":"api_error"`},
			wantStreamErrCode: 529,
		},
		{
			name: "internal_env_unsafe_and_agw_tokens_sanitized_to_503",
			sseLines: []string{
				`event: error`,
				`data: {"type":"error","error":{"type":"api_error","message":"ENV_UNSAFE: agw witness lease drift"}}`,
				``,
			},
			wantErr:           false,
			wantOutType:       "api_error",
			wantOutMsg:        "Service temporarily unavailable",
			wantNotContain:    []string{"ENV_UNSAFE", "agw", "witness", "lease"},
			wantStreamErrCode: http.StatusServiceUnavailable,
		},
		{
			name: "truncated_bare_event_error_without_data_stays_incomplete",
			sseLines: []string{
				`event: error`,
				``,
			},
			wantErr: true,
		},
		{
			name: "truncated_invalid_json_error_data_stays_incomplete",
			sseLines: []string{
				`event: error`,
				`data: {"type":"error","error":{"type":"rate_limit_error"`,
				``,
			},
			wantErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			acc := newQENT01CellAccount(99021, "cell-sse", "key-sse", 9901)
			gw, _, gid := newQENT01Fixture(t, acc)

			var gotStreamStatus int
			var gotStreamType, gotStreamMsg string
			var gotPayload []byte
			w, handled, receipt, err := dispatchQENT01(t, gw, gid, "sess-sse-"+tc.name, true, streamReq, SegmentHooks{
				DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
					return &http.Response{
						StatusCode: http.StatusOK,
						Header: makeQENT01Header(
							"Content-Type", "text/event-stream",
							SegmentOutcomeHeader, "accepted",
						),
						Body: io.NopCloser(strings.NewReader(strings.Join(tc.sseLines, "\n"))),
					}, nil
				},
				OnStreamError: func(errType, message string, statusCode int) {
					gotStreamType = errType
					gotStreamMsg = message
					gotStreamStatus = statusCode
				},
				OnResponsePayload: func(_ int, body []byte, _ *BillingUsage) {
					gotPayload = append([]byte(nil), body...)
				},
			})
			require.True(t, handled)
			if tc.wantErr {
				require.Error(t, err)
				require.Contains(t, err.Error(), "stream usage incomplete")
				return
			}
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, w.Code)
			require.NotEmpty(t, gotPayload, "raw error frame must still be reported to OnResponsePayload before rewrite")
			require.Equal(t, tc.wantStreamErrCode, gotStreamStatus)
			require.Equal(t, tc.wantOutType, gotStreamType)
			require.Equal(t, tc.wantOutMsg, gotStreamMsg)
			bodyStr := w.Body.String()
			require.Contains(t, bodyStr, `"type":"`+tc.wantOutType+`"`)
			require.Contains(t, bodyStr, tc.wantOutMsg)
			for _, bad := range tc.wantNotContain {
				require.NotContains(t, bodyStr, bad)
			}
			if tc.wantBillableInput > 0 || tc.wantBillableOutput > 0 {
				require.NotNil(t, receipt)
				require.Equal(t, tc.wantBillableInput, receipt.Usage.InputTokens)
				require.Equal(t, tc.wantBillableOutput, receipt.Usage.OutputTokens)
			}
		})
	}
}

func TestQENT01_SanitizeClientError_AllStatuses_And_XAGWErrorCode(t *testing.T) {
	cases := []struct {
		name            string
		status          int
		headers         http.Header
		body            string
		wantStatus      int
		wantErrType     string
		wantMsgContains string
		wantNotContain  []string
		wantShouldRetry string
		checkNoRetryHdr bool
	}{
		{
			name:            "405_method_not_allowed",
			status:          http.StatusMethodNotAllowed,
			headers:         http.Header{ErrorCodeHeader: {"method_not_allowed"}},
			body:            `{"type":"error","error":{"type":"invalid_request_error","message":"method not allowed"}}`,
			wantStatus:      http.StatusMethodNotAllowed,
			wantErrType:     "invalid_request_error",
			wantMsgContains: "not allowed",
			wantShouldRetry: "false",
		},
		{
			name:            "409_session_busy_by_header_only_clean_english_retryable",
			status:          http.StatusConflict,
			headers:         http.Header{ErrorCodeHeader: {"session_busy"}},
			body:            `{"type":"error","error":{"type":"conflict_error","message":"Another request is currently in progress"}}`,
			wantStatus:      http.StatusConflict,
			wantErrType:     "conflict_error",
			wantMsgContains: "Another request is currently in progress for this conversation. Please wait a moment and retry.",
			wantNotContain:  []string{"session_busy"},
			checkNoRetryHdr: true,
		},
		{
			name:            "409_legacy_session_busy_body_sanitized_to_conflict_error_clean_english",
			status:          http.StatusConflict,
			headers:         http.Header{},
			body:            `{"type":"error","error":{"type":"invalid_request_error","message":"session_busy"}}`,
			wantStatus:      http.StatusConflict,
			wantErrType:     "conflict_error",
			wantMsgContains: "Another request is currently in progress for this conversation. Please wait a moment and retry.",
			wantNotContain:  []string{"session_busy", "invalid_request_error"},
			checkNoRetryHdr: true,
		},
		{
			name:            "409_result_conflict_conflict_error_non_retryable",
			status:          http.StatusConflict,
			headers:         http.Header{ErrorCodeHeader: {"result_conflict"}},
			body:            `{"type":"error","error":{"type":"conflict_error","message":"Submitted tool results conflict with the pending tool calls for this conversation."}}`,
			wantStatus:      http.StatusConflict,
			wantErrType:     "conflict_error",
			wantMsgContains: "Submitted tool results conflict",
			wantShouldRetry: "false",
		},
		{
			name:            "409_legacy_env_unsafe_degraded_to_503",
			status:          http.StatusConflict,
			headers:         http.Header{ErrorCodeHeader: {"ENV_UNSAFE"}},
			body:            `{"type":"error","error":{"type":"api_error","message":"ENV_UNSAFE: proxy drift"}}`,
			wantStatus:      http.StatusServiceUnavailable,
			wantErrType:     "api_error",
			wantMsgContains: "Service temporarily unavailable",
			wantNotContain:  []string{"ENV_UNSAFE", "proxy"},
			wantShouldRetry: "false",
		},
		{
			name:            "410_tool_result_expired_passthrough_not_503",
			status:          http.StatusGone,
			headers:         http.Header{ErrorCodeHeader: {"tool_result_expired"}},
			body:            `{"type":"error","error":{"type":"invalid_request_error","message":"The tool execution window has expired and can no longer be resumed. Please send a new message to continue."}}`,
			wantStatus:      http.StatusGone,
			wantErrType:     "invalid_request_error",
			wantMsgContains: "window has expired",
			wantNotContain:  []string{"tool_result_expired"},
			wantShouldRetry: "false",
		},
		{
			name:            "502_bad_gateway_sanitized",
			status:          http.StatusBadGateway,
			headers:         http.Header{ErrorCodeHeader: {"worker_invalid_payload"}},
			body:            `{"type":"error","error":{"type":"api_error","message":"agw classifier returned malformed json"}}`,
			wantStatus:      http.StatusBadGateway,
			wantErrType:     "api_error",
			wantMsgContains: "invalid response",
			wantNotContain:  []string{"agw", "classifier"},
			checkNoRetryHdr: true,
		},
		{
			name:            "504_gateway_timeout_timeout_error",
			status:          http.StatusGatewayTimeout,
			headers:         http.Header{ErrorCodeHeader: {"gateway_timeout"}},
			body:            `{"type":"error","error":{"type":"timeout_error","message":"agw store lock wait exceeded"}}`,
			wantStatus:      http.StatusGatewayTimeout,
			wantErrType:     "timeout_error",
			wantMsgContains: "Gateway timed out waiting for upstream response. Please retry.",
			wantNotContain:  []string{"agw", "lock"},
			checkNoRetryHdr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			hdr := make(http.Header)
			for k, vals := range tc.headers {
				for _, v := range vals {
					hdr.Set(k, v)
				}
			}
			hdr.Set(OperationIDHeader, "agw-op-qen-t01")
			WriteClientError(rec, tc.status, hdr, []byte(tc.body), false, nil)
			require.Equal(t, tc.wantStatus, rec.Code, rec.Body.String())
			assertNoAGWHeaders(t, rec.Header())

			var env struct {
				Type  string `json:"type"`
				Error struct {
					Type    string `json:"type"`
					Message string `json:"message"`
				} `json:"error"`
			}
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &env))
			require.Equal(t, "error", env.Type)
			require.Equal(t, tc.wantErrType, env.Error.Type)
			require.Contains(t, env.Error.Message, tc.wantMsgContains)
			for _, bad := range tc.wantNotContain {
				require.NotContains(t, rec.Body.String(), bad)
			}
			if tc.wantShouldRetry != "" {
				require.Equal(t, tc.wantShouldRetry, rec.Header().Get("X-Should-Retry"))
			}
			if tc.checkNoRetryHdr {
				require.Empty(t, rec.Header().Get("X-Should-Retry"))
			}
		})
	}
}

func TestQENT01_FreshSessionFailoverRule_503_504_AndAmbiguous(t *testing.T) {
	const userReq = `{"model":"claude-sonnet-5-5","max_tokens":64,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"go"}]}`
	okResp := func() *http.Response {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header: makeQENT01Header(
				"Content-Type", "application/json",
				SegmentOutcomeHeader, "accepted",
				TurnTerminalHeader, "true",
			),
			Body: io.NopCloser(strings.NewReader(`{"id":"msg_ok","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok from b"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)),
		}
	}

	t.Run("fresh_503_ENV_UNSAFE_refused_before_start_fails_over_to_cell_b", func(t *testing.T) {
		accA := newQENT01CellAccount(99031, "cell-a", "key-a", 9901)
		accB := newQENT01CellAccount(99032, "cell-b", "key-b", 9901)
		gw, ledger, gid := newQENT01Fixture(t, accA, accB)

		var seen []string
		w, handled, _, err := dispatchQENT01(t, gw, gid, "sess-503-env-fo", false, userReq, SegmentHooks{
			DoIngress: func(_ context.Context, acc *CellAccount, _ *http.Request) (*http.Response, error) {
				seen = append(seen, acc.ExtraString("cell_id"))
				if len(seen) == 1 {
					return &http.Response{
						StatusCode: http.StatusServiceUnavailable,
						Header: makeQENT01Header(
							"Content-Type", "application/json",
							SegmentOutcomeHeader, "refused_before_start",
							ErrorCodeHeader, "ENV_UNSAFE",
							"X-Should-Retry", "false",
						),
						Body: io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"api_error","message":"ENV_UNSAFE"}}`)),
					}, nil
				}
				return okResp(), nil
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Len(t, seen, 2)
		require.NotEqual(t, seen[0], seen[1])
		require.Zero(t, ledger.TotalActiveHolds())
	})

	t.Run("fresh_504_refused_before_start_fails_over_to_cell_b", func(t *testing.T) {
		accA := newQENT01CellAccount(99033, "cell-a", "key-a", 9901)
		accB := newQENT01CellAccount(99034, "cell-b", "key-b", 9901)
		gw, ledger, gid := newQENT01Fixture(t, accA, accB)

		var seen []string
		w, handled, _, err := dispatchQENT01(t, gw, gid, "sess-504-refused-fo", false, userReq, SegmentHooks{
			DoIngress: func(_ context.Context, acc *CellAccount, _ *http.Request) (*http.Response, error) {
				seen = append(seen, acc.ExtraString("cell_id"))
				if len(seen) == 1 {
					return &http.Response{
						StatusCode: http.StatusGatewayTimeout,
						Header: makeQENT01Header(
							"Content-Type", "application/json",
							SegmentOutcomeHeader, "refused_before_start",
							ErrorCodeHeader, "gateway_timeout",
						),
						Body: io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"timeout_error","message":"lock wait timeout"}}`)),
					}, nil
				}
				return okResp(), nil
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Len(t, seen, 2)
		require.NotEqual(t, seen[0], seen[1])
		require.Zero(t, ledger.TotalActiveHolds())
	})

	t.Run("fresh_504_accepted_terminal_does_not_failover", func(t *testing.T) {
		accA := newQENT01CellAccount(99035, "cell-a", "key-a", 9901)
		accB := newQENT01CellAccount(99036, "cell-b", "key-b", 9901)
		gw, _, gid := newQENT01Fixture(t, accA, accB)

		var seen []string
		w, handled, _, _ := dispatchQENT01(t, gw, gid, "sess-504-accepted", false, userReq, SegmentHooks{
			DoIngress: func(_ context.Context, acc *CellAccount, _ *http.Request) (*http.Response, error) {
				seen = append(seen, acc.ExtraString("cell_id"))
				return &http.Response{
					StatusCode: http.StatusGatewayTimeout,
					Header: makeQENT01Header(
						"Content-Type", "application/json",
						SegmentOutcomeHeader, "accepted",
						TurnTerminalHeader, "true",
						ErrorCodeHeader, "gateway_timeout",
					),
					Body: io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"timeout_error","message":"timed out"}}`)),
				}, nil
			},
		})
		require.True(t, handled)
		require.Equal(t, http.StatusGatewayTimeout, w.Code, w.Body.String())
		require.Len(t, seen, 1, "504 with accepted outcome must not fail over")
		require.Contains(t, w.Body.String(), `"type":"timeout_error"`)
	})

	t.Run("fresh_504_missing_or_unknown_outcome_stays_fenced_ambiguous", func(t *testing.T) {
		for _, outcome := range []string{"", "unknown"} {
			t.Run("outcome_"+outcome, func(t *testing.T) {
				accA := newQENT01CellAccount(99037, "cell-a", "key-a", 9901)
				accB := newQENT01CellAccount(99038, "cell-b", "key-b", 9901)
				gw, ledger, gid := newQENT01Fixture(t, accA, accB)

				var seen []string
				sid := "sess-504-amb-" + outcome
				w, handled, _, _ := dispatchQENT01(t, gw, gid, sid, false, userReq, SegmentHooks{
					DoIngress: func(_ context.Context, acc *CellAccount, _ *http.Request) (*http.Response, error) {
						seen = append(seen, acc.ExtraString("cell_id"))
						hdr := http.Header{"Content-Type": {"application/json"}}
						if outcome != "" {
							hdr.Set(SegmentOutcomeHeader, outcome)
						}
						return &http.Response{
							StatusCode: http.StatusGatewayTimeout,
							Header:     hdr,
							Body:       io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"timeout_error","message":"upstream timeout"}}`)),
						}, nil
					},
				})
				require.True(t, handled)
				require.Equal(t, http.StatusGatewayTimeout, w.Code, w.Body.String())
				require.Len(t, seen, 1)
				require.Equal(t, 1, ledger.TotalActiveHolds(), "ambiguous 504 must leave provisional hold fenced")
			})
		}
	})

	t.Run("bound_503_ENV_UNSAFE_does_not_failover_and_preserves_should_retry_false", func(t *testing.T) {
		accA := newQENT01CellAccount(99039, "cell-a", "key-a", 9901)
		accB := newQENT01CellAccount(99040, "cell-b", "key-b", 9901)
		gw, _, gid := newQENT01Fixture(t, accA, accB)
		const sid = "sess-bound-503-env"

		var pinnedCell string
		w1, _, _, err := dispatchQENT01(t, gw, gid, sid, false, userReq, SegmentHooks{
			DoIngress: func(_ context.Context, acc *CellAccount, _ *http.Request) (*http.Response, error) {
				pinnedCell = acc.ExtraString("cell_id")
				return okResp(), nil
			},
		})
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, w1.Code)

		var seen []string
		w2, handled, _, _ := dispatchQENT01(t, gw, gid, sid, false, userReq, SegmentHooks{
			DoIngress: func(_ context.Context, acc *CellAccount, _ *http.Request) (*http.Response, error) {
				seen = append(seen, acc.ExtraString("cell_id"))
				return &http.Response{
					StatusCode: http.StatusServiceUnavailable,
					Header: makeQENT01Header(
						"Content-Type", "application/json",
						SegmentOutcomeHeader, "refused_before_start",
						ErrorCodeHeader, "ENV_UNSAFE",
						"X-Should-Retry", "false",
					),
					Body: io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"api_error","message":"ENV_UNSAFE"}}`)),
				}, nil
			},
		})
		require.True(t, handled)
		require.Equal(t, http.StatusServiceUnavailable, w2.Code, w2.Body.String())
		require.Equal(t, []string{pinnedCell}, seen)
		require.Equal(t, "false", w2.Header().Get("X-Should-Retry"))
		assertNoAGWHeaders(t, w2.Header())
	})
}
