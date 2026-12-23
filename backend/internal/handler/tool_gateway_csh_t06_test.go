//go:build unit

package handler

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func assertNoAGWResponseHeaders(t *testing.T, h http.Header) {
	t.Helper()
	for k := range h {
		require.False(t, strings.HasPrefix(strings.ToLower(k), "x-agw-"), "response header %q must never leak to external client", k)
	}
}

func TestToolGatewayZeroAGWHeadersAndOpsTelemetryAllStatuses(t *testing.T) {
	const reqBody = `{"model":"claude-sonnet-5-5","max_tokens":64,"stream":false,"messages":[{"role":"user","content":"hello"}]}`
	const reqStreamBody = `{"model":"claude-sonnet-5-5","max_tokens":64,"stream":true,"messages":[{"role":"user","content":"hello"}]}`

	t.Run("200 non-streaming strips X-AGW headers and maps sanitized x-request-id", func(t *testing.T) {
		f := cellGateway(t, func(*http.Request) (*http.Response, error) {
			hdr := make(http.Header)
			hdr.Set("Content-Type", "application/json")
			hdr.Set("X-AGW-Operation-Id", "agw-op-200-ns")
			hdr.Set("X-AGW-Billable-Usage", `{"input_tokens":5,"output_tokens":3}`)
			hdr.Set("X-AGW-Segment-Outcome", "accepted")
			hdr.Set("X-AGW-Turn-Terminal", "true")
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     hdr,
				Body:       io.NopCloser(strings.NewReader(`{"id":"msg_1","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)),
			}, nil
		})
		w := f.post("/v1/messages", reqBody)
		require.Equal(t, http.StatusOK, w.Code)
		assertNoAGWResponseHeaders(t, w.Header())
		reqID := w.Header().Get("x-request-id")
		require.NotEmpty(t, reqID)
		require.NotContains(t, strings.ToLower(reqID), "agw")
	})

	t.Run("200 streaming strips X-AGW headers and maps sanitized x-request-id", func(t *testing.T) {
		f := cellGateway(t, func(*http.Request) (*http.Response, error) {
			hdr := make(http.Header)
			hdr.Set("Content-Type", "text/event-stream")
			hdr.Set("X-AGW-Operation-Id", "agw_op_200_stream")
			hdr.Set("X-AGW-Segment-Outcome", "accepted")
			sse := "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_s\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude-sonnet-5-5\",\"content\":[],\"usage\":{\"input_tokens\":5,\"output_tokens\":0}}}\n\nevent: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":3}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     hdr,
				Body:       io.NopCloser(strings.NewReader(sse)),
			}, nil
		})
		w := f.post("/v1/messages", reqStreamBody)
		require.Equal(t, http.StatusOK, w.Code)
		assertNoAGWResponseHeaders(t, w.Header())
		reqID := w.Header().Get("x-request-id")
		require.NotEmpty(t, reqID)
		require.NotContains(t, strings.ToLower(reqID), "agw")
	})

	t.Run("200 preserves upstream x-request-id when already present", func(t *testing.T) {
		f := cellGateway(t, func(*http.Request) (*http.Response, error) {
			hdr := make(http.Header)
			hdr.Set("Content-Type", "application/json")
			hdr.Set("x-request-id", "req_upstream_real_42")
			hdr.Set("X-AGW-Operation-Id", "op-should-not-override")
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     hdr,
				Body:       io.NopCloser(strings.NewReader(`{"id":"msg_2","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)),
			}, nil
		})
		w := f.post("/v1/messages", reqBody)
		require.Equal(t, http.StatusOK, w.Code)
		assertNoAGWResponseHeaders(t, w.Header())
		require.Equal(t, "req_upstream_real_42", w.Header().Get("x-request-id"))
	})

	cases := []struct {
		name               string
		upstreamStatus     int
		upstreamHeaders    map[string]string
		upstreamBody       string
		wantClientStatus   int
		wantBodyContains   []string
		wantBodyNotContain []string
		wantShouldRetry    string // "" means check absent if checkShouldRetryEmpty
		checkRetryAbsent   bool
		wantRetryAfter     string
		wantOpsMsgContains string
	}{
		{
			name:               "400 concrete validation preserves detail and defaults X-Should-Retry false",
			upstreamStatus:     http.StatusBadRequest,
			upstreamHeaders:    map[string]string{"X-AGW-Operation-Id": "op-400"},
			upstreamBody:       `{"type":"error","error":{"type":"invalid_request_error","message":"messages.0.content: must not be empty"}}`,
			wantClientStatus:   http.StatusBadRequest,
			wantBodyContains:   []string{"invalid_request_error", "messages.0.content: must not be empty"},
			wantShouldRetry:    "false",
			wantOpsMsgContains: "messages.0.content: must not be empty",
		},
		{
			name:               "400 upstream_invalid_request sanitized",
			upstreamStatus:     http.StatusBadRequest,
			upstreamHeaders:    map[string]string{"X-AGW-Operation-Id": "op-400-up"},
			upstreamBody:       `{"type":"error","error":{"type":"invalid_request_error","message":"upstream_invalid_request"}}`,
			wantClientStatus:   http.StatusBadRequest,
			wantBodyContains:   []string{"invalid_request_error", "Invalid request rejected by upstream"},
			wantBodyNotContain: []string{"upstream_invalid_request"},
			wantShouldRetry:    "false",
			wantOpsMsgContains: "upstream_invalid_request",
		},
		{
			name:               "400 containing agw word neutralized",
			upstreamStatus:     http.StatusBadRequest,
			upstreamHeaders:    map[string]string{"X-AGW-Operation-Id": "op-400-agw"},
			upstreamBody:       `{"type":"error","error":{"type":"invalid_request_error","message":"invalid X-AGW-Branch header"}}`,
			wantClientStatus:   http.StatusBadRequest,
			wantBodyContains:   []string{"invalid_request_error"},
			wantBodyNotContain: []string{"AGW", "agw"},
			wantShouldRetry:    "false",
			wantOpsMsgContains: "X-AGW-Branch",
		},
		{
			name:               "401 cell_key refusal sanitized to 503 while Ops records 401 cell_route_unavailable",
			upstreamStatus:     http.StatusUnauthorized,
			upstreamHeaders:    map[string]string{"X-AGW-Operation-Id": "op-401-ck", "X-AGW-Ingress-Auth-Refused": "cell_key"},
			upstreamBody:       `{"type":"error","error":{"type":"authentication_error","message":"bad cell key"}}`,
			wantClientStatus:   http.StatusServiceUnavailable,
			wantBodyContains:   []string{"api_error", "Service temporarily unavailable"},
			wantBodyNotContain: []string{"cell_route_unavailable", "bad cell key"},
			wantOpsMsgContains: "cell_route_unavailable",
		},
		{
			name:               "401 upstream auth sanitized to 503 while Ops records 401 upstream_auth_unavailable",
			upstreamStatus:     http.StatusUnauthorized,
			upstreamHeaders:    map[string]string{"X-AGW-Operation-Id": "op-401-up", "X-Should-Retry": "false"},
			upstreamBody:       `{"type":"error","error":{"type":"authentication_error","message":"oauth expired"}}`,
			wantClientStatus:   http.StatusServiceUnavailable,
			wantBodyContains:   []string{"api_error", "Service temporarily unavailable"},
			wantBodyNotContain: []string{"upstream_auth_unavailable", "oauth expired"},
			wantShouldRetry:    "false",
			wantOpsMsgContains: "upstream_auth_unavailable",
		},
		{
			name:               "403 permission_error sanitized",
			upstreamStatus:     http.StatusForbidden,
			upstreamHeaders:    map[string]string{"X-AGW-Operation-Id": "op-403"},
			upstreamBody:       `{"type":"error","error":{"type":"permission_error","message":"internal_plan_gate_fable"}}`,
			wantClientStatus:   http.StatusForbidden,
			wantBodyContains:   []string{"permission_error", "Request not permitted for current plan or model"},
			wantBodyNotContain: []string{"internal_plan_gate_fable"},
			wantShouldRetry:    "false",
			wantOpsMsgContains: "internal_plan_gate_fable",
		},
		{
			name:               "404 model_not_found preserved",
			upstreamStatus:     http.StatusNotFound,
			upstreamHeaders:    map[string]string{"X-AGW-Operation-Id": "op-404-model"},
			upstreamBody:       `{"type":"error","error":{"type":"not_found_error","message":"model_not_found"}}`,
			wantClientStatus:   http.StatusNotFound,
			wantBodyContains:   []string{"not_found_error", "model_not_found"},
			wantOpsMsgContains: "model_not_found",
		},
		{
			name:               "404 unknown route sanitized to Route unavailable",
			upstreamStatus:     http.StatusNotFound,
			upstreamHeaders:    map[string]string{"X-AGW-Operation-Id": "op-404-route"},
			upstreamBody:       `{"type":"error","error":{"type":"not_found_error","message":"cell_internal_path_missing"}}`,
			wantClientStatus:   http.StatusNotFound,
			wantBodyContains:   []string{"not_found_error", "Route unavailable"},
			wantBodyNotContain: []string{"cell_internal_path_missing"},
			wantOpsMsgContains: "cell_internal_path_missing",
		},
		{
			name:               "409 session_busy sanitized to conflict_error clean English without forcing X-Should-Retry false",
			upstreamStatus:     http.StatusConflict,
			upstreamHeaders:    map[string]string{"X-AGW-Operation-Id": "op-409-busy"},
			upstreamBody:       `{"type":"error","error":{"type":"invalid_request_error","message":"session_busy"}}`,
			wantClientStatus:   http.StatusConflict,
			wantBodyContains:   []string{"conflict_error", "Another request is currently in progress for this conversation. Please wait a moment and retry."},
			wantBodyNotContain: []string{"session_busy", "invalid_request_error"},
			checkRetryAbsent:   true,
			wantOpsMsgContains: "session_busy",
		},
		{
			name:               "409 turn_interrupted preserved verbatim with X-Should-Retry false",
			upstreamStatus:     http.StatusConflict,
			upstreamHeaders:    map[string]string{"X-AGW-Operation-Id": "op-409-int", "X-Should-Retry": "false"},
			upstreamBody:       `{"type":"error","error":{"type":"invalid_request_error","message":"turn_interrupted"}}`,
			wantClientStatus:   http.StatusConflict,
			wantBodyContains:   []string{"turn_interrupted"},
			wantShouldRetry:    "false",
			wantOpsMsgContains: "turn_interrupted",
		},
		{
			name:               "409 ENV_UNSAFE sanitized to 503 with X-Should-Retry false",
			upstreamStatus:     http.StatusConflict,
			upstreamHeaders:    map[string]string{"X-AGW-Operation-Id": "op-409-env"},
			upstreamBody:       `{"type":"error","error":{"type":"api_error","message":"ENV_UNSAFE: egress proxy policy drift"}}`,
			wantClientStatus:   http.StatusServiceUnavailable,
			wantBodyContains:   []string{"api_error", "Service temporarily unavailable"},
			wantBodyNotContain: []string{"ENV_UNSAFE", "egress"},
			wantShouldRetry:    "false",
			wantOpsMsgContains: "ENV_UNSAFE",
		},
		{
			name:               "429 rate_limit_error sanitized with Retry-After preserved",
			upstreamStatus:     http.StatusTooManyRequests,
			upstreamHeaders:    map[string]string{"X-AGW-Operation-Id": "op-429", "Retry-After": "23", "X-Should-Retry": "true"},
			upstreamBody:       `{"type":"error","error":{"type":"rate_limit_error","message":"upstream_rate_limited"}}`,
			wantClientStatus:   http.StatusTooManyRequests,
			wantBodyContains:   []string{"rate_limit_error", "Current account has reached its rate limit. Please try starting a new conversation."},
			wantBodyNotContain: []string{"upstream_rate_limited"},
			wantShouldRetry:    "true",
			wantRetryAfter:     "23",
			wantOpsMsgContains: "upstream_rate_limited",
		},
		{
			name:               "529 overloaded_error sanitized with Retry-After preserved",
			upstreamStatus:     529,
			upstreamHeaders:    map[string]string{"X-AGW-Operation-Id": "op-529", "Retry-After": "11", "X-Should-Retry": "true"},
			upstreamBody:       `{"type":"error","error":{"type":"overloaded_error","message":"upstream_overloaded"}}`,
			wantClientStatus:   529,
			wantBodyContains:   []string{"overloaded_error", "Upstream service is temporarily overloaded. Please retry later."},
			wantBodyNotContain: []string{"upstream_overloaded"},
			wantShouldRetry:    "true",
			wantRetryAfter:     "11",
			wantOpsMsgContains: "upstream_overloaded",
		},
		{
			name:               "503 upstream_egress_challenged sanitized while preserving X-Should-Retry false",
			upstreamStatus:     http.StatusServiceUnavailable,
			upstreamHeaders:    map[string]string{"X-AGW-Operation-Id": "op-503-egress", "X-Should-Retry": "false"},
			upstreamBody:       `{"type":"error","error":{"type":"api_error","message":"upstream_egress_challenged"}}`,
			wantClientStatus:   http.StatusServiceUnavailable,
			wantBodyContains:   []string{"api_error", "Service temporarily unavailable"},
			wantBodyNotContain: []string{"upstream_egress_challenged", "egress"},
			wantShouldRetry:    "false",
			wantOpsMsgContains: "upstream_egress_challenged",
		},
		{
			name:               "503 EGRESS_EVIDENCE_UNAVAILABLE sanitized",
			upstreamStatus:     http.StatusServiceUnavailable,
			upstreamHeaders:    map[string]string{"X-AGW-Operation-Id": "op-503-ev", "X-Should-Retry": "false"},
			upstreamBody:       `{"type":"error","error":{"type":"api_error","message":"EGRESS_EVIDENCE_UNAVAILABLE: missing receipt"}}`,
			wantClientStatus:   http.StatusServiceUnavailable,
			wantBodyContains:   []string{"api_error", "Service temporarily unavailable"},
			wantBodyNotContain: []string{"EGRESS_EVIDENCE_UNAVAILABLE", "receipt"},
			wantShouldRetry:    "false",
			wantOpsMsgContains: "EGRESS_EVIDENCE_UNAVAILABLE",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := cellGateway(t, func(*http.Request) (*http.Response, error) {
				hdr := make(http.Header)
				hdr.Set("Content-Type", "application/json")
				for k, v := range tc.upstreamHeaders {
					hdr.Set(k, v)
				}
				return &http.Response{
					StatusCode: tc.upstreamStatus,
					Header:     hdr,
					Body:       io.NopCloser(strings.NewReader(tc.upstreamBody)),
				}, nil
			})

			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(reqBody))
			c.Request.Header = http.Header{
				"Content-Type":             {"application/json"},
				"X-Claude-Code-Session-Id": {"sess-t06-matrix"},
				"Anthropic-Version":        {"2023-06-01"},
			}
			c.Set(string(middleware.ContextKeyAPIKey), f.key)
			c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 1})

			f.handler.Messages(c)

			require.Equal(t, tc.wantClientStatus, w.Code, "body=%s", w.Body.String())
			assertNoAGWResponseHeaders(t, w.Header())
			reqID := w.Header().Get("x-request-id")
			require.NotEmpty(t, reqID, "must map X-AGW-Operation-Id to standard x-request-id")
			require.NotContains(t, strings.ToLower(reqID), "agw")

			for _, sub := range tc.wantBodyContains {
				require.Contains(t, w.Body.String(), sub)
			}
			for _, bad := range tc.wantBodyNotContain {
				require.NotContains(t, w.Body.String(), bad)
			}
			if tc.wantShouldRetry != "" {
				require.Equal(t, tc.wantShouldRetry, w.Header().Get("X-Should-Retry"))
			}
			if tc.checkRetryAbsent {
				require.Empty(t, w.Header().Get("X-Should-Retry"))
			}
			if tc.wantRetryAfter != "" {
				require.Equal(t, tc.wantRetryAfter, w.Header().Get("Retry-After"))
			}

			// Verify internal Ops telemetry recorded real upstream status, raw op ID, and internal message.
			require.Equal(t, tc.upstreamStatus, c.GetInt(service.OpsUpstreamStatusCodeKey))
			require.Contains(t, c.GetString(service.OpsUpstreamErrorMessageKey), tc.wantOpsMsgContains)
			rawEvents, ok := c.Get(service.OpsUpstreamErrorsKey)
			require.True(t, ok, "OpsUpstreamErrorsKey must be populated for every Cell non-2xx error")
			events, ok := rawEvents.([]*service.OpsUpstreamErrorEvent)
			require.True(t, ok)
			require.NotEmpty(t, events)
			lastEv := events[len(events)-1]
			require.Equal(t, tc.upstreamStatus, lastEv.UpstreamStatusCode)
			require.Equal(t, tc.upstreamHeaders["X-AGW-Operation-Id"], lastEv.UpstreamRequestID)
			require.Contains(t, lastEv.Message, tc.wantOpsMsgContains)
		})
	}
}

func TestToolGatewayFirstTurnFailoverExhaustedPreservesStatusAndHeaders(t *testing.T) {
	const freshReqBody = `{"model":"claude-sonnet-5-5","max_tokens":64,"stream":false,"messages":[{"role":"user","content":"start fresh turn"}]}`

	outcomes := []struct {
		name    string
		headers map[string]string
	}{
		{
			name:    "refused_before_start",
			headers: map[string]string{"X-AGW-Segment-Outcome": "refused_before_start"},
		},
		{
			name:    "accepted_turn_terminal",
			headers: map[string]string{"X-AGW-Segment-Outcome": "accepted", "X-AGW-Turn-Terminal": "true"},
		},
	}

	failCases := []struct {
		name             string
		upstreamStatus   int
		upstreamHeaders  map[string]string
		upstreamBody     string
		wantClientStatus int
		wantBodyContains string
		wantNotContain   string
		wantShouldRetry  string
		wantRetryAfter   string
	}{
		{
			name:             "503_egress_challenged_should_retry_false",
			upstreamStatus:   http.StatusServiceUnavailable,
			upstreamHeaders:  map[string]string{"X-AGW-Operation-Id": "op-fe-503", "X-Should-Retry": "false"},
			upstreamBody:     `{"type":"error","error":{"type":"api_error","message":"upstream_egress_challenged"}}`,
			wantClientStatus: http.StatusServiceUnavailable,
			wantBodyContains: "Service temporarily unavailable",
			wantNotContain:   "upstream_egress_challenged",
			wantShouldRetry:  "false",
		},
		{
			name:             "429_rate_limited_retry_after_17",
			upstreamStatus:   http.StatusTooManyRequests,
			upstreamHeaders:  map[string]string{"X-AGW-Operation-Id": "op-fe-429", "Retry-After": "17"},
			upstreamBody:     `{"type":"error","error":{"type":"rate_limit_error","message":"upstream_rate_limited"}}`,
			wantClientStatus: http.StatusTooManyRequests,
			wantBodyContains: "Current account has reached its rate limit. Please try starting a new conversation.",
			wantNotContain:   "upstream_rate_limited",
			wantRetryAfter:   "17",
		},
		{
			name:             "529_overloaded_retry_after_9",
			upstreamStatus:   529,
			upstreamHeaders:  map[string]string{"X-AGW-Operation-Id": "op-fe-529", "Retry-After": "9"},
			upstreamBody:     `{"type":"error","error":{"type":"overloaded_error","message":"upstream_overloaded"}}`,
			wantClientStatus: 529,
			wantBodyContains: "Upstream service is temporarily overloaded. Please retry later.",
			wantNotContain:   "upstream_overloaded",
			wantRetryAfter:   "9",
		},
		{
			name:             "404_model_not_found",
			upstreamStatus:   http.StatusNotFound,
			upstreamHeaders:  map[string]string{"X-AGW-Operation-Id": "op-fe-404"},
			upstreamBody:     `{"type":"error","error":{"type":"not_found_error","message":"model_not_found"}}`,
			wantClientStatus: http.StatusNotFound,
			wantBodyContains: "model_not_found",
		},
	}

	for _, oc := range outcomes {
		for _, fc := range failCases {
			t.Run(oc.name+"/"+fc.name, func(t *testing.T) {
				calls := 0
				f := cellGateway(t, func(*http.Request) (*http.Response, error) {
					calls++
					hdr := make(http.Header)
					hdr.Set("Content-Type", "application/json")
					for k, v := range oc.headers {
						hdr.Set(k, v)
					}
					for k, v := range fc.upstreamHeaders {
						hdr.Set(k, v)
					}
					return &http.Response{
						StatusCode: fc.upstreamStatus,
						Header:     hdr,
						Body:       io.NopCloser(strings.NewReader(fc.upstreamBody)),
					}, nil
				})

				w := httptest.NewRecorder()
				c, _ := gin.CreateTestContext(w)
				c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(freshReqBody))
				c.Request.Header = http.Header{
					"Content-Type":             {"application/json"},
					"X-Claude-Code-Session-Id": {"fresh-fe-" + oc.name + "-" + fc.name},
					"Anthropic-Version":        {"2023-06-01"},
				}
				c.Set(string(middleware.ContextKeyAPIKey), f.key)
				c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 1})

				f.handler.Messages(c)

				require.Equal(t, 1, calls)
				require.Equal(t, fc.wantClientStatus, w.Code, "body=%s", w.Body.String())
				assertNoAGWResponseHeaders(t, w.Header())
				require.NotEmpty(t, w.Header().Get("x-request-id"))
				require.NotContains(t, strings.ToLower(w.Header().Get("x-request-id")), "agw")
				require.Contains(t, w.Body.String(), fc.wantBodyContains)
				if fc.wantNotContain != "" {
					require.NotContains(t, w.Body.String(), fc.wantNotContain)
				}
				if fc.wantShouldRetry != "" {
					require.Equal(t, fc.wantShouldRetry, w.Header().Get("X-Should-Retry"))
				}
				if fc.wantRetryAfter != "" {
					require.Equal(t, fc.wantRetryAfter, w.Header().Get("Retry-After"))
				}
				// Provisional hold/post released cleanly and never pinned.
				require.Zero(t, f.ledger.TotalBindings())
				require.Zero(t, f.ledger.TotalActivePosts())
				require.Zero(t, f.ledger.TotalActiveHolds())
				// Ops recorded failover event with real status & op ID.
				require.Equal(t, fc.upstreamStatus, c.GetInt(service.OpsUpstreamStatusCodeKey))
				rawEvents, ok := c.Get(service.OpsUpstreamErrorsKey)
				require.True(t, ok)
				events := rawEvents.([]*service.OpsUpstreamErrorEvent)
				require.NotEmpty(t, events)
				require.Equal(t, fc.upstreamStatus, events[len(events)-1].UpstreamStatusCode)
				require.Equal(t, fc.upstreamHeaders["X-AGW-Operation-Id"], events[len(events)-1].UpstreamRequestID)
			})
		}
	}

	t.Run("streamStarted_wait_heartbeat_subpath_sanitizes_SSE_error_frame_and_records_intended_status", func(t *testing.T) {
		f := cellGateway(t, func(*http.Request) (*http.Response, error) { return nil, nil })
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		c.Header("Content-Type", "text/event-stream")
		_, _ = c.Writer.WriteString("event: ping\ndata: {\"type\": \"ping\"}\n\n")
		c.Writer.Flush()

		hdr := make(http.Header)
		hdr.Set("X-AGW-Operation-Id", "op-fe-stream-503")
		hdr.Set("X-Should-Retry", "false")
		f.handler.handleFailoverExhausted(c, &service.UpstreamFailoverError{
			CellFirstPostRefused: true,
			StatusCode:           http.StatusServiceUnavailable,
			ResponseBody:         []byte(`{"type":"error","error":{"type":"api_error","message":"upstream_egress_challenged"}}`),
			ResponseHeaders:      hdr,
		}, service.PlatformAnthropic, true)

		assertNoAGWResponseHeaders(t, w.Header())
		require.Contains(t, w.Body.String(), `"type":"api_error"`)
		require.Contains(t, w.Body.String(), `"message":"Service temporarily unavailable"`)
		require.NotContains(t, w.Body.String(), "upstream_egress_challenged")
		streamErr, ok := service.GetOpsStreamError(c)
		require.True(t, ok)
		require.Equal(t, http.StatusServiceUnavailable, streamErr.IntendedStatus)
	})
}
