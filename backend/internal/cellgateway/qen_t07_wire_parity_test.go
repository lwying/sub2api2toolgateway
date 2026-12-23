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

	"github.com/stretchr/testify/require"
)

// TestQENT07_CrossRepoWireParityAndRollingUpgrade verifies that every canonical
// HTTP and SSE error emitted by Cell (agent-cli) — as well as legacy pre-QEN
// Cell error shapes during rolling upgrades — passes through Commercial Gateway
// (sub2api) with exact status/type preservation, 100% X-AGW-* header stripping,
// zero Chinese strings, and zero internal topology or raw snake_case leakage.
func TestQENT07_CrossRepoWireParityAndRollingUpgrade(t *testing.T) {
	t.Run("new_gateway_with_new_cell_canonical_http_matrix", func(t *testing.T) {
		cases := []struct {
			name          string
			status        int
			errType       string
			internalCode  string
			cellMessage   string
			retryAfter    string
			shouldRetry   string
			wantStatus    int
			wantType      string
			wantContains  string
			wantExactMsg  string
			wantForbidSub string
		}{
			{
				name:         "400_context_window_anchor",
				status:       http.StatusBadRequest,
				errType:      "invalid_request_error",
				internalCode: "model_context_window_exceeded",
				cellMessage:  "model_context_window_exceeded",
				shouldRetry:  "false",
				wantStatus:   http.StatusBadRequest,
				wantType:     "invalid_request_error",
				wantExactMsg: "model_context_window_exceeded",
			},
			{
				name:         "400_conversation_not_resumable_anchor",
				status:       http.StatusBadRequest,
				errType:      "invalid_request_error",
				internalCode: "conversation_not_resumable",
				cellMessage:  "conversation_not_resumable: this gateway has no session to continue this conversation; start a new conversation",
				shouldRetry:  "false",
				wantStatus:   http.StatusBadRequest,
				wantType:     "invalid_request_error",
				wantContains: "conversation_not_resumable",
			},
			{
				name:         "400_unknown_tool_use_id",
				status:       http.StatusBadRequest,
				errType:      "invalid_request_error",
				internalCode: "unknown_tool_use_id",
				cellMessage:  "Submitted tool result references an unknown or inactive tool call.",
				shouldRetry:  "false",
				wantStatus:   http.StatusBadRequest,
				wantType:     "invalid_request_error",
				wantContains: "unknown or inactive tool call",
			},
			{
				name:         "404_model_not_found_anchor",
				status:       http.StatusNotFound,
				errType:      "not_found_error",
				internalCode: "model_not_found",
				cellMessage:  "model_not_found",
				shouldRetry:  "false",
				wantStatus:   http.StatusNotFound,
				wantType:     "not_found_error",
				wantExactMsg: "model_not_found",
			},
			{
				name:         "409_session_busy_retryable",
				status:       http.StatusConflict,
				errType:      "conflict_error",
				internalCode: "session_busy",
				cellMessage:  "session_busy: Another request is currently in progress for this conversation. Please wait a moment and retry.",
				wantStatus:   http.StatusConflict,
				wantType:     "conflict_error",
				wantContains: "in progress",
			},
			{
				name:         "409_result_conflict_no_retry",
				status:       http.StatusConflict,
				errType:      "conflict_error",
				internalCode: "result_conflict",
				cellMessage:  "Submitted tool results conflict with the pending tool calls for this conversation.",
				shouldRetry:  "false",
				wantStatus:   http.StatusConflict,
				wantType:     "conflict_error",
				wantContains: "conflict with the pending tool calls",
			},
			{
				name:         "409_session_interrupted_no_retry",
				status:       http.StatusConflict,
				errType:      "conflict_error",
				internalCode: "session_interrupted",
				cellMessage:  "The previous turn was interrupted with an unresolved tool state. Continue in the same conversation without repeating the tool.",
				shouldRetry:  "false",
				wantStatus:   http.StatusConflict,
				wantType:     "conflict_error",
				wantContains: "without repeating the tool",
			},
			{
				name:         "410_tool_result_expired_no_retry",
				status:       http.StatusGone,
				errType:      "invalid_request_error",
				internalCode: "tool_result_expired",
				cellMessage:  "The tool execution window has expired and can no longer be resumed. Please send a new message to continue.",
				shouldRetry:  "false",
				wantStatus:   http.StatusGone,
				wantType:     "invalid_request_error",
				wantContains: "window has expired",
			},
			{
				name:         "413_request_too_large_no_retry",
				status:       http.StatusRequestEntityTooLarge,
				errType:      "request_too_large",
				internalCode: "request_too_large",
				cellMessage:  "Request exceeds the maximum allowed size.",
				shouldRetry:  "false",
				wantStatus:   http.StatusRequestEntityTooLarge,
				wantType:     "request_too_large",
				wantContains: "maximum allowed size",
			},
			{
				name:         "429_upstream_rate_limited_translated_to_english_prompt",
				status:       http.StatusTooManyRequests,
				errType:      "rate_limit_error",
				internalCode: "upstream_rate_limited",
				cellMessage:  "upstream_rate_limited",
				retryAfter:   "42",
				wantStatus:   http.StatusTooManyRequests,
				wantType:     "rate_limit_error",
				wantExactMsg: ClientRateLimitMessage,
			},
			{
				name:         "502_worker_invalid_payload",
				status:       http.StatusBadGateway,
				errType:      "api_error",
				internalCode: "worker_invalid_payload",
				cellMessage:  "Managed worker returned an invalid response. Please retry.",
				wantStatus:   http.StatusBadGateway,
				wantType:     "api_error",
				wantContains: "invalid response",
			},
			{
				name:         "503_env_unsafe_no_retry",
				status:       http.StatusServiceUnavailable,
				errType:      "api_error",
				internalCode: "env_unsafe",
				cellMessage:  "Service environment safety check failed. Request cannot be started.",
				shouldRetry:  "false",
				wantStatus:   http.StatusServiceUnavailable,
				wantType:     "api_error",
				wantContains: "Service temporarily unavailable",
			},
			{
				name:         "503_commit_unknown_no_retry",
				status:       http.StatusServiceUnavailable,
				errType:      "api_error",
				internalCode: "commit_unknown",
				cellMessage:  "State commit outcome could not be confirmed. Continue in the same conversation without repeating side effects.",
				shouldRetry:  "false",
				wantStatus:   http.StatusServiceUnavailable,
				wantType:     "api_error",
				wantContains: "Service temporarily unavailable",
			},
			{
				name:         "504_gateway_timeout",
				status:       http.StatusGatewayTimeout,
				errType:      "timeout_error",
				internalCode: "gateway_timeout",
				cellMessage:  "Request timed out waiting for internal state or upstream response. Please retry.",
				wantStatus:   http.StatusGatewayTimeout,
				wantType:     "timeout_error",
				wantContains: "timed out",
			},
			{
				name:         "529_upstream_overloaded",
				status:       529,
				errType:      "overloaded_error",
				internalCode: "upstream_overloaded",
				cellMessage:  "upstream_overloaded",
				retryAfter:   "15",
				wantStatus:   529,
				wantType:     "overloaded_error",
				wantExactMsg: ClientOverloadedMessage,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				rawBody, err := json.Marshal(map[string]any{
					"type": "error",
					"error": map[string]string{
						"type":    tc.errType,
						"message": tc.cellMessage,
					},
				})
				require.NoError(t, err)
				hdr := makeQENT01Header(
					"Content-Type", "application/json",
					ErrorCodeHeader, tc.internalCode,
					SegmentOutcomeHeader, "accepted",
					TurnTerminalHeader, "true",
					OperationIDHeader, "op-qen-t07",
				)
				if tc.retryAfter != "" {
					hdr.Set("Retry-After", tc.retryAfter)
				}
				if tc.shouldRetry != "" {
					hdr.Set("X-Should-Retry", tc.shouldRetry)
				}

				rec := httptest.NewRecorder()
				WriteClientError(rec, tc.status, hdr, rawBody, false, nil)
				require.Equal(t, tc.wantStatus, rec.Code, rec.Body.String())
				assertNoAGWHeaders(t, rec.Header())
				require.False(t, containsHan(rec.Body.String()), "Chinese text leaked: %s", rec.Body.String())
				if tc.retryAfter != "" {
					require.Equal(t, tc.retryAfter, rec.Header().Get("Retry-After"))
				}
				if tc.shouldRetry != "" {
					require.Equal(t, tc.shouldRetry, rec.Header().Get("X-Should-Retry"))
				}

				var env struct {
					Type  string `json:"type"`
					Error struct {
						Type    string `json:"type"`
						Message string `json:"message"`
					} `json:"error"`
				}
				require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &env))
				require.Equal(t, "error", env.Type)
				require.Equal(t, tc.wantType, env.Error.Type)
				if tc.wantExactMsg != "" {
					require.Equal(t, tc.wantExactMsg, env.Error.Message)
				}
				if tc.wantContains != "" {
					require.Contains(t, env.Error.Message, tc.wantContains)
				}
				if tc.wantForbidSub != "" {
					require.NotContains(t, rec.Body.String(), tc.wantForbidSub)
				}
			})
		}
	})

	t.Run("rolling_upgrade_new_gateway_with_legacy_cell_errors", func(t *testing.T) {
		// Old Cell emits 409 invalid_request_error "session_busy" without X-AGW-Error-Code.
		recBusy := httptest.NewRecorder()
		WriteClientError(recBusy, http.StatusConflict, nil, []byte(`{"type":"error","error":{"type":"invalid_request_error","message":"session_busy"}}`), false, nil)
		require.Equal(t, http.StatusConflict, recBusy.Code)
		require.Contains(t, recBusy.Body.String(), `"conflict_error"`)
		require.NotContains(t, recBusy.Body.String(), `"session_busy"`)
		require.False(t, containsHan(recBusy.Body.String()))

		// Old Cell emits 409 invalid_request_error "turn_interrupted" without X-AGW-Error-Code -> upgraded to conflict_error + X-Should-Retry: false.
		recInt := httptest.NewRecorder()
		WriteClientError(recInt, http.StatusConflict, nil, []byte(`{"type":"error","error":{"type":"invalid_request_error","message":"turn_interrupted"}}`), false, nil)
		require.Equal(t, http.StatusConflict, recInt.Code)
		require.Contains(t, recInt.Body.String(), `"conflict_error"`)
		require.Equal(t, "false", recInt.Header().Get("X-Should-Retry"))
		require.False(t, containsHan(recInt.Body.String()))

		// Old Cell emits SSE error with api_error + upstream_rate_limited -> Gateway rewrites type to rate_limit_error + English prompt.
		acc := newQENT01CellAccount(99701, "cell-legacy-sse", "key-legacy", 9901)
		gw, _, gid := newQENT01Fixture(t, acc)
		sseBody := "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m1\",\"usage\":{\"input_tokens\":5,\"output_tokens\":1}}}\n\n" +
			"event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"api_error\",\"message\":\"upstream_rate_limited\"}}\n\n"
		w, handled, _, err := dispatchQENT01(t, gw, gid, "sess-qen-t07-legacy-sse", true, `{"model":"claude-sonnet-5-5","max_tokens":64,"stream":true,"messages":[{"role":"user","content":"hi"}]}`, SegmentHooks{
			DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     makeQENT01Header("Content-Type", "text/event-stream", SegmentOutcomeHeader, "accepted"),
					Body:       io.NopCloser(strings.NewReader(sseBody)),
				}, nil
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, http.StatusOK, w.Code)
		assertNoAGWHeaders(t, w.Header())
		require.Contains(t, w.Body.String(), `"type":"rate_limit_error"`)
		require.Contains(t, w.Body.String(), ClientRateLimitMessage)
		require.False(t, containsHan(w.Body.String()))
	})
}
