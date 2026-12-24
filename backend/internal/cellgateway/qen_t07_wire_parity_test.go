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

	t.Run("sanitization_hardening_400_409_lease_word_boundary_and_malformed_sse", func(t *testing.T) {
		// 400 containing internal infra tokens ("lease", "witness") must be sanitized, never passed raw.
		for _, leaked := range []string{"lease expired for cell", "witness fencing mismatch"} {
			rec := httptest.NewRecorder()
			WriteClientError(rec, http.StatusBadRequest, nil, []byte(`{"type":"error","error":{"type":"invalid_request_error","message":"`+leaked+`"}}`), false, nil)
			require.Equal(t, http.StatusBadRequest, rec.Code)
			require.NotContains(t, strings.ToLower(rec.Body.String()), "lease")
			require.NotContains(t, strings.ToLower(rec.Body.String()), "witness")
			require.Contains(t, rec.Body.String(), `"Invalid request"`)
		}

		// Whole-word \blease\b must NOT falsely match ordinary English word "please".
		recPlease := httptest.NewRecorder()
		WriteClientError(recPlease, http.StatusBadRequest, nil, []byte(`{"type":"error","error":{"type":"invalid_request_error","message":"Invalid messages parameter, please check your input."}}`), false, nil)
		require.Equal(t, http.StatusBadRequest, recPlease.Code)
		require.Contains(t, recPlease.Body.String(), "please check your input.")

		// Empty-message 409 conflict_error must emit fallback message rather than passing empty message raw.
		recEmptyConflict := httptest.NewRecorder()
		WriteClientError(recEmptyConflict, http.StatusConflict, nil, []byte(`{"type":"error","error":{"type":"conflict_error","message":""}}`), false, nil)
		require.Equal(t, http.StatusConflict, recEmptyConflict.Code)
		require.Contains(t, recEmptyConflict.Body.String(), "conversation state conflict")

		// Malformed JSON SSE type:"error" line must be replaced with sanitized generic error frame.
		recMalformed := httptest.NewRecorder()
		acc := newQENT01CellAccount(99702, "cell-malformed-sse", "key-malformed", 9902)
		gw2, _, _ := newQENT01Fixture(t, acc)
		streamIn := "event: error\ndata: {\"type\":\"error\",\"error\":{\"message\":\"agw internal witness truncated\n\n"
		res, err := gw2.relayStreamingResponse(context.Background(), SegmentRequest{
			Response: recMalformed,
			Body:     []byte(`{"model":"claude-sonnet-5-5","stream":true}`),
		}, &acc, &http.Response{
			StatusCode: http.StatusOK,
			Header:     makeQENT01Header("Content-Type", "text/event-stream"),
			Body:       io.NopCloser(strings.NewReader(streamIn)),
		}, time.Now(), func() bool { return false })
		require.Error(t, err)
		require.True(t, res.streamErrorWritten)
		require.False(t, res.hasBillableUsage)
		require.NotContains(t, strings.ToLower(recMalformed.Body.String()), "witness")
		require.Contains(t, recMalformed.Body.String(), "Service temporarily unavailable")

		// Stream error with ZERO observed tokens followed by abrupt read error (ev.err != nil after sawTerminalEvent)
		// must keep hasBillableUsage=false (never force-set true after an SSE error frame).
		recPostErrZero := httptest.NewRecorder()
		prZero, pwZero := io.Pipe()
		go func() {
			_, _ = io.WriteString(pwZero, "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"rate_limit_error\",\"message\":\"upstream_rate_limited\"}}\n\n")
			_ = pwZero.CloseWithError(io.ErrUnexpectedEOF)
		}()
		resZero, errZero := gw2.relayStreamingResponse(context.Background(), SegmentRequest{
			Response: recPostErrZero,
			Body:     []byte(`{"model":"claude-sonnet-5-5","stream":true}`),
		}, &acc, &http.Response{
			StatusCode: http.StatusOK,
			Header:     makeQENT01Header("Content-Type", "text/event-stream"),
			Body:       prZero,
		}, time.Now(), func() bool { return false })
		require.NoError(t, errZero)
		require.True(t, resZero.streamErrorWritten)
		require.False(t, resZero.hasBillableUsage, "post-terminal read error after zero-usage SSE error must not mark hasBillableUsage=true")

		// Stream error AFTER observed tokens in message_start preserves partial billable usage even if EOF errors afterward.
		recPostErrPartial := httptest.NewRecorder()
		prPartial, pwPartial := io.Pipe()
		go func() {
			_, _ = io.WriteString(pwPartial, "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m2\",\"usage\":{\"input_tokens\":10,\"output_tokens\":2}}}\n\n")
			_, _ = io.WriteString(pwPartial, "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"rate_limit_error\",\"message\":\"upstream_rate_limited\"}}\n\n")
			_ = pwPartial.CloseWithError(io.ErrUnexpectedEOF)
		}()
		resPartial, errPartial := gw2.relayStreamingResponse(context.Background(), SegmentRequest{
			Response: recPostErrPartial,
			Body:     []byte(`{"model":"claude-sonnet-5-5","stream":true}`),
		}, &acc, &http.Response{
			StatusCode: http.StatusOK,
			Header:     makeQENT01Header("Content-Type", "text/event-stream"),
			Body:       prPartial,
		}, time.Now(), func() bool { return false })
		require.NoError(t, errPartial)
		require.True(t, resPartial.streamErrorWritten)
		require.True(t, resPartial.hasBillableUsage)
		require.Equal(t, 10, resPartial.usage.InputTokens)
	})

	t.Run("spec_review_fixes_history_diverged_sse_invalid_request_404_noretry_busy_and_mem_threshold_set", func(t *testing.T) {
		// SPEC-M1: Legacy 409 leaking "conversation_history_diverged ... enable history_fork" is sanitized to canonical English.
		recHist := httptest.NewRecorder()
		WriteClientError(recHist, http.StatusConflict, nil, []byte(`{"type":"error","error":{"type":"conflict_error","message":"conversation_history_diverged: earlier messages were edited or rewound; start a new conversation or enable history_fork"}}`), false, nil)
		require.Equal(t, http.StatusConflict, recHist.Code)
		require.Equal(t, "false", recHist.Header().Get("X-Should-Retry"))
		require.Contains(t, recHist.Body.String(), "Conversation history has diverged from the server state. Please start a new conversation.")
		require.NotContains(t, strings.ToLower(recHist.Body.String()), "history_fork")

		// SPEC-M3a: Legacy SSE emitting raw "upstream_invalid_request" is sanitized to canonical English.
		mappedStatus, mappedType, mappedMsg, _ := sanitizeStreamErrorFrame(`{"type":"error","error":{"type":"invalid_request_error","message":"upstream_invalid_request"}}`)
		require.Equal(t, http.StatusBadRequest, mappedStatus)
		require.Equal(t, "invalid_request_error", mappedType)
		require.Equal(t, "Invalid request rejected by upstream", mappedMsg)

		// SPEC-M3b: 404 responses default X-Should-Retry: false even when upstream omitted the header.
		rec404 := httptest.NewRecorder()
		WriteClientError(rec404, http.StatusNotFound, nil, []byte(`{"type":"error","error":{"type":"not_found_error","message":"model_not_found"}}`), false, nil)
		require.Equal(t, http.StatusNotFound, rec404.Code)
		require.Equal(t, "false", rec404.Header().Get("X-Should-Retry"))
		require.Contains(t, rec404.Body.String(), "model_not_found")

		rec404Route := httptest.NewRecorder()
		WriteClientError(rec404Route, http.StatusNotFound, nil, []byte(`{"type":"error","error":{"type":"not_found_error","message":"Not found"}}`), false, nil)
		require.Equal(t, http.StatusNotFound, rec404Route.Code)
		require.Equal(t, "false", rec404Route.Header().Get("X-Should-Retry"))

		// SPEC-M3c: ErrCellBusy must not leak internal topology terminology ("dedicated cells").
		require.NotContains(t, strings.ToLower(ErrCellBusy.Error()), "cell")
		require.Equal(t, ClientServiceBusyMessage, ErrCellBusy.Error())

		// SPEC-C2: MemCellLedgerAdapter.SelectAndLease respects PlatformSchedulingThresholdSet=true with threshold=0
		// even when the ledger still holds a stale platform threshold map entry.
		acc := newQENT01CellAccount(99703, "cell-mem-threshold-clear", "key-clear", 9903)
		now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
		_, ledger, gid := newQENT01Fixture(t, acc)
		ledger.SetNow(func() time.Time { return now })

		// Seed a confirmed binding while utilization is low.
		seedErr := ledger.SelectAndLease(context.Background(), LeaseRequest{
			Bound: false,
			Post: CellPost{
				Account: acc.ID,
				Target:  acc.TargetDigest(),
				Key:     SessionKey{Group: gid, User: 7, ID: "sess-mem-clear-1"},
				Model:   "claude-sonnet-5-5",
			},
		}, func(c context.Context, seg *ProvisionalSegment) (LeaseDisposition, error) {
			disp := seg.MarkDispatched()
			accSeg, aErr := disp.Accept(c)
			require.NoError(t, aErr)
			return accSeg.CompleteTurnTerminal(c)
		})
		require.NoError(t, seedErr)

		// Now raise utilization to 96% and configure a stale 95% platform threshold on the ledger.
		acc.Extra["quota_snapshot"] = map[string]any{
			"windows": []any{
				map[string]any{
					"kind":        "five_hour",
					"utilization": 96.0,
					"freshness":   "fresh",
					"observed_at": now.Add(-1 * time.Minute).Format(time.RFC3339),
					"resets_at":   now.Add(2 * time.Hour).Format(time.RFC3339),
				},
			},
		}
		acc.GroupIDs = []int64{gid}
		ledger.PutAccount(acc)
		ledger.SetPlatformSchedulingThreshold("anthropic", 95)

		// Without PlatformSchedulingThresholdSet, stale 95% ledger threshold blocks bound turn with CooldownError.
		errBlocked := ledger.SelectAndLease(context.Background(), LeaseRequest{
			Bound: true,
			Post: CellPost{
				Account: acc.ID,
				Target:  acc.TargetDigest(),
				Key:     SessionKey{Group: gid, User: 7, ID: "sess-mem-clear-1"},
				Model:   "claude-sonnet-5-5",
			},
		}, func(_ context.Context, seg *ProvisionalSegment) (LeaseDisposition, error) {
			return seg.AbortBeforeSend(), nil
		})
		var cdErr *CooldownError
		require.ErrorAs(t, errBlocked, &cdErr)

		// With PlatformSchedulingThresholdSet=true and PlatformSchedulingThreshold=0 (host cleared threshold),
		// MemCellLedgerAdapter must NOT fall back to the stale 95% map entry (matching PG adapter).
		entered := false
		errCleared := ledger.SelectAndLease(context.Background(), LeaseRequest{
			Bound: true,
			Post: CellPost{
				Account:                        acc.ID,
				Target:                         acc.TargetDigest(),
				Key:                            SessionKey{Group: gid, User: 7, ID: "sess-mem-clear-1"},
				Model:                          "claude-sonnet-5-5",
				PlatformSchedulingThreshold:    0,
				PlatformSchedulingThresholdSet: true,
			},
		}, func(_ context.Context, seg *ProvisionalSegment) (LeaseDisposition, error) {
			entered = true
			return seg.AbortBeforeSend(), nil
		})
		require.NoError(t, errCleared)
		require.True(t, entered)
	})
}
