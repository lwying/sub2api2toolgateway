//go:build unit

package cellgateway

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func newRBOT01CellAccount(id int64, cellID string, groupID int64) CellAccount {
	return CellAccount{
		ID:          id,
		Name:        cellID,
		Platform:    "anthropic",
		Type:        "apikey",
		Status:      "active",
		Schedulable: true,
		Concurrency: 4,
		Credentials: map[string]any{
			"api_key":  "secret-" + cellID,
			"base_url": "https://" + cellID + ".internal:8443",
		},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"cell_id":           cellID,
			"auth_mode":         "env",
			"max_scopes":        4,
			"max_main_sessions": 4,
		},
		GroupIDs: []int64{groupID},
	}
}

func newRBOT01Fixture(t *testing.T, groupID int64, accounts ...CellAccount) (*Gateway, *MemCellLedgerAdapter) {
	t.Helper()
	ctx := context.Background()
	ledger := NewMemCellLedgerAdapter()
	ledger.PutGroup(MemGroup{ID: groupID, Name: "tg-rbo", Platform: "anthropic"})
	for _, acc := range accounts {
		ledger.PutAccount(acc)
		ledger.BindAccountGroups(acc.ID, []int64{groupID})
		_, err := ledger.AdmitCell(ctx, acc.ID)
		require.NoError(t, err)
	}
	return NewGateway(&config.Config{}, ledger, nil), ledger
}

func makeRBOT01Header(kv ...string) http.Header {
	h := make(http.Header)
	for i := 0; i+1 < len(kv); i += 2 {
		h.Set(kv[i], kv[i+1])
	}
	return h
}

func assertRBOT01NoAGWHeaders(t *testing.T, h http.Header) {
	t.Helper()
	for k := range h {
		require.False(t, strings.HasPrefix(strings.ToLower(k), "x-agw-"), "outbound header leaked internal %s", k)
	}
}

func TestRBOT01_StateCommitted_409_And_503_ReleasesHoldPreservesStickyAndBills(t *testing.T) {
	const (
		groupID int64 = 9810
		userID  int64 = 98100
		reqBody       = `{"model":"claude-opus-5-6","max_tokens":1024,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"go"}]}`
	)
	gid := groupID

	dispatch := func(t *testing.T, gw *Gateway, sid string, stream bool, body string, hooks SegmentHooks) (*httptest.ResponseRecorder, bool, *BillingReceipt, error) {
		t.Helper()
		w := httptest.NewRecorder()
		headers := http.Header{
			"Content-Type":          {"application/json"},
			"Anthropic-Version":     {"2023-06-01"},
			ClaudeCodeSessionHeader: {sid},
		}
		handled, receipt, err := gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID:            &gid,
			UserID:             userID,
			Path:               "/v1/messages",
			Model:              "claude-opus-5-6",
			Stream:             stream,
			MaxAccountSwitches: 3,
			Header:             headers,
			Body:               []byte(body),
			Response:           w,
			Hooks:              hooks,
		})
		return w, handled, receipt, err
	}

	t.Run("bound 409 state_committed releases hold keeps 30d binding bills with model and strips headers", func(t *testing.T) {
		accA := newRBOT01CellAccount(98101, "cell-a", groupID)
		gw, ledger := newRBOT01Fixture(t, groupID, accA)
		const sid = "sess-rbo-t01-bound-409"

		// Pin session with an active tool_wait hold.
		ledger.SeedActiveParentHold(groupID, userID, sid, accA.ID, true)
		require.Equal(t, 1, ledger.TotalActiveHolds())

		var errEvents []UpstreamErrorEvent
		w, handled, receipt, err := dispatch(t, gw, sid, false, reqBody, SegmentHooks{
			OnUpstreamError: func(ev UpstreamErrorEvent) {
				errEvents = append(errEvents, ev)
			},
			DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusConflict,
					Header: makeRBOT01Header(
						"Content-Type", "application/json",
						SegmentOutcomeHeader, "accepted",
						TurnTerminalHeader, "state_committed",
						OperationIDHeader, "op-bound-409",
						"x-request-id", "req_bound_fallback",
						BillableUsageHeader, `{"input_tokens":1200,"output_tokens":45,"cache_read_input_tokens":8000,"model":"claude-opus-5-6"}`,
					),
					Body: io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"conflict_error","message":"Tool delivery or execution outcome could not be confirmed."}}`)),
				}, nil
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, http.StatusConflict, w.Code)
		assertRBOT01NoAGWHeaders(t, w.Header())

		// Hold released and 30d sticky binding kept.
		require.Equal(t, 0, ledger.TotalActiveHolds(), "state_committed must atomically release tool_gateway_run_holds")
		boundAcc, bound := ledger.InspectBinding(groupID, sid)
		require.True(t, bound)
		require.Equal(t, accA.ID, boundAcc)

		// BillingReceipt accurately populated from X-AGW-Billable-Usage & pre-strip header clone.
		require.NotNil(t, receipt)
		require.Equal(t, 1200, receipt.Usage.InputTokens)
		require.Equal(t, 45, receipt.Usage.OutputTokens)
		require.Equal(t, 8000, receipt.Usage.CacheReadInputTokens)
		require.Equal(t, "claude-opus-5-6", receipt.UpstreamResponseModel)
		require.Equal(t, "op-bound-409", receipt.RequestID)
		require.Equal(t, "op-bound-409", receipt.UpstreamHeaders.Get(OperationIDHeader))

		// UpstreamErrorEvent carries pre-strip SegmentOutcome.
		require.Len(t, errEvents, 1)
		require.Equal(t, "accepted", errEvents[0].SegmentOutcome)
	})

	t.Run("fresh post.New=true 409 state_committed persists 30d binding releases hold and never fails over", func(t *testing.T) {
		accA := newRBOT01CellAccount(98102, "cell-a", groupID)
		accB := newRBOT01CellAccount(98103, "cell-b", groupID)
		gw, ledger := newRBOT01Fixture(t, groupID, accA, accB)
		const sid = "sess-rbo-t01-fresh-409"

		var seen []int64
		w, handled, receipt, err := dispatch(t, gw, sid, false, reqBody, SegmentHooks{
			DoIngress: func(_ context.Context, acc *CellAccount, _ *http.Request) (*http.Response, error) {
				seen = append(seen, acc.ID)
				return &http.Response{
					StatusCode: http.StatusConflict,
					Header: makeRBOT01Header(
						"Content-Type", "application/json",
						SegmentOutcomeHeader, "accepted",
						TurnTerminalHeader, "state_committed",
						OperationIDHeader, "op-fresh-409",
						BillableUsageHeader, `{"input_tokens":500,"output_tokens":30,"model":"claude-opus-5-6"}`,
					),
					Body: io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"conflict_error","message":"Tool delivery could not be confirmed."}}`)),
				}, nil
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, http.StatusConflict, w.Code)
		assertRBOT01NoAGWHeaders(t, w.Header())
		require.Len(t, seen, 1, "state_committed on post.New=true must never fail over")
		require.Equal(t, 0, ledger.TotalActiveHolds(), "state_committed must release hold")
		boundAcc, bound := ledger.InspectBinding(groupID, sid)
		require.True(t, bound, "state_committed on post.New=true MUST persist 30d sticky binding")
		require.Equal(t, seen[0], boundAcc)
		require.NotNil(t, receipt)
		require.Equal(t, "claude-opus-5-6", receipt.UpstreamResponseModel)
		require.Equal(t, "op-fresh-409", receipt.RequestID)
	})

	for _, retryStatus := range []int{http.StatusServiceUnavailable, http.StatusTooManyRequests} {
		t.Run("fresh post.New=true retryable status with state_committed MUST NOT SettleBeforeBind or failover", func(t *testing.T) {
			accA := newRBOT01CellAccount(98104+int64(retryStatus), "cell-a", groupID)
			accB := newRBOT01CellAccount(98105+int64(retryStatus), "cell-b", groupID)
			gw, ledger := newRBOT01Fixture(t, groupID, accA, accB)
			sid := "sess-rbo-t01-fresh-retry-" + http.StatusText(retryStatus)

			var seen []int64
			w, handled, receipt, err := dispatch(t, gw, sid, false, reqBody, SegmentHooks{
				DoIngress: func(_ context.Context, acc *CellAccount, _ *http.Request) (*http.Response, error) {
					seen = append(seen, acc.ID)
					return &http.Response{
						StatusCode: retryStatus,
						Header: makeRBOT01Header(
							"Content-Type", "application/json",
							SegmentOutcomeHeader, "accepted",
							TurnTerminalHeader, "state_committed",
							OperationIDHeader, "op-fresh-retry",
							BillableUsageHeader, `{"input_tokens":750,"output_tokens":12,"model":"claude-opus-5-6"}`,
						),
						Body: io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"api_error","message":"upstream failed after tool commit"}}`)),
					}, nil
				},
			})
			require.NoError(t, err)
			require.True(t, handled)
			require.Equal(t, retryStatus, w.Code)
			assertRBOT01NoAGWHeaders(t, w.Header())
			require.Len(t, seen, 1, "state_committed MUST NOT failover on retryable status %d", retryStatus)
			require.Equal(t, 0, ledger.TotalActiveHolds(), "state_committed must release hold")
			boundAcc, bound := ledger.InspectBinding(groupID, sid)
			require.True(t, bound, "state_committed MUST persist 30d binding on retryable status %d", retryStatus)
			require.Equal(t, seen[0], boundAcc)
			require.NotNil(t, receipt)
			require.Equal(t, "claude-opus-5-6", receipt.UpstreamResponseModel)
		})
	}

	t.Run("fresh post.New=true 503 with true still runs SettleBeforeBind and fails over to second Cell", func(t *testing.T) {
		accA := newRBOT01CellAccount(98110, "cell-a", groupID)
		accB := newRBOT01CellAccount(98111, "cell-b", groupID)
		gw, ledger := newRBOT01Fixture(t, groupID, accA, accB)
		const sid = "sess-rbo-t01-fresh-true-fo"

		var seen []int64
		w, handled, _, err := dispatch(t, gw, sid, false, reqBody, SegmentHooks{
			DoIngress: func(_ context.Context, acc *CellAccount, _ *http.Request) (*http.Response, error) {
				seen = append(seen, acc.ID)
				if len(seen) == 1 {
					return &http.Response{
						StatusCode: http.StatusServiceUnavailable,
						Header: makeRBOT01Header(
							"Content-Type", "application/json",
							SegmentOutcomeHeader, "accepted",
							TurnTerminalHeader, "true",
						),
						Body: io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"api_error","message":"zero state failure"}}`)),
					}, nil
				}
				return &http.Response{
					StatusCode: http.StatusOK,
					Header: makeRBOT01Header(
						"Content-Type", "application/json",
						SegmentOutcomeHeader, "accepted",
						TurnTerminalHeader, "true",
					),
					Body: io.NopCloser(strings.NewReader(`{"id":"msg_ok","type":"message","role":"assistant","model":"claude-opus-5-6","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":10,"output_tokens":5}}`)),
				}, nil
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, http.StatusOK, w.Code)
		require.Len(t, seen, 2, "ZeroStateTrue on post.New=true must retain failover behavior")
		require.NotEqual(t, seen[0], seen[1])
		require.Equal(t, 0, ledger.TotalActiveHolds())
		boundAcc, bound := ledger.InspectBinding(groupID, sid)
		require.True(t, bound)
		require.Equal(t, seen[1], boundAcc)
	})

	t.Run("409 omitting TurnTerminal or with unknown value retains active hold", func(t *testing.T) {
		for _, hdrVal := range []string{"", "unknown_value"} {
			t.Run("val_"+hdrVal, func(t *testing.T) {
				accA := newRBOT01CellAccount(98112, "cell-a", groupID)
				gw, ledger := newRBOT01Fixture(t, groupID, accA)
				sid := "sess-rbo-t01-retain-" + hdrVal

				w, handled, _, err := dispatch(t, gw, sid, false, reqBody, SegmentHooks{
					DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
						h := makeRBOT01Header(
							"Content-Type", "application/json",
							SegmentOutcomeHeader, "accepted",
							ErrorCodeHeader, "session_busy",
						)
						if hdrVal != "" {
							h.Set(TurnTerminalHeader, hdrVal)
						}
						return &http.Response{
							StatusCode: http.StatusConflict,
							Header:     h,
							Body:       io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"conflict_error","message":"session_busy"}}`)),
						}, nil
					},
				})
				require.NoError(t, err)
				require.True(t, handled)
				require.Equal(t, http.StatusConflict, w.Code)
				assertRBOT01NoAGWHeaders(t, w.Header())
				require.Equal(t, 1, ledger.TotalActiveHolds(), "missing/unknown TurnTerminal must retain active hold")
			})
		}
	})

	t.Run("bound SubScope state_committed retires subscope fence while preserving parent ToolWait hold", func(t *testing.T) {
		accA := newRBOT01CellAccount(98113, "cell-a", groupID)
		gw, ledger := newRBOT01Fixture(t, groupID, accA)
		const sid = "sess-rbo-t01-subscope"

		ledger.SeedActiveParentHold(groupID, userID, sid, accA.ID, true)
		_, _, origFence, origOrder, _, origWait := ledger.InspectHoldView(accA.ID, sid)
		require.True(t, origWait)

		w := httptest.NewRecorder()
		headers := http.Header{
			"Content-Type":          {"application/json"},
			"Anthropic-Version":     {"2023-06-01"},
			ClaudeCodeSessionHeader: {sid},
			"X-Claude-Code-Agent-Id": {"subagent-rbo-1"},
		}
		handled, _, err := gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID:  &gid,
			UserID:   userID,
			Path:     "/v1/messages",
			Model:    "claude-opus-5-6",
			Stream:   false,
			Header:   headers,
			Body:     []byte(reqBody),
			Response: w,
			Hooks: SegmentHooks{
				DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
					return &http.Response{
						StatusCode: http.StatusConflict,
						Header: makeRBOT01Header(
							"Content-Type", "application/json",
							SegmentOutcomeHeader, "accepted",
							TurnTerminalHeader, "state_committed",
						),
						Body: io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"conflict_error","message":"Tool delivery could not be confirmed."}}`)),
					}, nil
				},
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, http.StatusConflict, w.Code)
		assertRBOT01NoAGWHeaders(t, w.Header())

		exists, _, fence, order, term, wait := ledger.InspectHoldView(accA.ID, sid)
		require.True(t, exists, "parent hold MUST remain active when SubScope ends with state_committed")
		require.Equal(t, origFence, fence)
		require.Equal(t, origOrder, order)
		require.False(t, term)
		require.True(t, wait)
		require.Equal(t, 0, ledger.CountSessionPosts(accA.ID, sid))
	})
}

func TestRBOT01_MainSessionStream_AgwTurnTerminal_ReleasesHoldOnDisconnectAndBillsModel(t *testing.T) {
	const (
		groupID int64 = 9812
		userID  int64 = 98120
		reqBody       = `{"model":"claude-opus-5-6","max_tokens":1024,"stream":true,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"go"}]}`
	)
	gid := groupID

	t.Run("main session stream error with agw-billable-usage model and agw-turn-terminal true", func(t *testing.T) {
		accA := newRBOT01CellAccount(98121, "cell-a", groupID)
		gw, ledger := newRBOT01Fixture(t, groupID, accA)
		const sid = "sess-rbo-t01-stream-normal"

		sse := strings.Join([]string{
			`: agw-billable-usage {"input_tokens":320,"output_tokens":18,"model":"claude-opus-5-6"}`,
			``,
			`: agw-turn-terminal true`,
			``,
			`event: error`,
			`data: {"type":"error","error":{"type":"conflict_error","message":"Tool delivery or execution outcome could not be confirmed."}}`,
			``,
		}, "\n")

		w := httptest.NewRecorder()
		handled, receipt, err := gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID: &gid,
			UserID:  userID,
			Path:    "/v1/messages",
			Model:   "claude-opus-5-6",
			Stream:  true,
			Header: http.Header{
				"Content-Type":          {"application/json"},
				"Anthropic-Version":     {"2023-06-01"},
				ClaudeCodeSessionHeader: {sid},
			},
			Body:     []byte(reqBody),
			Response: w,
			Hooks: SegmentHooks{
				DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
					return &http.Response{
						StatusCode: http.StatusOK,
						Header: makeRBOT01Header(
							"Content-Type", "text/event-stream",
							SegmentOutcomeHeader, "accepted",
							OperationIDHeader, "op-stream-err",
						),
						Body: io.NopCloser(strings.NewReader(sse)),
					}, nil
				},
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, http.StatusOK, w.Code)
		require.Equal(t, 0, ledger.TotalActiveHolds())
		require.NotContains(t, w.Body.String(), ": agw-")
		require.NotNil(t, receipt)
		require.Equal(t, 320, receipt.Usage.InputTokens)
		require.Equal(t, 18, receipt.Usage.OutputTokens)
		require.Equal(t, "claude-opus-5-6", receipt.UpstreamResponseModel)
		require.Equal(t, "op-stream-err", receipt.RequestID)
		require.Equal(t, "op-stream-err", receipt.UpstreamHeaders.Get(OperationIDHeader))
	})

	t.Run("main session stream disconnects after agw-turn-terminal true before event error frame still releases hold", func(t *testing.T) {
		accA := newRBOT01CellAccount(98122, "cell-a", groupID)
		gw, ledger := newRBOT01Fixture(t, groupID, accA)
		const sid = "sess-rbo-t01-stream-disconnect-before-err"

		// Stream delivers : agw-billable-usage and : agw-turn-terminal true, then closes EOF before event: error!
		// relayStreamingResponse returns relayErr != nil and streamErrorWritten == false.
		truncatedSSE := strings.Join([]string{
			`: agw-billable-usage {"input_tokens":410,"output_tokens":22,"model":"claude-opus-5-6"}`,
			``,
			`: agw-turn-terminal true`,
			``,
		}, "\n")

		w := httptest.NewRecorder()
		handled, receipt, err := gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID: &gid,
			UserID:  userID,
			Path:    "/v1/messages",
			Model:   "claude-opus-5-6",
			Stream:  true,
			Header: http.Header{
				"Content-Type":          {"application/json"},
				"Anthropic-Version":     {"2023-06-01"},
				ClaudeCodeSessionHeader: {sid},
			},
			Body:     []byte(reqBody),
			Response: w,
			Hooks: SegmentHooks{
				DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
					return &http.Response{
						StatusCode: http.StatusOK,
						Header: makeRBOT01Header(
							"Content-Type", "text/event-stream",
							SegmentOutcomeHeader, "accepted",
							OperationIDHeader, "op-stream-trunc",
						),
						Body: io.NopCloser(strings.NewReader(truncatedSSE)),
					}, nil
				},
			},
		})
		require.Error(t, err, "truncated stream without terminal SSE event returns relayErr")
		require.True(t, handled)
		require.Equal(t, 0, ledger.TotalActiveHolds(), "main-session : agw-turn-terminal true MUST release hold even when relayErr != nil before event: error")
		require.NotContains(t, w.Body.String(), ": agw-")
		require.NotNil(t, receipt)
		require.Equal(t, 410, receipt.Usage.InputTokens)
		require.Equal(t, 22, receipt.Usage.OutputTokens)
		require.Equal(t, "claude-opus-5-6", receipt.UpstreamResponseModel)
		require.Equal(t, "op-stream-trunc", receipt.RequestID)
	})

	t.Run("subscope stream client disconnect after agw-turn-terminal true releases subscope fence and preserves parent hold", func(t *testing.T) {
		accA := newRBOT01CellAccount(98123, "cell-a", groupID)
		gw, ledger := newRBOT01Fixture(t, groupID, accA)
		const sid = "sess-rbo-t01-subscope-stream-disconnect"

		ledger.SeedActiveParentHold(groupID, userID, sid, accA.ID, true)
		_, _, origFence, origOrder, _, origWait := ledger.InspectHoldView(accA.ID, sid)
		require.True(t, origWait)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		// Stream delivers : agw-turn-terminal true, then client cancels before event: error / message_stop!
		pr, pw := io.Pipe()
		go func() {
			_, _ = pw.Write([]byte(": agw-billable-usage {\"input_tokens\":90,\"output_tokens\":10,\"model\":\"claude-opus-5-6\"}\n\n: agw-turn-terminal true\n\n"))
			cancel()
			_ = pw.Close()
		}()

		w := httptest.NewRecorder()
		handled, receipt, err := gw.HandleSegment(ctx, SegmentRequest{
			GroupID: &gid,
			UserID:  userID,
			Path:    "/v1/messages",
			Model:   "claude-opus-5-6",
			Stream:  true,
			Header: http.Header{
				"Content-Type":           {"application/json"},
				"Anthropic-Version":      {"2023-06-01"},
				ClaudeCodeSessionHeader:  {sid},
				"X-Claude-Code-Agent-Id": {"subagent-stream-disc"},
			},
			Body:     []byte(reqBody),
			Response: w,
			Hooks: SegmentHooks{
				DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
					return &http.Response{
						StatusCode: http.StatusOK,
						Header: makeRBOT01Header(
							"Content-Type", "text/event-stream",
							SegmentOutcomeHeader, "accepted",
							OperationIDHeader, "op-sub-stream-disc",
						),
						Body: pr,
					}, nil
				},
			},
		})
		require.Error(t, err)
		require.True(t, handled)
		require.Equal(t, 0, ledger.CountSessionPosts(accA.ID, sid), "SubScope POST fence must be released on client disconnect after : agw-turn-terminal true")
		exists, _, fence, order, term, wait := ledger.InspectHoldView(accA.ID, sid)
		require.True(t, exists, "parent hold must stay intact")
		require.Equal(t, origFence, fence)
		require.Equal(t, origOrder, order)
		require.False(t, term)
		require.True(t, wait)
		require.NotNil(t, receipt)
		require.Equal(t, 90, receipt.Usage.InputTokens)
		require.Equal(t, "claude-opus-5-6", receipt.UpstreamResponseModel)
	})
}

func TestRBOT01_503_BillingReceipt_ClonedHeaders_ModelTruncation_And_SegmentOutcome(t *testing.T) {
	const (
		groupID int64 = 9813
		userID  int64 = 98130
		reqBody       = `{"model":"claude-haiku-5-5","max_tokens":64,"stream":false,"messages":[{"role":"user","content":"ping"}]}`
	)
	gid := groupID

	t.Run("503 clones upstream headers before stripping truncates oversized model and exposes SegmentOutcome", func(t *testing.T) {
		accA := newRBOT01CellAccount(98131, "cell-a", groupID)
		gw, _ := newRBOT01Fixture(t, groupID, accA)
		const sid = "sess-rbo-t01-503-audit"

		oversizedModel := strings.Repeat("m", responseModelMaxRunes+35)
		var capturedRespHeader http.Header
		var errEvents []UpstreamErrorEvent

		w := httptest.NewRecorder()
		handled, receipt, err := gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID: &gid,
			UserID:  userID,
			Path:    "/v1/messages",
			Model:   "claude-haiku-5-5",
			Stream:  false,
			Header: http.Header{
				"Content-Type":          {"application/json"},
				"Anthropic-Version":     {"2023-06-01"},
				ClaudeCodeSessionHeader: {sid},
			},
			Body:     []byte(reqBody),
			Response: w,
			Hooks: SegmentHooks{
				OnUpstreamError: func(ev UpstreamErrorEvent) {
					errEvents = append(errEvents, ev)
				},
				DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
					h := makeRBOT01Header(
						"Content-Type", "application/json",
						SegmentOutcomeHeader, "accepted",
						TurnTerminalHeader, "state_committed",
						OperationIDHeader, "op-503-audit",
						"x-request-id", "req_503_fallback",
						BillableUsageHeader, `{"input_tokens":12434,"output_tokens":4,"model":"`+oversizedModel+`"}`,
					)
					capturedRespHeader = h
					return &http.Response{
						StatusCode: http.StatusServiceUnavailable,
						Header:     h,
						Body:       io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"api_error","message":"Service temporarily unavailable"}}`)),
					}, nil
				},
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, http.StatusServiceUnavailable, w.Code)
		assertRBOT01NoAGWHeaders(t, w.Header())

		require.NotNil(t, receipt)
		require.Equal(t, "op-503-audit", receipt.RequestID)
		require.Len(t, []rune(receipt.UpstreamResponseModel), responseModelMaxRunes)
		require.Equal(t, strings.Repeat("m", responseModelMaxRunes), receipt.UpstreamResponseModel)
		require.Equal(t, "op-503-audit", receipt.UpstreamHeaders.Get(OperationIDHeader))
		require.Equal(t, "accepted", receipt.UpstreamHeaders.Get(SegmentOutcomeHeader), "cloned UpstreamHeaders must snapshot pre-strip headers")

		// Concurrent mutation on original resp.Header must not race with async billing reader or alter receipt.UpstreamHeaders.
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				capturedRespHeader.Set(OperationIDHeader, "mutated")
				capturedRespHeader.Del(BillableUsageHeader)
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				_ = receipt.UpstreamHeaders.Get(OperationIDHeader)
				_ = receipt.UpstreamHeaders.Get("x-request-id")
			}
		}()
		wg.Wait()
		require.Equal(t, "op-503-audit", receipt.UpstreamHeaders.Get(OperationIDHeader))

		require.Len(t, errEvents, 1)
		require.Equal(t, "accepted", errEvents[0].SegmentOutcome)
		require.Equal(t, "op-503-audit", errEvents[0].RequestID)
	})

	t.Run("refused_before_start 400 propagates SegmentOutcome and falls back to x-request-id when OperationId absent", func(t *testing.T) {
		accA := newRBOT01CellAccount(98132, "cell-a", groupID)
		gw, _ := newRBOT01Fixture(t, groupID, accA)
		const sid = "sess-rbo-t01-refused-400"

		var errEvents []UpstreamErrorEvent
		w := httptest.NewRecorder()
		handled, receipt, err := gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID: &gid,
			UserID:  userID,
			Path:    "/v1/messages",
			Model:   "claude-haiku-5-5",
			Stream:  false,
			Header: http.Header{
				"Content-Type":          {"application/json"},
				"Anthropic-Version":     {"2023-06-01"},
				ClaudeCodeSessionHeader: {sid},
			},
			Body:     []byte(reqBody),
			Response: w,
			Hooks: SegmentHooks{
				OnUpstreamError: func(ev UpstreamErrorEvent) {
					errEvents = append(errEvents, ev)
				},
				DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
					return &http.Response{
						StatusCode: http.StatusBadRequest,
						Header: makeRBOT01Header(
							"Content-Type", "application/json",
							SegmentOutcomeHeader, "refused_before_start",
							"x-request-id", "req_only_fallback",
						),
						Body: io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"invalid_request_error","message":"unsupported request field: safeguards"}}`)),
					}, nil
				},
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, http.StatusBadRequest, w.Code)
		require.Nil(t, receipt)
		require.Len(t, errEvents, 1)
		require.Equal(t, "refused_before_start", errEvents[0].SegmentOutcome)
		require.Equal(t, "req_only_fallback", errEvents[0].RequestID)
	})
}
