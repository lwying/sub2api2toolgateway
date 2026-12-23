//go:build unit

package cellgateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
)

type dprT05PartialWriteRecorder struct {
	header      http.Header
	statusCode  int
	buf         bytes.Buffer
	failOnMatch string
	partialByte bool
	onFail      func()
	failed      bool
}

func newDPRT05Recorder(failOnMatch string, partialByte bool, onFail func()) *dprT05PartialWriteRecorder {
	return &dprT05PartialWriteRecorder{
		header:      make(http.Header),
		failOnMatch: failOnMatch,
		partialByte: partialByte,
		onFail:      onFail,
	}
}

func (r *dprT05PartialWriteRecorder) Header() http.Header { return r.header }
func (r *dprT05PartialWriteRecorder) WriteHeader(code int) {
	if r.statusCode == 0 {
		r.statusCode = code
	}
}
func (r *dprT05PartialWriteRecorder) Flush() {}
func (r *dprT05PartialWriteRecorder) Write(p []byte) (int, error) {
	if r.failed {
		return 0, errors.New("client connection reset")
	}
	if r.failOnMatch != "" && bytes.Contains(p, []byte(r.failOnMatch)) {
		r.failed = true
		if r.onFail != nil {
			r.onFail()
		}
		if r.partialByte && len(p) > 0 {
			r.buf.WriteByte(p[0])
			return 1, errors.New("client connection reset after 1 byte")
		}
		return 0, errors.New("client connection reset before write")
	}
	return r.buf.Write(p)
}

func newDPRT05GatewayAndLedger(t *testing.T, baseNow time.Time) (*Gateway, *MemCellLedgerAdapter, int64, int64, *time.Time) {
	t.Helper()
	now := baseNow
	ledger := NewMemCellLedgerAdapter()
	ledger.SetNow(func() time.Time { return now })
	groupID := ledger.PutGroup(MemGroup{ID: 55, Name: "dpr-t05-group", Platform: "anthropic"})
	accID := ledger.PutAccount(CellAccount{
		ID:          5501,
		Name:        "cell-dpr-t05",
		Platform:    "anthropic",
		Type:        "apikey",
		Status:      "active",
		Schedulable: true,
		Priority:    1,
		Concurrency: 1,
		GroupIDs:    []int64{groupID},
		Credentials: map[string]any{
			"base_url": "https://cell-t05.internal:8443",
			"api_key":  "cell-secret-t05",
		},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"cell_id":           "cell-t05",
			"auth_mode":         "env",
			"max_scopes":        1,
			"max_main_sessions": 1,
		},
	})
	ledger.BindAccountGroups(accID, []int64{groupID})
	if _, err := ledger.AdmitCell(context.Background(), accID); err != nil {
		t.Fatalf("AdmitCell: %v", err)
	}
	gw := NewGateway(&config.Config{}, ledger, nil)
	return gw, ledger, groupID, accID, &now
}

func dprT05ToolUseSSEBody(cancelToken string) string {
	var b strings.Builder
	b.WriteString("event: message_start\n")
	b.WriteString(`data: {"type":"message_start","message":{"id":"msg_t05","type":"message","role":"assistant","model":"claude-opus-4-7","content":[],"stop_reason":null,"usage":{"input_tokens":10,"output_tokens":1}}}` + "\n\n")
	b.WriteString("event: content_block_start\n")
	b.WriteString(`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}` + "\n\n")
	b.WriteString("event: content_block_delta\n")
	b.WriteString(`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"checking..."}}` + "\n\n")
	b.WriteString("event: content_block_stop\n")
	b.WriteString(`data: {"type":"content_block_stop","index":0}` + "\n\n")
	b.WriteString("event: content_block_start\n")
	b.WriteString(`data: {"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"toolu_t05_1","name":"Read","input":{}}}` + "\n\n")
	b.WriteString("event: content_block_delta\n")
	b.WriteString(`data: {"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"path\":\"a.txt\"}"}}` + "\n\n")
	b.WriteString("event: content_block_stop\n")
	b.WriteString(`data: {"type":"content_block_stop","index":1}` + "\n\n")
	if cancelToken != "" {
		b.WriteString(": agw-run-cancel-token " + cancelToken + "\n\n")
	}
	b.WriteString(": agw-billable-usage {\"input_tokens\":10,\"output_tokens\":12,\"cache_read_input_tokens\":0,\"cache_creation_input_tokens\":0}\n\n")
	b.WriteString("event: message_delta\n")
	b.WriteString(`data: {"type":"message_delta","delta":{"stop_reason":"tool_use","stop_sequence":null},"usage":{"output_tokens":12}}` + "\n\n")
	b.WriteString("event: message_stop\n")
	b.WriteString(`data: {"type":"message_stop"}` + "\n\n")
	return b.String()
}

func TestDPRT05ZeroDeliveryDisconnectAbortAndFallback(t *testing.T) {
	baseNow := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)

	t.Run("Case1_StreamingZeroDeliveryBeforeToolUse_AbortsAndReleasesHoldImmediately", func(t *testing.T) {
		gw, ledger, groupID, accID, _ := newDPRT05GatewayAndLedger(t, baseNow)
		gid := groupID

		var abortMu sync.Mutex
		var abortPaths []string
		var abortTokens []string
		var abortOpIDs []string
		var abortAPIKeys []string
		var abortSessions []string
		var upstreamErrors atomic.Int32

		reqCtx, cancelReq := context.WithCancel(context.Background())
		defer cancelReq()

		// Disconnect right before the tool_use content_block_start line is written (0 bytes of tool_use delivered).
		rec := newDPRT05Recorder(`"type":"tool_use"`, false, func() { cancelReq() })

		body := []byte(`{"model":"claude-opus-4-7","stream":true,"max_tokens":128,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"read a.txt"}]}`)
		hdr := http.Header{
			"Content-Type":             {"application/json"},
			"X-Claude-Code-Session-Id": {"sess-t05-zero-stream"},
			"Anthropic-Version":        {"2023-06-01"},
		}

		handled, _, err := gw.HandleSegment(reqCtx, SegmentRequest{
			GroupID:  &gid,
			UserID:   901,
			Path:     "/v1/messages",
			Model:    "claude-opus-4-7",
			Stream:   true,
			Header:   hdr,
			Body:     body,
			Response: rec,
			Hooks: SegmentHooks{
				OnUpstreamError: func(UpstreamErrorEvent) { upstreamErrors.Add(1) },
				DoIngress: func(_ context.Context, _ *CellAccount, httpReq *http.Request) (*http.Response, error) {
					if httpReq.URL.Path == "/v1/messages/disconnect_abort" {
						raw, _ := io.ReadAll(httpReq.Body)
						var payload struct {
							CancelToken string `json:"cancel_token"`
							OperationID string `json:"operation_id"`
						}
						_ = json.Unmarshal(raw, &payload)
						abortMu.Lock()
						abortPaths = append(abortPaths, httpReq.URL.Path)
						abortTokens = append(abortTokens, payload.CancelToken)
						abortOpIDs = append(abortOpIDs, payload.OperationID)
						abortAPIKeys = append(abortAPIKeys, httpReq.Header.Get("X-Api-Key"))
						abortSessions = append(abortSessions, httpReq.Header.Get("X-Claude-Code-Session-Id"))
						abortMu.Unlock()
						return &http.Response{
							StatusCode: http.StatusOK,
							Header:     http.Header{"Content-Type": {"application/json"}},
							Body:       io.NopCloser(strings.NewReader(`{"type":"disconnect_abort","aborted":true}`)),
						}, nil
					}
					h := make(http.Header)
					h.Set("Content-Type", "text/event-stream")
					h.Set(SegmentOutcomeHeader, "accepted")
					h.Set(RunCancelTokenHeader, "tok-header-fallback")
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     h,
						Body:       io.NopCloser(strings.NewReader(dprT05ToolUseSSEBody("tok-stream-batch-1"))),
					}, nil
				},
			},
		})
		if err != nil || !handled {
			t.Fatalf("HandleSegment handled=%v err=%v", handled, err)
		}
		if rec.statusCode != http.StatusOK {
			t.Fatalf("HTTP status=%d body=%s", rec.statusCode, rec.buf.String())
		}

		// Outbound must NEVER leak X-AGW-Run-Cancel-Token or : agw-run-cancel-token.
		if got := rec.Header().Get(RunCancelTokenHeader); got != "" {
			t.Fatalf("leaked %s outbound: %q", RunCancelTokenHeader, got)
		}
		if strings.Contains(rec.buf.String(), "agw-run-cancel-token") || strings.Contains(rec.buf.String(), "tok-stream-batch-1") {
			t.Fatalf("leaked cancel token into SSE body: %s", rec.buf.String())
		}

		abortMu.Lock()
		gotPaths := append([]string(nil), abortPaths...)
		gotTokens := append([]string(nil), abortTokens...)
		gotOpIDs := append([]string(nil), abortOpIDs...)
		gotKeys := append([]string(nil), abortAPIKeys...)
		gotSessions := append([]string(nil), abortSessions...)
		abortMu.Unlock()

		if len(gotPaths) != 1 || gotPaths[0] != "/v1/messages/disconnect_abort" {
			t.Fatalf("expected 1 disconnect_abort call, got %v", gotPaths)
		}
		if gotTokens[0] != "tok-stream-batch-1" {
			t.Fatalf("cancel_token = %q, want tok-stream-batch-1", gotTokens[0])
		}
		if gotOpIDs[0] == "" {
			t.Fatal("operation_id must be non-empty")
		}
		if gotKeys[0] != "cell-secret-t05" || gotSessions[0] != "sess-t05-zero-stream" {
			t.Fatalf("abort headers mismatch: key=%q session=%q", gotKeys[0], gotSessions[0])
		}

		// 0s instant hold release, 30d sticky binding preserved, zero upstream errors.
		exists, _, _, _, _, _ := ledger.InspectHoldView(accID, "sess-t05-zero-stream")
		if exists {
			t.Fatal("expected tool_gateway_run_holds to be released immediately (0s) after 200 disconnect_abort")
		}
		if posts := ledger.CountSessionPosts(accID, "sess-t05-zero-stream"); posts != 0 {
			t.Fatalf("expected 0 remaining run_posts, got %d", posts)
		}
		boundAcc, boundOK := ledger.InspectBinding(groupID, "sess-t05-zero-stream")
		if !boundOK || boundAcc != accID {
			t.Fatalf("30d sticky binding must be preserved: boundOK=%v boundAcc=%d", boundOK, boundAcc)
		}
		if upstreamErrors.Load() != 0 {
			t.Fatalf("expected 0 upstream errors, got %d", upstreamErrors.Load())
		}
	})

	t.Run("Case2_HalfDeliveryCounterexample_1ByteToolUseWrittenNeverAborts", func(t *testing.T) {
		gw, ledger, groupID, accID, _ := newDPRT05GatewayAndLedger(t, baseNow)
		gid := groupID

		var abortCalls atomic.Int32
		reqCtx, cancelReq := context.WithCancel(context.Background())
		defer cancelReq()

		// Write 1 byte of the tool_use content_block_start line BEFORE failing!
		rec := newDPRT05Recorder(`"type":"tool_use"`, true, func() { cancelReq() })

		body := []byte(`{"model":"claude-opus-4-7","stream":true,"max_tokens":128,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"run tool"}]}`)
		hdr := http.Header{
			"Content-Type":             {"application/json"},
			"X-Claude-Code-Session-Id": {"sess-t05-half-delivery"},
		}

		handled, _, err := gw.HandleSegment(reqCtx, SegmentRequest{
			GroupID:  &gid,
			UserID:   902,
			Path:     "/v1/messages",
			Model:    "claude-opus-4-7",
			Stream:   true,
			Header:   hdr,
			Body:     body,
			Response: rec,
			Hooks: SegmentHooks{
				DoIngress: func(_ context.Context, _ *CellAccount, httpReq *http.Request) (*http.Response, error) {
					if httpReq.URL.Path == "/v1/messages/disconnect_abort" {
						abortCalls.Add(1)
						return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{}`))}, nil
					}
					h := make(http.Header)
					h.Set("Content-Type", "text/event-stream")
					h.Set(SegmentOutcomeHeader, "accepted")
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     h,
						Body:       io.NopCloser(strings.NewReader(dprT05ToolUseSSEBody("tok-half-1"))),
					}, nil
				},
			},
		})
		if err != nil || !handled {
			t.Fatalf("HandleSegment handled=%v err=%v", handled, err)
		}
		if rec.statusCode != http.StatusOK {
			t.Fatalf("HTTP status=%d body=%s", rec.statusCode, rec.buf.String())
		}
		if abortCalls.Load() != 0 {
			t.Fatalf("ADR-0002 violation: half-delivered tool_use triggered %d disconnect_abort calls!", abortCalls.Load())
		}
		exists, provisional, _, _, terminalSeen, toolWait := ledger.InspectHoldView(accID, "sess-t05-half-delivery")
		if !exists || provisional || terminalSeen || !toolWait {
			t.Fatalf("half-delivery must stay conservative tool_wait=true: exists=%v prov=%v term=%v toolWait=%v", exists, provisional, terminalSeen, toolWait)
		}
	})

	t.Run("Case3_LegacyCellFallback_404_405_Timeout_KeepsPostMarksTerminal5mFenceZeroCooldown", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			abortStatus int
			abortErr    error
			omitToken   bool
		}{
			{name: "Legacy404", abortStatus: http.StatusNotFound},
			{name: "Legacy405", abortStatus: http.StatusMethodNotAllowed},
			{name: "AbortTimeout", abortErr: context.DeadlineExceeded},
			{name: "NoTokenLegacyCell", omitToken: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				gw, ledger, groupID, accID, now := newDPRT05GatewayAndLedger(t, baseNow)
				gid := groupID

				var upstreamErrors atomic.Int32
				reqCtx, cancelReq := context.WithCancel(context.Background())
				defer cancelReq()

				rec := newDPRT05Recorder(`"type":"tool_use"`, false, func() { cancelReq() })
				sessionID := "sess-t05-fallback-" + tc.name
				body := []byte(`{"model":"claude-opus-4-7","stream":true,"max_tokens":128,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"read"}]}`)
				hdr := http.Header{
					"Content-Type":             {"application/json"},
					"X-Claude-Code-Session-Id": {sessionID},
				}

				handled, _, err := gw.HandleSegment(reqCtx, SegmentRequest{
					GroupID:  &gid,
					UserID:   903,
					Path:     "/v1/messages",
					Model:    "claude-opus-4-7",
					Stream:   true,
					Header:   hdr,
					Body:     body,
					Response: rec,
					Hooks: SegmentHooks{
						OnUpstreamError: func(UpstreamErrorEvent) { upstreamErrors.Add(1) },
						DoIngress: func(_ context.Context, _ *CellAccount, httpReq *http.Request) (*http.Response, error) {
							if httpReq.URL.Path == "/v1/messages/disconnect_abort" {
								if tc.abortErr != nil {
									return nil, tc.abortErr
								}
								return &http.Response{
									StatusCode: tc.abortStatus,
									Header:     http.Header{"Content-Type": {"application/json"}},
									Body:       io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"not_found_error","message":"Route unavailable"}}`)),
								}, nil
							}
							tok := "tok-legacy-1"
							if tc.omitToken {
								tok = ""
							}
							h := make(http.Header)
							h.Set("Content-Type", "text/event-stream")
							h.Set(SegmentOutcomeHeader, "accepted")
							return &http.Response{
								StatusCode: http.StatusOK,
								Header:     h,
								Body:       io.NopCloser(strings.NewReader(dprT05ToolUseSSEBody(tok))),
							}, nil
						},
					},
				})
				if err != nil || !handled {
					t.Fatalf("HandleSegment handled=%v err=%v", handled, err)
				}
				if upstreamErrors.Load() != 0 {
					t.Fatalf("legacy Cell fallback must NEVER increment OnUpstreamError, got %d", upstreamErrors.Load())
				}

				// Plan A zero-migration check:
				// 1. run_posts row MUST remain (not deleted immediately!)
				if posts := ledger.CountSessionPosts(accID, sessionID); posts != 1 {
					t.Fatalf("Plan A requires retaining tool_gateway_run_posts row, got %d", posts)
				}
				// 2. run_holds row MUST remain with terminal_seen=true and tool_wait=false (never 35m tool_wait!)
				exists, provisional, _, _, terminalSeen, toolWait := ledger.InspectHoldView(accID, sessionID)
				if !exists || provisional || !terminalSeen || toolWait {
					t.Fatalf("Plan A hold state mismatch: exists=%v prov=%v term=%v toolWait=%v", exists, provisional, terminalSeen, toolWait)
				}
				// 3. Admin active query (filtering NOT terminal_seen) immediately drops to 0.
				status, sErr := ledger.InspectFleetStatus(context.Background(), []int64{accID})
				if sErr != nil {
					t.Fatalf("InspectFleetStatus: %v", sErr)
				}
				if got := status.ActiveRunHolds[accID]; got != 0 {
					t.Fatalf("Admin active hold count = %d, want 0 immediately", got)
				}
				// 4. Physical concurrency slot (max_main_sessions=1) is STILL protected until 5m cellTerminalHoldTTL!
				busyCtx, busyCancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
				busyRec := httptest.NewRecorder()
				var busyIngressCalls atomic.Int32
				_, _, busyErr := gw.HandleSegment(busyCtx, SegmentRequest{
					GroupID:  &gid,
					UserID:   904,
					Path:     "/v1/messages",
					Model:    "claude-opus-4-7",
					Stream:   false,
					Header:   http.Header{"Content-Type": {"application/json"}, "X-Claude-Code-Session-Id": {"sess-t05-other-" + tc.name}},
					Body:     []byte(`{"model":"claude-opus-4-7","stream":false,"max_tokens":64,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hi"}]}`),
					Response: busyRec,
					Hooks: SegmentHooks{
						DoIngress: func(context.Context, *CellAccount, *http.Request) (*http.Response, error) {
							busyIngressCalls.Add(1)
							return nil, errors.New("must not reach Cell while slot is fenced")
						},
					},
				})
				busyCancel()
				if busyIngressCalls.Load() != 0 {
					t.Fatalf("physical slot protection failed: another session reached Cell before 5m prune")
				}
				if !errors.Is(busyErr, ErrCellBusy) && !errors.Is(busyErr, context.DeadlineExceeded) && busyRec.Code != http.StatusServiceUnavailable {
					t.Fatalf("expected physical slot protection (ErrCellBusy/DeadlineExceeded/503) before 5m prune, got err=%v code=%d", busyErr, busyRec.Code)
				}
				// 5. Before 5m (+4m59s), Prune keeps the hold; after 5m (+5m01s), Prune reclaims BOTH hold and post!
				*now = baseNow.Add(4*time.Minute + 59*time.Second)
				if err := ledger.Prune(context.Background()); err != nil {
					t.Fatalf("Prune(4m59s): %v", err)
				}
				if existsBefore, _, _, _, _, _ := ledger.InspectHoldView(accID, sessionID); !existsBefore {
					t.Fatal("hold pruned too early before 5m cellTerminalHoldTTL")
				}
				*now = baseNow.Add(5*time.Minute + 1*time.Second)
				if err := ledger.Prune(context.Background()); err != nil {
					t.Fatalf("Prune(5m01s): %v", err)
				}
				if existsAfter, _, _, _, _, _ := ledger.InspectHoldView(accID, sessionID); existsAfter {
					t.Fatal("hold not reclaimed after 5m cellTerminalHoldTTL")
				}
				if postsAfter := ledger.CountSessionPosts(accID, sessionID); postsAfter != 0 {
					t.Fatalf("posts not cleaned after 5m prune: %d", postsAfter)
				}
			})
		}
	})

	t.Run("Case4_NonStreamingZeroDeliveryVsHalfDelivery", func(t *testing.T) {
		nonStreamToolJSON := `{"id":"msg_t05_ns","type":"message","role":"assistant","model":"claude-opus-4-7","content":[{"type":"tool_use","id":"toolu_ns_1","name":"Read","input":{"path":"a.txt"}}],"stop_reason":"tool_use","usage":{"input_tokens":5,"output_tokens":7}}`

		t.Run("ZeroDeliveryAbortsAndReleasesHoldImmediately", func(t *testing.T) {
			gw, ledger, groupID, accID, _ := newDPRT05GatewayAndLedger(t, baseNow)
			gid := groupID
			var abortCalls atomic.Int32
			var gotToken string
			reqCtx, cancelReq := context.WithCancel(context.Background())
			defer cancelReq()

			rec := newDPRT05Recorder(`"tool_use"`, false, func() { cancelReq() })
			handled, _, err := gw.HandleSegment(reqCtx, SegmentRequest{
				GroupID:  &gid,
				UserID:   905,
				Path:     "/v1/messages",
				Model:    "claude-opus-4-7",
				Stream:   false,
				Header:   http.Header{"Content-Type": {"application/json"}, "X-Claude-Code-Session-Id": {"sess-t05-ns-zero"}},
				Body:     []byte(`{"model":"claude-opus-4-7","stream":false,"max_tokens":128,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"read"}]}`),
				Response: rec,
				Hooks: SegmentHooks{
					DoIngress: func(_ context.Context, _ *CellAccount, httpReq *http.Request) (*http.Response, error) {
						if httpReq.URL.Path == "/v1/messages/disconnect_abort" {
							abortCalls.Add(1)
							raw, _ := io.ReadAll(httpReq.Body)
							var p struct {
								CancelToken string `json:"cancel_token"`
							}
							_ = json.Unmarshal(raw, &p)
							gotToken = p.CancelToken
							return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"aborted":true}`))}, nil
						}
						h := make(http.Header)
						h.Set("Content-Type", "application/json")
						h.Set(SegmentOutcomeHeader, "accepted")
						h.Set(RunCancelTokenHeader, "tok-nonstream-1")
						return &http.Response{
							StatusCode: http.StatusOK,
							Header:     h,
							Body:       io.NopCloser(strings.NewReader(nonStreamToolJSON)),
						}, nil
					},
				},
			})
			if err != nil || !handled {
				t.Fatalf("HandleSegment handled=%v err=%v", handled, err)
			}
			if got := rec.Header().Get(RunCancelTokenHeader); got != "" {
				t.Fatalf("leaked %s outbound: %q", RunCancelTokenHeader, got)
			}
			if abortCalls.Load() != 1 || gotToken != "tok-nonstream-1" {
				t.Fatalf("expected 1 abort with tok-nonstream-1, got calls=%d token=%q", abortCalls.Load(), gotToken)
			}
			if exists, _, _, _, _, _ := ledger.InspectHoldView(accID, "sess-t05-ns-zero"); exists {
				t.Fatal("expected immediate 0s hold release after non-streaming zero-delivery abort")
			}
		})

		t.Run("OneByteWrittenNeverAborts", func(t *testing.T) {
			gw, ledger, groupID, accID, _ := newDPRT05GatewayAndLedger(t, baseNow)
			gid := groupID
			var abortCalls atomic.Int32
			reqCtx, cancelReq := context.WithCancel(context.Background())
			defer cancelReq()

			rec := newDPRT05Recorder(`"tool_use"`, true, func() { cancelReq() })
			handled, _, err := gw.HandleSegment(reqCtx, SegmentRequest{
				GroupID:  &gid,
				UserID:   906,
				Path:     "/v1/messages",
				Model:    "claude-opus-4-7",
				Stream:   false,
				Header:   http.Header{"Content-Type": {"application/json"}, "X-Claude-Code-Session-Id": {"sess-t05-ns-half"}},
				Body:     []byte(`{"model":"claude-opus-4-7","stream":false,"max_tokens":128,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"read"}]}`),
				Response: rec,
				Hooks: SegmentHooks{
					DoIngress: func(_ context.Context, _ *CellAccount, httpReq *http.Request) (*http.Response, error) {
						if httpReq.URL.Path == "/v1/messages/disconnect_abort" {
							abortCalls.Add(1)
							return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{}`))}, nil
						}
						h := make(http.Header)
						h.Set("Content-Type", "application/json")
						h.Set(SegmentOutcomeHeader, "accepted")
						h.Set(RunCancelTokenHeader, "tok-nonstream-half")
						return &http.Response{
							StatusCode: http.StatusOK,
							Header:     h,
							Body:       io.NopCloser(strings.NewReader(nonStreamToolJSON)),
						}, nil
					},
				},
			})
			if err != nil || !handled {
				t.Fatalf("HandleSegment handled=%v err=%v", handled, err)
			}
			if abortCalls.Load() != 0 {
				t.Fatalf("half-delivered non-streaming body must NEVER trigger disconnect_abort, got %d", abortCalls.Load())
			}
			exists, _, _, _, terminalSeen, toolWait := ledger.InspectHoldView(accID, "sess-t05-ns-half")
			if !exists || terminalSeen || !toolWait {
				t.Fatalf("half-delivery non-streaming must remain conservative tool_wait=true: exists=%v term=%v toolWait=%v", exists, terminalSeen, toolWait)
			}
		})
	})
}
