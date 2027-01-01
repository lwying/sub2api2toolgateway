//go:build unit

package cellgateway

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

type plrT01FlushNotifyRecorder struct {
	mu          sync.Mutex
	header      http.Header
	statusCode  int
	buf         bytes.Buffer
	firstFlush  chan struct{}
	flushOnce   sync.Once
}

func newPLRT01FlushNotifyRecorder() *plrT01FlushNotifyRecorder {
	return &plrT01FlushNotifyRecorder{
		header:     make(http.Header),
		firstFlush: make(chan struct{}),
	}
}

func (r *plrT01FlushNotifyRecorder) Header() http.Header { return r.header }
func (r *plrT01FlushNotifyRecorder) WriteHeader(code int) {
	r.mu.Lock()
	if r.statusCode == 0 {
		r.statusCode = code
	}
	r.mu.Unlock()
}
func (r *plrT01FlushNotifyRecorder) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.buf.Write(p)
}
func (r *plrT01FlushNotifyRecorder) Flush() {
	r.flushOnce.Do(func() { close(r.firstFlush) })
}

func newPLRT01DisconnectGateway(t *testing.T, baseNow time.Time) (*Gateway, *MemCellLedgerAdapter, int64, int64) {
	t.Helper()
	ledger := NewMemCellLedgerAdapter()
	ledger.SetNow(func() time.Time { return baseNow })
	groupID := ledger.PutGroup(MemGroup{ID: 77, Name: "plr-t01-group", Platform: "anthropic"})
	accID := ledger.PutAccount(CellAccount{
		ID:          7701,
		Name:        "cell-plr-t01",
		Platform:    "anthropic",
		Type:        "apikey",
		Status:      "active",
		Schedulable: true,
		Priority:    1,
		Concurrency: 2,
		GroupIDs:    []int64{groupID},
		Credentials: map[string]any{
			"base_url": "https://cell-plr-t01.internal:8443",
			"api_key":  "cell-secret-plr-t01",
		},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"cell_id":           "cell-plr-t01",
			"auth_mode":         "login",
			"max_scopes":        4,
			"max_main_sessions": 2,
		},
	})
	ledger.BindAccountGroups(accID, []int64{groupID})
	_, err := ledger.AdmitCell(context.Background(), accID)
	require.NoError(t, err)
	gw := NewGateway(&config.Config{}, ledger, nil)
	gw.SetDisconnectDrainAfterFuncForTest(func(_ time.Duration, onTimeout func()) func() {
		go onTimeout()
		return func() {}
	})
	return gw, ledger, groupID, accID
}

// slowStallingSSEResponse emits message_start (with positive input_tokens) and
// then blocks until reqCtx is canceled (simulating a >90s tool/reasoning turn
// that never emits : agw-billable-usage before the gateway drain timeout).
func slowStallingSSEResponse(reqCtx context.Context, inputTokens int) *http.Response {
	pr, pw := io.Pipe()
	go func() {
		defer pw.Close()
		_, _ = io.WriteString(pw, "event: message_start\n"+
			`data: {"type":"message_start","message":{"id":"msg_plr_stall","type":"message","role":"assistant","model":"claude-haiku-5-5","content":[],"stop_reason":null,"usage":{"input_tokens":`+
			itoa(inputTokens)+`,"output_tokens":1}}}`+"\n\n")
		<-reqCtx.Done()
		_ = pw.CloseWithError(reqCtx.Err())
	}()
	h := make(http.Header)
	h.Set("Content-Type", "text/event-stream")
	h.Set(SegmentOutcomeHeader, "accepted")
	h.Set("X-Request-Id", "req-plr-t01-stall")
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     h,
		Body:       pr,
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var digits [20]byte
	i := len(digits)
	for n > 0 {
		i--
		digits[i] = byte('0' + n%10)
		n /= 10
	}
	return string(digits[i:])
}

func TestPLRT01_PostDisconnectDrainTimeoutBillingContract(t *testing.T) {
	baseNow := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)

	t.Run("stateful_bound_cell_suppresses_sse_fallback_and_advances_hold", func(t *testing.T) {
		gw, ledger, groupID, accID := newPLRT01DisconnectGateway(t, baseNow)
		gid := groupID
		sessionID := "sess-plr01-bound-drain"

		reqCtx, cancelReq := context.WithCancel(context.Background())
		defer cancelReq()
		rec := newPLRT01FlushNotifyRecorder()
		go func() {
			<-rec.firstFlush
			cancelReq()
		}()

		var deferredEvents []DeferredCarryoverEvent
		handled, receipt, err := gw.HandleSegment(reqCtx, SegmentRequest{
			GroupID:  &gid,
			UserID:   1001,
			Path:     "/v1/messages",
			Model:    "claude-haiku-5-5",
			Stream:   true,
			Header:   http.Header{"Content-Type": {"application/json"}, ClaudeCodeSessionHeader: {sessionID}},
			Body:     []byte(`{"model":"claude-haiku-5-5","stream":true,"max_tokens":128,"tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"run slow build"}]}`),
			Response: rec,
			Hooks: SegmentHooks{
				DoIngress: func(_ context.Context, _ *CellAccount, httpReq *http.Request) (*http.Response, error) {
					return slowStallingSSEResponse(httpReq.Context(), 15000), nil
				},
				OnDeferredCarryover: func(ev DeferredCarryoverEvent) {
					deferredEvents = append(deferredEvents, ev)
				},
			},
		})
		require.True(t, handled)
		require.Error(t, err)
		require.Nil(t, receipt, "stateful bound ToolGateway Cell must suppress BillingSourceSSEFallback on >90s post-disconnect drain timeout")
		require.Len(t, deferredEvents, 1, "stateful bound ToolGateway Cell must emit OnDeferredCarryover anchor event")
		require.Equal(t, accID, deferredEvents[0].AccountID)
		require.Equal(t, sessionID, deferredEvents[0].SessionID)
		require.Equal(t, "claude-haiku-5-5", deferredEvents[0].Model)
		require.Equal(t, 15000, deferredEvents[0].RawUsage.InputTokens)
		require.False(t, deferredEvents[0].TurnTerminal)
		require.False(t, deferredEvents[0].ToolWait)

		// Hold must be cleanly advanced (terminal_seen=true, tool_wait=false) so active holds drop to 0.
		exists, provisional, _, _, terminalSeen, toolWait := ledger.InspectHoldView(accID, sessionID)
		require.True(t, exists)
		require.False(t, provisional)
		require.True(t, terminalSeen, "hold must be marked terminal_seen=true after zero-delivery drain timeout")
		require.False(t, toolWait)
		status, sErr := ledger.InspectFleetStatus(context.Background(), []int64{accID})
		require.NoError(t, sErr)
		require.Zero(t, status.ActiveRunHolds[accID], "active run hold count must drop to 0")
	})

	t.Run("stateless_agw_side_stream_keeps_sse_fallback_zero_leak", func(t *testing.T) {
		gw, _, groupID, _ := newPLRT01DisconnectGateway(t, baseNow)
		gid := groupID

		reqCtx, cancelReq := context.WithCancel(context.Background())
		defer cancelReq()
		rec := newPLRT01FlushNotifyRecorder()
		go func() {
			<-rec.firstFlush
			cancelReq()
		}()

		// Stateless side request (no X-Claude-Code-Session-Id, no tools) synthesizes agw-side-*.
		deferredCalled := false
		handled, receipt, err := gw.HandleSegment(reqCtx, SegmentRequest{
			GroupID:  &gid,
			UserID:   1002,
			Path:     "/v1/messages",
			Model:    "claude-haiku-5-5",
			Stream:   true,
			Header:   http.Header{"Content-Type": {"application/json"}},
			Body:     []byte(`{"model":"claude-haiku-5-5","stream":true,"max_tokens":64,"messages":[{"role":"user","content":"suggest title"}]}`),
			Response: rec,
			Hooks: SegmentHooks{
				DoIngress: func(_ context.Context, _ *CellAccount, httpReq *http.Request) (*http.Response, error) {
					return slowStallingSSEResponse(httpReq.Context(), 12000), nil
				},
				OnDeferredCarryover: func(_ DeferredCarryoverEvent) {
					deferredCalled = true
				},
			},
		})
		require.True(t, handled)
		require.Error(t, err)
		require.False(t, deferredCalled, "stateless agw-side-* stream must NOT emit OnDeferredCarryover")
		require.NotNil(t, receipt, "stateless agw-side-* stream MUST keep BillingSourceSSEFallback on disconnect drain timeout")
		require.Equal(t, BillingSourceSSEFallback, receipt.BillingSource)
		require.Equal(t, 12000, receipt.Usage.InputTokens)
	})

	t.Run("explicit_agw_side_session_header_keeps_sse_fallback_zero_leak", func(t *testing.T) {
		gw, _, groupID, _ := newPLRT01DisconnectGateway(t, baseNow)
		gid := groupID

		reqCtx, cancelReq := context.WithCancel(context.Background())
		defer cancelReq()
		rec := newPLRT01FlushNotifyRecorder()
		go func() {
			<-rec.firstFlush
			cancelReq()
		}()

		deferredCalled := false
		handled, receipt, err := gw.HandleSegment(reqCtx, SegmentRequest{
			GroupID:  &gid,
			UserID:   1003,
			Path:     "/v1/messages",
			Model:    "claude-haiku-5-5",
			Stream:   true,
			Header:   http.Header{"Content-Type": {"application/json"}, ClaudeCodeSessionHeader: {"agw-side-manual-123"}},
			Body:     []byte(`{"model":"claude-haiku-5-5","stream":true,"max_tokens":64,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"side query"}]}`),
			Response: rec,
			Hooks: SegmentHooks{
				DoIngress: func(_ context.Context, _ *CellAccount, httpReq *http.Request) (*http.Response, error) {
					return slowStallingSSEResponse(httpReq.Context(), 9500), nil
				},
				OnDeferredCarryover: func(_ DeferredCarryoverEvent) {
					deferredCalled = true
				},
			},
		})
		require.True(t, handled)
		require.Error(t, err)
		require.False(t, deferredCalled, "agw-side-* session must NOT emit OnDeferredCarryover")
		require.NotNil(t, receipt, "agw-side-* session MUST keep BillingSourceSSEFallback")
		require.Equal(t, BillingSourceSSEFallback, receipt.BillingSource)
		require.Equal(t, 9500, receipt.Usage.InputTokens)
	})

	t.Run("stateful_bound_cell_with_agw_billable_before_drain_timeout_still_bills_live", func(t *testing.T) {
		gw, _, groupID, _ := newPLRT01DisconnectGateway(t, baseNow)
		gid := groupID

		reqCtx, cancelReq := context.WithCancel(context.Background())
		defer cancelReq()
		rec := newPLRT01FlushNotifyRecorder()
		go func() {
			<-rec.firstFlush
			cancelReq()
		}()

		deferredCalled := false
		handled, receipt, err := gw.HandleSegment(reqCtx, SegmentRequest{
			GroupID:  &gid,
			UserID:   1004,
			Path:     "/v1/messages",
			Model:    "claude-haiku-5-5",
			Stream:   true,
			Header:   http.Header{"Content-Type": {"application/json"}, ClaudeCodeSessionHeader: {"sess-plr01-bound-with-agw"}},
			Body:     []byte(`{"model":"claude-haiku-5-5","stream":true,"max_tokens":64,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"quick"}]}`),
			Response: rec,
			Hooks: SegmentHooks{
				DoIngress: func(_ context.Context, _ *CellAccount, httpReq *http.Request) (*http.Response, error) {
					pr, pw := io.Pipe()
					go func() {
						defer pw.Close()
						_, _ = io.WriteString(pw, "event: message_start\n"+
							`data: {"type":"message_start","message":{"id":"msg_ok","type":"message","role":"assistant","model":"claude-haiku-5-5","content":[],"usage":{"input_tokens":100,"output_tokens":1}}}`+"\n\n"+
							`: agw-billable-usage {"input_tokens":100,"output_tokens":50,"cache_read_input_tokens":0,"cache_creation_input_tokens":0}`+"\n\n")
						<-httpReq.Context().Done()
						_ = pw.CloseWithError(errors.New("drain timeout after agw-billable"))
					}()
					h := make(http.Header)
					h.Set("Content-Type", "text/event-stream")
					h.Set(SegmentOutcomeHeader, "accepted")
					return &http.Response{StatusCode: http.StatusOK, Header: h, Body: pr}, nil
				},
				OnDeferredCarryover: func(_ DeferredCarryoverEvent) {
					deferredCalled = true
				},
			},
		})
		require.True(t, handled)
		require.Error(t, err)
		require.False(t, deferredCalled, "explicit : agw-billable-usage must NOT emit OnDeferredCarryover")
		require.NotNil(t, receipt, "explicit : agw-billable-usage received before drain timeout must still settle live")
		require.Equal(t, BillingSourceAGWBillable, receipt.BillingSource)
		require.Equal(t, 100, receipt.Usage.InputTokens)
		require.Equal(t, 50, receipt.Usage.OutputTokens)
	})
}
