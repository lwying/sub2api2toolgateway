//go:build unit

package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

// csrT07ZeroDeliveryAbortWriter fails the client write right before the
// tool_use block (0 bytes of tool_use delivered) to exercise Commercial
// Gateway's <3s POST /v1/messages/disconnect_abort wire path.
type csrT07ZeroDeliveryAbortWriter struct {
	header      http.Header
	statusCode  int
	buf         bytes.Buffer
	failOnMatch string
	onFail      func()
	failed      bool
}

func (w *csrT07ZeroDeliveryAbortWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}

func (w *csrT07ZeroDeliveryAbortWriter) WriteHeader(code int) {
	if w.statusCode == 0 {
		w.statusCode = code
	}
}

func (w *csrT07ZeroDeliveryAbortWriter) Flush() {}

func (w *csrT07ZeroDeliveryAbortWriter) Write(p []byte) (int, error) {
	if w.failed {
		return 0, errors.New("client disconnected")
	}
	if w.failOnMatch != "" && bytes.Contains(p, []byte(w.failOnMatch)) {
		w.failed = true
		if w.onFail != nil {
			w.onFail()
		}
		return 0, errors.New("client disconnected before tool_use delivery")
	}
	return w.buf.Write(p)
}

func csrT07AssertNoOutboundAGWHeaders(t *testing.T, label string, h http.Header) {
	t.Helper()
	for name := range h {
		if strings.HasPrefix(strings.ToLower(name), "x-agw-") {
			t.Fatalf("%s leaked internal header %s=%v to external client", label, name, h.Values(name))
		}
	}
}

func csrT07MicroBatchedTextSSE(chunks ...string) string {
	var b strings.Builder
	b.WriteString("event: message_start\n")
	b.WriteString(`data: {"type":"message_start","message":{"id":"msg_csr_t07","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[],"stop_reason":null,"usage":{"input_tokens":12,"output_tokens":1}}}` + "\n\n")
	b.WriteString("event: content_block_start\n")
	b.WriteString(`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}` + "\n\n")
	for _, chunk := range chunks {
		encoded, _ := json.Marshal(chunk)
		b.WriteString("event: content_block_delta\n")
		b.WriteString(`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":` + string(encoded) + `}}` + "\n\n")
	}
	b.WriteString("event: content_block_stop\n")
	b.WriteString(`data: {"type":"content_block_stop","index":0}` + "\n\n")
	b.WriteString(`: agw-billable-usage {"input_tokens":12,"output_tokens":24,"cache_read_input_tokens":0,"cache_creation_input_tokens":0}` + "\n\n")
	b.WriteString("event: message_delta\n")
	b.WriteString(`data: {"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":24}}` + "\n\n")
	b.WriteString("event: message_stop\n")
	b.WriteString(`data: {"type":"message_stop"}` + "\n\n")
	return b.String()
}

func csrT07ToolUseSSEWithCancelToken(cancelToken string) string {
	var b strings.Builder
	b.WriteString("event: message_start\n")
	b.WriteString(`data: {"type":"message_start","message":{"id":"msg_csr_t07_tool","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[],"stop_reason":null,"usage":{"input_tokens":10,"output_tokens":1}}}` + "\n\n")
	b.WriteString("event: content_block_start\n")
	b.WriteString(`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}` + "\n\n")
	b.WriteString("event: content_block_delta\n")
	b.WriteString(`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"working..."}}` + "\n\n")
	b.WriteString("event: content_block_stop\n")
	b.WriteString(`data: {"type":"content_block_stop","index":0}` + "\n\n")
	b.WriteString("event: content_block_start\n")
	b.WriteString(`data: {"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"toolu_csr_t07_abort","name":"Read","input":{}}}` + "\n\n")
	b.WriteString("event: content_block_delta\n")
	b.WriteString(`data: {"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"path\":\"a.txt\"}"}}` + "\n\n")
	b.WriteString("event: content_block_stop\n")
	b.WriteString(`data: {"type":"content_block_stop","index":1}` + "\n\n")
	b.WriteString(": agw-run-cancel-token " + cancelToken + "\n\n")
	b.WriteString(`: agw-billable-usage {"input_tokens":10,"output_tokens":14,"cache_read_input_tokens":0,"cache_creation_input_tokens":0}` + "\n\n")
	b.WriteString("event: message_delta\n")
	b.WriteString(`data: {"type":"message_delta","delta":{"stop_reason":"tool_use","stop_sequence":null},"usage":{"output_tokens":14}}` + "\n\n")
	b.WriteString("event: message_stop\n")
	b.WriteString(`data: {"type":"message_stop"}` + "\n\n")
	return b.String()
}

func csrT07ExtractSSEText(sseBody string) string {
	var out strings.Builder
	for _, line := range strings.Split(sseBody, "\n") {
		payload, ok := strings.CutPrefix(line, "data: ")
		if !ok {
			continue
		}
		var ev struct {
			Type  string `json:"type"`
			Delta struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"delta"`
		}
		if json.Unmarshal([]byte(payload), &ev) == nil && ev.Type == "content_block_delta" && ev.Delta.Type == "text_delta" {
			out.WriteString(ev.Delta.Text)
		}
	}
	return out.String()
}

// TestCSRT07_CrossRepoStormWireProtocolAndDisconnectSeal verifies end-to-end
// CSR-01 (Decisions 1-5) + CSR-T08 wire protocol fidelity across:
//   - Node Admin sync JSON ({concurrency:3, max_scopes:9, max_main_sessions:3}) ->
//     accounts.concurrency == 3 & ToolGatewayTransportConcurrency() == 36
//   - 1 main session + 6 concurrent subagents + interleaved health/test/model-sync
//     probes using unified transport concurrency 36 with zero poolKey churn and
//     zero Turnstile slot consumption by subagents, while a 4th fresh independent
//     main session is deterministically gated by Concurrency=3
//   - Trailing role:"system" continuation rows forwarded verbatim without injecting
//     Chinese separators into tool_result/assistant streams, and micro-batched
//     SSE text_delta preserving exact content
//   - Mid-flight disconnect triggering POST /v1/messages/disconnect_abort in <3s,
//     immediately releasing run_holds/slot and stripping 100% of X-AGW-* headers.
func TestCSRT07_CrossRepoStormWireProtocolAndDisconnectSeal(t *testing.T) {
	gin.SetMode(gin.TestMode)

	// Pin raw cross-repo wire protocol literals matching agent-cli.
	require.Equal(t, "X-AGW-Run-Cancel-Token", cellgateway.RunCancelTokenHeader)
	require.Equal(t, "X-AGW-Segment-Outcome", cellgateway.SegmentOutcomeHeader)
	require.Equal(t, "X-AGW-Turn-Terminal", cellgateway.TurnTerminalHeader)
	require.Equal(t, "X-AGW-Operation-Id", cellgateway.OperationIDHeader)
	require.Equal(t, "X-AGW-Billable-Usage", cellgateway.BillableUsageHeader)
	require.Equal(t, "X-AGW-Error-Code", cellgateway.ErrorCodeHeader)
	require.Equal(t, "X-Claude-Code-Session-Id", cellgateway.ClaudeCodeSessionHeader)

	// 1. Feed exact Node Admin Sub2APISyncBundle JSON for {max_scopes:9, max_active:3, max_main_sessions:3}.
	adminSvc, ledger := newTestSyncAdminService(t)
	groupID := int64(7)
	grp := &Group{ID: groupID, Name: "toolgateway-login-prod", Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true}

	const nodeAdminWireSyncJSON = `{
		"schema_version": 1,
		"node_id": "node-csr-t07",
		"ingress_base_url": "https://node-csr-t07.internal:8443",
		"target_group_id": 7,
		"cells": [{
			"cell_id": "cell-01",
			"name": "node-csr-t07/cell-01",
			"api_key": "agw_csr_t07_cell_secret",
			"fresh_empty_volume": true,
			"concurrency": 3,
			"max_scopes": 9,
			"max_main_sessions": 3,
			"auth_mode": "login",
			"schedulable": true,
			"node_schedulable": true,
			"reason": "ready",
			"node_reason": "ready"
		}]
	}`
	var syncInput ToolGatewaySyncInput
	require.NoError(t, json.Unmarshal([]byte(nodeAdminWireSyncJSON), &syncInput))

	syncRes, err := adminSvc.SyncToolGatewayCells(t.Context(), &syncInput)
	require.NoError(t, err)
	require.Len(t, syncRes.Items, 1)
	require.True(t, syncRes.Items[0].Admitted)

	syncedCellAcc, err := ledger.GetAccount(t.Context(), syncRes.Items[0].AccountID)
	require.NoError(t, err)
	require.Equal(t, 3, syncedCellAcc.Concurrency, "synced accounts.concurrency must equal max_main_sessions=3")
	require.Equal(t, int64(9), cellgateway.ExtraInt64(syncedCellAcc.Extra, "max_scopes"))
	require.Equal(t, int64(3), cellgateway.ExtraInt64(syncedCellAcc.Extra, "max_main_sessions"))

	account := &Account{
		ID:            syncedCellAcc.ID,
		Name:          syncedCellAcc.Name,
		Platform:      PlatformAnthropic,
		Type:          AccountTypeAPIKey,
		Status:        StatusActive,
		Schedulable:   true,
		Concurrency:   syncedCellAcc.Concurrency,
		Credentials:   syncedCellAcc.Credentials,
		Extra:         syncedCellAcc.Extra,
		AccountGroups: []AccountGroup{{AccountID: syncedCellAcc.ID, GroupID: groupID}},
	}
	require.Equal(t, 36, account.ToolGatewayTransportConcurrency(), "ToolGatewayTransportConcurrency must equal max(32, 9*4)=36")

	// 2. Wire GatewayService + AccountTestService over shared recording upstream.
	slotCache := &blockingSlotConcurrencyCache{}
	releaseMains := make(chan struct{})
	var releaseOnce sync.Once
	closeMains := func() { releaseOnce.Do(func() { close(releaseMains) }) }
	defer closeMains()
	mainsStarted := make(chan struct{}, 4)
	var blockBoundMain atomic.Bool

	var (
		capturedMu            sync.Mutex
		capturedTrailingBody  string
		observedSessions      = make(map[string]int)
		abortPath             string
		abortSession          string
		abortAgent            string
		abortAPIKey           string
		abortToken            string
		abortOpID             string
		subagentObservedCount atomic.Int32
	)

	const wantMicroBatchedText = "FirstTokenImmediate|BatchTwoDelta|BatchThreeFinal"
	const wantCancelToken = "tok-csr-t07-subagent-abort-6"

	recorder := &toolGatewayPoolRecordingUpstream{
		handler: func(req *http.Request) (*http.Response, error) {
			switch req.URL.Path {
			case "/v1/models":
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"application/json"}, "X-AGW-Operation-Id": {"op-models"}},
					Body:       io.NopCloser(strings.NewReader(`{"data":[{"id":"claude-sonnet-5-5"}]}`)),
				}, nil
			case "/v1/messages/count_tokens":
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"application/json"}, "X-AGW-Operation-Id": {"op-ct"}},
					Body:       io.NopCloser(strings.NewReader(`{"input_tokens":88}`)),
				}, nil
			case "/v1/messages/disconnect_abort":
				raw, _ := io.ReadAll(req.Body)
				var payload struct {
					CancelToken string `json:"cancel_token"`
					OperationID string `json:"operation_id"`
				}
				_ = json.Unmarshal(raw, &payload)
				capturedMu.Lock()
				abortPath = req.URL.Path
				abortSession = req.Header.Get(cellgateway.ClaudeCodeSessionHeader)
				abortAgent = req.Header.Get("X-Claude-Code-Agent-Id")
				abortAPIKey = req.Header.Get("X-Api-Key")
				abortToken = payload.CancelToken
				abortOpID = payload.OperationID
				capturedMu.Unlock()
				return &http.Response{
					StatusCode: http.StatusOK,
					Header: http.Header{
						"Content-Type":       {"application/json"},
						"X-AGW-Operation-Id": {"op-abort-ok"},
					},
					Body: io.NopCloser(strings.NewReader(`{"type":"disconnect_abort","aborted":true,"reason":"gateway_zero_delivery_aborted"}`)),
				}, nil
			case "/v1/messages":
				rawBody, _ := io.ReadAll(req.Body)
				sid := req.Header.Get(cellgateway.ClaudeCodeSessionHeader)
				agentID := req.Header.Get("X-Claude-Code-Agent-Id")

				if agentID == "" && sid != "" {
					capturedMu.Lock()
					observedSessions[sid]++
					capturedMu.Unlock()
				}

				if agentID == "" && (sid == "csr-t07-main-busy-1" || sid == "csr-t07-main-busy-2" || (sid == "csr-t07-main-bound" && blockBoundMain.Load())) {
					mainsStarted <- struct{}{}
					select {
					case <-releaseMains:
					case <-req.Context().Done():
						return nil, req.Context().Err()
					}
					h := make(http.Header)
					h.Set("Content-Type", "text/event-stream")
					h.Set(cellgateway.SegmentOutcomeHeader, "accepted")
					h.Set(cellgateway.TurnTerminalHeader, "true")
					h.Set(cellgateway.OperationIDHeader, "op-main-"+sid)
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     h,
						Body:       io.NopCloser(strings.NewReader(csrT07MicroBatchedTextSSE("M", "ainDone"))),
					}, nil
				}

				if agentID == "sub-5" {
					capturedMu.Lock()
					capturedTrailingBody = string(rawBody)
					capturedMu.Unlock()
				}
				if agentID != "" {
					subagentObservedCount.Add(1)
				}
				if agentID == "sub-6-abort" {
					h := make(http.Header)
					h.Set("Content-Type", "text/event-stream")
					h.Set(cellgateway.SegmentOutcomeHeader, "accepted")
					h.Set(cellgateway.RunCancelTokenHeader, "tok-header-fallback-unused")
					h.Set(cellgateway.OperationIDHeader, "op-sub6-abort")
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     h,
						Body:       io.NopCloser(strings.NewReader(csrT07ToolUseSSEWithCancelToken(wantCancelToken))),
					}, nil
				}
				h := make(http.Header)
				h.Set("Content-Type", "text/event-stream")
				h.Set(cellgateway.SegmentOutcomeHeader, "accepted")
				h.Set(cellgateway.TurnTerminalHeader, "true")
				h.Set(cellgateway.OperationIDHeader, "op-"+agentID)
				h.Set(cellgateway.BillableUsageHeader, `{"input_tokens":12,"output_tokens":24}`)
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     h,
					Body:       io.NopCloser(strings.NewReader(csrT07MicroBatchedTextSSE("FirstTokenImmediate", "|BatchTwoDelta", "|BatchThreeFinal"))),
				}, nil
			default:
				return &http.Response{
					StatusCode: http.StatusNotFound,
					Header:     http.Header{"Content-Type": {"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"error":"unexpected"}`)),
				}, nil
			}
		},
	}

	cfg := *adminSvc.cfg
	cfg.Security.URLAllowlist = config.URLAllowlistConfig{Enabled: false}

	gwSvc := &GatewayService{
		cfg:                &cfg,
		accountRepo:        &toolGatewayConcurrentAccountRepo{account: account},
		concurrencyService: NewConcurrencyService(slotCache),
		httpUpstream:       recorder,
	}
	gwSvc.SetCellLedger(ledger)
	gwSvc.SetCellGateway(adminSvc.cellGateway)

	testSvc := &AccountTestService{
		cfg:          &cfg,
		httpUpstream: recorder,
	}

	key := &APIKey{ID: 707, GroupID: &groupID, UserID: 707, Group: grp}
	baseCtx := context.WithValue(context.Background(), ctxkey.ForcePlatform, PlatformAnthropic)
	baseCtx = context.WithValue(baseCtx, ctxkey.Group, grp)

	const model = "claude-sonnet-5-5"
	mainBody := []byte(`{"model":"claude-sonnet-5-5","stream":true,"max_tokens":128,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"start storm"}]}`)

	// Bind primary main session first (Turn 1 establishes 30d sticky binding).
	bindRec := httptest.NewRecorder()
	cBind, _ := gin.CreateTestContext(bindRec)
	cBind.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	cBind.Request.Header.Set(cellgateway.ClaudeCodeSessionHeader, "csr-t07-main-bound")
	handled, _, _, err := runServiceTurnstile(baseCtx, gwSvc, cBind, key, mainBody, model, true, false, 0)
	require.True(t, handled)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, bindRec.Code)
	csrT07AssertNoOutboundAGWHeaders(t, "bind-turn", bindRec.Header())

	// 3. Occupy all 3 business main-session slots (bound main + 2 fresh independent mains).
	blockBoundMain.Store(true)
	var mainWG sync.WaitGroup
	for _, sid := range []string{"csr-t07-main-bound", "csr-t07-main-busy-1", "csr-t07-main-busy-2"} {
		mainWG.Add(1)
		go func(sessionID string) {
			defer mainWG.Done()
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
			c.Request.Header.Set(cellgateway.ClaudeCodeSessionHeader, sessionID)
			_, _, _, _ = runServiceTurnstile(baseCtx, gwSvc, c, key, mainBody, model, true, false, 0)
		}(sid)
	}
	for range 3 {
		select {
		case <-mainsStarted:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for 3 concurrent main sessions to enter Cell")
		}
	}

	// 4. Verify a 4th distinct fresh main session is deterministically gated by Concurrency=3
	//    and NEVER reaches the upstream Cell handler.
	fourthCtx, fourthCancel := context.WithTimeout(baseCtx, 400*time.Millisecond)
	defer fourthCancel()
	rec4 := httptest.NewRecorder()
	c4, _ := gin.CreateTestContext(rec4)
	c4.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil).WithContext(fourthCtx)
	c4.Request.Header.Set(cellgateway.ClaudeCodeSessionHeader, "csr-t07-main-busy-4")
	handled4, _, _, err4 := runServiceTurnstile(fourthCtx, gwSvc, c4, key, mainBody, model, true, false, 0)
	require.True(t, handled4)
	if err4 == nil {
		require.NotEqual(t, http.StatusOK, rec4.Code, "4th distinct main session must be gated by Concurrency=3")
	}
	capturedMu.Lock()
	fourthUpstreamCalls := observedSessions["csr-t07-main-busy-4"]
	capturedMu.Unlock()
	require.Zero(t, fourthUpstreamCalls, "4th distinct fresh main session must never reach upstream Cell /v1/messages")
	require.Zero(t, len(mainsStarted), "no extra main session may enter blocked upstream handler")

	// 5. While all 3 main sessions are busy, run 6 concurrent subagents on csr-t07-main-bound
	//    + interleaved health test (Stage1+Stage2) + model catalog sync + count_tokens.
	trailingSystemContinuation := []byte(`{"model":"claude-sonnet-5-5","stream":true,"max_tokens":128,"tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"pwd"},{"role":"assistant","content":[{"type":"tool_use","id":"toolu_sub5","name":"Bash","input":{"command":"pwd"}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_sub5","content":"C:\\repo\\app"}]},{"role":"system","content":"The user hasn't heard from you in a while."},{"role":"system","content":"# Environment update\nWorking directory changed."}]}`)

	var stormWG sync.WaitGroup
	stormErrs := make(chan error, 12)

	// Subagents sub-1..sub-5: full micro-batched SSE completions (sub-5 includes trailing role:"system" rows).
	for i := 1; i <= 5; i++ {
		agentID := fmt.Sprintf("sub-%d", i)
		payload := mainBody
		if i == 5 {
			payload = trailingSystemContinuation
		}
		stormWG.Add(1)
		go func(aid string, reqPayload []byte) {
			defer stormWG.Done()
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
			c.Request.Header.Set(cellgateway.ClaudeCodeSessionHeader, "csr-t07-main-bound")
			c.Request.Header.Set("X-Claude-Code-Agent-Id", aid)
			hSub, _, _, eSub := runServiceTurnstile(baseCtx, gwSvc, c, key, reqPayload, model, true, false, 0)
			if !hSub || eSub != nil || rec.Code != http.StatusOK {
				stormErrs <- fmt.Errorf("subagent %s failed: handled=%v code=%d err=%v", aid, hSub, rec.Code, eSub)
				return
			}
			for name := range rec.Header() {
				if strings.HasPrefix(strings.ToLower(name), "x-agw-") {
					stormErrs <- fmt.Errorf("subagent %s leaked %s", aid, name)
					return
				}
			}
			bodyStr := rec.Body.String()
			if strings.Contains(bodyStr, "agw-billable-usage") || strings.Contains(bodyStr, "agw-run-cancel-token") {
				stormErrs <- fmt.Errorf("subagent %s leaked internal SSE comment", aid)
				return
			}
			if strings.Contains(bodyStr, "--- [系统续段消息] ---") || strings.Contains(bodyStr, "以下为客户端") {
				stormErrs <- fmt.Errorf("subagent %s leaked legacy Chinese separator", aid)
				return
			}
			if gotText := csrT07ExtractSSEText(bodyStr); gotText != wantMicroBatchedText {
				stormErrs <- fmt.Errorf("subagent %s micro-batched text=%q want %q", aid, gotText, wantMicroBatchedText)
			}
		}(agentID, payload)
	}

	// Subagent sub-6: mid-flight client disconnect right before tool_use -> <3s disconnect_abort.
	var abortElapsed time.Duration
	stormWG.Add(1)
	go func() {
		defer stormWG.Done()
		sub6Ctx, sub6Cancel := context.WithCancel(baseCtx)
		defer sub6Cancel()
		abortWriter := &csrT07ZeroDeliveryAbortWriter{
			failOnMatch: `"type":"tool_use"`,
			onFail:      func() { sub6Cancel() },
		}
		var selected *Account
		hooks := gwSvc.BuildCellSegmentHooks(nil, key, CellSegmentCallbacks{}, &selected)
		startedAt := time.Now()
		h6, _, e6 := gwSvc.CellGateway().HandleSegment(sub6Ctx, cellgateway.SegmentRequest{
			GroupID: key.GroupID,
			UserID:  key.UserID,
			Path:    "/v1/messages",
			Header: http.Header{
				"Content-Type":                      {"application/json"},
				cellgateway.ClaudeCodeSessionHeader: {"csr-t07-main-bound"},
				"X-Claude-Code-Agent-Id":            {"sub-6-abort"},
			},
			Body:     mainBody,
			Model:    model,
			Stream:   true,
			Response: abortWriter,
			Hooks:    hooks,
		})
		abortElapsed = time.Since(startedAt)
		if !h6 || e6 != nil {
			stormErrs <- fmt.Errorf("sub-6-abort handled=%v err=%v", h6, e6)
			return
		}
		for name := range abortWriter.Header() {
			if strings.HasPrefix(strings.ToLower(name), "x-agw-") {
				stormErrs <- fmt.Errorf("sub-6-abort leaked header %s", name)
				return
			}
		}
		if strings.Contains(abortWriter.buf.String(), "agw-run-cancel-token") || strings.Contains(abortWriter.buf.String(), wantCancelToken) {
			stormErrs <- fmt.Errorf("sub-6-abort leaked cancel token into SSE body")
		}
	}()

	// Interleaved management probes + count_tokens sharing the same account pool.
	// Pass per-caller Account copies (matching production AccountRepository.GetByID)
	// so Account.GetModelMapping's lazy per-instance cache never races across callers.
	stormWG.Add(3)
	go func() {
		defer stormWG.Done()
		probeAccount := *account
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/test", nil)
		if err := testSvc.testToolGatewayAccountConnection(c, &probeAccount, model, "Reply OK"); err != nil {
			stormErrs <- fmt.Errorf("health test probe: %w", err)
		}
	}()
	go func() {
		defer stormWG.Done()
		modelsAccount := *account
		mReq, err := testSvc.buildToolGatewayUpstreamModelsRequest(context.Background(), &modelsAccount)
		if err != nil {
			stormErrs <- fmt.Errorf("build models req: %w", err)
			return
		}
		if _, err := testSvc.readUpstreamModelsResponse(mReq, &modelsAccount); err != nil {
			stormErrs <- fmt.Errorf("model catalog sync: %w", err)
		}
	}()
	go func() {
		defer stormWG.Done()
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages/count_tokens", nil)
		c.Request.Header.Set(cellgateway.ClaudeCodeSessionHeader, "csr-t07-main-bound")
		hCT, _, _, eCT := runServiceTurnstile(baseCtx, gwSvc, c, key, mainBody, model, false, true, 0)
		if !hCT || eCT != nil || rec.Code != http.StatusOK {
			stormErrs <- fmt.Errorf("count_tokens failed: handled=%v code=%d err=%v", hCT, rec.Code, eCT)
		}
	}()

	stormWG.Wait()
	close(stormErrs)
	for err := range stormErrs {
		require.NoError(t, err)
	}

	require.Equal(t, int32(6), subagentObservedCount.Load(), "all 6 concurrent subagents must reach Cell")
	require.Less(t, abortElapsed, 3*time.Second, "mid-flight disconnect_abort must finish well under 3s")

	// Verify trailing role:"system" rows reached Cell verbatim without rewriting into tool_result.
	capturedMu.Lock()
	gotTrailing := capturedTrailingBody
	gotAbortPath := abortPath
	gotAbortSession := abortSession
	gotAbortAgent := abortAgent
	gotAbortKey := abortAPIKey
	gotAbortToken := abortToken
	gotAbortOpID := abortOpID
	capturedMu.Unlock()
	require.Contains(t, gotTrailing, `"role":"system"`)
	require.Contains(t, gotTrailing, `# Environment update`)
	require.NotContains(t, gotTrailing, "--- [系统续段消息] ---")
	require.NotContains(t, gotTrailing, "以下为客户端")

	// Verify exact disconnect_abort wire contract.
	require.Equal(t, "/v1/messages/disconnect_abort", gotAbortPath)
	require.Equal(t, "csr-t07-main-bound", gotAbortSession)
	require.Equal(t, "sub-6-abort", gotAbortAgent)
	require.Equal(t, "agw_csr_t07_cell_secret", gotAbortKey)
	require.Equal(t, wantCancelToken, gotAbortToken)
	require.NotEmpty(t, gotAbortOpID)

	// Verify every upstream call (data-plane + subagents + probes + model sync + disconnect_abort)
	// passed unified transportConcurrency=36 & HTTPUpstreamProfileToolGateway (zero poolKey churn).
	records := recorder.snapshot()
	require.GreaterOrEqual(t, len(records), 14)
	for i, r := range records {
		require.Equal(t, account.ID, r.accountID, "call %d (%s) accountID", i, r.path)
		require.Equal(t, HTTPUpstreamProfileToolGateway, r.profile, "call %d (%s) profile", i, r.path)
		require.Equal(t, 36, r.concurrency, "call %d (%s) must pass unified transport concurrency 36", i, r.path)
	}

	// Verify Turnstile business concurrency cap never exceeded synced Account.Concurrency=3.
	slotCache.mu.Lock()
	maxSlotCap := slotCache.maxSeen
	slotCache.mu.Unlock()
	require.LessOrEqual(t, maxSlotCap, 3, "Turnstile main-session cap must stay strictly bounded by Concurrency=3")

	// Release all 3 main sessions and verify holds & account slots drain cleanly to 0 while sticky binding persists.
	closeMains()
	mainWG.Wait()

	for _, sid := range []string{"csr-t07-main-bound", "csr-t07-main-busy-1", "csr-t07-main-busy-2"} {
		exists, _, _, _, _, _ := ledger.InspectHoldView(account.ID, sid)
		require.False(t, exists, "run_holds for %s must be released cleanly", sid)
	}
	activeSlots, err := slotCache.GetAccountConcurrency(context.Background(), account.ID)
	require.NoError(t, err)
	require.Zero(t, activeSlots, "all account concurrency slots must drain to 0")

	boundAcc, boundOK := ledger.InspectBinding(groupID, "csr-t07-main-bound")
	require.True(t, boundOK)
	require.Equal(t, account.ID, boundAcc, "30d sticky binding must survive mid-flight subagent disconnect_abort")
}
