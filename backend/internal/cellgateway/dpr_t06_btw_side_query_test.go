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
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
)

func newDPRT06GatewayAndLedger(t *testing.T, baseNow time.Time) (*Gateway, *MemCellLedgerAdapter, int64, int64) {
	t.Helper()
	now := baseNow
	ledger := NewMemCellLedgerAdapter()
	ledger.SetNow(func() time.Time { return now })
	groupID := ledger.PutGroup(MemGroup{ID: 66, Name: "dpr-t06-group", Platform: "anthropic"})
	accID := ledger.PutAccount(CellAccount{
		ID:          6601,
		Name:        "cell-dpr-t06",
		Platform:    "anthropic",
		Type:        "apikey",
		Status:      "active",
		Schedulable: true,
		Priority:    1,
		Concurrency: 1,
		GroupIDs:    []int64{groupID},
		Credentials: map[string]any{
			"base_url": "https://cell-t06.internal:8443",
			"api_key":  "cell-secret-t06",
		},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"cell_id":           "cell-t06",
			"auth_mode":         "env",
			"max_scopes":        1,
			"max_main_sessions": 1,
		},
	})
	ledger.BindAccountGroups(accID, []int64{groupID})
	if _, err := ledger.AdmitCell(context.Background(), accID); err != nil {
		t.Fatalf("AdmitCell: %v", err)
	}
	return NewGateway(&config.Config{}, ledger, nil), ledger, groupID, accID
}

func dprT06SSEEndTurn(text string) string {
	var b strings.Builder
	b.WriteString("event: message_start\n")
	b.WriteString(`data: {"type":"message_start","message":{"id":"msg_btw","type":"message","role":"assistant","model":"claude-opus-4-7","content":[],"stop_reason":null,"usage":{"input_tokens":10,"output_tokens":1}}}` + "\n\n")
	b.WriteString("event: content_block_start\n")
	b.WriteString(`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}` + "\n\n")
	b.WriteString("event: content_block_delta\n")
	b.WriteString(`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"` + text + `"}}` + "\n\n")
	b.WriteString("event: content_block_stop\n")
	b.WriteString(`data: {"type":"content_block_stop","index":0}` + "\n\n")
	b.WriteString(": agw-billable-usage {\"input_tokens\":10,\"output_tokens\":8,\"cache_read_input_tokens\":0,\"cache_creation_input_tokens\":0}\n\n")
	b.WriteString(": agw-turn-terminal true\n\n")
	b.WriteString("event: message_delta\n")
	b.WriteString(`data: {"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":8}}` + "\n\n")
	b.WriteString("event: message_stop\n")
	b.WriteString(`data: {"type":"message_stop"}` + "\n\n")
	return b.String()
}

func TestDPRT06BtwEphemeralSideQueryRoutingAndParentHoldProtection(t *testing.T) {
	baseNow := time.Date(2026, 12, 23, 13, 0, 0, 0, time.UTC)

	btwWithBetaAndHistory := []byte(`{
		"model":"claude-opus-4-7",
		"stream":true,
		"max_tokens":256,
		"tools":[],
		"messages":[
			{"role":"user","content":"inspect repository"},
			{"role":"assistant","content":[{"type":"tool_use","id":"toolu_hist_1","name":"Bash","input":{"command":"ls"}}]},
			{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_hist_1","content":"README.md"}]},
			{"role":"assistant","content":"Found README.md"},
			{"role":"user","content":"btw what branch are we on?"}
		]
	}`)

	btwMultiTurnTrailingSystem := []byte(`{
		"model":"claude-opus-4-7",
		"stream":true,
		"max_tokens":256,
		"tools":[],
		"messages":[
			{"role":"user","content":"inspect repository"},
			{"role":"assistant","content":[{"type":"tool_use","id":"toolu_hist_1","name":"Read","input":{"path":"a.go"}}]},
			{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_hist_1","content":"package main"}]},
			{"role":"assistant","content":"Read a.go"},
			{"role":"user","content":"recap what we changed so far"},
			{"role":"system","content":"<system-reminder>skill context</system-reminder>"}
		]
	}`)

	t.Run("Case1_Classification_SideQueryBetaAndTrailingSystemMultiTurn", func(t *testing.T) {
		betaHdr := make(http.Header)
		betaHdr.Set(ClaudeCodeSessionHeader, "sess-t06-cls-1")
		betaHdr.Set("Anthropic-Beta", "interleaved-thinking-2025-05-14, claude-code-side-query-2026-09-29")

		sr, err := ParseSessionRequest(betaHdr, btwWithBetaAndHistory)
		if err != nil {
			t.Fatalf("ParseSessionRequest(beta): %v", err)
		}
		if !sr.SideRequest || sr.ToolResult {
			t.Fatalf("beta /btw: SideRequest=%v ToolResult=%v, want true/false", sr.SideRequest, sr.ToolResult)
		}
		if !IsSubScopePayload(betaHdr, btwWithBetaAndHistory) {
			t.Fatal("beta /btw must be IsSubScopePayload=true")
		}
		if ShouldInferAuxiliaryClass(betaHdr, btwWithBetaAndHistory, false, false, false) {
			t.Fatal("beta /btw must NEVER infer X-Claude-Code-Request-Class: auxiliary")
		}

		noBetaHdr := make(http.Header)
		noBetaHdr.Set(ClaudeCodeSessionHeader, "sess-t06-cls-2")
		sr2, err := ParseSessionRequest(noBetaHdr, btwMultiTurnTrailingSystem)
		if err != nil {
			t.Fatalf("ParseSessionRequest(trailing system): %v", err)
		}
		if !sr2.SideRequest || sr2.ToolResult {
			t.Fatalf("multi-turn trailing-system /recap: SideRequest=%v ToolResult=%v, want true/false", sr2.SideRequest, sr2.ToolResult)
		}
		if !IsSubScopePayload(noBetaHdr, btwMultiTurnTrailingSystem) {
			t.Fatal("multi-turn trailing-system /recap must be IsSubScopePayload=true")
		}
		if ShouldInferAuxiliaryClass(noBetaHdr, btwMultiTurnTrailingSystem, false, false, false) {
			t.Fatal("multi-turn trailing-system /recap must NEVER infer auxiliary class")
		}
	})

	t.Run("Case2_ParentRunHoldToolWaitAndFencePreservedAcrossConcurrentBtw", func(t *testing.T) {
		gw, ledger, groupID, accID := newDPRT06GatewayAndLedger(t, baseNow)
		gid := groupID
		sessionID := "sess-t06-parent-hold"

		// Step 1: Main turn enters tool_wait=true on accID.
		mainStartBody := []byte(`{"model":"claude-opus-4-7","stream":true,"max_tokens":128,"tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"run slow build"}]}`)
		mainRec := httptest.NewRecorder()
		handled, _, err := gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID:  &gid,
			UserID:   601,
			Path:     "/v1/messages",
			Model:    "claude-opus-4-7",
			Stream:   true,
			Header:   http.Header{"Content-Type": {"application/json"}, ClaudeCodeSessionHeader: {sessionID}},
			Body:     mainStartBody,
			Response: mainRec,
			Hooks: SegmentHooks{
				DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
					h := make(http.Header)
					h.Set("Content-Type", "text/event-stream")
					h.Set(SegmentOutcomeHeader, "accepted")
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     h,
						Body:       io.NopCloser(strings.NewReader(dprT05ToolUseSSEBody(""))),
					}, nil
				},
			},
		})
		if err != nil || !handled || mainRec.Code != http.StatusOK {
			t.Fatalf("main start failed: handled=%v code=%d err=%v body=%s", handled, mainRec.Code, err, mainRec.Body.String())
		}
		exists, prov, parentFence, _, termSeen, toolWait := ledger.InspectHoldView(accID, sessionID)
		if !exists || prov || termSeen || !toolWait || parentFence == "" {
			t.Fatalf("expected active tool_wait parent hold: exists=%v prov=%v fence=%q term=%v toolWait=%v", exists, prov, parentFence, termSeen, toolWait)
		}

		// Step 2: Execute two concurrent /btw requests while parent hold is tool_wait=true!
		var mu sync.Mutex
		var seenAuxHeaders []string
		var seenAccounts []int64
		var wg sync.WaitGroup
		errs := make(chan error, 2)

		runBtw := func(hdr http.Header, body []byte, replyText string) {
			defer wg.Done()
			rec := httptest.NewRecorder()
			h2, _, err2 := gw.HandleSegment(context.Background(), SegmentRequest{
				GroupID:  &gid,
				UserID:   601,
				Path:     "/v1/messages",
				Model:    "claude-opus-4-7",
				Stream:   true,
				Header:   hdr,
				Body:     body,
				Response: rec,
				Hooks: SegmentHooks{
					DoIngress: func(_ context.Context, acc *CellAccount, httpReq *http.Request) (*http.Response, error) {
						mu.Lock()
						seenAuxHeaders = append(seenAuxHeaders, httpReq.Header.Get("X-Claude-Code-Request-Class"))
						seenAccounts = append(seenAccounts, acc.ID)
						mu.Unlock()
						rh := make(http.Header)
						rh.Set("Content-Type", "text/event-stream")
						rh.Set(SegmentOutcomeHeader, "accepted")
						rh.Set(TurnTerminalHeader, "true")
						return &http.Response{
							StatusCode: http.StatusOK,
							Header:     rh,
							Body:       io.NopCloser(strings.NewReader(dprT06SSEEndTurn(replyText))),
						}, nil
					},
				},
			})
			if err2 != nil || !h2 || rec.Code != http.StatusOK {
				errs <- context.DeadlineExceeded
				t.Errorf("/btw failed: handled=%v code=%d err=%v body=%s", h2, rec.Code, err2, rec.Body.String())
				return
			}
			if rec.Header().Get(TurnTerminalHeader) != "" {
				t.Errorf("outbound leaked %s header", TurnTerminalHeader)
			}
			if !strings.Contains(rec.Body.String(), replyText) {
				t.Errorf("/btw response missing %q: %s", replyText, rec.Body.String())
			}
		}

		hBtw1 := make(http.Header)
		hBtw1.Set("Content-Type", "application/json")
		hBtw1.Set(ClaudeCodeSessionHeader, sessionID)
		hBtw1.Set("Anthropic-Beta", "claude-code-side-query-2026-09-29")

		hBtw2 := make(http.Header)
		hBtw2.Set("Content-Type", "application/json")
		hBtw2.Set(ClaudeCodeSessionHeader, sessionID)

		wg.Add(2)
		go runBtw(hBtw1, btwWithBetaAndHistory, "answer-one")
		go runBtw(hBtw2, btwMultiTurnTrailingSystem, "answer-two")
		wg.Wait()
		close(errs)
		for range errs {
			t.FailNow()
		}

		for i, cls := range seenAuxHeaders {
			if cls != "" {
				t.Fatalf("/btw #%d must NEVER inject X-Claude-Code-Request-Class, got %q", i, cls)
			}
		}
		for i, gotAcc := range seenAccounts {
			if gotAcc != accID {
				t.Fatalf("/btw #%d routed to acc %d, want bound acc %d", i, gotAcc, accID)
			}
		}

		// HARD ASSERTION: parent tool_wait hold & fence MUST be completely untouched!
		existsAfter, provAfter, fenceAfter, _, termAfter, toolWaitAfter := ledger.InspectHoldView(accID, sessionID)
		if !existsAfter || provAfter || termAfter || !toolWaitAfter || fenceAfter != parentFence {
			t.Fatalf("parent hold corrupted by /btw: exists=%v prov=%v fence=%q (want %q) term=%v toolWait=%v",
				existsAfter, provAfter, fenceAfter, parentFence, termAfter, toolWaitAfter)
		}
		if posts := ledger.CountSessionPosts(accID, sessionID); posts != 0 {
			t.Fatalf("expected 0 active run_posts after /btw completion, got %d", posts)
		}
	})

	t.Run("Case3_HeaderlessBtwRoutesStatelesslyWithout400", func(t *testing.T) {
		gw, ledger, groupID, accID := newDPRT06GatewayAndLedger(t, baseNow)
		gid := groupID

		for _, tc := range []struct {
			name string
			beta string
			body []byte
		}{
			{name: "WithBeta", beta: "claude-code-side-query-2026-09-29", body: btwWithBetaAndHistory},
			{name: "MultiTurnTrailingSystem", body: btwMultiTurnTrailingSystem},
		} {
			t.Run(tc.name, func(t *testing.T) {
				hdr := make(http.Header)
				hdr.Set("Content-Type", "application/json")
				if tc.beta != "" {
					hdr.Set("Anthropic-Beta", tc.beta)
				}
				var forwardedSession string
				rec := httptest.NewRecorder()
				handled, _, err := gw.HandleSegment(context.Background(), SegmentRequest{
					GroupID:  &gid,
					UserID:   602,
					Path:     "/v1/messages",
					Model:    "claude-opus-4-7",
					Stream:   true,
					Header:   hdr,
					Body:     tc.body,
					Response: rec,
					Hooks: SegmentHooks{
						DoIngress: func(_ context.Context, _ *CellAccount, httpReq *http.Request) (*http.Response, error) {
							forwardedSession = httpReq.Header.Get(ClaudeCodeSessionHeader)
							rh := make(http.Header)
							rh.Set("Content-Type", "text/event-stream")
							rh.Set(SegmentOutcomeHeader, "accepted")
							rh.Set(TurnTerminalHeader, "true")
							return &http.Response{
								StatusCode: http.StatusOK,
								Header:     rh,
								Body:       io.NopCloser(strings.NewReader(dprT06SSEEndTurn("stateless-ok"))),
							}, nil
						},
					},
				})
				if err != nil || !handled || rec.Code != http.StatusOK {
					t.Fatalf("headerless /btw failed: handled=%v code=%d err=%v body=%s", handled, rec.Code, err, rec.Body.String())
				}
				if !strings.HasPrefix(forwardedSession, "agw-side-") {
					t.Fatalf("expected synthetic agw-side-* session header, got %q", forwardedSession)
				}
				if exists, _, _, _, _, _ := ledger.InspectHoldView(accID, forwardedSession); exists {
					t.Fatal("stateless /btw synthetic hold was not released")
				}
				if _, bound := ledger.InspectBinding(groupID, forwardedSession); bound {
					t.Fatal("stateless /btw must not write a 30d sticky binding")
				}
			})
		}
	})

	t.Run("Case4_Counterexamples_NonEmptyToolsAndTrailingToolResultRejectedFromSideQuery", func(t *testing.T) {
		nonEmptyToolsWithBeta := []byte(`{
			"model":"claude-opus-4-7",
			"tools":[{"name":"Read","input_schema":{"type":"object"}}],
			"messages":[
				{"role":"user","content":"hi"},
				{"role":"assistant","content":"hello"},
				{"role":"user","content":"read file"}
			]
		}`)
		betaHdr := make(http.Header)
		betaHdr.Set(ClaudeCodeSessionHeader, "sess-t06-ce-1")
		betaHdr.Set("Anthropic-Beta", "claude-code-side-query-2026-09-29")
		sr, err := ParseSessionRequest(betaHdr, nonEmptyToolsWithBeta)
		if err != nil {
			t.Fatalf("ParseSessionRequest: %v", err)
		}
		if sr.SideRequest || IsSubScopePayload(betaHdr, nonEmptyToolsWithBeta) {
			t.Fatalf("non-empty tools must NEVER be classified as side query: SideRequest=%v SubScope=%v", sr.SideRequest, IsSubScopePayload(betaHdr, nonEmptyToolsWithBeta))
		}

		trailingToolResultToolless := []byte(`{
			"model":"claude-opus-4-7",
			"tools":[],
			"messages":[
				{"role":"user","content":"run"},
				{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"Read","input":{}}]},
				{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok"}]}
			]
		}`)
		sr2, err := ParseSessionRequest(betaHdr, trailingToolResultToolless)
		if err != nil {
			t.Fatalf("ParseSessionRequest(tool_result): %v", err)
		}
		if sr2.SideRequest || !sr2.ToolResult || IsSubScopePayload(betaHdr, trailingToolResultToolless) {
			t.Fatalf("trailing tool_result must NEVER be classified as side query: SideRequest=%v ToolResult=%v SubScope=%v", sr2.SideRequest, sr2.ToolResult, IsSubScopePayload(betaHdr, trailingToolResultToolless))
		}
	})
}

func TestDPRT06OfficialMidTurnAsideSideQuestionRoutingAndParentHoldProtection(t *testing.T) {
	baseNow := time.Date(2026, 12, 28, 3, 0, 0, 0, time.UTC)

	const sideQuestionReminder = `<system-reminder>This is a side question from the user. You must answer this question directly in a single response.\n\nIMPORTANT CONTEXT:\n- You are a separate, lightweight agent spawned to answer this one question\n- The main agent is NOT interrupted - it continues working independently in the background\n\nCRITICAL CONSTRAINTS:\n- You have NO tools available - you cannot read files, run commands, search, or take any actions\n- This is a one-off response - there will be no follow-up turns\n\nSimply answer the question with the information you have.</system-reminder>\n\n`

	midTurnAsideWithToolsAndPlaceholder := []byte(`{
		"model":"claude-opus-5-6",
		"stream":true,
		"max_tokens":256,
		"tools":[{"name":"mcp__Claude_Browser__preview_eval","input_schema":{"type":"object"}},{"name":"Bash","input_schema":{"type":"object"}}],
		"messages":[
			{"role":"user","content":"refactor dashboard theme"},
			{"role":"assistant","content":[{"type":"tool_use","id":"toolu_cb03","name":"mcp__Claude_Browser__preview_eval","input":{"script":"document.title"}}]},
			{"role":"user","content":[
				{"type":"tool_result","tool_use_id":"toolu_cb03","content":"[No result yet — this call is still in progress in the main conversation (running, awaiting approval, or queued)]","is_error":false},
				{"type":"text","text":"` + sideQuestionReminder + `"},
				{"type":"text","text":"<aside_instructions>\nThe work asked for above is not new.\n</aside_instructions>\n\n感觉这个配色也不是很好看啊，绿油油的"}
			]}
		]
	}`)

	textOnlyAsideWithTools := []byte(`{
		"model":"claude-opus-5-6",
		"stream":true,
		"max_tokens":256,
		"tools":[{"name":"Bash","input_schema":{"type":"object"}}],
		"messages":[
			{"role":"user","content":"refactor dashboard theme"},
			{"role":"assistant","content":"working on it"},
			{"role":"user","content":[
				{"type":"text","text":"` + sideQuestionReminder + `"},
				{"type":"text","text":"<aside_instructions>\nThe work asked for above is not new.\n</aside_instructions>\n\n顺便问下进度"}
			]}
		]
	}`)

	t.Run("Case1_Classification_OfficialMidTurnAsideIsSideSubScopeAndNotToolResult", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			body []byte
		}{
			{name: "WithToolsAndPairedPlaceholderToolResult", body: midTurnAsideWithToolsAndPlaceholder},
			{name: "WithToolsAndTextOnlyBlocks", body: textOnlyAsideWithTools},
		} {
			t.Run(tc.name, func(t *testing.T) {
				hdr := make(http.Header)
				hdr.Set(ClaudeCodeSessionHeader, "sess-aside-cls-"+tc.name)

				if !IsEphemeralSideQuery(hdr, tc.body) {
					t.Fatalf("%s must match IsEphemeralSideQuery=true without side-query beta header", tc.name)
				}
				sr, err := ParseSessionRequest(hdr, tc.body)
				if err != nil {
					t.Fatalf("ParseSessionRequest(%s): %v", tc.name, err)
				}
				if !sr.SideRequest || sr.ToolResult || sr.HistoryForkSeed {
					t.Fatalf("%s: SideRequest=%v ToolResult=%v HistoryForkSeed=%v, want true/false/false",
						tc.name, sr.SideRequest, sr.ToolResult, sr.HistoryForkSeed)
				}
				if !IsSubScopePayload(hdr, tc.body) {
					t.Fatalf("%s must be IsSubScopePayload=true", tc.name)
				}
				if ShouldInferAuxiliaryClass(hdr, tc.body, false, false, false) {
					t.Fatalf("%s must NEVER infer X-Claude-Code-Request-Class: auxiliary", tc.name)
				}
			})
		}
	})

	t.Run("Case2_ParentToolWaitHoldAndFencePreservedAcrossMidTurnAside", func(t *testing.T) {
		gw, ledger, groupID, accID := newDPRT06GatewayAndLedger(t, baseNow)
		gid := groupID
		sessionID := "sess-t06-midturn-aside-hold"

		// Step 1: Main turn enters tool_wait=true on accID.
		mainStartBody := []byte(`{"model":"claude-opus-5-6","stream":true,"max_tokens":128,"tools":[{"name":"mcp__Claude_Browser__preview_eval","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"refactor dashboard theme"}]}`)
		mainRec := httptest.NewRecorder()
		handled, _, err := gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID:  &gid,
			UserID:   701,
			Path:     "/v1/messages",
			Model:    "claude-opus-5-6",
			Stream:   true,
			Header:   http.Header{"Content-Type": {"application/json"}, ClaudeCodeSessionHeader: {sessionID}},
			Body:     mainStartBody,
			Response: mainRec,
			Hooks: SegmentHooks{
				DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
					h := make(http.Header)
					h.Set("Content-Type", "text/event-stream")
					h.Set(SegmentOutcomeHeader, "accepted")
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     h,
						Body:       io.NopCloser(strings.NewReader(dprT05ToolUseSSEBody(""))),
					}, nil
				},
			},
		})
		if err != nil || !handled || mainRec.Code != http.StatusOK {
			t.Fatalf("main start failed: handled=%v code=%d err=%v body=%s", handled, mainRec.Code, err, mainRec.Body.String())
		}
		exists, prov, parentFence, _, termSeen, toolWait := ledger.InspectHoldView(accID, sessionID)
		if !exists || prov || termSeen || !toolWait || parentFence == "" {
			t.Fatalf("expected active tool_wait parent hold: exists=%v prov=%v fence=%q term=%v toolWait=%v", exists, prov, parentFence, termSeen, toolWait)
		}

		// Step 2: Mid-turn aside arrives WITHOUT side-query beta, WITH non-empty tools[] & paired placeholder tool_result.
		asideRec := httptest.NewRecorder()
		var gotAuxClass string
		var gotAccID int64
		handled2, _, err2 := gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID:  &gid,
			UserID:   701,
			Path:     "/v1/messages",
			Model:    "claude-opus-5-6",
			Stream:   true,
			Header:   http.Header{"Content-Type": {"application/json"}, ClaudeCodeSessionHeader: {sessionID}},
			Body:     midTurnAsideWithToolsAndPlaceholder,
			Response: asideRec,
			Hooks: SegmentHooks{
				DoIngress: func(_ context.Context, acc *CellAccount, httpReq *http.Request) (*http.Response, error) {
					gotAuxClass = httpReq.Header.Get("X-Claude-Code-Request-Class")
					gotAccID = acc.ID
					rh := make(http.Header)
					rh.Set("Content-Type", "text/event-stream")
					rh.Set(SegmentOutcomeHeader, "accepted")
					rh.Set(TurnTerminalHeader, "true")
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     rh,
						Body:       io.NopCloser(strings.NewReader(dprT06SSEEndTurn("aside-reply-ok"))),
					}, nil
				},
			},
		})
		if err2 != nil || !handled2 || asideRec.Code != http.StatusOK {
			t.Fatalf("mid-turn aside failed: handled=%v code=%d err=%v body=%s", handled2, asideRec.Code, err2, asideRec.Body.String())
		}
		if gotAuxClass != "" {
			t.Fatalf("mid-turn aside must NOT inject X-Claude-Code-Request-Class, got %q", gotAuxClass)
		}
		if gotAccID != accID {
			t.Fatalf("mid-turn aside routed to acc %d, want bound acc %d", gotAccID, accID)
		}
		if asideRec.Header().Get(TurnTerminalHeader) != "" {
			t.Fatalf("outbound leaked %s header", TurnTerminalHeader)
		}

		// HARD ASSERTION: parent tool_wait hold & fence MUST remain completely intact!
		existsAfter, provAfter, fenceAfter, _, termAfter, toolWaitAfter := ledger.InspectHoldView(accID, sessionID)
		if !existsAfter || provAfter || termAfter || !toolWaitAfter || fenceAfter != parentFence {
			t.Fatalf("parent hold corrupted by mid-turn aside: exists=%v prov=%v fence=%q (want %q) term=%v toolWait=%v",
				existsAfter, provAfter, fenceAfter, parentFence, termAfter, toolWaitAfter)
		}
		if posts := ledger.CountSessionPosts(accID, sessionID); posts != 0 {
			t.Fatalf("expected 0 active run_posts after mid-turn aside completion, got %d", posts)
		}
	})

	t.Run("Case3_Counterexamples_RealMidTurnFollowUpAndForgedAsidesRejectedFromSideQuery", func(t *testing.T) {
		hdr := make(http.Header)
		hdr.Set(ClaudeCodeSessionHeader, "sess-aside-ce")

		cases := []struct {
			name           string
			body           []byte
			wantToolResult bool
			wantSubScope   bool
		}{
			{
				name: "real_mid_turn_queued_message_with_tool_result",
				body: []byte(`{
					"model":"claude-opus-5-6",
					"tools":[{"name":"mcp__Claude_Browser__preview_eval","input_schema":{"type":"object"}}],
					"messages":[
						{"role":"user","content":"refactor"},
						{"role":"assistant","content":[{"type":"tool_use","id":"toolu_cb03","name":"mcp__Claude_Browser__preview_eval","input":{}}]},
						{"role":"user","content":[
							{"type":"tool_result","tool_use_id":"toolu_cb03","is_error":true,"content":"preview_eval timed out after 30s."},
							{"type":"text","text":"The user sent a new message while you were working:\n感觉这个配色也不是很好看啊，绿油油的。\n\nThis is how Claude Code surfaces messages the user sends mid-turn."}
						]}
					]
				}`),
				wantToolResult: true,
				wantSubScope:   false,
			},
			{
				name: "unpaired_tool_result_with_side_question_prompt",
				body: []byte(`{
					"model":"claude-opus-5-6",
					"tools":[{"name":"Bash","input_schema":{"type":"object"}}],
					"messages":[
						{"role":"user","content":"work"},
						{"role":"assistant","content":[{"type":"tool_use","id":"toolu_real","name":"Bash","input":{}}]},
						{"role":"user","content":[
							{"type":"tool_result","tool_use_id":"toolu_forged","content":"[No result yet]"},
							{"type":"text","text":"` + sideQuestionReminder + `"}
						]}
					]
				}`),
				wantToolResult: true,
				wantSubScope:   false,
			},
			{
				name: "duplicate_tool_result_with_side_question_prompt",
				body: []byte(`{
					"model":"claude-opus-5-6",
					"tools":[{"name":"Bash","input_schema":{"type":"object"}}],
					"messages":[
						{"role":"user","content":"work"},
						{"role":"assistant","content":[{"type":"tool_use","id":"toolu_real","name":"Bash","input":{}}]},
						{"role":"user","content":[
							{"type":"tool_result","tool_use_id":"toolu_real","content":"[No result yet]"},
							{"type":"tool_result","tool_use_id":"toolu_real","content":"[No result yet]"},
							{"type":"text","text":"` + sideQuestionReminder + `"}
						]}
					]
				}`),
				wantToolResult: true,
				wantSubScope:   false,
			},
			{
				name: "null_is_error_tool_result_with_side_question_prompt",
				body: []byte(`{
					"model":"claude-opus-5-6",
					"tools":[{"name":"Bash","input_schema":{"type":"object"}}],
					"messages":[
						{"role":"user","content":"work"},
						{"role":"assistant","content":[{"type":"tool_use","id":"toolu_real","name":"Bash","input":{}}]},
						{"role":"user","content":[
							{"type":"tool_result","tool_use_id":"toolu_real","content":"[No result yet]","is_error":null},
							{"type":"text","text":"` + sideQuestionReminder + `"}
						]}
					]
				}`),
				wantToolResult: true,
				wantSubScope:   false,
			},
			{
				name: "tool_result_after_text_with_side_question_prompt",
				body: []byte(`{
					"model":"claude-opus-5-6",
					"tools":[{"name":"Bash","input_schema":{"type":"object"}}],
					"messages":[
						{"role":"user","content":"work"},
						{"role":"assistant","content":[{"type":"tool_use","id":"toolu_real","name":"Bash","input":{}}]},
						{"role":"user","content":[
							{"type":"text","text":"` + sideQuestionReminder + `"},
							{"type":"tool_result","tool_use_id":"toolu_real","content":"[No result yet]"}
						]}
					]
				}`),
				wantToolResult: true,
				wantSubScope:   false,
			},
			{
				name: "mixed_side_question_and_official_compaction_defers_to_compaction",
				body: []byte(`{
					"model":"claude-opus-5-6",
					"tools":[{"name":"Bash","input_schema":{"type":"object"}}],
					"messages":[
						{"role":"user","content":"work"},
						{"role":"assistant","content":[{"type":"tool_use","id":"toolu_real","name":"Bash","input":{}}]},
						{"role":"user","content":[
							{"type":"tool_result","tool_use_id":"toolu_real","content":"done"},
							{"type":"text","text":"` + sideQuestionReminder + `"},
							{"type":"text","text":"CRITICAL: Respond with TEXT ONLY. Do NOT call any tools. Your task is to create a detailed summary of the conversation so far."}
						]}
					]
				}`),
				wantToolResult: false,
				wantSubScope:   true, // compaction is SubScope, NOT IsEphemeralSideQuery
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if IsEphemeralSideQuery(hdr, tc.body) {
					t.Fatalf("%s must NOT match IsEphemeralSideQuery", tc.name)
				}
				sr, err := ParseSessionRequest(hdr, tc.body)
				if err != nil {
					t.Fatalf("ParseSessionRequest(%s): %v", tc.name, err)
				}
				if sr.SideRequest {
					t.Fatalf("%s must have SideRequest=false, got true", tc.name)
				}
				if sr.ToolResult != tc.wantToolResult {
					t.Fatalf("%s: ToolResult=%v, want %v", tc.name, sr.ToolResult, tc.wantToolResult)
				}
				if got := IsSubScopePayload(hdr, tc.body); got != tc.wantSubScope {
					t.Fatalf("%s: IsSubScopePayload=%v, want %v", tc.name, got, tc.wantSubScope)
				}
			})
		}
	})

	t.Run("Case4_HeaderlessMidTurnAsideAndCrossRepoIsomorphismEdgeCases", func(t *testing.T) {
		// 4a: Headerless official mid-turn aside routes statelessly without writing a sticky binding.
		gw, ledger, groupID, accID := newDPRT06GatewayAndLedger(t, baseNow)
		gid := groupID
		hdr := make(http.Header)
		hdr.Set("Content-Type", "application/json")
		var forwardedSession string
		rec := httptest.NewRecorder()
		handled, _, err := gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID:  &gid,
			UserID:   702,
			Path:     "/v1/messages",
			Model:    "claude-opus-5-6",
			Stream:   true,
			Header:   hdr,
			Body:     midTurnAsideWithToolsAndPlaceholder,
			Response: rec,
			Hooks: SegmentHooks{
				DoIngress: func(_ context.Context, _ *CellAccount, httpReq *http.Request) (*http.Response, error) {
					forwardedSession = httpReq.Header.Get(ClaudeCodeSessionHeader)
					rh := make(http.Header)
					rh.Set("Content-Type", "text/event-stream")
					rh.Set(SegmentOutcomeHeader, "accepted")
					rh.Set(TurnTerminalHeader, "true")
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     rh,
						Body:       io.NopCloser(strings.NewReader(dprT06SSEEndTurn("headerless-aside-ok"))),
					}, nil
				},
			},
		})
		if err != nil || !handled || rec.Code != http.StatusOK {
			t.Fatalf("headerless mid-turn aside failed: handled=%v code=%d err=%v body=%s", handled, rec.Code, err, rec.Body.String())
		}
		if !strings.HasPrefix(forwardedSession, "agw-side-") {
			t.Fatalf("expected synthetic agw-side-* session header, got %q", forwardedSession)
		}
		if exists, _, _, _, _, _ := ledger.InspectHoldView(accID, forwardedSession); exists {
			t.Fatal("stateless mid-turn aside synthetic hold was not released")
		}
		if _, bound := ledger.InspectBinding(groupID, forwardedSession); bound {
			t.Fatal("stateless mid-turn aside must not write a 30d sticky binding")
		}

		// 4b: Cross-repo isomorphism edge cases (C1-C5 parity with agent-cli).
		siblingNonStringID := []byte(`{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"work"},{"role":"assistant","content":[{"type":"text","text":"calling","id":123},{"type":"tool_use","id":"toolu_1","name":"Bash","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"[No result yet]"},{"type":"text","text":"` + sideQuestionReminder + `"}]}]}`)
		if !IsEphemeralSideQuery(http.Header{}, siblingNonStringID) {
			t.Fatal("sibling assistant text block with numeric id must still match IsEphemeralSideQuery")
		}

		rejectCases := []struct {
			name string
			raw  []byte
		}{
			{
				name: "uppercase_ID_on_assistant_tool_use",
				raw:  []byte(`{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"work"},{"role":"assistant","content":[{"type":"tool_use","ID":"toolu_1","name":"Bash","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"[No result yet]"},{"type":"text","text":"` + sideQuestionReminder + `"}]}]}`),
			},
			{
				name: "duplicate_id_on_assistant_tool_use",
				raw:  []byte(`{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"work"},{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","id":"toolu_2","name":"Bash","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"[No result yet]"},{"type":"text","text":"` + sideQuestionReminder + `"}]}]}`),
			},
			{
				name: "null_text_in_trailing_block",
				raw:  []byte(`{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"work"},{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"Bash","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"[No result yet]"},{"type":"text","text":"` + sideQuestionReminder + `"},{"type":"text","text":null}]}]}`),
			},
			{
				name: "null_type_in_earlier_turn",
				raw:  []byte(`{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":[{"type":null}]},{"role":"assistant","content":"ok"},{"role":"user","content":[{"type":"text","text":"` + sideQuestionReminder + `"}]}]}`),
			},
			{
				name: "mixed_compaction_with_invalid_trailing_system_row",
				raw:  []byte(`{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"work"},{"role":"assistant","content":"ok"},{"role":"user","content":[{"type":"text","text":"` + sideQuestionReminder + `"},{"type":"text","text":"CRITICAL: Respond with TEXT ONLY. Do NOT call any tools. Your task is to create a detailed summary of the conversation so far."}]},{"role":"system","content":[]}]}`),
			},
			{
				name: "mixed_compaction_with_ambiguous_output_config",
				raw:  []byte(`{"model":"claude-opus-5-6","Output_Config":{},"tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"work"},{"role":"assistant","content":"ok"},{"role":"user","content":[{"type":"text","text":"` + sideQuestionReminder + `"},{"type":"text","text":"CRITICAL: Respond with TEXT ONLY. Do NOT call any tools. Your task is to create a detailed summary of the conversation so far."}]}]}`),
			},
			{
				name: "duplicate_model_key_at_root",
				raw:  []byte(`{"model":"claude-opus-5-6","model":"claude-sonnet-5-5","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"work"},{"role":"assistant","content":"ok"},{"role":"user","content":[{"type":"text","text":"` + sideQuestionReminder + `"}]}]}`),
			},
			{
				name: "nested_duplicate_key_in_tool_result_content",
				raw:  []byte(`{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"work"},{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"Bash","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":[{"type":"text","text":"a","text":"b"}]},{"type":"text","text":"` + sideQuestionReminder + `"}]}]}`),
			},
			{
				name: "assistant_first_messages",
				raw:  []byte(`{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"Bash","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"[No result yet]"},{"type":"text","text":"` + sideQuestionReminder + `"}]}]}`),
			},
		}

		for _, tc := range rejectCases {
			t.Run(tc.name, func(t *testing.T) {
				if IsEphemeralSideQuery(http.Header{}, tc.raw) {
					t.Fatalf("%s must NOT match IsEphemeralSideQuery", tc.name)
				}
			})
		}
	})
}
