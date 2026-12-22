//go:build unit

package cellgateway

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

const ceaT02OfficialCompactionPrompt = "CRITICAL: Respond with TEXT ONLY. Do NOT call any tools.\n\nYour task is to create a detailed summary of the conversation so far, paying close attention to the user's explicit requests and your previous actions.\n\nAdditional Instructions:\nfocus on auth migration\n\nREMINDER: Do NOT call any tools."

func ceaT02PostToolCompactionBody(stream bool) string {
	streamVal := "false"
	if stream {
		streamVal = "true"
	}
	return `{
		"model":"claude-opus-5-6",
		"max_tokens":1024,
		"stream":` + streamVal + `,
		"tools":[{"name":"Bash","input_schema":{"type":"object"}}],
		"messages":[
			{"role":"user","content":"run tests"},
			{"role":"assistant","content":[{"type":"tool_use","id":"toolu_01abc","name":"Bash","input":{"command":"go test"}}]},
			{"role":"user","content":[
				{"type":"tool_result","tool_use_id":"toolu_01abc","content":"PASS","is_error":false},
				{"type":"text","text":"<system-reminder>skill context</system-reminder>"},
				{"type":"text","text":"` + strings.ReplaceAll(ceaT02OfficialCompactionPrompt, "\n", `\n`) + `"}
			]}
		]
	}`
}

func TestCEAT02_OfficialCompactionRecognitionAndForgeryCounterexamples(t *testing.T) {
	hdr := http.Header{ClaudeCodeSessionHeader: {"sess-cea-t02"}}

	t.Run("post-tool compaction with custom instructions and tools is SubScope, not ToolResult, not auxiliary", func(t *testing.T) {
		body := []byte(ceaT02PostToolCompactionBody(true))
		sr, err := ParseSessionRequest(hdr, body)
		require.NoError(t, err)
		require.False(t, sr.ToolResult, "compaction must set ToolResult=false")
		require.True(t, IsSubScopePayload(hdr, body), "compaction must be SubScope=true")
		require.False(t, ShouldInferAuxiliaryClass(hdr, body, false, false, false), "compaction must not infer auxiliary")
	})

	t.Run("pure-text compaction is SubScope, not ToolResult, not auxiliary", func(t *testing.T) {
		body := []byte(`{"model":"claude-opus-5-6","max_tokens":512,"messages":[{"role":"user","content":"` + strings.ReplaceAll(ceaT02OfficialCompactionPrompt, "\n", `\n`) + `"}]}`)
		sr, err := ParseSessionRequest(hdr, body)
		require.NoError(t, err)
		require.False(t, sr.ToolResult)
		require.True(t, IsSubScopePayload(hdr, body))
		require.False(t, ShouldInferAuxiliaryClass(hdr, body, false, false, false))
	})

	t.Run("post-tool compaction with trailing role:system ClientContext row stays isomorphic with agent-cli", func(t *testing.T) {
		body := []byte(`{
			"model":"claude-opus-5-6",
			"max_tokens":1024,
			"stream":true,
			"tools":[{"name":"Bash","input_schema":{"type":"object"}}],
			"messages":[
				{"role":"user","content":"run tests"},
				{"role":"assistant","content":[{"type":"tool_use","id":"toolu_01sys","name":"Bash","input":{"command":"go test"}}]},
				{"role":"user","content":[
					{"type":"tool_result","tool_use_id":"toolu_01sys","content":"PASS","is_error":false},
					{"type":"text","text":"` + strings.ReplaceAll(ceaT02OfficialCompactionPrompt, "\n", `\n`) + `"}
				]},
				{"role":"system","content":[{"type":"text","text":"Exited plan mode"}]}
			]
		}`)
		sr, err := ParseSessionRequest(hdr, body)
		require.NoError(t, err)
		require.False(t, sr.ToolResult, "trailing system row must not break compaction ToolResult=false")
		require.True(t, IsSubScopePayload(hdr, body), "trailing system row must not break compaction SubScope=true")
		require.False(t, ShouldInferAuxiliaryClass(hdr, body, false, false, false))
	})

	t.Run("forgery and non-compaction counterexamples never match compaction", func(t *testing.T) {
		cases := []struct {
			name           string
			body           string
			wantToolResult bool
			wantSubScope   bool
		}{
			{
				name: "unpaired tool_use_id",
				body: `{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[` +
					`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_real","name":"Bash","input":{}}]},` +
					`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_forged","content":"ok","is_error":false},{"type":"text","text":"` + strings.ReplaceAll(ceaT02OfficialCompactionPrompt, "\n", `\n`) + `"}]}]}`,
				wantToolResult: true,
				wantSubScope:   false,
			},
			{
				name: "duplicate tool_use_id",
				body: `{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[` +
					`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_dup","name":"Bash","input":{}}]},` +
					`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_dup","content":"ok","is_error":false},{"type":"tool_result","tool_use_id":"toolu_dup","content":"ok2","is_error":false},{"type":"text","text":"` + strings.ReplaceAll(ceaT02OfficialCompactionPrompt, "\n", `\n`) + `"}]}]}`,
				wantToolResult: true,
				wantSubScope:   false,
			},
			{
				name: "null is_error in tool_result",
				body: `{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[` +
					`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_null","name":"Bash","input":{}}]},` +
					`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_null","content":"ok","is_error":null},{"type":"text","text":"` + strings.ReplaceAll(ceaT02OfficialCompactionPrompt, "\n", `\n`) + `"}]}]}`,
				wantToolResult: true,
				wantSubScope:   false,
			},
			{
				name: "non-compaction trailing text after tool_result",
				body: `{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[` +
					`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_norm","name":"Bash","input":{}}]},` +
					`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_norm","content":"ok","is_error":false},{"type":"text","text":"also check logs please"}]}]}`,
				wantToolResult: true,
				wantSubScope:   false,
			},
			{
				name: "tool_result appearing after text block",
				body: `{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[` +
					`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_order","name":"Bash","input":{}}]},` +
					`{"role":"user","content":[{"type":"text","text":"prefix"},{"type":"tool_result","tool_use_id":"toolu_order","content":"ok","is_error":false},{"type":"text","text":"` + strings.ReplaceAll(ceaT02OfficialCompactionPrompt, "\n", `\n`) + `"}]}]}`,
				wantToolResult: true,
				wantSubScope:   false,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				b := []byte(tc.body)
				sr, err := ParseSessionRequest(hdr, b)
				require.NoError(t, err)
				require.Equal(t, tc.wantToolResult, sr.ToolResult)
				require.Equal(t, tc.wantSubScope, IsSubScopePayload(hdr, b))
			})
		}
	})
}

func TestCEAT02_CompactionFenceSettledParentAndTurn2ToolWaitClearing(t *testing.T) {
	ctx := context.Background()
	const (
		groupID   int64 = 701
		userID    int64 = 702
		accountID int64 = 703
	)
	gid := groupID

	newFixture := func(t *testing.T) (*Gateway, *MemCellLedgerAdapter) {
		t.Helper()
		ledger := NewMemCellLedgerAdapter()
		ledger.PutGroup(MemGroup{ID: groupID, Name: "tg", Platform: "anthropic"})
		acc := CellAccount{
			ID:          accountID,
			Name:        "cell-cea-t02",
			Platform:    "anthropic",
			Type:        "apikey",
			Status:      "active",
			Schedulable: true,
			Concurrency: 4,
			Credentials: map[string]any{
				"api_key":  "cell-secret",
				"base_url": "https://cell.internal:8443",
			},
			Extra: map[string]any{
				"tool_gateway_mode": true,
				"cell_id":           "cell-cea-t02",
				"auth_mode":         "env",
				"max_scopes":        4,
				"max_main_sessions": 4,
			},
			GroupIDs: []int64{groupID},
		}
		ledger.PutAccount(acc)
		ledger.BindAccountGroups(accountID, []int64{groupID})
		_, err := ledger.AdmitCell(ctx, accountID)
		require.NoError(t, err)
		gw := NewGateway(&config.Config{}, ledger, nil)
		return gw, ledger
	}

	dispatch := func(t *testing.T, gw *Gateway, sessionID string, stream bool, body string, reply func(*http.Request) (*http.Response, error)) (*httptest.ResponseRecorder, bool, *BillingReceipt, error) {
		t.Helper()
		w := httptest.NewRecorder()
		headers := http.Header{
			"Content-Type":          {"application/json"},
			"Anthropic-Version":     {"2023-06-01"},
			ClaudeCodeSessionHeader: {sessionID},
		}
		handled, receipt, err := gw.HandleSegment(ctx, SegmentRequest{
			GroupID:  &gid,
			UserID:   userID,
			Path:     "/v1/messages",
			Model:    "claude-opus-5-6",
			Stream:   stream,
			Header:   headers,
			Body:     []byte(body),
			Response: w,
			Hooks: SegmentHooks{
				DoIngress: func(_ context.Context, _ *CellAccount, req *http.Request) (*http.Response, error) {
					return reply(req)
				},
			},
		})
		return w, handled, receipt, err
	}

	makeHeader := func(kv ...string) http.Header {
		h := make(http.Header)
		for i := 0; i+1 < len(kv); i += 2 {
			h.Set(kv[i], kv[i+1])
		}
		return h
	}

	t.Run("compaction 529 and plain turn-terminal preserve parent ToolWait hold and 30d binding", func(t *testing.T) {
		var sawAuxHeader string
		mode := "529"
		reply := func(r *http.Request) (*http.Response, error) {
			sawAuxHeader = r.Header.Get("X-Claude-Code-Request-Class")
			if mode == "529" {
				return &http.Response{
					StatusCode: 529,
					Header: makeHeader(
						"Content-Type", "application/json",
						SegmentOutcomeHeader, "accepted",
						TurnTerminalHeader, "true",
					),
					Body: io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"overloaded_error","message":"overloaded"}}`)),
				}, nil
			}
			sse := strings.Join([]string{
				`event: message_start`,
				`data: {"type":"message_start","message":{"id":"msg_cmp","model":"claude-opus-5-6","usage":{"input_tokens":10,"output_tokens":0}}}`,
				``,
				`event: content_block_start`,
				`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":"summary"}}`,
				``,
				`event: message_delta`,
				`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}`,
				``,
				`event: message_stop`,
				`data: {"type":"message_stop"}`,
				``,
				`: agw-turn-terminal true`,
				``,
			}, "\n")
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: makeHeader(
					"Content-Type", "text/event-stream",
					SegmentOutcomeHeader, "accepted",
				),
				Body: io.NopCloser(strings.NewReader(sse)),
			}, nil
		}
		gw, ledger := newFixture(t)

		const sid = "sess-preserve-hold"
		ledger.SeedActiveParentHold(groupID, userID, sid, accountID, true)
		_, _, origFence, origOrder, _, origWait := ledger.InspectHoldView(accountID, sid)
		require.True(t, origWait)

		w529, handled, _, err := dispatch(t, gw, sid, false, ceaT02PostToolCompactionBody(false), reply)
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, 529, w529.Code)
		require.Empty(t, sawAuxHeader)
		exists, _, fence, order, term, wait := ledger.InspectHoldView(accountID, sid)
		require.True(t, exists)
		require.Equal(t, origFence, fence)
		require.Equal(t, origOrder, order)
		require.False(t, term)
		require.True(t, wait)
		require.Equal(t, 0, ledger.CountSessionPosts(accountID, sid))

		mode = "ok-no-settle"
		wOK, handled, _, err := dispatch(t, gw, sid, true, ceaT02PostToolCompactionBody(true), reply)
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, http.StatusOK, wOK.Code)
		require.Empty(t, sawAuxHeader)
		require.NotContains(t, wOK.Body.String(), ": agw-")
		exists, _, fence, order, term, wait = ledger.InspectHoldView(accountID, sid)
		require.True(t, exists)
		require.Equal(t, origFence, fence)
		require.Equal(t, origOrder, order)
		require.False(t, term)
		require.True(t, wait)
		require.Equal(t, 0, ledger.CountSessionPosts(accountID, sid))
		boundAcc, bound := ledger.InspectBinding(groupID, sid)
		require.True(t, bound)
		require.Equal(t, accountID, boundAcc)
	})

	t.Run("streaming : agw-compaction-settled-parent true retires parent ToolWait hold and strips outbound markers", func(t *testing.T) {
		reply := func(r *http.Request) (*http.Response, error) {
			sse := strings.Join([]string{
				`event: message_start`,
				`data: {"type":"message_start","message":{"id":"msg_cmp_s","model":"claude-opus-5-6","usage":{"input_tokens":10,"output_tokens":0}}}`,
				``,
				`event: content_block_start`,
				`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":"summary"}}`,
				``,
				`event: message_delta`,
				`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}`,
				``,
				`event: message_stop`,
				`data: {"type":"message_stop"}`,
				``,
				`: agw-turn-terminal true`,
				`: agw-compaction-settled-parent true`,
				``,
			}, "\n")
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: makeHeader(
					"Content-Type", "text/event-stream",
					SegmentOutcomeHeader, "accepted",
				),
				Body: io.NopCloser(strings.NewReader(sse)),
			}, nil
		}
		gw, ledger := newFixture(t)
		const sid = "sess-stream-settle"
		ledger.SeedActiveParentHold(groupID, userID, sid, accountID, true)
		ledger.nextPostOrdinal = 5

		w, handled, _, err := dispatch(t, gw, sid, true, ceaT02PostToolCompactionBody(true), reply)
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, http.StatusOK, w.Code)
		require.NotContains(t, w.Body.String(), ": agw-")
		for k := range w.Header() {
			require.False(t, strings.HasPrefix(strings.ToLower(k), "x-agw-"), "leaked header %s", k)
		}
		exists, _, _, _, _, _ := ledger.InspectHoldView(accountID, sid)
		require.False(t, exists, "parent ToolWait run_hold must be retired and deleted on compaction-settled-parent")
		require.Equal(t, 0, ledger.CountSessionPosts(accountID, sid))
		boundAcc, bound := ledger.InspectBinding(groupID, sid)
		require.True(t, bound)
		require.Equal(t, accountID, boundAcc)
	})

	t.Run("non-streaming X-AGW-Compaction-Settled-Parent header retires parent ToolWait hold and is stripped", func(t *testing.T) {
		reply := func(r *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: makeHeader(
					"Content-Type", "application/json",
					SegmentOutcomeHeader, "accepted",
					TurnTerminalHeader, "true",
					CompactionSettledParentHeader, "true",
				),
				Body: io.NopCloser(strings.NewReader(`{"id":"msg_cmp_ns","type":"message","role":"assistant","model":"claude-opus-5-6","content":[{"type":"text","text":"summary"}],"stop_reason":"end_turn","usage":{"input_tokens":10,"output_tokens":5}}`)),
			}, nil
		}
		gw, ledger := newFixture(t)
		const sid = "sess-nonstream-settle"
		ledger.SeedActiveParentHold(groupID, userID, sid, accountID, true)
		ledger.nextPostOrdinal = 5

		w, handled, _, err := dispatch(t, gw, sid, false, ceaT02PostToolCompactionBody(false), reply)
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, http.StatusOK, w.Code)
		for k := range w.Header() {
			require.False(t, strings.HasPrefix(strings.ToLower(k), "x-agw-"), "leaked header %s", k)
		}
		exists, _, _, _, _, _ := ledger.InspectHoldView(accountID, sid)
		require.False(t, exists, "parent ToolWait run_hold must be deleted on X-AGW-Compaction-Settled-Parent: true")
	})

	t.Run("non-SubScope Turn 2 without tool_result unconditionally clears residual tool_wait", func(t *testing.T) {
		var sawToolWaitDuringTurn2 bool
		const sid = "sess-turn2-clear"
		gw, ledger := newFixture(t)
		reply := func(r *http.Request) (*http.Response, error) {
			pr, pw := io.Pipe()
			go func() {
				_, _ = pw.Write([]byte("event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_t2\",\"model\":\"claude-opus-5-6\",\"usage\":{\"input_tokens\":5}}}\n\n"))
				time.Sleep(20 * time.Millisecond)
				_, _, _, _, _, sawToolWaitDuringTurn2 = ledger.InspectHoldView(accountID, sid)
				_, _ = pw.Write([]byte("event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":3}}\n\n"))
				_, _ = pw.Write([]byte("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"))
				_ = pw.Close()
			}()
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: http.Header{
					"Content-Type":       {"text/event-stream"},
					SegmentOutcomeHeader: {"accepted"},
				},
				Body: pr,
			}, nil
		}
		ledger.SeedActiveParentHold(groupID, userID, sid, accountID, true)
		ledger.nextPostOrdinal = 5

		turn2Body := `{"model":"claude-opus-5-6","max_tokens":64,"stream":true,"tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"<summary>compacted history</summary>\ncontinue"}]}`
		w, handled, _, err := dispatch(t, gw, sid, true, turn2Body, reply)
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, http.StatusOK, w.Code)
		require.False(t, sawToolWaitDuringTurn2, "acceptPost for non-SubScope Turn 2 (ToolResult=false) must clear tool_wait=false")
	})
}
