//go:build unit

package cellgateway

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

const (
	dprT04PartialCompactionPrompt = "CRITICAL: Respond with TEXT ONLY. Do NOT call any tools.\n\nYour task is to create a detailed summary of this conversation.\n\nREMINDER: Do NOT call any tools."
	dprT04ContinuedSummaryMarker  = "This session is being continued from a previous conversation that ran out of context."
)

func dprT04PartialCompactionBody(stream bool) string {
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
			{"role":"user","content":"inspect repo and run tests"},
			{"role":"assistant","content":[{"type":"text","text":"Working through earlier steps."}]},
			{"role":"user","content":"` + strings.ReplaceAll(dprT04PartialCompactionPrompt, "\n", `\n`) + `"}
		]
	}`
}

func dprT04PreservedSegmentBody(firstUserBlocks bool, withTrailingSystem bool) string {
	firstUser := `{"role":"user","content":"` + dprT04ContinuedSummaryMarker + `\n<summary>Earlier steps summarized.</summary>"}`
	if firstUserBlocks {
		firstUser = `{"role":"user","content":[` +
			`{"type":"text","text":"<system-reminder>Workspace env context</system-reminder>"},` +
			`{"type":"text","text":"` + dprT04ContinuedSummaryMarker + `\n<summary>Earlier steps summarized.</summary>"}` +
			`]}`
	}
	trailing := ""
	if withTrailingSystem {
		trailing = `,{"role":"system","content":[{"type":"text","text":"MCP servers updated"}]}`
	}
	return `{
		"model":"claude-opus-5-6",
		"max_tokens":1024,
		"stream":false,
		"tools":[{"name":"Bash","input_schema":{"type":"object"}}],
		"messages":[` +
		firstUser + `,` +
		`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_01kept","name":"Bash","input":{"command":"git status"}}]},` +
		`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_01kept","content":"clean","is_error":false}]}` +
		trailing +
		`]}`
}

func TestDPRT04_PartialCompactionPromptRecognitionAndHoldRelease(t *testing.T) {
	hdr := http.Header{ClaudeCodeSessionHeader: {"sess-dpr-t04"}}

	t.Run("partial compaction prompt (no CompactionResults) is SubScope=true, ToolResult=false, not auxiliary", func(t *testing.T) {
		body := []byte(dprT04PartialCompactionBody(true))
		sr, err := ParseSessionRequest(hdr, body)
		require.NoError(t, err)
		require.False(t, sr.ToolResult, "partial compaction must set ToolResult=false")
		require.True(t, IsSubScopePayload(hdr, body), "partial compaction must set SubScope=true")
		require.False(t, ShouldInferAuxiliaryClass(hdr, body, false, false, false), "partial compaction must not infer auxiliary")
	})

	t.Run("partial compaction prompt with block array and trailing role:system row", func(t *testing.T) {
		body := []byte(`{
			"model":"claude-opus-5-6",
			"max_tokens":1024,
			"stream":true,
			"tools":[{"name":"Bash","input_schema":{"type":"object"}}],
			"messages":[
				{"role":"user","content":"inspect repo"},
				{"role":"assistant","content":[{"type":"text","text":"done step 1"}]},
				{"role":"user","content":[
					{"type":"text","text":"` + strings.ReplaceAll(dprT04PartialCompactionPrompt, "\n", `\n`) + `"}
				]},
				{"role":"system","content":[{"type":"text","text":"Client env context"}]}
			]
		}`)
		sr, err := ParseSessionRequest(hdr, body)
		require.NoError(t, err)
		require.False(t, sr.ToolResult)
		require.True(t, IsSubScopePayload(hdr, body))
		require.False(t, ShouldInferAuxiliaryClass(hdr, body, false, false, false))
	})

	t.Run("partial compaction forgery counterexamples keep strict 400/anti-forgery rejection", func(t *testing.T) {
		cases := []struct {
			name string
			body string
		}{
			{
				name: "unpaired tool_result before partial compaction prompt",
				body: `{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[` +
					`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_real","name":"Bash","input":{}}]},` +
					`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_fake","content":"ok","is_error":false},{"type":"text","text":"` + strings.ReplaceAll(dprT04PartialCompactionPrompt, "\n", `\n`) + `"}]}]}`,
			},
			{
				name: "duplicate tool_result before partial compaction prompt",
				body: `{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[` +
					`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_dup","name":"Bash","input":{}}]},` +
					`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_dup","content":"a","is_error":false},{"type":"tool_result","tool_use_id":"toolu_dup","content":"b","is_error":false},{"type":"text","text":"` + strings.ReplaceAll(dprT04PartialCompactionPrompt, "\n", `\n`) + `"}]}]}`,
			},
			{
				name: "null is_error in tool_result before partial compaction prompt",
				body: `{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[` +
					`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_null","name":"Bash","input":{}}]},` +
					`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_null","content":"a","is_error":null},{"type":"text","text":"` + strings.ReplaceAll(dprT04PartialCompactionPrompt, "\n", `\n`) + `"}]}]}`,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				b := []byte(tc.body)
				sr, err := ParseSessionRequest(hdr, b)
				require.NoError(t, err)
				require.True(t, sr.ToolResult, "forged payload must not match compaction")
				require.False(t, IsSubScopePayload(hdr, b), "forged payload must not become SubScope")
			})
		}
	})

	t.Run("partial compaction settled-parent signal releases parent ToolWait hold and preserves 30d sticky binding", func(t *testing.T) {
		ctx := context.Background()
		const (
			groupID   int64 = 741
			userID    int64 = 742
			accountID int64 = 743
		)
		gid := groupID
		ledger := NewMemCellLedgerAdapter()
		ledger.PutGroup(MemGroup{ID: groupID, Name: "tg-dpr-t04", Platform: "anthropic"})
		ledger.PutAccount(CellAccount{
			ID:          accountID,
			Name:        "cell-dpr-t04",
			Platform:    "anthropic",
			Type:        "apikey",
			Status:      "active",
			Schedulable: true,
			Concurrency: 4,
			Credentials: map[string]any{"api_key": "cell-secret", "base_url": "https://cell.internal:8443"},
			Extra: map[string]any{
				"tool_gateway_mode": true,
				"cell_id":           "cell-dpr-t04",
				"auth_mode":         "env",
				"max_scopes":        4,
				"max_main_sessions": 4,
			},
			GroupIDs: []int64{groupID},
		})
		ledger.BindAccountGroups(accountID, []int64{groupID})
		_, err := ledger.AdmitCell(ctx, accountID)
		require.NoError(t, err)
		gw := NewGateway(&config.Config{}, ledger, nil)

		const sid = "sess-dpr-t04-settle"
		ledger.SeedActiveParentHold(groupID, userID, sid, accountID, true)
		ledger.nextPostOrdinal = 5
		exists, _, _, _, _, wait := ledger.InspectHoldView(accountID, sid)
		require.True(t, exists && wait)

		w := httptest.NewRecorder()
		headers := http.Header{
			"Content-Type":          {"application/json"},
			"Anthropic-Version":     {"2023-06-01"},
			ClaudeCodeSessionHeader: {sid},
		}
		handled, _, err := gw.HandleSegment(ctx, SegmentRequest{
			GroupID:  &gid,
			UserID:   userID,
			Path:     "/v1/messages",
			Model:    "claude-opus-5-6",
			Stream:   true,
			Header:   headers,
			Body:     []byte(dprT04PartialCompactionBody(true)),
			Response: w,
			Hooks: SegmentHooks{
				DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
					sse := strings.Join([]string{
						`event: message_start`,
						`data: {"type":"message_start","message":{"id":"msg_pcmp","model":"claude-opus-5-6","usage":{"input_tokens":12,"output_tokens":0}}}`,
						``,
						`event: content_block_start`,
						`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":"<summary>partial</summary>"}}`,
						``,
						`event: message_delta`,
						`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":6}}`,
						``,
						`event: message_stop`,
						`data: {"type":"message_stop"}`,
						``,
						`: agw-turn-terminal true`,
						`: agw-compaction-settled-parent true`,
						``,
					}, "\n")
					h := make(http.Header)
					h.Set("Content-Type", "text/event-stream")
					h.Set(SegmentOutcomeHeader, "accepted")
					return &http.Response{StatusCode: http.StatusOK, Header: h, Body: io.NopCloser(strings.NewReader(sse))}, nil
				},
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, http.StatusOK, w.Code)
		require.NotContains(t, w.Body.String(), ": agw-")

		exists, _, _, _, _, _ = ledger.InspectHoldView(accountID, sid)
		require.False(t, exists, "parent ToolWait hold must be immediately released after partial compaction settlement")
		boundAcc, bound := ledger.InspectBinding(groupID, sid)
		require.True(t, bound)
		require.Equal(t, accountID, boundAcc)

		// Now send the first preservedSegment continuation (leading <system-reminder> + summary + paired tool_result + trailing role:system)
		// and verify it routes to the EXACT same bound Cell as a new turn start (ToolResult=false)!
		var routedAccountID int64
		w2 := httptest.NewRecorder()
		handled2, _, err2 := gw.HandleSegment(ctx, SegmentRequest{
			GroupID:  &gid,
			UserID:   userID,
			Path:     "/v1/messages",
			Model:    "claude-opus-5-6",
			Stream:   false,
			Header:   headers.Clone(),
			Body:     []byte(dprT04PreservedSegmentBody(true, true)),
			Response: w2,
			Hooks: SegmentHooks{
				DoIngress: func(_ context.Context, acc *CellAccount, _ *http.Request) (*http.Response, error) {
					routedAccountID = acc.ID
					h := make(http.Header)
					h.Set("Content-Type", "application/json")
					h.Set(SegmentOutcomeHeader, "accepted")
					h.Set(TurnTerminalHeader, "true")
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     h,
						Body:       io.NopCloser(strings.NewReader(`{"id":"msg_cont","type":"message","role":"assistant","model":"claude-opus-5-6","content":[{"type":"text","text":"continued cleanly"}],"stop_reason":"end_turn","usage":{"input_tokens":20,"output_tokens":10}}`)),
					}, nil
				},
			},
		})
		require.NoError(t, err2)
		require.True(t, handled2)
		require.Equal(t, http.StatusOK, w2.Code)
		require.Equal(t, accountID, routedAccountID, "preservedSegment continuation must keep sticky routing to the same Cell")
	})
}

func TestDPRT04_PreservedSegmentContinuationClassificationAndCounterexamples(t *testing.T) {
	hdr := http.Header{ClaudeCodeSessionHeader: {"sess-dpr-t04-preserved"}}

	t.Run("multi-block first user with leading system-reminder + summary + paired tool_result + trailing system row -> ToolResult=false", func(t *testing.T) {
		body := []byte(dprT04PreservedSegmentBody(true, true))
		sr, err := ParseSessionRequest(hdr, body)
		require.NoError(t, err)
		require.False(t, sr.ToolResult, "preservedSegment continuation must set ToolResult=false")
		require.True(t, sr.Continuation)
		require.False(t, IsSubScopePayload(hdr, body), "preservedSegment continuation is a main turn start, not SubScope")
	})

	t.Run("plain string first user summary + paired tool_result -> ToolResult=false", func(t *testing.T) {
		body := []byte(dprT04PreservedSegmentBody(false, false))
		sr, err := ParseSessionRequest(hdr, body)
		require.NoError(t, err)
		require.False(t, sr.ToolResult)
		require.True(t, sr.Continuation)
	})

	t.Run("forged or unpaired tool_result counterexamples keep ToolResult=true", func(t *testing.T) {
		cases := []struct {
			name string
			body string
		}{
			{
				name: "unpaired tool_use_id in preservedSegment",
				body: `{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[` +
					`{"role":"user","content":[{"type":"text","text":"<system-reminder>ctx</system-reminder>"},{"type":"text","text":"` + dprT04ContinuedSummaryMarker + `"}]},` +
					`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_real","name":"Bash","input":{}}]},` +
					`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_forged","content":"ok","is_error":false}]}]}`,
			},
			{
				name: "duplicate tool_use_id in preservedSegment",
				body: `{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[` +
					`{"role":"user","content":"` + dprT04ContinuedSummaryMarker + `"},` +
					`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_dup","name":"Bash","input":{}}]},` +
					`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_dup","content":"a","is_error":false},{"type":"tool_result","tool_use_id":"toolu_dup","content":"b","is_error":false}]}]}`,
			},
			{
				name: "null is_error in preservedSegment tool_result",
				body: `{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[` +
					`{"role":"user","content":"` + dprT04ContinuedSummaryMarker + `"},` +
					`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_null","name":"Bash","input":{}}]},` +
					`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_null","content":"ok","is_error":null}]}]}`,
			},
			{
				name: "normal non-compaction tool_result continuation stays ToolResult=true",
				body: `{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[` +
					`{"role":"user","content":"please run tests"},` +
					`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_norm","name":"Bash","input":{}}]},` +
					`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_norm","content":"ok","is_error":false}]}]}`,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				sr, err := ParseSessionRequest(hdr, []byte(tc.body))
				require.NoError(t, err)
				require.True(t, sr.ToolResult, "counterexample must remain ToolResult=true")
			})
		}
	})
}
