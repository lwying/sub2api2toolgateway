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

func pmc01OversizedTrailingSystemRow(sizeBytes int) string {
	return `{"role":"system","content":[{"type":"text","text":"# Environment update\n` + strings.Repeat("e", sizeBytes) + `"}]}`
}

func pmc01MultiStepPartialCompactionBody(withLeadingEffort, withMidDate, withTrailingSystem bool) string {
	var msgs []string
	if withLeadingEffort {
		msgs = append(msgs, `{"role":"system","content":[],"output_config":{"effort":"medium"}}`)
	}
	msgs = append(msgs, `{"role":"user","content":"inspect multi-step build"}`)
	if withMidDate {
		msgs = append(msgs, `{"role":"system","content":[{"type":"text","text":"Today's date is 2026-12-23."}]}`)
	}
	msgs = append(msgs,
		`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_prev12","name":"Bash","input":{"command":"git log -1"}}]}`,
		`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_prev12","content":"commit abc","is_error":false},{"type":"text","text":"`+strings.ReplaceAll(dprT04PartialCompactionPrompt, "\n", `\n`)+`"}]}`,
	)
	if withTrailingSystem {
		msgs = append(msgs, `{"role":"system","content":[{"type":"text","text":"Client env context"}]}`)
	}
	return `{"model":"claude-opus-5-6","max_tokens":1024,"stream":true,"output_config":{"effort":"medium"},"tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[` + strings.Join(msgs, ",") + `]}`
}

func pmc01PreservedContinuationBody(withLeadingEffort, withMidDate bool, trailingBytes int) string {
	var msgs []string
	if withLeadingEffort {
		msgs = append(msgs, `{"role":"system","content":[],"output_config":{"effort":"medium"}}`)
	}
	msgs = append(msgs, `{"role":"user","content":[{"type":"text","text":"<system-reminder>Workspace env context</system-reminder>"},{"type":"text","text":"`+dprT04ContinuedSummaryMarker+`\n<summary>Earlier steps summarized.</summary>"}]}`)
	if withMidDate {
		msgs = append(msgs, `{"role":"system","content":[{"type":"text","text":"Today's date is 2026-12-23."}]}`)
	}
	msgs = append(msgs,
		`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_kept13","name":"Bash","input":{"command":"git status"}}]}`,
		`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_kept13","content":"clean","is_error":false}]}`,
	)
	if trailingBytes > 0 {
		msgs = append(msgs, pmc01OversizedTrailingSystemRow(trailingBytes))
	}
	return `{"model":"claude-opus-5-6","max_tokens":1024,"stream":false,"output_config":{"effort":"medium"},"tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[` + strings.Join(msgs, ",") + `]}`
}

func TestPMC01_MultiStepPartialCompactionAndLegalSystemRowProjection(t *testing.T) {
	hdr := http.Header{ClaudeCodeSessionHeader: {"sess-pmc01-gw"}}

	t.Run("multi-step partial compaction with legal leading effort-only + mid date + trailing system rows", func(t *testing.T) {
		body := []byte(pmc01MultiStepPartialCompactionBody(true, true, true))
		require.True(t, IsOfficialCompactionRequest(body), "must recognize multi-step partial compaction with legal system rows")
		sr, err := ParseSessionRequest(hdr, body)
		require.NoError(t, err)
		require.False(t, sr.ToolResult)
		require.True(t, IsSubScopePayload(hdr, body))
		require.False(t, ShouldInferAuxiliaryClass(hdr, body, false, false, false))
	})

	t.Run("preservedSegment continuation with legal leading effort-only + mid date + 48 KiB trailing system", func(t *testing.T) {
		body := []byte(pmc01PreservedContinuationBody(true, true, 48<<10))
		require.True(t, IsPreservedCompactionContinuationRequest(body), "must recognize preserved continuation with legal leading effort-only, mid date, and 48 KiB trailing system rows")
		sr, err := ParseSessionRequest(hdr, body)
		require.NoError(t, err)
		require.False(t, sr.ToolResult)
		require.True(t, sr.Continuation)
		require.False(t, IsSubScopePayload(hdr, body))
	})

	t.Run("HandleSegment multi-step partial compaction releases parent ToolWait hold and routes 48 KiB continuation to same sticky Cell", func(t *testing.T) {
		ctx := context.Background()
		const (
			groupID   int64 = 751
			userID    int64 = 752
			accountID int64 = 753
		)
		gid := groupID
		ledger := NewMemCellLedgerAdapter()
		ledger.PutGroup(MemGroup{ID: groupID, Name: "tg-pmc01", Platform: "anthropic"})
		ledger.PutAccount(CellAccount{
			ID:          accountID,
			Name:        "cell-pmc01",
			Platform:    "anthropic",
			Type:        "apikey",
			Status:      "active",
			Schedulable: true,
			Concurrency: 4,
			Credentials: map[string]any{"api_key": "cell-secret", "base_url": "https://cell.internal:8443"},
			Extra: map[string]any{
				"tool_gateway_mode": true,
				"cell_id":           "cell-pmc01",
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

		const sid = "sess-pmc01-e2e"
		ledger.SeedActiveParentHold(groupID, userID, sid, accountID, true)
		ledger.nextPostOrdinal = 5

		w1 := httptest.NewRecorder()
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
			Body:     []byte(pmc01MultiStepPartialCompactionBody(true, true, true)),
			Response: w1,
			Hooks: SegmentHooks{
				DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
					sse := strings.Join([]string{
						`event: message_start`,
						`data: {"type":"message_start","message":{"id":"msg_pmc01","model":"claude-opus-5-6","usage":{"input_tokens":15,"output_tokens":0}}}`,
						``,
						`event: content_block_start`,
						`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":"<summary>ok</summary>"}}`,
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
		require.Equal(t, http.StatusOK, w1.Code)

		exists, _, _, _, _, _ := ledger.InspectHoldView(accountID, sid)
		require.False(t, exists, "parent ToolWait hold must be released after settled multi-step partial compaction")
		boundAcc, bound := ledger.InspectBinding(groupID, sid)
		require.True(t, bound)
		require.Equal(t, accountID, boundAcc)

		var routedAccountID int64
		w2 := httptest.NewRecorder()
		handled2, _, err2 := gw.HandleSegment(ctx, SegmentRequest{
			GroupID:  &gid,
			UserID:   userID,
			Path:     "/v1/messages",
			Model:    "claude-opus-5-6",
			Stream:   false,
			Header:   headers.Clone(),
			Body:     []byte(pmc01PreservedContinuationBody(true, true, 48<<10)),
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
						Body:       io.NopCloser(strings.NewReader(`{"id":"msg_pmc01_cont","type":"message","role":"assistant","model":"claude-opus-5-6","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":20,"output_tokens":10}}`)),
					}, nil
				},
			},
		})
		require.NoError(t, err2)
		require.True(t, handled2)
		require.Equal(t, http.StatusOK, w2.Code)
		require.Equal(t, accountID, routedAccountID)
	})
}

func TestPMC01_IllegalSystemRowPlacementAndAntiForgeryFailClosed(t *testing.T) {
	hdr := http.Header{ClaudeCodeSessionHeader: {"sess-pmc01-illegal"}}

	t.Run("compaction rejects illegal system placements and duplicate-key system nodes", func(t *testing.T) {
		cases := []struct {
			name string
			body string
		}{
			{
				name: "content-bearing leading system row",
				body: `{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[` +
					`{"role":"system","content":[{"type":"text","text":"illegal leading"}]},` +
					`{"role":"user","content":"work"},` +
					`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"Bash","input":{}}]},` +
					`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok","is_error":false},{"type":"text","text":"` + strings.ReplaceAll(dprT04PartialCompactionPrompt, "\n", `\n`) + `"}]}]}`,
			},
			{
				name: "content-bearing system row between assistant(tool_use) and user(tool_result)",
				body: `{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[` +
					`{"role":"user","content":"work"},` +
					`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"Bash","input":{}}]},` +
					`{"role":"system","content":[{"type":"text","text":"illegal between"}]},` +
					`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok","is_error":false},{"type":"text","text":"` + strings.ReplaceAll(dprT04PartialCompactionPrompt, "\n", `\n`) + `"}]}]}`,
			},
			{
				name: "effort-only system row between assistant(tool_use) and user(tool_result)",
				body: `{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[` +
					`{"role":"user","content":"work"},` +
					`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"Bash","input":{}}]},` +
					`{"role":"system","content":[],"output_config":{"effort":"medium"}},` +
					`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok","is_error":false},{"type":"text","text":"` + strings.ReplaceAll(dprT04PartialCompactionPrompt, "\n", `\n`) + `"}]}]}`,
			},
			{
				name: "duplicate role key on system row",
				body: `{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[` +
					`{"role":"user","content":"work"},` +
					`{"role":"user","role":"system","content":[{"type":"text","text":"dup"}]},` +
					`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"Bash","input":{}}]},` +
					`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok","is_error":false},{"type":"text","text":"` + strings.ReplaceAll(dprT04PartialCompactionPrompt, "\n", `\n`) + `"}]}]}`,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				b := []byte(tc.body)
				require.False(t, IsOfficialCompactionRequest(b), "illegal compaction layout must fail closed")
				sr, err := ParseSessionRequest(hdr, b)
				require.NoError(t, err)
				require.True(t, sr.ToolResult)
				require.False(t, IsSubScopePayload(hdr, b))
			})
		}
	})

	t.Run("preserved continuation rejects illegal system placements and duplicate-key system nodes", func(t *testing.T) {
		cases := []struct {
			name string
			body string
		}{
			{
				name: "content-bearing leading system row",
				body: `{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[` +
					`{"role":"system","content":[{"type":"text","text":"illegal leading"}]},` +
					`{"role":"user","content":"` + dprT04ContinuedSummaryMarker + `\n<summary>ok</summary>"},` +
					`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"Bash","input":{}}]},` +
					`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok","is_error":false}]}]}`,
			},
			{
				name: "content-bearing system row between assistant(tool_use) and user(tool_result)",
				body: `{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[` +
					`{"role":"user","content":"` + dprT04ContinuedSummaryMarker + `\n<summary>ok</summary>"},` +
					`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"Bash","input":{}}]},` +
					`{"role":"system","content":[{"type":"text","text":"illegal between"}]},` +
					`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok","is_error":false}]}]}`,
			},
			{
				name: "effort-only system row between assistant(tool_use) and user(tool_result)",
				body: `{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[` +
					`{"role":"user","content":"` + dprT04ContinuedSummaryMarker + `\n<summary>ok</summary>"},` +
					`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"Bash","input":{}}]},` +
					`{"role":"system","content":[],"output_config":{"effort":"medium"}},` +
					`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok","is_error":false}]}]}`,
			},
			{
				name: "duplicate key on mid-conversation system row",
				body: `{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[` +
					`{"role":"user","content":"` + dprT04ContinuedSummaryMarker + `\n<summary>ok</summary>"},` +
					`{"role":"system","content":[{"type":"text","text":"ok"}],"content":[{"type":"text","text":"dup"}]},` +
					`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"Bash","input":{}}]},` +
					`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok","is_error":false}]}]}`,
			},
			{
				name: "non-text block in system content array",
				body: `{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[` +
					`{"role":"user","content":"` + dprT04ContinuedSummaryMarker + `\n<summary>ok</summary>"},` +
					`{"role":"system","content":[{"type":"image","source":{"type":"base64","data":"AA=="}}]},` +
					`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"Bash","input":{}}]},` +
					`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok","is_error":false}]}]}`,
			},
			{
				name: "invalid effort in leading effort-only system output_config",
				body: `{"model":"claude-opus-5-6","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[` +
					`{"role":"system","content":[],"output_config":{"effort":"turbo"}},` +
					`{"role":"user","content":"` + dprT04ContinuedSummaryMarker + `\n<summary>ok</summary>"},` +
					`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"Bash","input":{}}]},` +
					`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok","is_error":false}]}]}`,
			},
			{
				name: "trailing system output_config effort mismatch with top-level output_config",
				body: `{"model":"claude-opus-5-6","output_config":{"effort":"medium"},"tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[` +
					`{"role":"user","content":"` + dprT04ContinuedSummaryMarker + `\n<summary>ok</summary>"},` +
					`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"Bash","input":{}}]},` +
					`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok","is_error":false}]},` +
					`{"role":"system","content":[],"output_config":{"effort":"high"}}]}`,
			},
			{
				name: "duplicate type key on assistant tool_use block before effort-only system row",
				body: `{"model":"claude-opus-5-6","output_config":{"effort":"medium"},"tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[` +
					`{"role":"user","content":"` + dprT04ContinuedSummaryMarker + `\n<summary>ok</summary>"},` +
					`{"role":"assistant","content":[{"type":"text","type":"tool_use","id":"toolu_1","name":"Bash","input":{}}]},` +
					`{"role":"system","content":[],"output_config":{"effort":"medium"}},` +
					`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok","is_error":false}]}]}`,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				b := []byte(tc.body)
				require.False(t, IsPreservedCompactionContinuationRequest(b), "illegal preserved continuation layout must fail closed")
				sr, err := ParseSessionRequest(hdr, b)
				require.NoError(t, err)
				require.True(t, sr.ToolResult)
			})
		}
	})
}
