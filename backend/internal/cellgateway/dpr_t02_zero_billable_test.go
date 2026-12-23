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

func TestDPRT02ZeroBillablePreventsDisplayFallbackAndPreservesContextUI(t *testing.T) {
	ctx := context.Background()
	const (
		groupID   int64 = 9802
		userID    int64 = 98020
		accountID int64 = 98021
	)
	gid := groupID

	newGateway := func(t *testing.T) (*Gateway, *MemCellLedgerAdapter) {
		t.Helper()
		ledger := NewMemCellLedgerAdapter()
		ledger.PutGroup(MemGroup{ID: groupID, Name: "tg", Platform: "anthropic"})
		acc := CellAccount{
			ID:          accountID,
			Name:        "cell-dpr-t02",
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
				"cell_id":           "cell-dpr-t02",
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
		return NewGateway(&config.Config{}, ledger, nil), ledger
	}

	makeHeader := func(kv ...string) http.Header {
		h := make(http.Header)
		for i := 0; i+1 < len(kv); i += 2 {
			h.Set(kv[i], kv[i+1])
		}
		return h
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
			Model:    "claude-sonnet-5-5",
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

	t.Run("streaming parallel tool segments and error tail honor explicit zero billable without fallback", func(t *testing.T) {
		gw, _ := newGateway(t)
		const sid = "sess-dpr-t02-stream"

		// Segment 1: real non-zero billable comment.
		seg1SSE := strings.Join([]string{
			`event: message_start`,
			`data: {"type":"message_start","message":{"id":"msg_1","model":"claude-sonnet-5-5","usage":{"input_tokens":100,"cache_read_input_tokens":20000,"cache_creation_input_tokens":5000,"output_tokens":1}}}`,
			``,
			`event: content_block_start`,
			`data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_1","name":"Read","input":{}}}`,
			``,
			`event: content_block_stop`,
			`data: {"type":"content_block_stop","index":0}`,
			``,
			`: agw-billable-usage {"input_tokens":100,"output_tokens":420,"cache_read_input_tokens":20000,"cache_creation_input_tokens":5000}`,
			``,
			`event: message_delta`,
			`data: {"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":420}}`,
			``,
			`event: message_stop`,
			`data: {"type":"message_stop"}`,
			``,
		}, "\n")
		w1, handled, r1, err := dispatch(t, gw, sid, true, `{"model":"claude-sonnet-5-5","stream":true,"max_tokens":1024,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"go"}]}`, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     makeHeader("Content-Type", "text/event-stream", SegmentOutcomeHeader, "accepted"),
				Body:       io.NopCloser(strings.NewReader(seg1SSE)),
			}, nil
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, http.StatusOK, w1.Code)
		require.NotNil(t, r1)
		require.Equal(t, 100, r1.Usage.InputTokens)
		require.Equal(t, 420, r1.Usage.OutputTokens)
		require.Equal(t, 20000, r1.Usage.CacheReadInputTokens)
		require.Equal(t, 5000, r1.Usage.CacheCreationInputTokens)

		// Segment 2: non-zero display usage in message_start/message_delta + explicit zero : agw-billable-usage.
		seg2SSE := strings.Join([]string{
			`event: message_start`,
			`data: {"type":"message_start","message":{"id":"msg_2","model":"claude-sonnet-5-5","usage":{"input_tokens":100,"cache_read_input_tokens":20000,"cache_creation_input_tokens":5000,"output_tokens":1}}}`,
			``,
			`event: content_block_start`,
			`data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_2","name":"Glob","input":{}}}`,
			``,
			`event: content_block_stop`,
			`data: {"type":"content_block_stop","index":0}`,
			``,
			`: agw-billable-usage {"input_tokens":0,"output_tokens":0}`,
			``,
			`event: message_delta`,
			`data: {"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":420}}`,
			``,
			`event: message_stop`,
			`data: {"type":"message_stop"}`,
			``,
		}, "\n")
		seg2Req := `{"model":"claude-sonnet-5-5","stream":true,"max_tokens":1024,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"go"},{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok"}]}]}`
		w2, handled, r2, err := dispatch(t, gw, sid, true, seg2Req, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     makeHeader("Content-Type", "text/event-stream", SegmentOutcomeHeader, "accepted"),
				Body:       io.NopCloser(strings.NewReader(seg2SSE)),
			}, nil
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, http.StatusOK, w2.Code)
		require.NotNil(t, r2)
		require.Zero(t, r2.Usage.InputTokens, "must not fall back to display input_tokens")
		require.Zero(t, r2.Usage.OutputTokens, "must not fall back to display output_tokens")
		require.Zero(t, r2.Usage.CacheReadInputTokens, "must not fall back to display cache_read")
		require.Zero(t, r2.Usage.CacheCreationInputTokens, "must not fall back to display cache_creation")
		// Display usage preserved for client Context UI, and internal markers stripped.
		require.Contains(t, w2.Body.String(), `"cache_read_input_tokens":20000`)
		require.NotContains(t, w2.Body.String(), ": agw-")
		for k := range w2.Header() {
			require.False(t, strings.HasPrefix(strings.ToLower(k), "x-agw-"), "leaked header %s", k)
		}

		// Segment 3: streaming error after display message_start + explicit zero comment.
		seg3SSE := strings.Join([]string{
			`event: message_start`,
			`data: {"type":"message_start","message":{"id":"msg_3","model":"claude-sonnet-5-5","usage":{"input_tokens":100,"cache_read_input_tokens":20000,"cache_creation_input_tokens":5000,"output_tokens":1}}}`,
			``,
			`: agw-billable-usage {"input_tokens":0,"output_tokens":0}`,
			``,
			`event: error`,
			`data: {"type":"error","error":{"type":"api_error","message":"interrupted"}}`,
			``,
		}, "\n")
		seg3Req := `{"model":"claude-sonnet-5-5","stream":true,"max_tokens":1024,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"go"},{"role":"assistant","content":[{"type":"tool_use","id":"toolu_2","name":"Glob","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_2","content":"ok"}]}]}`
		w3, handled, r3, err := dispatch(t, gw, sid, true, seg3Req, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     makeHeader("Content-Type", "text/event-stream", SegmentOutcomeHeader, "accepted"),
				Body:       io.NopCloser(strings.NewReader(seg3SSE)),
			}, nil
		})
		require.NoError(t, err, "complete in-band SSE error frame is a valid terminal stream event")
		require.True(t, handled)
		require.Equal(t, http.StatusOK, w3.Code)
		require.NotNil(t, r3, "streaming error tail still emits billing receipt; explicit zero comment must prevent display fallback")
		require.Zero(t, r3.Usage.InputTokens)
		require.Zero(t, r3.Usage.OutputTokens)
		require.Zero(t, r3.Usage.CacheReadInputTokens)
		require.Zero(t, r3.Usage.CacheCreationInputTokens)
		require.NotContains(t, w3.Body.String(), ": agw-")
	})

	t.Run("non-streaming explicit zero X-AGW-Billable-Usage header prevents body usage fallback and strips header", func(t *testing.T) {
		gw, _ := newGateway(t)
		const sid = "sess-dpr-t02-nonstream"
		body := `{"id":"msg_ns","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"tool_use","id":"toolu_ns2","name":"Glob","input":{}}],"stop_reason":"tool_use","usage":{"input_tokens":100,"output_tokens":420,"cache_read_input_tokens":20000,"cache_creation_input_tokens":5000}}`
		w, handled, receipt, err := dispatch(t, gw, sid, false, `{"model":"claude-sonnet-5-5","stream":false,"max_tokens":1024,"tools":[{"name":"Glob","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"go"}]}`, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: makeHeader(
					"Content-Type", "application/json",
					SegmentOutcomeHeader, "accepted",
					BillableUsageHeader, `{"input_tokens":0,"output_tokens":0}`,
				),
				Body: io.NopCloser(strings.NewReader(body)),
			}, nil
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, http.StatusOK, w.Code)
		require.NotNil(t, receipt)
		require.Zero(t, receipt.Usage.InputTokens)
		require.Zero(t, receipt.Usage.OutputTokens)
		require.Zero(t, receipt.Usage.CacheReadInputTokens)
		require.Zero(t, receipt.Usage.CacheCreationInputTokens)
		require.Contains(t, w.Body.String(), `"cache_read_input_tokens":20000`)
		for k := range w.Header() {
			require.False(t, strings.HasPrefix(strings.ToLower(k), "x-agw-"), "leaked header %s", k)
		}
	})
}
