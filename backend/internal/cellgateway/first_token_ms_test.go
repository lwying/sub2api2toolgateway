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

func TestFirstTokenMs_ParseBillableUsage(t *testing.T) {
	t.Run("parses positive first_token_ms alongside duration_ms", func(t *testing.T) {
		u := ParseBillableUsage(`{"input_tokens":12,"output_tokens":345,"cache_read_input_tokens":1000,"cache_creation_input_tokens":200,"duration_ms":25000,"first_token_ms":1850}`)
		require.NotNil(t, u)
		require.Equal(t, int64(25000), u.DurationMs)
		require.Equal(t, 1850, u.FirstTokenMs)
	})

	t.Run("omitted first_token_ms defaults to zero for backward compatibility", func(t *testing.T) {
		u := ParseBillableUsage(`{"input_tokens":10,"output_tokens":20,"duration_ms":5000}`)
		require.NotNil(t, u)
		require.Equal(t, int64(5000), u.DurationMs)
		require.Zero(t, u.FirstTokenMs)
	})

	t.Run("negative first_token_ms is clamped to zero without rejecting tokens", func(t *testing.T) {
		u := ParseBillableUsage(`{"input_tokens":10,"output_tokens":20,"duration_ms":5000,"first_token_ms":-42}`)
		require.NotNil(t, u)
		require.Equal(t, 10, u.InputTokens)
		require.Equal(t, 20, u.OutputTokens)
		require.Equal(t, int64(5000), u.DurationMs)
		require.Zero(t, u.FirstTokenMs)
	})

	t.Run("clamps first_token_ms to duration_ms whenever duration_ms is positive", func(t *testing.T) {
		u := ParseBillableUsage(`{"input_tokens":10,"output_tokens":20,"duration_ms":5000,"first_token_ms":9500}`)
		require.NotNil(t, u)
		require.Equal(t, int64(5000), u.DurationMs)
		require.Equal(t, 5000, u.FirstTokenMs)
	})

	t.Run("strips X-AGW-Billable-Usage via StripOutboundAGWHeaders", func(t *testing.T) {
		h := http.Header{
			"Content-Type":         {"application/json"},
			"X-AGW-Billable-Usage": {`{"input_tokens":1,"output_tokens":2,"duration_ms":1000,"first_token_ms":400}`},
			"X-AGW-Operation-Id":   {"op-123"},
		}
		StripOutboundAGWHeaders(h)
		require.Empty(t, h.Get("X-AGW-Billable-Usage"))
		require.Empty(t, h.Get("X-AGW-Operation-Id"))
		require.Equal(t, "application/json", h.Get("Content-Type"))
	})
}

func TestFirstTokenMs_TurnstileMultiHopPreferenceAndLegacyParity(t *testing.T) {
	ctx := context.Background()
	const (
		groupID   int64 = 9821
		userID    int64 = 98210
		accountID int64 = 98211
	)
	gid := groupID

	newGateway := func(t *testing.T) *Gateway {
		t.Helper()
		ledger := NewMemCellLedgerAdapter()
		ledger.PutGroup(MemGroup{ID: groupID, Name: "tg", Platform: "anthropic"})
		acc := CellAccount{
			ID:          accountID,
			Name:        "cell-ft",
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
				"cell_id":           "cell-ft",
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
		return NewGateway(&config.Config{}, ledger, nil)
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

	t.Run("deferred multi-hop streaming prefers AGW first_token_ms over Hop 2 local RTT", func(t *testing.T) {
		gw := newGateway(t)
		sse := strings.Join([]string{
			`event: message_start`,
			`data: {"type":"message_start","message":{"id":"msg_h2","model":"claude-opus-5-6","usage":{"input_tokens":50,"cache_read_input_tokens":2000,"cache_creation_input_tokens":300,"output_tokens":1}}}`,
			``,
			`event: content_block_start`,
			`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
			``,
			`event: content_block_delta`,
			`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"final answer"}}`,
			``,
			`event: content_block_stop`,
			`data: {"type":"content_block_stop","index":0}`,
			``,
			`: agw-billable-usage {"input_tokens":120,"output_tokens":840,"cache_read_input_tokens":9500,"cache_creation_input_tokens":1100,"duration_ms":25000,"first_token_ms":1850}`,
			``,
			`event: message_delta`,
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":90}}`,
			``,
			`event: message_stop`,
			`data: {"type":"message_stop"}`,
			``,
		}, "\n")

		w, handled, receipt, err := dispatch(t, gw, "sess-ft-multihop", true, `{"model":"claude-opus-5-6","stream":true,"max_tokens":1024,"messages":[{"role":"user","content":"go"}]}`, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     makeHeader("Content-Type", "text/event-stream", SegmentOutcomeHeader, "accepted"),
				Body:       io.NopCloser(strings.NewReader(sse)),
			}, nil
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.NotNil(t, receipt)
		require.Equal(t, 25000*time.Millisecond, receipt.Duration)
		require.NotNil(t, receipt.FirstTokenMs)
		require.Equal(t, 1850, *receipt.FirstTokenMs)
		require.Equal(t, BillingSourceAGWBillable, receipt.BillingSource)
		require.False(t, receipt.ZeroBillable)
		require.Equal(t, "end_turn", receipt.StopReason)
		require.True(t, receipt.TurnTerminal)
		require.False(t, receipt.ToolWait)
		// Raw SSE usage must remain distinct from cumulative AGW billable usage even when : agw-billable-usage precedes message_delta.
		require.Equal(t, 50, receipt.RawUsage.InputTokens)
		require.Equal(t, 90, receipt.RawUsage.OutputTokens)
		require.Equal(t, 2000, receipt.RawUsage.CacheReadInputTokens)
		require.Equal(t, 300, receipt.RawUsage.CacheCreationInputTokens)
		require.Equal(t, 120, receipt.Usage.InputTokens)
		require.Equal(t, 840, receipt.Usage.OutputTokens)
		require.NotContains(t, w.Body.String(), ": agw-")
		require.NotContains(t, w.Body.String(), `"first_token_ms"`)
	})

	t.Run("streaming clamps AGW first_token_ms to billed duration_ms", func(t *testing.T) {
		gw := newGateway(t)
		sse := strings.Join([]string{
			`event: message_start`,
			`data: {"type":"message_start","message":{"id":"msg_clamp","model":"claude-opus-5-6","usage":{"input_tokens":5,"output_tokens":1}}}`,
			``,
			`event: content_block_delta`,
			`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hi"}}`,
			``,
			`: agw-billable-usage {"input_tokens":5,"output_tokens":10,"duration_ms":4200,"first_token_ms":9900}`,
			``,
			`event: message_delta`,
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":10}}`,
			``,
			`event: message_stop`,
			`data: {"type":"message_stop"}`,
			``,
		}, "\n")

		_, handled, receipt, err := dispatch(t, gw, "sess-ft-clamp", true, `{"model":"claude-opus-5-6","stream":true,"max_tokens":1024,"messages":[{"role":"user","content":"go"}]}`, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     makeHeader("Content-Type", "text/event-stream", SegmentOutcomeHeader, "accepted"),
				Body:       io.NopCloser(strings.NewReader(sse)),
			}, nil
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.NotNil(t, receipt)
		require.NotNil(t, receipt.FirstTokenMs)
		require.Equal(t, 4200, *receipt.FirstTokenMs)
		require.LessOrEqual(t, int64(*receipt.FirstTokenMs), receipt.Duration.Milliseconds())
	})

	t.Run("non-streaming deferred settlement honors X-AGW-Billable-Usage first_token_ms and strips header", func(t *testing.T) {
		gw := newGateway(t)
		body := `{"id":"msg_ns","type":"message","role":"assistant","model":"claude-opus-5-6","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":10,"output_tokens":40}}`
		w, handled, receipt, err := dispatch(t, gw, "sess-ft-ns", false, `{"model":"claude-opus-5-6","stream":false,"max_tokens":1024,"messages":[{"role":"user","content":"go"}]}`, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: makeHeader(
					"Content-Type", "application/json",
					SegmentOutcomeHeader, "accepted",
					BillableUsageHeader, `{"input_tokens":20,"output_tokens":80,"duration_ms":12000,"first_token_ms":950}`,
				),
				Body: io.NopCloser(strings.NewReader(body)),
			}, nil
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.NotNil(t, receipt)
		require.Equal(t, 12000*time.Millisecond, receipt.Duration)
		require.NotNil(t, receipt.FirstTokenMs)
		require.Equal(t, 950, *receipt.FirstTokenMs)
		require.Equal(t, BillingSourceAGWBillable, receipt.BillingSource)
		require.Equal(t, 10, receipt.RawUsage.InputTokens)
		require.Equal(t, 40, receipt.RawUsage.OutputTokens)
		require.Equal(t, 20, receipt.Usage.InputTokens)
		require.Equal(t, 80, receipt.Usage.OutputTokens)
		require.Empty(t, w.Header().Get(BillableUsageHeader))
	})

	t.Run("legacy AGW omitting first_token_ms preserves local measured FirstTokenMs", func(t *testing.T) {
		gw := newGateway(t)
		sse := strings.Join([]string{
			`event: message_start`,
			`data: {"type":"message_start","message":{"id":"msg_legacy","model":"claude-opus-5-6","usage":{"input_tokens":5,"output_tokens":1}}}`,
			``,
			`event: content_block_delta`,
			`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hi"}}`,
			``,
			`: agw-billable-usage {"input_tokens":5,"output_tokens":10,"duration_ms":15000}`,
			``,
			`event: message_delta`,
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":10}}`,
			``,
			`event: message_stop`,
			`data: {"type":"message_stop"}`,
			``,
		}, "\n")

		_, handled, receipt, err := dispatch(t, gw, "sess-ft-legacy", true, `{"model":"claude-opus-5-6","stream":true,"max_tokens":1024,"messages":[{"role":"user","content":"go"}]}`, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     makeHeader("Content-Type", "text/event-stream", SegmentOutcomeHeader, "accepted"),
				Body:       io.NopCloser(strings.NewReader(sse)),
			}, nil
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.NotNil(t, receipt)
		require.Equal(t, 15000*time.Millisecond, receipt.Duration)
		require.NotNil(t, receipt.FirstTokenMs)
		// Local measured TTFT on in-memory test response is well below 5s (not overridden by duration_ms).
		require.GreaterOrEqual(t, *receipt.FirstTokenMs, 0)
		require.Less(t, *receipt.FirstTokenMs, 5000)
		require.Equal(t, BillingSourceAGWBillable, receipt.BillingSource)
	})

	t.Run("zero billable hop marks zero_billable and preserves raw usage without overriding local TTFT", func(t *testing.T) {
		gw := newGateway(t)
		sse := strings.Join([]string{
			`event: message_start`,
			`data: {"type":"message_start","message":{"id":"msg_h1","model":"claude-opus-5-6","usage":{"input_tokens":100,"cache_read_input_tokens":5000,"cache_creation_input_tokens":600,"output_tokens":1}}}`,
			``,
			`event: content_block_start`,
			`data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_1","name":"Read","input":{}}}`,
			``,
			`: agw-billable-usage {"input_tokens":0,"output_tokens":0,"duration_ms":99999,"first_token_ms":7777}`,
			``,
			`event: message_delta`,
			`data: {"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":420}}`,
			``,
			`event: message_stop`,
			`data: {"type":"message_stop"}`,
			``,
		}, "\n")

		_, handled, receipt, err := dispatch(t, gw, "sess-ft-zero", true, `{"model":"claude-opus-5-6","stream":true,"max_tokens":1024,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"go"}]}`, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     makeHeader("Content-Type", "text/event-stream", SegmentOutcomeHeader, "accepted"),
				Body:       io.NopCloser(strings.NewReader(sse)),
			}, nil
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.NotNil(t, receipt)
		require.Equal(t, BillingSourceZeroBillable, receipt.BillingSource)
		require.True(t, receipt.ZeroBillable)
		require.True(t, receipt.ToolWait)
		require.False(t, receipt.TurnTerminal)
		require.Equal(t, "tool_use", receipt.StopReason)
		require.Equal(t, 100, receipt.RawUsage.InputTokens)
		require.Equal(t, 420, receipt.RawUsage.OutputTokens)
		require.Equal(t, 0, receipt.Usage.InputTokens)
		require.Equal(t, 0, receipt.Usage.OutputTokens)
		require.NotNil(t, receipt.FirstTokenMs)
		require.NotEqual(t, 7777, *receipt.FirstTokenMs)
	})

	t.Run("sse fallback without agw-billable-usage marks sse_fallback", func(t *testing.T) {
		gw := newGateway(t)
		sse := strings.Join([]string{
			`event: message_start`,
			`data: {"type":"message_start","message":{"id":"msg_fb","model":"claude-opus-5-6","usage":{"input_tokens":33,"output_tokens":1}}}`,
			``,
			`event: content_block_delta`,
			`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hi"}}`,
			``,
			`event: message_delta`,
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":17}}`,
			``,
			`event: message_stop`,
			`data: {"type":"message_stop"}`,
			``,
		}, "\n")

		_, handled, receipt, err := dispatch(t, gw, "sess-ft-fallback", true, `{"model":"claude-opus-5-6","stream":true,"max_tokens":1024,"messages":[{"role":"user","content":"go"}]}`, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     makeHeader("Content-Type", "text/event-stream", SegmentOutcomeHeader, "accepted"),
				Body:       io.NopCloser(strings.NewReader(sse)),
			}, nil
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.NotNil(t, receipt)
		require.Equal(t, BillingSourceSSEFallback, receipt.BillingSource)
		require.False(t, receipt.ZeroBillable)
		require.Equal(t, 33, receipt.RawUsage.InputTokens)
		require.Equal(t, 17, receipt.RawUsage.OutputTokens)
		require.Equal(t, 33, receipt.Usage.InputTokens)
		require.Equal(t, 17, receipt.Usage.OutputTokens)
	})

	t.Run("intra-event agw-billable-usage preserves terminating blank line before message_stop", func(t *testing.T) {
		gw := newGateway(t)
		sse := strings.Join([]string{
			`event: message_start`,
			`data: {"type":"message_start","message":{"id":"msg_intra","model":"claude-opus-5-6","usage":{"input_tokens":15,"output_tokens":1}}}`,
			``,
			`event: content_block_delta`,
			`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"ok"}}`,
			``,
			`event: message_delta`,
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":20}}`,
			`: agw-billable-usage {"input_tokens":15,"output_tokens":20,"duration_ms":9000,"first_token_ms":750}`,
			``,
			`event: message_stop`,
			`data: {"type":"message_stop"}`,
			``,
		}, "\n")

		w, handled, receipt, err := dispatch(t, gw, "sess-ft-intra", true, `{"model":"claude-opus-5-6","stream":true,"max_tokens":1024,"messages":[{"role":"user","content":"go"}]}`, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     makeHeader("Content-Type", "text/event-stream", SegmentOutcomeHeader, "accepted"),
				Body:       io.NopCloser(strings.NewReader(sse)),
			}, nil
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.NotNil(t, receipt)
		require.NotNil(t, receipt.FirstTokenMs)
		require.Equal(t, 750, *receipt.FirstTokenMs)
		got := w.Body.String()
		require.NotContains(t, got, ": agw-")
		require.Contains(t, got, "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":20}}\n\nevent: message_stop\n")
	})

	t.Run("preserves locally measured streaming TTFT in RawUsage when AGW first_token_ms overrides", func(t *testing.T) {
		gw := newGateway(t)
		pr, pw := io.Pipe()
		go func() {
			defer func() { _ = pw.Close() }()
			_, _ = io.WriteString(pw, "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_p27\",\"model\":\"claude-opus-5-6\",\"usage\":{\"input_tokens\":10,\"output_tokens\":1}}}\n\n")
			time.Sleep(25 * time.Millisecond)
			_, _ = io.WriteString(pw, "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hi\"}}\n\n")
			_, _ = io.WriteString(pw, ": agw-billable-usage {\"input_tokens\":10,\"output_tokens\":50,\"duration_ms\":18562,\"first_token_ms\":9206}\n\n")
			_, _ = io.WriteString(pw, "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":50}}\n\n")
			_, _ = io.WriteString(pw, "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
		}()

		_, handled, receipt, err := dispatch(t, gw, "sess-ft-local-raw", true, `{"model":"claude-opus-5-6","stream":true,"max_tokens":1024,"messages":[{"role":"user","content":"go"}]}`, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     makeHeader("Content-Type", "text/event-stream", SegmentOutcomeHeader, "accepted"),
				Body:       pr,
			}, nil
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.NotNil(t, receipt)
		require.NotNil(t, receipt.FirstTokenMs)
		require.Equal(t, 9206, *receipt.FirstTokenMs)
		require.Equal(t, 9206, receipt.Usage.FirstTokenMs)
		require.GreaterOrEqual(t, receipt.RawUsage.FirstTokenMs, 15, "expected RawUsage.FirstTokenMs to preserve local streaming TTFT")
		require.Less(t, receipt.RawUsage.FirstTokenMs, 9206)
	})
}
