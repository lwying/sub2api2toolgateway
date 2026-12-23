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

func TestParseBillableUsageDurationMs(t *testing.T) {
	t.Run("parses positive duration_ms", func(t *testing.T) {
		u := ParseBillableUsage(`{"input_tokens":2,"output_tokens":15507,"cache_read_input_tokens":572700,"cache_creation_input_tokens":5700,"duration_ms":100920}`)
		require.NotNil(t, u)
		require.Equal(t, 15507, u.OutputTokens)
		require.Equal(t, int64(100920), u.DurationMs)
	})

	t.Run("omitted duration_ms defaults to zero for backward compatibility", func(t *testing.T) {
		u := ParseBillableUsage(`{"input_tokens":10,"output_tokens":20}`)
		require.NotNil(t, u)
		require.Zero(t, u.DurationMs)
	})

	t.Run("rejects negative or int32-overflow duration_ms", func(t *testing.T) {
		require.Nil(t, ParseBillableUsage(`{"input_tokens":10,"output_tokens":20,"duration_ms":-1}`))
		require.Nil(t, ParseBillableUsage(`{"input_tokens":10,"output_tokens":20,"duration_ms":2147483648}`))
	})
}

func TestTurnstileBillingReceiptUsesCumulativeRunDuration(t *testing.T) {
	ctx := context.Background()
	const (
		groupID   int64 = 9811
		userID    int64 = 98110
		accountID int64 = 98111
	)
	gid := groupID

	newGateway := func(t *testing.T) *Gateway {
		t.Helper()
		ledger := NewMemCellLedgerAdapter()
		ledger.PutGroup(MemGroup{ID: groupID, Name: "tg", Platform: "anthropic"})
		acc := CellAccount{
			ID:          accountID,
			Name:        "cell-dur",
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
				"cell_id":           "cell-dur",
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

	t.Run("streaming settlement uses cumulative duration_ms and strips internal comments", func(t *testing.T) {
		gw := newGateway(t)
		sse := strings.Join([]string{
			`event: message_start`,
			`data: {"type":"message_start","message":{"id":"msg_1","model":"claude-opus-5-6","usage":{"input_tokens":2,"cache_read_input_tokens":572700,"cache_creation_input_tokens":5700,"output_tokens":1}}}`,
			``,
			`event: content_block_start`,
			`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
			``,
			`event: content_block_delta`,
			`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"done"}}`,
			``,
			`event: content_block_stop`,
			`data: {"type":"content_block_stop","index":0}`,
			``,
			`: agw-billable-usage {"input_tokens":2,"output_tokens":15507,"cache_read_input_tokens":572700,"cache_creation_input_tokens":5700,"duration_ms":100920}`,
			``,
			`event: message_delta`,
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":15507}}`,
			``,
			`event: message_stop`,
			`data: {"type":"message_stop"}`,
			``,
		}, "\n")
		w, handled, receipt, err := dispatch(t, gw, "sess-dur-stream", true, `{"model":"claude-opus-5-6","stream":true,"max_tokens":1024,"messages":[{"role":"user","content":"go"}]}`, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     makeHeader("Content-Type", "text/event-stream", SegmentOutcomeHeader, "accepted"),
				Body:       io.NopCloser(strings.NewReader(sse)),
			}, nil
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.NotNil(t, receipt)
		require.Equal(t, 100920*time.Millisecond, receipt.Duration)
		require.NotContains(t, w.Body.String(), ": agw-")
		require.NotContains(t, w.Body.String(), `"duration_ms"`)
	})

	t.Run("non-streaming settlement uses X-AGW-Billable-Usage duration_ms and strips header", func(t *testing.T) {
		gw := newGateway(t)
		body := `{"id":"msg_ns","type":"message","role":"assistant","model":"claude-opus-5-6","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":2,"output_tokens":4450}}`
		w, handled, receipt, err := dispatch(t, gw, "sess-dur-ns", false, `{"model":"claude-opus-5-6","stream":false,"max_tokens":1024,"messages":[{"role":"user","content":"go"}]}`, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: makeHeader(
					"Content-Type", "application/json",
					SegmentOutcomeHeader, "accepted",
					BillableUsageHeader, `{"input_tokens":2,"output_tokens":4450,"duration_ms":48500}`,
				),
				Body: io.NopCloser(strings.NewReader(body)),
			}, nil
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.NotNil(t, receipt)
		require.Equal(t, 48500*time.Millisecond, receipt.Duration)
		require.Empty(t, w.Header().Get(BillableUsageHeader))
	})

	t.Run("non-2xx error partial header receipt honors duration_ms", func(t *testing.T) {
		gw := newGateway(t)
		errBody := `{"type":"error","error":{"type":"api_error","message":"interrupted"}}`
		w, handled, receipt, err := dispatch(t, gw, "sess-dur-err", false, `{"model":"claude-opus-5-6","stream":false,"max_tokens":1024,"messages":[{"role":"user","content":"go"}]}`, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusConflict,
				Header: makeHeader(
					"Content-Type", "application/json",
					SegmentOutcomeHeader, "accepted",
					TurnTerminalHeader, "true",
					BillableUsageHeader, `{"input_tokens":10,"output_tokens":320,"duration_ms":31200}`,
				),
				Body: io.NopCloser(strings.NewReader(errBody)),
			}, nil
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.NotNil(t, receipt)
		require.Equal(t, 31200*time.Millisecond, receipt.Duration)
		require.Empty(t, w.Header().Get(BillableUsageHeader))
	})

	t.Run("elapsed RTT wins when reported duration_ms is absent or shorter", func(t *testing.T) {
		gw := newGateway(t)
		body := `{"id":"msg_short","type":"message","role":"assistant","model":"claude-opus-5-6","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":50}}`
		_, handled, receipt, err := dispatch(t, gw, "sess-dur-short", false, `{"model":"claude-opus-5-6","stream":false,"max_tokens":1024,"messages":[{"role":"user","content":"go"}]}`, func(*http.Request) (*http.Response, error) {
			time.Sleep(35 * time.Millisecond)
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: makeHeader(
					"Content-Type", "application/json",
					SegmentOutcomeHeader, "accepted",
					BillableUsageHeader, `{"input_tokens":5,"output_tokens":50,"duration_ms":10}`,
				),
				Body: io.NopCloser(strings.NewReader(body)),
			}, nil
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.NotNil(t, receipt)
		require.GreaterOrEqual(t, receipt.Duration, 35*time.Millisecond)
	})

	t.Run("zero billable usage ignores duration_ms and keeps hop elapsed duration", func(t *testing.T) {
		gw := newGateway(t)
		body := `{"id":"msg_zero","type":"message","role":"assistant","model":"claude-opus-5-6","content":[{"type":"tool_use","id":"toolu_1","name":"Read","input":{}}],"stop_reason":"tool_use","usage":{"input_tokens":100,"output_tokens":420}}`
		_, handled, receipt, err := dispatch(t, gw, "sess-dur-zero", false, `{"model":"claude-opus-5-6","stream":false,"max_tokens":1024,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"go"}]}`, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: makeHeader(
					"Content-Type", "application/json",
					SegmentOutcomeHeader, "accepted",
					BillableUsageHeader, `{"input_tokens":0,"output_tokens":0,"duration_ms":99999}`,
				),
				Body: io.NopCloser(strings.NewReader(body)),
			}, nil
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.NotNil(t, receipt)
		require.False(t, receipt.Usage.HasObservedTokens())
		require.Less(t, receipt.Duration, 5*time.Second)
	})
}
