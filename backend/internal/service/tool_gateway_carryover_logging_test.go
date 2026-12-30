//go:build unit

package service

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type carryoverBillingLogSink struct {
	mu     sync.Mutex
	events []*logger.LogEvent
}

func (s *carryoverBillingLogSink) WriteLogEvent(event *logger.LogEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, event)
}

func (s *carryoverBillingLogSink) list() []*logger.LogEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*logger.LogEvent, len(s.events))
	copy(out, s.events)
	return out
}

func initCarryoverTestLogger(t *testing.T) *carryoverBillingLogSink {
	t.Helper()
	require.NoError(t, logger.Init(logger.InitOptions{
		Level:       "info",
		Format:      "json",
		ServiceName: "sub2api",
		Environment: "test",
		Output: logger.OutputOptions{
			ToStdout: false,
			ToFile:   false,
		},
	}))
	sink := &carryoverBillingLogSink{}
	logger.SetSink(sink)
	t.Cleanup(func() {
		logger.SetSink(nil)
	})
	return sink
}

func TestCarryoverSettlementEmitsStructuredToolGatewayBillingLog(t *testing.T) {
	sink := initCarryoverTestLogger(t)

	cfg := &config.Config{}
	pricing := NewPricingService(cfg, nil)
	require.NoError(t, pricing.Initialize())
	billing := NewBillingService(cfg, pricing)

	billingRepo := &pbcT02CaptureBillingStub{}
	usageRepo := &pbcT02CaptureLogStub{}
	svc := &adminServiceImpl{
		billingService:   billing,
		usageBillingRepo: billingRepo,
		usageLogRepo:     usageRepo,
		carryoverAttrRepo: pbcT02AttrStub{attr: &ToolGatewayCarryoverAttribution{
			UserID:                101,
			APIKeyID:              202,
			GroupID:               303,
			BillingType:           BillingTypeBalance,
			GroupRateMultiplier:   1.0,
			AccountRateMultiplier: 1.0,
		}},
	}

	const fullSessionID = "sess-carryover-secret-99999"
	receipt := CarryoverSettlementReceipt{
		CarryoverID:              "agw-carry:cell-01:log:1",
		SessionID:                fullSessionID,
		Model:                    "claude-sonnet-5",
		InputTokens:              120,
		OutputTokens:             450,
		CacheReadInputTokens:     8000,
		CacheCreationInputTokens: 900,
		ObservedAt:               time.Now().UTC().Format(time.RFC3339),
	}

	require.True(t, svc.settleOneCarryoverReceipt(context.Background(), []int64{303}, 99, receipt))

	var ev *logger.LogEvent
	for _, item := range sink.list() {
		if item != nil && item.Message == "toolgateway carryover billing settled" {
			ev = item
			break
		}
	}
	require.NotNil(t, ev, "expected structured 'toolgateway carryover billing settled' Info log")
	require.Equal(t, "info", ev.Level)
	require.Equal(t, "toolgateway.billing", ev.Component)
	require.Equal(t, "toolgateway.billing", ev.Fields["component"])
	require.EqualValues(t, 99, ev.Fields["account_id"])
	require.EqualValues(t, 101, ev.Fields["user_id"])
	require.EqualValues(t, 202, ev.Fields["api_key_id"])
	require.EqualValues(t, 303, ev.Fields["group_id"])
	require.Equal(t, "claude-sonnet-5", ev.Fields["model"])
	require.EqualValues(t, 120, ev.Fields["billed_input_tokens"])
	require.EqualValues(t, 450, ev.Fields["billed_output_tokens"])
	require.EqualValues(t, 8000, ev.Fields["billed_cache_read_tokens"])
	require.EqualValues(t, 900, ev.Fields["billed_cache_creation_tokens"])
	require.Contains(t, ev.Fields, "duration_ms")
	require.Equal(t, "sess-car", ev.Fields["session_id_prefix"])

	encoded, err := json.Marshal(ev.Fields)
	require.NoError(t, err)
	require.NotContains(t, string(encoded), fullSessionID)
}

func TestToolGatewayPassthroughStripsAGWBillableHeadersAndComments(t *testing.T) {
	gin.SetMode(gin.TestMode)

	t.Run("streaming strips X-AGW-Billable-Usage header and agw-billable-usage SSE comment", func(t *testing.T) {
		sse := strings.Join([]string{
			`event: message_start`,
			`data: {"type":"message_start","message":{"id":"msg_p1","model":"claude-sonnet-4-5-20250929","usage":{"input_tokens":10,"output_tokens":1}}}`,
			``,
			`event: content_block_delta`,
			`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hello"}}`,
			``,
			`: agw-billable-usage {"input_tokens":10,"output_tokens":5,"duration_ms":3000,"first_token_ms":800}`,
			``,
			`event: message_delta`,
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}`,
			``,
			`event: message_stop`,
			`data: {"type":"message_stop"}`,
			``,
		}, "\n")

		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-sonnet-4-5-20250929","stream":true}`))

		resp := &http.Response{
			StatusCode: http.StatusOK,
			Header: http.Header{
				"Content-Type":         {"text/event-stream"},
				"X-AGW-Billable-Usage": {`{"input_tokens":10,"output_tokens":5,"duration_ms":3000,"first_token_ms":800}`},
			},
			Body: io.NopCloser(strings.NewReader(sse)),
		}
		svc := &GatewayService{cfg: &config.Config{}}
		res, err := svc.handleStreamingResponseAnthropicAPIKeyPassthrough(context.Background(), resp, c, newAnthropicAPIKeyAccountForTest(), time.Now(), "claude-sonnet-4-5-20250929")
		require.NoError(t, err)
		require.NotNil(t, res)
		require.Empty(t, w.Header().Get("X-AGW-Billable-Usage"))
		require.NotContains(t, w.Body.String(), ": agw-billable-usage")
		require.NotContains(t, w.Body.String(), `"first_token_ms"`)
		require.Contains(t, w.Body.String(), `"hello"`)
	})

	t.Run("intra-event agw comment preserves event boundary and buffered ping or error framing", func(t *testing.T) {
		// Uncommitted leading ping with intra-event : agw- comment must reset cleanly
		// without leaking into message_start, and intra-event : agw-billable-usage inside
		// message_delta must NOT swallow the terminating blank line before message_stop.
		sse := strings.Join([]string{
			`event: ping`,
			`data: {"type":"ping"}`,
			`: agw-turn-terminal false`,
			``,
			`event: message_start`,
			`data: {"type":"message_start","message":{"id":"msg_p_intra","model":"claude-sonnet-4-5-20250929","usage":{"input_tokens":10,"output_tokens":1}}}`,
			``,
			`event: content_block_delta`,
			`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hi"}}`,
			``,
			`event: message_delta`,
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}`,
			`: agw-billable-usage {"input_tokens":10,"output_tokens":5,"duration_ms":3000,"first_token_ms":800}`,
			``,
			`event: message_stop`,
			`data: {"type":"message_stop"}`,
			``,
		}, "\n")

		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-sonnet-4-5-20250929","stream":true}`))

		resp := &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"text/event-stream"}},
			Body:       io.NopCloser(strings.NewReader(sse)),
		}
		svc := &GatewayService{cfg: &config.Config{}}
		res, err := svc.handleStreamingResponseAnthropicAPIKeyPassthrough(context.Background(), resp, c, newAnthropicAPIKeyAccountForTest(), time.Now(), "claude-sonnet-4-5-20250929")
		require.NoError(t, err)
		require.NotNil(t, res)
		got := w.Body.String()
		require.NotContains(t, got, ": agw-")
		require.NotContains(t, got, "event: ping")
		require.Contains(t, got, "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":5}}\n\nevent: message_stop\n")

		// Buffered in-band error event with intra-event : agw- comment must finalize cleanly on its blank line.
		errSSE := strings.Join([]string{
			`event: message_start`,
			`data: {"type":"message_start","message":{"id":"msg_p_err","model":"claude-sonnet-4-5-20250929","usage":{"input_tokens":10,"output_tokens":1}}}`,
			``,
			`event: error`,
			`data: {"type":"error","error":{"type":"api_error","message":"upstream_failed"}}`,
			`: agw-turn-terminal true`,
			``,
			`event: message_stop`,
			`data: {"type":"message_stop"}`,
			``,
		}, "\n")
		wErr := httptest.NewRecorder()
		cErr, _ := gin.CreateTestContext(wErr)
		cErr.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-sonnet-4-5-20250929","stream":true}`))
		respErr := &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"text/event-stream"}},
			Body:       io.NopCloser(strings.NewReader(errSSE)),
		}
		_, err = svc.handleStreamingResponseAnthropicAPIKeyPassthrough(context.Background(), respErr, cErr, newAnthropicAPIKeyAccountForTest(), time.Now(), "claude-sonnet-4-5-20250929")
		require.NoError(t, err)
		gotErr := wErr.Body.String()
		require.NotContains(t, gotErr, ": agw-")
		require.Contains(t, gotErr, "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"api_error\",\"message\":\"upstream_failed\"}}\n\nevent: message_stop\n")
	})

	t.Run("multi-chunk TCP split across agw-billable-usage with CRLF and regular comments preserved", func(t *testing.T) {
		sse := strings.Join([]string{
			`event: message_start`,
			`data: {"type":"message_start","message":{"id":"msg_p_chunk","model":"claude-sonnet-4-5-20250929","usage":{"input_tokens":10,"output_tokens":1}}}`,
			``,
			`: keepalive`,
			``,
			`event: content_block_delta`,
			`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"chunked"}}`,
			``,
			`: ping`,
			``,
			`: agw-billable-usage {"input_tokens":10,"output_tokens":5,"duration_ms":3000,"first_token_ms":800}`,
			``,
			`event: message_delta`,
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}`,
			``,
			`event: message_stop`,
			`data: {"type":"message_stop"}`,
			``,
		}, "\r\n")

		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-sonnet-4-5-20250929","stream":true}`))

		resp := &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"text/event-stream"}},
			Body:       io.NopCloser(&tinyChunkReader{data: []byte(sse), maxChunk: 7}),
		}
		svc := &GatewayService{cfg: &config.Config{}}
		res, err := svc.handleStreamingResponseAnthropicAPIKeyPassthrough(context.Background(), resp, c, newAnthropicAPIKeyAccountForTest(), time.Now(), "claude-sonnet-4-5-20250929")
		require.NoError(t, err)
		require.NotNil(t, res)
		got := w.Body.String()
		require.NotContains(t, got, ": agw-billable-usage")
		require.NotContains(t, got, `"first_token_ms"`)
		require.Contains(t, got, ": keepalive\n\n")
		require.Contains(t, got, ": ping\n\n")
		require.Contains(t, got, `"chunked"`)
		require.Contains(t, got, "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":5}}\n\nevent: message_stop\n")
	})

	t.Run("non-streaming strips X-AGW-Billable-Usage header", func(t *testing.T) {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-sonnet-4-5-20250929"}`))

		body := `{"id":"msg_p2","type":"message","role":"assistant","model":"claude-sonnet-4-5-20250929","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":10,"output_tokens":5}}`
		resp := &http.Response{
			StatusCode: http.StatusOK,
			Header: http.Header{
				"Content-Type":         {"application/json"},
				"X-AGW-Billable-Usage": {`{"input_tokens":10,"output_tokens":5,"duration_ms":3000,"first_token_ms":800}`},
			},
			Body: io.NopCloser(strings.NewReader(body)),
		}
		svc := &GatewayService{cfg: &config.Config{}}
		usage, err := svc.handleNonStreamingResponseAnthropicAPIKeyPassthrough(context.Background(), resp, c, newAnthropicAPIKeyAccountForTest())
		require.NoError(t, err)
		require.NotNil(t, usage)
		require.Empty(t, w.Header().Get("X-AGW-Billable-Usage"))
	})
}

type tinyChunkReader struct {
	data     []byte
	offset   int
	maxChunk int
}

func (r *tinyChunkReader) Read(p []byte) (int, error) {
	if r.offset >= len(r.data) {
		return 0, io.EOF
	}
	n := len(r.data) - r.offset
	if r.maxChunk > 0 && n > r.maxChunk {
		n = r.maxChunk
	}
	if n > len(p) {
		n = len(p)
	}
	copy(p[:n], r.data[r.offset:r.offset+n])
	r.offset += n
	return n, nil
}
