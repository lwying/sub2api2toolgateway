//go:build unit

package handler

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

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type handlerBillingLogSink struct {
	mu     sync.Mutex
	events []*logger.LogEvent
}

func (s *handlerBillingLogSink) WriteLogEvent(event *logger.LogEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, event)
}

func (s *handlerBillingLogSink) list() []*logger.LogEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*logger.LogEvent, len(s.events))
	copy(out, s.events)
	return out
}

func initHandlerBillingTestLogger(t *testing.T) *handlerBillingLogSink {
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
	sink := &handlerBillingLogSink{}
	logger.SetSink(sink)
	t.Cleanup(func() {
		logger.SetSink(nil)
	})
	return sink
}

func TestCellBillingStructuredLogAndFirstTokenMsPropagation(t *testing.T) {
	sink := initHandlerBillingTestLogger(t)

	sse := strings.Join([]string{
		`event: message_start`,
		`data: {"type":"message_start","message":{"id":"msg_h2","model":"claude-sonnet-4.5","usage":{"input_tokens":50,"cache_read_input_tokens":2000,"cache_creation_input_tokens":300,"output_tokens":1}}}`,
		``,
		`event: content_block_delta`,
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"answer"}}`,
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

	f := cellGateway(t, func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header: http.Header{
				"Content-Type":          {"text/event-stream"},
				"X-AGW-Segment-Outcome": {"accepted"},
				"X-AGW-Operation-Id":    {"op-billing-001"},
			},
			Body: io.NopCloser(strings.NewReader(sse)),
		}, nil
	})
	f.key.Key = "sk-super-secret-api-key-value"

	const fullSessionID = "sess-1234567890abcdef"
	const secretPrompt = "TOP_SECRET_USER_PROMPT_DO_NOT_LOG"
	const secretCookie = "session_cookie=super_secret_cookie_val"
	const reqID = "req-corr-billing-42"

	body := `{"model":"claude-sonnet-4.5","stream":true,"max_tokens":1024,"messages":[{"role":"user","content":"` + secretPrompt + `"}]}`

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body))
	c.Request = c.Request.WithContext(context.WithValue(c.Request.Context(), ctxkey.RequestID, reqID))
	c.Request.Header.Set("Content-Type", "application/json")
	c.Request.Header.Set("Anthropic-Version", "2023-06-01")
	c.Request.Header.Set(cellgateway.ClaudeCodeSessionHeader, fullSessionID)
	c.Request.Header.Set("Authorization", "Bearer sk-auth-secret-token")
	c.Request.Header.Set("Cookie", secretCookie)
	c.Set(string(middleware.ContextKeyAPIKey), f.key)
	c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 1})

	f.handler.Messages(c)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())

	// Verify UsageLog receives deferred first_token_ms & cumulative duration_ms.
	select {
	case ul := <-f.usage.created:
		require.NotNil(t, ul.FirstTokenMs)
		require.Equal(t, 1850, *ul.FirstTokenMs)
		require.NotNil(t, ul.DurationMs)
		require.Equal(t, 25000, *ul.DurationMs)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for UsageLog")
	}

	// Find structured toolgateway.billing Info log event.
	var billingEvent *logger.LogEvent
	for _, ev := range sink.list() {
		if ev != nil && ev.Message == "toolgateway billing settled" {
			billingEvent = ev
			break
		}
	}
	require.NotNil(t, billingEvent, "expected structured 'toolgateway billing settled' Info log")
	require.Equal(t, "info", billingEvent.Level)
	require.Equal(t, "toolgateway.billing", billingEvent.Component)
	require.Equal(t, "toolgateway.billing", billingEvent.Fields["component"])

	require.Equal(t, reqID, billingEvent.Fields["request_id"])
	require.EqualValues(t, f.account.ID, billingEvent.Fields["account_id"])
	require.EqualValues(t, f.key.UserID, billingEvent.Fields["user_id"])
	require.EqualValues(t, f.key.ID, billingEvent.Fields["api_key_id"])
	require.EqualValues(t, *f.key.GroupID, billingEvent.Fields["group_id"])
	require.Equal(t, "claude-sonnet-4.5", billingEvent.Fields["model"])
	require.Equal(t, true, billingEvent.Fields["stream"])
	require.Equal(t, "agw_billable", billingEvent.Fields["billing_source"])
	require.EqualValues(t, 50, billingEvent.Fields["raw_input_tokens"])
	require.EqualValues(t, 90, billingEvent.Fields["raw_output_tokens"])
	require.EqualValues(t, 2000, billingEvent.Fields["raw_cache_read_tokens"])
	require.EqualValues(t, 300, billingEvent.Fields["raw_cache_creation_tokens"])
	require.EqualValues(t, 120, billingEvent.Fields["billed_input_tokens"])
	require.EqualValues(t, 840, billingEvent.Fields["billed_output_tokens"])
	require.EqualValues(t, 9500, billingEvent.Fields["billed_cache_read_tokens"])
	require.EqualValues(t, 1100, billingEvent.Fields["billed_cache_creation_tokens"])
	require.Contains(t, billingEvent.Fields, "elapsed_ms")
	require.EqualValues(t, 25000, billingEvent.Fields["billed_duration_ms"])
	require.EqualValues(t, 1850, billingEvent.Fields["first_token_ms"])
	require.Equal(t, "end_turn", billingEvent.Fields["stop_reason"])
	require.Equal(t, false, billingEvent.Fields["tool_wait"])
	require.Equal(t, true, billingEvent.Fields["turn_terminal"])
	require.Equal(t, false, billingEvent.Fields["zero_billable"])
	require.Equal(t, "sess-123", billingEvent.Fields["session_id_prefix"])

	// Strict redaction check: zero prompts, full session IDs, secrets, cookies, or auth headers.
	encoded, err := json.Marshal(billingEvent.Fields)
	require.NoError(t, err)
	serialized := string(encoded) + " " + billingEvent.Message
	require.NotContains(t, serialized, fullSessionID)
	require.NotContains(t, serialized, secretPrompt)
	require.NotContains(t, serialized, f.key.Key)
	require.NotContains(t, serialized, "sk-auth-secret-token")
	require.NotContains(t, serialized, secretCookie)
}

func TestCellBillingStructuredLogZeroBillableAndSSEFallback(t *testing.T) {
	t.Run("zero_billable tool_wait hop", func(t *testing.T) {
		sink := initHandlerBillingTestLogger(t)
		sse := strings.Join([]string{
			`event: message_start`,
			`data: {"type":"message_start","message":{"id":"msg_z","model":"claude-sonnet-4.5","usage":{"input_tokens":80,"cache_read_input_tokens":1000,"cache_creation_input_tokens":200,"output_tokens":1}}}`,
			``,
			`event: content_block_start`,
			`data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_1","name":"Read","input":{}}}`,
			``,
			`: agw-billable-usage {"input_tokens":0,"output_tokens":0}`,
			``,
			`event: message_delta`,
			`data: {"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":150}}`,
			``,
			`event: message_stop`,
			`data: {"type":"message_stop"}`,
			``,
		}, "\n")

		f := cellGateway(t, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: http.Header{
					"Content-Type":          {"text/event-stream"},
					"X-AGW-Segment-Outcome": {"accepted"},
				},
				Body: io.NopCloser(strings.NewReader(sse)),
			}, nil
		})

		body := `{"model":"claude-sonnet-4.5","stream":true,"max_tokens":1024,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"go"}]}`
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body))
		c.Request.Header.Set("Content-Type", "application/json")
		c.Request.Header.Set("Anthropic-Version", "2023-06-01")
		c.Request.Header.Set(cellgateway.ClaudeCodeSessionHeader, "short")
		c.Set(string(middleware.ContextKeyAPIKey), f.key)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 1})

		f.handler.Messages(c)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())

		var billingEvent *logger.LogEvent
		for _, ev := range sink.list() {
			if ev != nil && ev.Message == "toolgateway billing settled" {
				billingEvent = ev
				break
			}
		}
		require.NotNil(t, billingEvent)
		require.Equal(t, "zero_billable", billingEvent.Fields["billing_source"])
		require.Equal(t, true, billingEvent.Fields["zero_billable"])
		require.Equal(t, true, billingEvent.Fields["tool_wait"])
		require.Equal(t, false, billingEvent.Fields["turn_terminal"])
		require.Equal(t, "tool_use", billingEvent.Fields["stop_reason"])
		require.EqualValues(t, 80, billingEvent.Fields["raw_input_tokens"])
		require.EqualValues(t, 150, billingEvent.Fields["raw_output_tokens"])
		require.EqualValues(t, 0, billingEvent.Fields["billed_input_tokens"])
		require.EqualValues(t, 0, billingEvent.Fields["billed_output_tokens"])
		require.Equal(t, "short", billingEvent.Fields["session_id_prefix"])
	})

	t.Run("sse_fallback without agw-billable-usage", func(t *testing.T) {
		sink := initHandlerBillingTestLogger(t)
		sse := strings.Join([]string{
			`event: message_start`,
			`data: {"type":"message_start","message":{"id":"msg_fb","model":"claude-sonnet-4.5","usage":{"input_tokens":44,"output_tokens":1}}}`,
			``,
			`event: content_block_delta`,
			`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"ok"}}`,
			``,
			`event: message_delta`,
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":22}}`,
			``,
			`event: message_stop`,
			`data: {"type":"message_stop"}`,
			``,
		}, "\n")

		f := cellGateway(t, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: http.Header{
					"Content-Type":          {"text/event-stream"},
					"X-AGW-Segment-Outcome": {"accepted"},
				},
				Body: io.NopCloser(strings.NewReader(sse)),
			}, nil
		})

		body := `{"model":"claude-sonnet-4.5","stream":true,"max_tokens":1024,"messages":[{"role":"user","content":"go"}]}`
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body))
		c.Request.Header.Set("Content-Type", "application/json")
		c.Request.Header.Set("Anthropic-Version", "2023-06-01")
		c.Request.Header.Set(cellgateway.ClaudeCodeSessionHeader, "sess-fallback-99999")
		c.Set(string(middleware.ContextKeyAPIKey), f.key)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 1})

		f.handler.Messages(c)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())

		var billingEvent *logger.LogEvent
		for _, ev := range sink.list() {
			if ev != nil && ev.Message == "toolgateway billing settled" {
				billingEvent = ev
				break
			}
		}
		require.NotNil(t, billingEvent)
		require.Equal(t, "sse_fallback", billingEvent.Fields["billing_source"])
		require.Equal(t, false, billingEvent.Fields["zero_billable"])
		require.EqualValues(t, 44, billingEvent.Fields["billed_input_tokens"])
		require.EqualValues(t, 22, billingEvent.Fields["billed_output_tokens"])
		require.Equal(t, "sess-fal", billingEvent.Fields["session_id_prefix"])
	})
}

func TestCellBillingStructuredLogEmitsLocalAndAGWFirstTokenMs(t *testing.T) {
	t.Run("deferred multi-hop logs distinct local_first_token_ms and agw_first_token_ms", func(t *testing.T) {
		sink := initHandlerBillingTestLogger(t)
		pr, pw := io.Pipe()
		go func() {
			defer func() { _ = pw.Close() }()
			_, _ = io.WriteString(pw, "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_log_p27\",\"model\":\"claude-sonnet-4.5\",\"usage\":{\"input_tokens\":50,\"output_tokens\":1}}}\n\n")
			time.Sleep(25 * time.Millisecond)
			_, _ = io.WriteString(pw, "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"answer\"}}\n\n")
			_, _ = io.WriteString(pw, ": agw-billable-usage {\"input_tokens\":120,\"output_tokens\":840,\"duration_ms\":25000,\"first_token_ms\":9206}\n\n")
			_, _ = io.WriteString(pw, "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":90}}\n\n")
			_, _ = io.WriteString(pw, "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
		}()

		f := cellGateway(t, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: http.Header{
					"Content-Type":          {"text/event-stream"},
					"X-AGW-Segment-Outcome": {"accepted"},
				},
				Body: pr,
			}, nil
		})

		body := `{"model":"claude-sonnet-4.5","stream":true,"max_tokens":1024,"messages":[{"role":"user","content":"go"}]}`
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body))
		c.Request.Header.Set("Content-Type", "application/json")
		c.Request.Header.Set("Anthropic-Version", "2023-06-01")
		c.Request.Header.Set(cellgateway.ClaudeCodeSessionHeader, "sess-p27-log-multi")
		c.Set(string(middleware.ContextKeyAPIKey), f.key)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 1})

		f.handler.Messages(c)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())

		var billingEvent *logger.LogEvent
		for _, ev := range sink.list() {
			if ev != nil && ev.Message == "toolgateway billing settled" {
				billingEvent = ev
				break
			}
		}
		require.NotNil(t, billingEvent)
		require.EqualValues(t, 9206, billingEvent.Fields["first_token_ms"])
		require.EqualValues(t, 9206, billingEvent.Fields["agw_first_token_ms"])
		require.Contains(t, billingEvent.Fields, "local_first_token_ms")
		localFT, ok := billingEvent.Fields["local_first_token_ms"].(int64)
		require.True(t, ok, "local_first_token_ms type = %T", billingEvent.Fields["local_first_token_ms"])
		require.GreaterOrEqual(t, localFT, int64(15))
		require.Less(t, localFT, int64(9206))
	})

	t.Run("zero_billable hop logs local_first_token_ms and agw_first_token_ms=0", func(t *testing.T) {
		sink := initHandlerBillingTestLogger(t)
		pr, pw := io.Pipe()
		go func() {
			defer func() { _ = pw.Close() }()
			_, _ = io.WriteString(pw, "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_log_zero\",\"model\":\"claude-sonnet-4.5\",\"usage\":{\"input_tokens\":80,\"output_tokens\":1}}}\n\n")
			time.Sleep(20 * time.Millisecond)
			_, _ = io.WriteString(pw, "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"Read\",\"input\":{}}}\n\n")
			_, _ = io.WriteString(pw, ": agw-billable-usage {\"input_tokens\":0,\"output_tokens\":0}\n\n")
			_, _ = io.WriteString(pw, "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":150}}\n\n")
			_, _ = io.WriteString(pw, "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
		}()

		f := cellGateway(t, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: http.Header{
					"Content-Type":          {"text/event-stream"},
					"X-AGW-Segment-Outcome": {"accepted"},
				},
				Body: pr,
			}, nil
		})

		body := `{"model":"claude-sonnet-4.5","stream":true,"max_tokens":1024,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"go"}]}`
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body))
		c.Request.Header.Set("Content-Type", "application/json")
		c.Request.Header.Set("Anthropic-Version", "2023-06-01")
		c.Request.Header.Set(cellgateway.ClaudeCodeSessionHeader, "sess-p27-log-zero")
		c.Set(string(middleware.ContextKeyAPIKey), f.key)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 1})

		f.handler.Messages(c)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())

		var billingEvent *logger.LogEvent
		for _, ev := range sink.list() {
			if ev != nil && ev.Message == "toolgateway billing settled" {
				billingEvent = ev
				break
			}
		}
		require.NotNil(t, billingEvent)
		require.EqualValues(t, 0, billingEvent.Fields["agw_first_token_ms"])
		require.EqualValues(t, billingEvent.Fields["first_token_ms"], billingEvent.Fields["local_first_token_ms"])
	})
}
