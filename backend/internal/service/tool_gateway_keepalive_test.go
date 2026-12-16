//go:build unit

package service

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestToolGatewayAnthropicPassthroughClaudeCodeNoopDeltaKeepalive(t *testing.T) {
	gin.SetMode(gin.TestMode)

	t.Run("Claude Code UA emits ping outside blocks, noop thinking_delta inside thinking block without polluting firstTokenMs, and ping after block stop", func(t *testing.T) {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		c.Request.Header.Set("User-Agent", "claude-cli/2.1.330 (external, cli)")

		svc := &GatewayService{
			cfg: &config.Config{
				Gateway: config.GatewayConfig{
					StreamKeepaliveInterval: 1,
					MaxLineSize:             defaultMaxLineSize,
				},
			},
			rateLimitService: &RateLimitService{},
		}
		account := newAnthropicAPIKeyAccountForTest()
		account.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "cell-01"}

		pr, pw := io.Pipe()
		resp := &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
			Body:       pr,
		}

		start := time.Now()
		done := make(chan struct{})
		go func() {
			defer close(done)
			// Phase 1: message_start -> idle > 1s -> expect event: ping
			_, _ = pw.Write([]byte("event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_ka\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude-sonnet-5-5\",\"content\":[],\"usage\":{\"input_tokens\":5,\"output_tokens\":0}}}\n\n"))
			time.Sleep(1150 * time.Millisecond)

			// Phase 2: open empty thinking block -> idle > 1s -> expect noop thinking_delta, NOT firstTokenMs
			_, _ = pw.Write([]byte("event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"thinking\",\"thinking\":\"\"}}\n\n"))
			time.Sleep(1150 * time.Millisecond)

			// Phase 3: real non-empty thinking token arrives (~2.3s after start), then close block -> idle > 1s -> expect event: ping
			_, _ = pw.Write([]byte("event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"analyzing\"}}\n\n"))
			_, _ = pw.Write([]byte("event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n"))
			time.Sleep(1150 * time.Millisecond)

			_, _ = pw.Write([]byte("event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":4}}\n\n"))
			_, _ = pw.Write([]byte("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"))
			_ = pw.Close()
		}()

		res, err := svc.handleStreamingResponseAnthropicAPIKeyPassthrough(context.Background(), resp, c, account, start, "claude-sonnet-5-5")
		_ = pr.Close()
		<-done

		require.NoError(t, err)
		require.NotNil(t, res)
		require.NotNil(t, res.firstTokenMs, "real thinking_delta must record firstTokenMs")
		require.GreaterOrEqual(t, *res.firstTokenMs, 2100, "empty noop thinking_delta keepalive must not prematurely record firstTokenMs (got %dms)", *res.firstTokenMs)

		body := rec.Body.String()
		pingFrame := "event: ping\ndata: {\"type\": \"ping\"}\n\n"
		noopThinkingFrame := "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"\"}}\n\n"

		idxStart := strings.Index(body, `"type":"message_start"`)
		idxBlockStart := strings.Index(body, `"type":"content_block_start"`)
		idxBlockStop := strings.Index(body, `"type":"content_block_stop"`)
		idxMsgStop := strings.Index(body, `"type":"message_stop"`)
		require.True(t, idxStart >= 0 && idxBlockStart > idxStart && idxBlockStop > idxBlockStart && idxMsgStop > idxBlockStop)

		beforeBlock := body[idxStart:idxBlockStart]
		insideBlock := body[idxBlockStart:idxBlockStop]
		afterBlock := body[idxBlockStop:idxMsgStop]

		require.Contains(t, beforeBlock, pingFrame, "outside open block before content_block_start must emit ping")
		require.NotContains(t, beforeBlock, noopThinkingFrame)
		require.Contains(t, insideBlock, noopThinkingFrame, "inside open thinking block must emit noop thinking_delta")
		require.Contains(t, afterBlock, pingFrame, "after content_block_stop must resume emitting ping")
		require.NotContains(t, afterBlock, noopThinkingFrame)
	})

	t.Run("non-Claude-Code UA emits only event: ping even inside open thinking block", func(t *testing.T) {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		c.Request.Header.Set("User-Agent", "anthropic-sdk-typescript/0.40.0")

		svc := &GatewayService{
			cfg: &config.Config{
				Gateway: config.GatewayConfig{
					StreamKeepaliveInterval: 1,
					MaxLineSize:             defaultMaxLineSize,
				},
			},
			rateLimitService: &RateLimitService{},
		}
		account := newAnthropicAPIKeyAccountForTest()
		account.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "cell-01"}

		pr, pw := io.Pipe()
		resp := &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
			Body:       pr,
		}

		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = pw.Write([]byte("event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_sdk\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude-sonnet-5-5\",\"content\":[],\"usage\":{\"input_tokens\":5,\"output_tokens\":0}}}\n\n"))
			_, _ = pw.Write([]byte("event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"thinking\",\"thinking\":\"\"}}\n\n"))
			time.Sleep(1150 * time.Millisecond)
			_, _ = pw.Write([]byte("event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n"))
			_, _ = pw.Write([]byte("event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":2}}\n\n"))
			_, _ = pw.Write([]byte("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"))
			_ = pw.Close()
		}()

		res, err := svc.handleStreamingResponseAnthropicAPIKeyPassthrough(context.Background(), resp, c, account, time.Now(), "claude-sonnet-5-5")
		_ = pr.Close()
		<-done

		require.NoError(t, err)
		require.NotNil(t, res)
		body := rec.Body.String()
		require.Contains(t, body, "event: ping\ndata: {\"type\": \"ping\"}\n\n")
		require.NotContains(t, body, `"type":"thinking_delta","thinking":""`)
	})

	t.Run("Claude Code UA does not inject noop delta while inPartialEvent is true", func(t *testing.T) {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		c.Request.Header.Set("User-Agent", "claude-cli/2.1.330 (external, cli)")

		svc := &GatewayService{
			cfg: &config.Config{
				Gateway: config.GatewayConfig{
					StreamKeepaliveInterval: 1,
					MaxLineSize:             defaultMaxLineSize,
				},
			},
			rateLimitService: &RateLimitService{},
		}
		account := newAnthropicAPIKeyAccountForTest()
		account.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "cell-01"}

		pr, pw := io.Pipe()
		resp := &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
			Body:       pr,
		}

		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = pw.Write([]byte("event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_part\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude-sonnet-5-5\",\"content\":[],\"usage\":{\"input_tokens\":5,\"output_tokens\":0}}}\n\n"))
			_, _ = pw.Write([]byte("event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n"))
			// Start an event without its terminating blank line, then sleep > 1s.
			_, _ = pw.Write([]byte("event: content_block_delta\n"))
			time.Sleep(1150 * time.Millisecond)
			_, _ = pw.Write([]byte("data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hi\"}}\n\n"))
			_, _ = pw.Write([]byte("event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n"))
			_, _ = pw.Write([]byte("event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":2}}\n\n"))
			_, _ = pw.Write([]byte("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"))
			_ = pw.Close()
		}()

		res, err := svc.handleStreamingResponseAnthropicAPIKeyPassthrough(context.Background(), resp, c, account, time.Now(), "claude-sonnet-5-5")
		_ = pr.Close()
		<-done

		require.NoError(t, err)
		require.NotNil(t, res)
		body := rec.Body.String()
		require.Contains(t, body, "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hi\"}}\n\n")
		require.NotContains(t, body, `"type":"text_delta","text":""`)
	})
}
