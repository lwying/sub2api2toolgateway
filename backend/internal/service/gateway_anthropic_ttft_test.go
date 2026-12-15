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

func TestIsAnthropicSSEFirstTokenEvent(t *testing.T) {
	tests := []struct {
		name string
		data string
		want bool
	}{
		{name: "empty", data: "", want: false},
		{name: "done marker", data: "[DONE]", want: false},
		{name: "malformed json", data: "{not-json", want: false},
		{name: "message_start", data: `{"type":"message_start","message":{"id":"msg_1","role":"assistant","content":[],"usage":{"input_tokens":10}}}`, want: false},
		{name: "ping", data: `{"type":"ping"}`, want: false},
		{name: "content_block_stop", data: `{"type":"content_block_stop","index":0}`, want: false},
		{name: "message_delta", data: `{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}`, want: false},
		{name: "message_stop", data: `{"type":"message_stop"}`, want: false},
		{name: "error", data: `{"type":"error","error":{"type":"overloaded_error","message":"busy"}}`, want: false},
		{name: "empty text content_block_start", data: `{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`, want: false},
		{name: "non-empty text content_block_start", data: `{"type":"content_block_start","index":0,"content_block":{"type":"text","text":"hi"}}`, want: true},
		{name: "empty thinking content_block_start", data: `{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}`, want: false},
		{name: "non-empty thinking content_block_start", data: `{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":"plan"}}`, want: true},
		{name: "parameterless tool_use content_block_start", data: `{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_1","name":"get_time","input":{}}}`, want: true},
		{name: "server_tool_use content_block_start", data: `{"type":"content_block_start","index":0,"content_block":{"type":"server_tool_use","id":"srvtoolu_1","name":"web_search","input":{}}}`, want: true},
		{name: "mcp_tool_use content_block_start", data: `{"type":"content_block_start","index":0,"content_block":{"type":"mcp_tool_use","id":"mcptoolu_1","name":"list_dir","input":{}}}`, want: true},
		{name: "redacted_thinking content_block_start", data: `{"type":"content_block_start","index":0,"content_block":{"type":"redacted_thinking","data":"opaque"}}`, want: true},
		{name: "empty text_delta keepalive", data: `{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":""}}`, want: false},
		{name: "non-empty text_delta", data: `{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"OK"}}`, want: true},
		{name: "empty thinking_delta", data: `{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":""}}`, want: false},
		{name: "non-empty thinking_delta", data: `{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"step 1"}}`, want: true},
		{name: "empty input_json_delta", data: `{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":""}}`, want: false},
		{name: "non-empty input_json_delta", data: `{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"a\":1}"}}`, want: true},
		{name: "non-empty signature_delta", data: `{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"sig123"}}`, want: true},
		{name: "citations_delta", data: `{"type":"content_block_delta","index":0,"delta":{"type":"citations_delta","citation":{"type":"char_location"}}}`, want: true},
		{name: "delta missing type", data: `{"type":"content_block_delta","index":0,"delta":{}}`, want: false},
		{name: "content_block_start missing block type", data: `{"type":"content_block_start","index":0,"content_block":{}}`, want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, isAnthropicSSEFirstTokenEvent(tc.data))
		})
	}
}

func runAnthropicTTFTStream(t *testing.T, passthrough bool, toolGateway bool, writeEvents func(w io.Writer)) (*streamingResult, error) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	svc := &GatewayService{
		cfg: &config.Config{
			Gateway: config.GatewayConfig{
				MaxLineSize: defaultMaxLineSize,
			},
		},
		rateLimitService: &RateLimitService{},
	}

	account := &Account{
		ID:       1,
		Platform: PlatformAnthropic,
		Type:     AccountTypeAPIKey,
	}
	if toolGateway {
		account.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "cell-01"}
	}

	pr, pw := io.Pipe()
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		defer func() { _ = pw.Close() }()
		writeEvents(pw)
	}()

	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		Body:       pr,
	}
	startTime := time.Now()

	var (
		res *streamingResult
		err error
	)
	if passthrough {
		res, err = svc.handleStreamingResponseAnthropicAPIKeyPassthrough(context.Background(), resp, c, account, startTime, "claude-sonnet-4-5")
	} else {
		res, err = svc.handleStreamingResponse(context.Background(), resp, c, account, startTime, "claude-sonnet-4-5", "claude-sonnet-4-5", false)
	}
	_ = pr.Close()
	select {
	case <-writerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("synthetic upstream SSE writer did not exit")
	}
	return res, err
}

func TestAnthropicStreamingTTFT_IgnoresMessageStartAndPingUntilContentDelta(t *testing.T) {
	const delay = 120 * time.Millisecond

	for _, mode := range []struct {
		name        string
		passthrough bool
		toolGateway bool
	}{
		{name: "passthrough_tool_gateway", passthrough: true, toolGateway: true},
		{name: "passthrough_ordinary_apikey", passthrough: true, toolGateway: false},
		{name: "native_forward", passthrough: false, toolGateway: false},
	} {
		t.Run(mode.name+"/text_delta", func(t *testing.T) {
			res, err := runAnthropicTTFTStream(t, mode.passthrough, mode.toolGateway, func(w io.Writer) {
				_, _ = io.WriteString(w, "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"usage\":{\"input_tokens\":10}}}\n\n")
				_, _ = io.WriteString(w, "event: ping\ndata: {\"type\":\"ping\"}\n\n")
				_, _ = io.WriteString(w, "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n")
				_, _ = io.WriteString(w, "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"\"}}\n\n")
				time.Sleep(delay)
				_, _ = io.WriteString(w, "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"OK\"}}\n\n")
				_, _ = io.WriteString(w, "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n")
				_, _ = io.WriteString(w, "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":2}}\n\n")
				_, _ = io.WriteString(w, "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
			})
			require.NoError(t, err)
			require.NotNil(t, res)
			require.NotNil(t, res.firstTokenMs)
			require.GreaterOrEqual(t, *res.firstTokenMs, 100, "firstTokenMs must reflect delayed text_delta, not message_start/ping/empty block start")
		})

		t.Run(mode.name+"/thinking_delta", func(t *testing.T) {
			res, err := runAnthropicTTFTStream(t, mode.passthrough, mode.toolGateway, func(w io.Writer) {
				_, _ = io.WriteString(w, "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_2\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"usage\":{\"input_tokens\":10}}}\n\n")
				_, _ = io.WriteString(w, "event: ping\ndata: {\"type\":\"ping\"}\n\n")
				time.Sleep(delay)
				_, _ = io.WriteString(w, "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"thinking\",\"thinking\":\"\"}}\n\n")
				_, _ = io.WriteString(w, "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"Let me think\"}}\n\n")
				_, _ = io.WriteString(w, "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n")
				_, _ = io.WriteString(w, "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":4}}\n\n")
				_, _ = io.WriteString(w, "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
			})
			require.NoError(t, err)
			require.NotNil(t, res)
			require.NotNil(t, res.firstTokenMs)
			require.GreaterOrEqual(t, *res.firstTokenMs, 100, "firstTokenMs must reflect delayed thinking_delta, not message_start/ping")
		})
	}
}

func TestAnthropicStreamingTTFT_ParameterlessToolUseRecordsAtContentBlockStart(t *testing.T) {
	const delay = 120 * time.Millisecond

	for _, passthrough := range []bool{true, false} {
		name := "native_forward"
		if passthrough {
			name = "passthrough"
		}
		t.Run(name, func(t *testing.T) {
			res, err := runAnthropicTTFTStream(t, passthrough, passthrough, func(w io.Writer) {
				_, _ = io.WriteString(w, "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_tool\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"usage\":{\"input_tokens\":12}}}\n\n")
				_, _ = io.WriteString(w, "event: ping\ndata: {\"type\":\"ping\"}\n\n")
				time.Sleep(delay)
				// Parameterless tool call: no content_block_delta is emitted.
				_, _ = io.WriteString(w, "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_01\",\"name\":\"get_time\",\"input\":{}}}\n\n")
				_, _ = io.WriteString(w, "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n")
				_, _ = io.WriteString(w, "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":8}}\n\n")
				_, _ = io.WriteString(w, "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
			})
			require.NoError(t, err)
			require.NotNil(t, res)
			require.NotNil(t, res.firstTokenMs, "parameterless tool_use must record firstTokenMs at content_block_start")
			require.GreaterOrEqual(t, *res.firstTokenMs, 100)
		})
	}
}

func TestAnthropicStreamingTTFT_ControlOnlyStreamLeavesFirstTokenNil(t *testing.T) {
	for _, passthrough := range []bool{true, false} {
		name := "native_forward"
		if passthrough {
			name = "passthrough"
		}
		t.Run(name, func(t *testing.T) {
			stream := strings.Join([]string{
				`event: message_start`,
				`data: {"type":"message_start","message":{"id":"msg_empty","type":"message","role":"assistant","content":[],"usage":{"input_tokens":5}}}`,
				"",
				`event: ping`,
				`data: {"type":"ping"}`,
				"",
				`event: message_delta`,
				`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":0}}`,
				"",
				`event: message_stop`,
				`data: {"type":"message_stop"}`,
				"",
				"",
			}, "\n")
			res, err := runAnthropicTTFTStream(t, passthrough, passthrough, func(w io.Writer) {
				_, _ = io.WriteString(w, stream)
			})
			require.NoError(t, err)
			require.NotNil(t, res)
			require.Nil(t, res.firstTokenMs, "stream without any content events must leave firstTokenMs nil")
			require.Equal(t, 5, res.usage.InputTokens)
		})
	}
}
