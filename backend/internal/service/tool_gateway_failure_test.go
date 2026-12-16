package service

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestCellCompatibilityAdaptersNeverDispatch(t *testing.T) {
	a := newAnthropicAPIKeyAccountForTest()
	a.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "test"}
	for _, kind := range []string{"chat", "responses"} {
		t.Run(kind, func(t *testing.T) {
			u := &anthropicHTTPUpstreamRecorder{err: errors.New("unexpected dispatch")}
			svc := &GatewayService{cfg: &config.Config{}, httpUpstream: u}
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest("POST", "/v1/"+kind, nil)
			var err error
			switch kind {
			case "chat":
				_, err = svc.ForwardAsChatCompletions(context.Background(), c, a, []byte(`{"model":"claude-sonnet-4.5","messages":[{"role":"user","content":"test"}]}`), nil)
			default:
				_, err = svc.ForwardAsResponses(context.Background(), c, a, []byte(`{"model":"claude-sonnet-4.5","input":"test"}`), nil)
			}
			require.ErrorIs(t, err, ErrCellUnavailable)
			require.Nil(t, u.lastReq)
		})
	}
}

func TestToolGatewayRefusesExpiredProxy(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/v1/messages", nil)
	a := newAnthropicAPIKeyAccountForTest()
	a.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "test"}
	id := int64(11)
	a.ProxyFallbackOriginID = &id
	a.ProxyID = nil
	u := &anthropicHTTPUpstreamRecorder{err: errors.New("unexpected dial")}
	svc := &GatewayService{cfg: &config.Config{}, httpUpstream: u}
	_, err := svc.Forward(context.Background(), c, a, &ParsedRequest{Body: NewRequestBodyRef([]byte(`{}`))})
	require.Error(t, err)
	require.Nil(t, u.lastReq, "must reject before network I/O")
}

func TestToolGatewayUnknownResponseIsTerminal(t *testing.T) {
	for _, tc := range []struct {
		name string
		resp *http.Response
		err  error
	}{{"lost response", nil, &url.Error{Op: "Post", URL: "https://node.example/v1/messages?tag=private-marker", Err: errors.New("connection reset by peer")}}, {"truncated JSON", &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"bad"`))}, nil}} {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest("POST", "/v1/messages?tag=private-marker", nil)
			a := newAnthropicAPIKeyAccountForTest()
			a.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "test"}
			svc := &GatewayService{cfg: &config.Config{}, httpUpstream: &anthropicHTTPUpstreamRecorder{resp: tc.resp, err: tc.err}}
			_, err := svc.Forward(context.Background(), c, a, &ParsedRequest{Body: NewRequestBodyRef([]byte(`{"model":"test"}`))})
			require.Error(t, err)
			var replay *UpstreamFailoverError
			require.False(t, errors.As(err, &replay), "Cell acceptance is unknown; the handler must not resend")
			require.NotContains(t, err.Error(), "private-marker")
			require.NotContains(t, c.GetString("ops_upstream_error_message"), "private-marker")
		})
	}
}

func TestToolGatewayBillsAbortedStreamAndMultiHopBillableUsage(t *testing.T) {
	t.Run("22_36_07 aborted SSE stream with agw-billable-usage comment bills partial usage and strips comment", func(t *testing.T) {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest("POST", "/v1/messages", nil)
		a := newAnthropicAPIKeyAccountForTest()
		a.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "cell-03"}

		sseBody := strings.Join([]string{
			`event: message_start`,
			`data: {"type":"message_start","message":{"id":"msg_abort","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":0,"output_tokens":0}}}`,
			``,
			`: agw-billable-usage {"input_tokens":4,"output_tokens":1115,"cache_read_input_tokens":0,"cache_creation_input_tokens":126686}`,
			``,
			`event: error`,
			`data: {"type":"error","error":{"type":"api_error","message":"turn_interrupted"}}`,
			``,
			``,
		}, "\n")
		resp := &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
			Body:       io.NopCloser(strings.NewReader(sseBody)),
		}
		svc := &GatewayService{cfg: &config.Config{}, httpUpstream: &anthropicHTTPUpstreamRecorder{resp: resp}}
		res, err := svc.Forward(context.Background(), c, a, &ParsedRequest{
			Model:  "claude-sonnet-5-5",
			Stream: true,
			Body:   NewRequestBodyRef([]byte(`{"model":"claude-sonnet-5-5","stream":true}`)),
		})
		require.Error(t, err)
		require.NotNil(t, res, "aborted Cell stream that emitted agw-billable-usage must return billable ForwardResult")
		require.Equal(t, 4, res.Usage.InputTokens)
		require.Equal(t, 1115, res.Usage.OutputTokens)
		require.Equal(t, 0, res.Usage.CacheReadInputTokens)
		require.Equal(t, 126686, res.Usage.CacheCreationInputTokens)
		require.NotContains(t, rec.Body.String(), "agw-billable-usage", "internal billing comment must not leak to client")
		require.True(t, c.GetBool(CellStreamErrorWrittenKey), "Cell SSE error must mark stream error already written")
	})

	t.Run("22_36_17 non-streaming JSON with X-AGW-Billable-Usage bills multi-hop sum while keeping single-hop context usage", func(t *testing.T) {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest("POST", "/v1/messages", nil)
		a := newAnthropicAPIKeyAccountForTest()
		a.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "cell-03"}

		jsonBody := `{"id":"msg_ok","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":4,"output_tokens":1327,"cache_read_input_tokens":128131,"cache_creation_input_tokens":32984}}`
		resp := &http.Response{
			StatusCode: http.StatusOK,
			Header: http.Header{
				"Content-Type":         []string{"application/json"},
				"X-Agw-Billable-Usage": []string{`{"input_tokens":8,"output_tokens":1911,"cache_read_input_tokens":255057,"cache_creation_input_tokens":33585}`},
			},
			Body: io.NopCloser(strings.NewReader(jsonBody)),
		}
		svc := &GatewayService{cfg: &config.Config{}, httpUpstream: &anthropicHTTPUpstreamRecorder{resp: resp}}
		res, err := svc.Forward(context.Background(), c, a, &ParsedRequest{
			Model:  "claude-sonnet-5-5",
			Stream: false,
			Body:   NewRequestBodyRef([]byte(`{"model":"claude-sonnet-5-5","stream":false}`)),
		})
		require.NoError(t, err)
		require.NotNil(t, res)
		require.Equal(t, 8, res.Usage.InputTokens)
		require.Equal(t, 1911, res.Usage.OutputTokens)
		require.Equal(t, 255057, res.Usage.CacheReadInputTokens)
		require.Equal(t, 33585, res.Usage.CacheCreationInputTokens)
		require.Empty(t, rec.Header().Get("X-Agw-Billable-Usage"), "internal billing header must not leak to client")
		require.Contains(t, rec.Body.String(), `"cache_read_input_tokens":128131`, "client context window usage must stay single-hop")
	})
}

func TestIsCellToollessSideRequest(t *testing.T) {
	require.True(t, isCellToollessSideRequest([]byte(`{"model":"claude-sonnet-5-5","tools":[],"messages":[{"role":"user","content":"Generate a short title"}]}`)))
	require.True(t, isCellToollessSideRequest([]byte(`{"model":"claude-sonnet-5-5","messages":[{"role":"user","content":"hi"},{"role":"assistant","content":"hello"},{"role":"user","content":"title"}]}`)))
	require.False(t, isCellToollessSideRequest([]byte(`{"model":"claude-sonnet-5-5","tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"read file"}]}`)))
	require.False(t, isCellToollessSideRequest([]byte(`{"model":"claude-sonnet-5-5","tools":[],"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"ok"}]}]}`)))
}

func TestToolGatewayBills1hCacheCreationFromAGWBillableUsage(t *testing.T) {
	t.Run("SSE agw-billable-usage comment preserves 1h cache_creation split and bills at 1h rate", func(t *testing.T) {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest("POST", "/v1/messages", nil)
		a := newAnthropicAPIKeyAccountForTest()
		a.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "cell-01"}

		sseBody := strings.Join([]string{
			`: agw-billable-usage {"input_tokens":4,"output_tokens":492,"cache_read_input_tokens":50724,"cache_creation_input_tokens":11554,"cache_creation":{"ephemeral_5m_input_tokens":0,"ephemeral_1h_input_tokens":11554}}`,
			``,
			`event: message_start`,
			`data: {"type":"message_start","message":{"id":"msg_1820","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":4,"output_tokens":492,"cache_read_input_tokens":50724,"cache_creation_input_tokens":11554,"cache_creation":{"ephemeral_5m_input_tokens":0,"ephemeral_1h_input_tokens":11554}}}}`,
			``,
			`event: message_delta`,
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"input_tokens":4,"output_tokens":492,"cache_read_input_tokens":50724,"cache_creation_input_tokens":11554,"cache_creation":{"ephemeral_5m_input_tokens":0,"ephemeral_1h_input_tokens":11554}}}`,
			``,
			`event: message_stop`,
			`data: {"type":"message_stop"}`,
			``,
			``,
		}, "\n")
		resp := &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
			Body:       io.NopCloser(strings.NewReader(sseBody)),
		}
		svc := &GatewayService{cfg: &config.Config{}, httpUpstream: &anthropicHTTPUpstreamRecorder{resp: resp}}
		res, err := svc.Forward(context.Background(), c, a, &ParsedRequest{
			Model:  "claude-sonnet-5-5",
			Stream: true,
			Body:   NewRequestBodyRef([]byte(`{"model":"claude-sonnet-5-5","stream":true}`)),
		})
		require.NoError(t, err)
		require.NotNil(t, res)
		require.Equal(t, 11554, res.Usage.CacheCreationInputTokens)
		require.Equal(t, 0, res.Usage.CacheCreation5mTokens)
		require.Equal(t, 11554, res.Usage.CacheCreation1hTokens)
		require.NotContains(t, rec.Body.String(), "agw-billable-usage")

		// Verify BillingService bills claude-sonnet-5-5 1h cache creation at $4.00/1M ($0.0562164 total, not 5m $0.0388854).
		pricingSvc := &PricingService{pricingData: map[string]*LiteLLMModelPricing{
			"claude-sonnet-5-5": {
				InputCostPerToken:                    2e-6,
				OutputCostPerToken:                   1e-5,
				CacheCreationInputTokenCost:          2.5e-6,
				CacheCreationInputTokenCostAbove1hr:  4e-6,
				CacheReadInputTokenCost:              1e-7,
			},
		}}
		billingSvc := NewBillingService(&config.Config{}, pricingSvc)
		cost, costErr := billingSvc.CalculateCost("claude-sonnet-5-5", UsageTokens{
			InputTokens:           res.Usage.InputTokens,
			OutputTokens:          res.Usage.OutputTokens,
			CacheCreationTokens:   res.Usage.CacheCreationInputTokens,
			CacheReadTokens:       res.Usage.CacheReadInputTokens,
			CacheCreation5mTokens: res.Usage.CacheCreation5mTokens,
			CacheCreation1hTokens: res.Usage.CacheCreation1hTokens,
		}, 1.0)
		require.NoError(t, costErr)
		require.InDelta(t, 0.0562164, cost.TotalCost, 1e-9)
	})

	t.Run("non-streaming header preserves 5m and 1h cache_creation split and rejects negative split", func(t *testing.T) {
		parsed := parseAGWBillableUsage(`{"input_tokens":4,"output_tokens":492,"cache_read_input_tokens":50724,"cache_creation_input_tokens":11554,"cache_creation":{"ephemeral_5m_input_tokens":554,"ephemeral_1h_input_tokens":11000}}`)
		require.NotNil(t, parsed)
		require.Equal(t, 554, parsed.CacheCreation5mTokens)
		require.Equal(t, 11000, parsed.CacheCreation1hTokens)

		require.Nil(t, parseAGWBillableUsage(`{"input_tokens":4,"output_tokens":1,"cache_creation_input_tokens":10,"cache_creation":{"ephemeral_1h_input_tokens":-1}}`))
	})
}

func TestToolGatewayCacheTTLOverrideAppliesToStreamNonStreamAndPartialUsage(t *testing.T) {
	const billableJSON = `{"input_tokens":4,"output_tokens":492,"cache_read_input_tokens":50724,"cache_creation_input_tokens":11554,"cache_creation":{"ephemeral_5m_input_tokens":554,"ephemeral_1h_input_tokens":11000}}`

	for _, tc := range []struct {
		name    string
		enabled bool
		target  string
		want5m  int
		want1h  int
	}{
		{"disabled keeps raw split", false, "", 554, 11000},
		{"override 5m merges 1h into 5m", true, "5m", 11554, 0},
		{"override 1h merges 5m into 1h", true, "1h", 0, 11554},
	} {
		t.Run("stream_sse/"+tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest("POST", "/v1/messages", nil)
			a := newAnthropicAPIKeyAccountForTest()
			a.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "cell-01", "cache_ttl_override_enabled": tc.enabled, "cache_ttl_override_target": tc.target}

			sseBody := strings.Join([]string{
				`: agw-billable-usage ` + billableJSON,
				``,
				`event: message_start`,
				`data: {"type":"message_start","message":{"id":"msg_s","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":4,"output_tokens":492,"cache_read_input_tokens":50724,"cache_creation_input_tokens":11554}}}`,
				``,
				`event: message_delta`,
				`data: {"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":492}}`,
				``,
				`event: message_stop`,
				`data: {"type":"message_stop"}`,
				``,
				``,
			}, "\n")
			svc := &GatewayService{cfg: &config.Config{}, httpUpstream: &anthropicHTTPUpstreamRecorder{resp: &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       io.NopCloser(strings.NewReader(sseBody)),
			}}}
			res, err := svc.Forward(context.Background(), c, a, &ParsedRequest{Model: "claude-sonnet-5-5", Stream: true, Body: NewRequestBodyRef([]byte(`{"model":"claude-sonnet-5-5","stream":true}`))})
			require.NoError(t, err)
			require.NotNil(t, res)
			require.Equal(t, tc.want5m, res.Usage.CacheCreation5mTokens)
			require.Equal(t, tc.want1h, res.Usage.CacheCreation1hTokens)
		})

		t.Run("nonstream_header/"+tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest("POST", "/v1/messages", nil)
			a := newAnthropicAPIKeyAccountForTest()
			a.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "cell-01", "cache_ttl_override_enabled": tc.enabled, "cache_ttl_override_target": tc.target}

			svc := &GatewayService{cfg: &config.Config{}, httpUpstream: &anthropicHTTPUpstreamRecorder{resp: &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/json"}, "X-Agw-Billable-Usage": []string{billableJSON}},
				Body:       io.NopCloser(strings.NewReader(`{"id":"msg_ns","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":4,"output_tokens":492,"cache_read_input_tokens":50724,"cache_creation_input_tokens":11554}}`)),
			}}}
			res, err := svc.Forward(context.Background(), c, a, &ParsedRequest{Model: "claude-sonnet-5-5", Stream: false, Body: NewRequestBodyRef([]byte(`{"model":"claude-sonnet-5-5","stream":false}`))})
			require.NoError(t, err)
			require.NotNil(t, res)
			require.Equal(t, tc.want5m, res.Usage.CacheCreation5mTokens)
			require.Equal(t, tc.want1h, res.Usage.CacheCreation1hTokens)
		})

		t.Run("non2xx_partial/"+tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest("POST", "/v1/messages", nil)
			a := newAnthropicAPIKeyAccountForTest()
			a.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "cell-01", "cache_ttl_override_enabled": tc.enabled, "cache_ttl_override_target": tc.target}

			svc := &GatewayService{cfg: &config.Config{}, httpUpstream: &anthropicHTTPUpstreamRecorder{resp: &http.Response{
				StatusCode: http.StatusConflict,
				Header:     http.Header{"Content-Type": []string{"application/json"}, "X-Agw-Billable-Usage": []string{billableJSON}},
				Body:       io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"invalid_request_error","message":"turn_interrupted"}}`)),
			}}}
			res, err := svc.Forward(context.Background(), c, a, &ParsedRequest{Model: "claude-sonnet-5-5", Stream: false, Body: NewRequestBodyRef([]byte(`{"model":"claude-sonnet-5-5","stream":false}`))})
			require.ErrorIs(t, err, ErrCellResponseWritten)
			require.NotNil(t, res)
			require.Equal(t, tc.want5m, res.Usage.CacheCreation5mTokens)
			require.Equal(t, tc.want1h, res.Usage.CacheCreation1hTokens)
		})

		t.Run("aborted_stream_partial/"+tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest("POST", "/v1/messages", nil)
			a := newAnthropicAPIKeyAccountForTest()
			a.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "cell-01", "cache_ttl_override_enabled": tc.enabled, "cache_ttl_override_target": tc.target}

			sseBody := strings.Join([]string{
				`event: message_start`,
				`data: {"type":"message_start","message":{"id":"msg_abort","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":0,"output_tokens":0}}}`,
				``,
				`: agw-billable-usage ` + billableJSON,
				``,
				`event: error`,
				`data: {"type":"error","error":{"type":"api_error","message":"turn_interrupted"}}`,
				``,
				``,
			}, "\n")
			svc := &GatewayService{cfg: &config.Config{}, httpUpstream: &anthropicHTTPUpstreamRecorder{resp: &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       io.NopCloser(strings.NewReader(sseBody)),
			}}}
			res, err := svc.Forward(context.Background(), c, a, &ParsedRequest{Model: "claude-sonnet-5-5", Stream: true, Body: NewRequestBodyRef([]byte(`{"model":"claude-sonnet-5-5","stream":true}`))})
			require.Error(t, err)
			require.NotNil(t, res)
			require.Equal(t, tc.want5m, res.Usage.CacheCreation5mTokens)
			require.Equal(t, tc.want1h, res.Usage.CacheCreation1hTokens)
		})
	}
}
