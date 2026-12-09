//go:build unit

package service

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type holdLifecyclePinStub struct {
	CellPinStore
	accepted int
	finished []bool
	retained int
	waits    int
}

func (s *holdLifecyclePinStub) Accept(context.Context, CellPost) error {
	s.accepted++
	return nil
}

func (s *holdLifecyclePinStub) Finish(_ context.Context, _ CellPost, rejected bool) error {
	s.finished = append(s.finished, rejected)
	return nil
}

func (s *holdLifecyclePinStub) Retain(context.Context, CellPost) error {
	s.retained++
	return nil
}

func (s *holdLifecyclePinStub) ToolWait(context.Context, CellPost) error {
	s.waits++
	return nil
}

func TestToolGatewayHoldLifecycleOnErrorsAndAbortedStreams(t *testing.T) {
	const (
		mainBody      = `{"model":"claude-sonnet-5-5","stream":true,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hi"}]}`
		sideBody      = `{"model":"claude-sonnet-5-5","stream":true,"tools":[],"messages":[{"role":"user","content":"summarize"}]}`
		webSearchBody = `{"model":"claude-sonnet-5","stream":true,"tools":[{"type":"web_search_20250305","name":"web_search"}],"tool_choice":{"type":"tool","name":"web_search"},"messages":[{"role":"user","content":[{"type":"text","text":"search"}]}]}`
		abortedSSE    = "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_err\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude-sonnet-5-5\",\"content\":[],\"stop_reason\":null,\"stop_sequence\":null,\"usage\":{\"input_tokens\":0,\"output_tokens\":0}}}\n\nevent: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"api_error\",\"message\":\"turn_interrupted\"}}\n\n"
	)

	type wantCalls struct {
		accepted int
		finished []bool
		retained int
		waits    int
	}

	cases := []struct {
		name     string
		fresh    bool
		side     bool
		headers  map[string]string
		body     string
		status   int
		respHdr  http.Header
		respBody string
		stream   bool
		wantErr  bool
		want     wantCalls
	}{
		{
			name:     "stateless side request releases hold after 2xx SSE error",
			fresh:    true,
			side:     true,
			body:     sideBody,
			status:   http.StatusOK,
			respHdr:  http.Header{"Content-Type": {"text/event-stream"}},
			respBody: abortedSSE,
			stream:   true,
			wantErr:  true,
			want:     wantCalls{accepted: 1, finished: []bool{false}},
		},
		{
			name:     "stateless side request releases hold after accepted non-2xx error",
			fresh:    true,
			side:     true,
			body:     sideBody,
			status:   http.StatusConflict,
			respHdr:  http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"accepted"}},
			respBody: `{"type":"error","error":{"type":"invalid_request_error","message":"turn_interrupted"}}`,
			wantErr:  true,
			want:     wantCalls{accepted: 1, finished: []bool{false}},
		},
		{
			name:     "bound auxiliary non-2xx accepted error retains parent hold without leaking post",
			fresh:    false,
			headers:  map[string]string{"X-Claude-Code-Request-Class": "auxiliary"},
			body:     webSearchBody,
			status:   http.StatusConflict,
			respHdr:  http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"accepted"}},
			respBody: `{"type":"error","error":{"type":"invalid_request_error","message":"turn_interrupted"}}`,
			wantErr:  true,
			want:     wantCalls{accepted: 1, retained: 1},
		},
		{
			name:     "bound subagent SSE error retains parent hold without leaking post",
			fresh:    false,
			headers:  map[string]string{"X-Claude-Code-Agent-Id": "agent-1"},
			body:     mainBody,
			status:   http.StatusOK,
			respHdr:  http.Header{"Content-Type": {"text/event-stream"}},
			respBody: abortedSSE,
			stream:   true,
			wantErr:  true,
			want:     wantCalls{accepted: 1, retained: 1},
		},
		{
			name:     "bound main turn SSE error releases hold cleanly",
			fresh:    false,
			body:     mainBody,
			status:   http.StatusOK,
			respHdr:  http.Header{"Content-Type": {"text/event-stream"}},
			respBody: abortedSSE,
			stream:   true,
			wantErr:  true,
			want:     wantCalls{accepted: 1, finished: []bool{false}},
		},
		{
			name:     "main turn non-2xx with unknown outcome preserves hold on hot path",
			fresh:    true,
			body:     mainBody,
			status:   http.StatusServiceUnavailable,
			respHdr:  http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"unknown"}},
			respBody: `{"type":"error","error":{"type":"api_error","message":"commit_unknown"}}`,
			wantErr:  true,
			want:     wantCalls{},
		},
		{
			name:     "main turn non-2xx with accepted outcome preserves hold on hot path",
			fresh:    true,
			body:     mainBody,
			status:   http.StatusTooManyRequests,
			respHdr:  http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"accepted"}},
			respBody: `{"type":"error","error":{"type":"rate_limit_error","message":"limited"}}`,
			wantErr:  true,
			want:     wantCalls{accepted: 1},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			acct := newAnthropicAPIKeyAccountForTest()
			acct.ID = 911
			acct.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "cell-02"}

			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
			c.Request.Header.Set(claudeCodeSessionHeader, "hold-leak-session")
			for k, v := range tc.headers {
				c.Request.Header.Set(k, v)
			}

			hdr := make(http.Header)
			for k, vals := range tc.respHdr {
				for _, v := range vals {
					hdr.Add(k, v)
				}
			}
			pins := &holdLifecyclePinStub{}
			svc := &GatewayService{
				cfg:      &config.Config{},
				cellPins: pins,
				httpUpstream: &anthropicHTTPUpstreamRecorder{resp: &http.Response{
					StatusCode: tc.status,
					Header:     hdr,
					Body:       io.NopCloser(strings.NewReader(tc.respBody)),
				}},
			}
			p := &ParsedRequest{
				Model:  "claude-sonnet-5-5",
				Stream: tc.stream,
				Body:   NewRequestBodyRef([]byte(tc.body)),
				CellRoute: &CellRoute{post: CellPost{
					Key:         CellSessionKey{Group: 2, User: 2, ID: "hold-leak-session"},
					Account:     acct.ID,
					Target:      cellTarget(acct),
					New:         tc.fresh,
					SideRequest: tc.side,
				}},
			}
			_, err := svc.Forward(context.Background(), c, acct, p)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.want.accepted, pins.accepted)
			require.Equal(t, tc.want.finished, pins.finished)
			require.Equal(t, tc.want.retained, pins.retained)
			require.Equal(t, tc.want.waits, pins.waits)
		})
	}
}
