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
