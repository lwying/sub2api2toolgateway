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

func TestToolGatewayHTTP2SSENeverEmitsHopByHopConnectionHeader(t *testing.T) {
	sseBody := strings.Join([]string{
		`event: message_start`,
		`data: {"type":"message_start","message":{"id":"msg_h2","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":10,"output_tokens":0}}}`,
		``,
		`event: message_delta`,
		`data: {"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":5}}`,
		``,
		`event: message_stop`,
		`data: {"type":"message_stop"}`,
		``,
		``,
	}, "\n")

	reqBody := []byte(`{"model":"claude-sonnet-5-5","stream":true,"messages":[{"role":"user","content":"hello"}]}`)

	t.Run("HTTP/2 client must not receive Connection: keep-alive", func(t *testing.T) {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		req := httptest.NewRequest("POST", "/v1/messages", nil)
		req.Proto = "HTTP/2.0"
		req.ProtoMajor = 2
		req.ProtoMinor = 0
		req.Header.Set(claudeCodeSessionHeader, "sess-h2")
		c.Request = req

		a := newAnthropicAPIKeyAccountForTest()
		a.Schedulable = true
		a.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "cell-03", "auth_mode": "env"}
		resp := &http.Response{
			StatusCode: http.StatusOK,
			Header: http.Header{
				"Content-Type": []string{"text/event-stream"},
				"Connection":   []string{"keep-alive"},
			},
			Body: io.NopCloser(strings.NewReader(sseBody)),
		}
		ledger := newServiceTestMemLedger(t, nil, a)
		svc := &GatewayService{cfg: &config.Config{}, httpUpstream: &anthropicHTTPUpstreamRecorder{resp: resp}}
		wireServiceTestTurnstile(svc, ledger, a)

		handled, _, _, err := runServiceTurnstile(context.Background(), svc, c, nil, reqBody, "claude-sonnet-5-5", true, false, 0)
		require.True(t, handled)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, rec.Code)
		require.Empty(t, rec.Header().Get("Connection"), "RFC 9113 §8.2.2 forbids hop-by-hop Connection header on HTTP/2 responses")
	})

	t.Run("HTTP/1.1 client still receives Connection: keep-alive", func(t *testing.T) {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		req := httptest.NewRequest("POST", "/v1/messages", nil)
		req.Proto = "HTTP/1.1"
		req.ProtoMajor = 1
		req.ProtoMinor = 1
		req.Header.Set(claudeCodeSessionHeader, "sess-h1")
		c.Request = req

		a := newAnthropicAPIKeyAccountForTest()
		a.Schedulable = true
		a.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "cell-03", "auth_mode": "env"}
		resp := &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
			Body:       io.NopCloser(strings.NewReader(sseBody)),
		}
		ledger := newServiceTestMemLedger(t, nil, a)
		svc := &GatewayService{cfg: &config.Config{}, httpUpstream: &anthropicHTTPUpstreamRecorder{resp: resp}}
		wireServiceTestTurnstile(svc, ledger, a)

		handled, _, _, err := runServiceTurnstile(context.Background(), svc, c, nil, reqBody, "claude-sonnet-5-5", true, false, 0)
		require.True(t, handled)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, "keep-alive", rec.Header().Get("Connection"))
	})
}

type boundCellConcurrencyStub struct {
	ConcurrencyCache
}

func (boundCellConcurrencyStub) AcquireAccountSlot(_ context.Context, _ int64, _ int, _ string) (bool, error) {
	return true, nil
}
func (boundCellConcurrencyStub) ReleaseAccountSlot(_ context.Context, _ int64, _ string) error {
	return nil
}

func TestBoundCellAllowsContinuationDuringTransientGatewayUnready(t *testing.T) {
	const groupID int64 = 910
	acct := newAnthropicAPIKeyAccountForTest()
	acct.ID = 911
	acct.Status = StatusActive
	acct.Schedulable = true
	acct.Concurrency = 4
	acct.Credentials = map[string]any{"api_key": "dummy-cell-key", "base_url": "https://node.example:8443"}
	acct.Extra = map[string]any{
		"tool_gateway_mode": true,
		"cell_id":           "cell-03",
		"auth_mode":         "env",
		"sync_reason":       "gateway_unready",
		"node_schedulable":  false,
	}
	acct.AccountGroups = []AccountGroup{{AccountID: 911, GroupID: groupID}}

	ledger := newServiceTestMemLedger(t, &Group{ID: groupID, Platform: PlatformAnthropic}, acct)
	ledger.SeedActiveParentHold(groupID, 1, "sess-active", 911, true)

	okResp := func() *http.Response {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"accepted"}},
			Body:       io.NopCloser(strings.NewReader(`{"type":"message","stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)),
		}
	}
	upstream := &anthropicHTTPUpstreamRecorder{resp: okResp()}
	svc := &GatewayService{
		cfg:                &config.Config{},
		concurrencyService: NewConcurrencyService(boundCellConcurrencyStub{}),
		httpUpstream:       upstream,
	}
	wireServiceTestTurnstile(svc, ledger, acct)
	key := &APIKey{ID: 1, UserID: 1, GroupID: new(groupID)}

	// 1. ToolResult continuation on an active bound run must pass through to the Cell's own continuation fence instead of failing with 503.
	toolResultBody := []byte(`{"model":"claude-sonnet-5-5","messages":[{"role":"user","content":"hi"},{"role":"assistant","content":[{"type":"tool_use","id":"tu_1","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu_1","content":"ok"}]}]}`)
	rec1 := httptest.NewRecorder()
	c1, _ := gin.CreateTestContext(rec1)
	c1.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	c1.Request.Header.Set(claudeCodeSessionHeader, "sess-active")
	handled, _, _, err := runServiceTurnstile(context.Background(), svc, c1, key, toolResultBody, "claude-sonnet-5-5", false, false, 0)
	require.True(t, handled)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, rec1.Code, "bound tool_result continuation must not be rejected with 503 on transient gateway_unready")

	// 2. Ordinary continuation without tool_result and non-continuation on an unschedulable Cell must still be rejected with 503.
	contNoToolBody := []byte(`{"model":"claude-sonnet-5-5","messages":[{"role":"user","content":"hi"},{"role":"assistant","content":"ok"},{"role":"user","content":"next"}]}`)
	rec2 := httptest.NewRecorder()
	c2, _ := gin.CreateTestContext(rec2)
	c2.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	c2.Request.Header.Set(claudeCodeSessionHeader, "sess-active")
	handled, _, _, _ = runServiceTurnstile(context.Background(), svc, c2, key, contNoToolBody, "claude-sonnet-5-5", false, false, 0)
	require.True(t, handled)
	require.Equal(t, http.StatusServiceUnavailable, rec2.Code)

	freshBody := []byte(`{"model":"claude-sonnet-5-5","messages":[{"role":"user","content":"brand new"}]}`)
	rec3 := httptest.NewRecorder()
	c3, _ := gin.CreateTestContext(rec3)
	c3.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	c3.Request.Header.Set(claudeCodeSessionHeader, "sess-fresh-unready")
	handled, _, _, _ = runServiceTurnstile(context.Background(), svc, c3, key, freshBody, "claude-sonnet-5-5", false, false, 0)
	require.True(t, handled)
	require.Equal(t, http.StatusServiceUnavailable, rec3.Code)
}

func TestToolGatewaySideRequestHoldLifecycle(t *testing.T) {
	for _, tc := range []struct {
		name       string
		fresh      bool
		stopReason string
	}{
		{"bound side request", false, "end_turn"},
		{"fresh side request with branch header", true, "end_turn"},
		{"fresh side request without terminal reason", true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			const groupID int64 = 910
			acct := newAnthropicAPIKeyAccountForTest()
			acct.ID = 911
			acct.Schedulable = true
			acct.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "cell-03", "auth_mode": "env"}
			acct.AccountGroups = []AccountGroup{{AccountID: 911, GroupID: groupID}}

			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest("POST", "/v1/messages", nil)
			c.Request.Header.Set(claudeCodeSessionHeader, "side-session")
			if tc.fresh {
				c.Request.Header.Set("X-AGW-Branch", "branch")
			}

			ledger := newServiceTestMemLedger(t, &Group{ID: groupID, Platform: PlatformAnthropic}, acct)
			if !tc.fresh {
				ledger.SeedActiveParentHold(groupID, 1, "side-session", acct.ID, false)
			}
			upstream := &anthropicHTTPUpstreamRecorder{resp: &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"type":"message","stop_reason":"` + tc.stopReason + `","usage":{"input_tokens":2,"output_tokens":1}}`)),
			}}
			svc := &GatewayService{cfg: &config.Config{}, httpUpstream: upstream}
			wireServiceTestTurnstile(svc, ledger, acct)

			body := []byte(`{"tools":[],"messages":[{"role":"user","content":"hi"},{"role":"assistant","content":"hello"},{"role":"user","content":"title?"}]}`)
			handled, _, _, err := runServiceTurnstile(ctx, svc, c, &APIKey{ID: 1, UserID: 1, GroupID: new(groupID)}, body, "claude-sonnet-5-5", false, false, 0)
			require.True(t, handled)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, rec.Code)
			if tc.fresh {
				require.Equal(t, "branch", upstream.lastReq.Header.Get("X-AGW-Branch"))
				require.Zero(t, ledger.TotalActiveHolds())
				require.Zero(t, ledger.TotalActivePosts())
				require.Zero(t, ledger.TotalBindings())
			} else {
				require.Equal(t, 1, ledger.TotalActiveHolds())
				require.Zero(t, ledger.TotalActivePosts())
			}
		})
	}
}
