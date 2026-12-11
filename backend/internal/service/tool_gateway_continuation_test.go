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

	t.Run("HTTP/2 client must not receive Connection: keep-alive", func(t *testing.T) {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		req := httptest.NewRequest("POST", "/v1/messages", nil)
		req.Proto = "HTTP/2.0"
		req.ProtoMajor = 2
		req.ProtoMinor = 0
		c.Request = req

		a := newAnthropicAPIKeyAccountForTest()
		a.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "cell-03"}
		resp := &http.Response{
			StatusCode: http.StatusOK,
			Header: http.Header{
				"Content-Type": []string{"text/event-stream"},
				"Connection":   []string{"keep-alive"},
			},
			Body: io.NopCloser(strings.NewReader(sseBody)),
		}
		svc := &GatewayService{cfg: &config.Config{}, httpUpstream: &anthropicHTTPUpstreamRecorder{resp: resp}}
		_, err := svc.Forward(context.Background(), c, a, &ParsedRequest{
			Model:  "claude-sonnet-5-5",
			Stream: true,
			Body:   NewRequestBodyRef([]byte(`{"model":"claude-sonnet-5-5","stream":true}`)),
		})
		require.NoError(t, err)
		require.Empty(t, rec.Header().Get("Connection"), "RFC 9113 §8.2.2 forbids hop-by-hop Connection header on HTTP/2 responses")
	})

	t.Run("HTTP/1.1 client still receives Connection: keep-alive", func(t *testing.T) {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		req := httptest.NewRequest("POST", "/v1/messages", nil)
		req.Proto = "HTTP/1.1"
		req.ProtoMajor = 1
		req.ProtoMinor = 1
		c.Request = req

		a := newAnthropicAPIKeyAccountForTest()
		a.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "cell-03"}
		resp := &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
			Body:       io.NopCloser(strings.NewReader(sseBody)),
		}
		svc := &GatewayService{cfg: &config.Config{}, httpUpstream: &anthropicHTTPUpstreamRecorder{resp: resp}}
		_, err := svc.Forward(context.Background(), c, a, &ParsedRequest{
			Model:  "claude-sonnet-5-5",
			Stream: true,
			Body:   NewRequestBodyRef([]byte(`{"model":"claude-sonnet-5-5","stream":true}`)),
		})
		require.NoError(t, err)
		require.Equal(t, "keep-alive", rec.Header().Get("Connection"))
	})
}

type boundCellAccountRepoStub struct {
	AccountRepository
	acct *Account
}

func (r boundCellAccountRepoStub) GetByID(_ context.Context, id int64) (*Account, error) {
	if r.acct != nil && r.acct.ID == id {
		return r.acct, nil
	}
	return nil, ErrAccountNotFound
}

type boundCellPinStoreStub struct {
	CellPinStore
	begins   int
	finished []bool
	waits    int
	retained int
}

func (s *boundCellPinStoreStub) Begin(_ context.Context, _ *CellPost, _ bool) error {
	s.begins++
	return nil
}

func (s *boundCellPinStoreStub) Wake(_ context.Context, _ int64) error { return nil }

func (s *boundCellPinStoreStub) Accept(context.Context, CellPost) error { return nil }

func (s *boundCellPinStoreStub) Finish(_ context.Context, _ CellPost, rejected bool) error {
	s.finished = append(s.finished, rejected)
	return nil
}

func (s *boundCellPinStoreStub) ToolWait(context.Context, CellPost) error {
	s.waits++
	return nil
}

func (s *boundCellPinStoreStub) Retain(context.Context, CellPost) error {
	s.retained++
	return nil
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
	acct := newAnthropicAPIKeyAccountForTest()
	acct.ID = 911
	acct.Status = StatusActive
	acct.Schedulable = true
	acct.Concurrency = 4
	acct.Credentials = map[string]any{"api_key": "dummy-cell-key", "base_url": "https://node.example:8443"}
	acct.Extra = map[string]any{
		"tool_gateway_mode": true,
		"cell_id":           "cell-03",
		"sync_reason":       "gateway_unready",
		"node_schedulable":  false,
	}
	acct.AccountGroups = []AccountGroup{{AccountID: 911, GroupID: 910}}

	pins := &boundCellPinStoreStub{}
	svc := &GatewayService{
		cfg:                &config.Config{},
		accountRepo:        boundCellAccountRepoStub{acct: acct},
		concurrencyService: NewConcurrencyService(boundCellConcurrencyStub{}),
		cellPins:           pins,
	}
	key := CellSessionKey{Group: 910, User: 1, ID: "sess-active"}

	// ToolResult continuation on an active bound run must pass through
	// to the Cell's own continuation fence instead of failing with 503 at Sub2API.
	route, err := svc.boundCell(context.Background(), CellPost{Key: key, Model: "claude-sonnet-5-5", Continuation: true, ToolResult: true}, 911)
	require.NoError(t, err, "bound tool_result continuation must not be rejected with 503 on transient gateway_unready")
	require.NotNil(t, route)
	require.Equal(t, 1, pins.begins)
	route.Selection.ReleaseFunc()

	// Ordinary continuation without tool_result and non-continuation on an unschedulable Cell must still be rejected.
	_, err = svc.boundCell(context.Background(), CellPost{Key: key, Model: "claude-sonnet-5-5", Continuation: true}, 911)
	require.ErrorIs(t, err, ErrCellUnavailable)
	_, err = svc.boundCell(context.Background(), CellPost{Key: key, Model: "claude-sonnet-5-5"}, 911)
	require.ErrorIs(t, err, ErrCellUnavailable)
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
			acct := newAnthropicAPIKeyAccountForTest()
			acct.ID = 911
			acct.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "cell-03"}
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest("POST", "/v1/messages", nil)
			c.Request.Header.Set(claudeCodeSessionHeader, "side-session")
			if tc.fresh {
				c.Request.Header.Set("X-AGW-Branch", "branch")
			}
			pins := &boundCellPinStoreStub{}
			svc := &GatewayService{cfg: &config.Config{}, cellPins: pins, httpUpstream: &anthropicHTTPUpstreamRecorder{resp: &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"type":"message","stop_reason":"` + tc.stopReason + `","usage":{"input_tokens":2,"output_tokens":1}}`)),
			}}}
			p := &ParsedRequest{
				Model: "claude-sonnet-5-5",
				Body:  NewRequestBodyRef([]byte(`{"tools":[],"messages":[{"role":"user","content":"hi"},{"role":"assistant","content":"hello"},{"role":"user","content":"title?"}]}`)),
				CellRoute: &CellRoute{post: CellPost{
					Key: CellSessionKey{ID: "side-session"}, Account: acct.ID, Target: cellTarget(acct), New: tc.fresh, SideRequest: tc.fresh,
				}},
			}
			_, err := svc.Forward(ctx, c, acct, p)
			require.NoError(t, err)
			if tc.fresh {
				require.Equal(t, []bool{false}, pins.finished)
				require.Zero(t, pins.waits)
			} else {
				require.Empty(t, pins.finished)
				require.Zero(t, pins.waits)
				require.Equal(t, 1, pins.retained)
			}
		})
	}
}
