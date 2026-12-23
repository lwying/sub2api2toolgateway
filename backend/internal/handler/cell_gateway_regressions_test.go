//go:build unit

package handler

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestToolGatewayForwardsRetryControlHeadersOnCellJSONErrors(t *testing.T) {
	t.Run("permanent 409 preserves X-Should-Retry false", func(t *testing.T) {
		const payload = `{"type":"error","error":{"type":"invalid_request_error","message":"turn_interrupted"}}`
		f := cellGateway(t, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusConflict,
				Header: http.Header{
					"Content-Type":         {"application/json"},
					"X-Agw-Operation-Id":   {"op-409"},
					"X-Should-Retry":       {"false"},
					"X-Agw-Billable-Usage": {`{"input_tokens":1,"output_tokens":0}`},
				},
				Body: io.NopCloser(strings.NewReader(payload)),
			}, nil
		})
		w := f.post("/v1/messages", cellRequest)
		require.Equal(t, http.StatusConflict, w.Code)
		require.JSONEq(t, `{"type":"error","error":{"type":"conflict_error","message":"turn_interrupted"}}`, w.Body.String())
		require.Equal(t, "false", w.Header().Get("X-Should-Retry"))
		require.Empty(t, w.Header().Get("X-AGW-Operation-Id"))
		require.Equal(t, "req_op-409", w.Header().Get("x-request-id"))
		require.Empty(t, w.Header().Get("X-Agw-Billable-Usage"))
	})

	t.Run("503 count_tokens preserves Retry-After and X-Should-Retry", func(t *testing.T) {
		const payload = `{"type":"error","error":{"type":"api_error","message":"runtime_unavailable"}}`
		f := cellGateway(t, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Header: http.Header{
					"Content-Type":   {"application/json"},
					"Retry-After":    {"7"},
					"X-Should-Retry": {"true"},
				},
				Body: io.NopCloser(strings.NewReader(payload)),
			}, nil
		})
		f.account.Extra["auth_mode"] = "env"
		w := f.post("/v1/messages/count_tokens", cellRequest)
		require.Equal(t, http.StatusServiceUnavailable, w.Code)
		require.Contains(t, w.Body.String(), "Service temporarily unavailable")
		require.NotContains(t, w.Body.String(), "runtime_unavailable")
		require.Equal(t, "7", w.Header().Get("Retry-After"))
		require.Equal(t, "true", w.Header().Get("X-Should-Retry"))
	})
}

func TestCellRouterRoutesHeaderlessStatelessSideRequestsAndFailsClosedOtherwise(t *testing.T) {
	const singleTitleGen = `{"model":"claude-haiku-4-5-20251001","max_tokens":64,"messages":[{"role":"user","content":"Generate a short title"}]}`
	const multiTurnSide = `{"model":"claude-sonnet-5-5","max_tokens":64,"tools":[],"messages":[{"role":"user","content":"hi"},{"role":"assistant","content":"hello"},{"role":"user","content":"suggest a title"}]}`
	const declaredTools = `{"model":"claude-sonnet-5-5","max_tokens":64,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hi"}]}`
	const toolBlocks = `{"model":"claude-sonnet-5-5","max_tokens":64,"tools":[],"messages":[{"role":"user","content":"hi"},{"role":"assistant","content":[{"type":"tool_use","id":"t1","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"ok"}]}]}`
	const assistantOnly = `{"model":"claude-sonnet-5-5","max_tokens":64,"messages":[{"role":"assistant","content":"prior"}]}`

	cases := []struct {
		name       string
		path       string
		body       string
		sessionHdr []string // nil = header absent
		wantStatus int
	}{
		{"headerless single-user title-gen", "/v1/messages", singleTitleGen, nil, http.StatusOK},
		{"headerless multi-turn toolless side", "/v1/messages", multiTurnSide, nil, http.StatusOK},
		{"explicit empty session header rejected", "/v1/messages", singleTitleGen, []string{""}, http.StatusBadRequest},
		{"duplicate session headers rejected", "/v1/messages", singleTitleGen, []string{"a", "b"}, http.StatusBadRequest},
		{"headerless declared tools rejected", "/v1/messages", declaredTools, nil, http.StatusBadRequest},
		{"headerless tool blocks rejected", "/v1/messages", toolBlocks, nil, http.StatusBadRequest},
		{"headerless assistant-only rejected", "/v1/messages", assistantOnly, nil, http.StatusBadRequest},
		{"headerless count_tokens rejected", "/v1/messages/count_tokens", singleTitleGen, nil, http.StatusBadRequest},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			var forwardedSessionID string
			f := cellGateway(t, func(r *http.Request) (*http.Response, error) {
				calls++
				forwardedSessionID = r.Header.Get("X-Claude-Code-Session-Id")
				require.Len(t, r.Header.Values("X-Claude-Code-Session-Id"), 1)
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"type":"message","stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)),
				}, nil
			})

			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
			c.Request.Header = http.Header{"Content-Type": {"application/json"}}
			if tc.sessionHdr != nil {
				c.Request.Header["X-Claude-Code-Session-Id"] = tc.sessionHdr
			}
			c.Set(string(middleware.ContextKeyAPIKey), f.key)
			c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 1})
			if strings.HasPrefix(tc.path, "/v1/messages/count_tokens") {
				f.handler.CountTokens(c)
			} else {
				f.handler.Messages(c)
			}

			require.Equal(t, tc.wantStatus, w.Code, w.Body.String())
			if tc.wantStatus == http.StatusOK {
				require.Equal(t, 1, calls)
				require.True(t, strings.HasPrefix(forwardedSessionID, "agw-side-"), "expected synthetic session id, got %q", forwardedSessionID)
				require.Zero(t, f.ledger.TotalBindings())
				require.Zero(t, f.ledger.TotalActiveHolds())
				require.Zero(t, f.ledger.TotalActivePosts())
			} else {
				require.Zero(t, calls)
				require.Contains(t, w.Body.String(), "invalid_request_error")
			}
		})
	}
}

type provisionalThenBoundLedger struct {
	*cellgateway.MemCellLedgerAdapter
	busyRemaining atomic.Int32
	resolvedID    int64
}

func (p *provisionalThenBoundLedger) LookupSession(ctx context.Context, key cellgateway.SessionKey) (int64, error) {
	if p.busyRemaining.Add(-1) >= 0 {
		return 0, cellgateway.ErrCellBusy
	}
	if p.resolvedID > 0 {
		p.SeedSessionBinding(key.Group, key.User, key.ID, p.resolvedID)
	}
	return p.MemCellLedgerAdapter.LookupSession(ctx, key)
}

func TestCellRouterCountTokensWaitsForSameSessionProvisionalHold(t *testing.T) {
	t.Run("waits for provisional hold to bind then forwards count_tokens", func(t *testing.T) {
		calls := 0
		f := cellGateway(t, func(r *http.Request) (*http.Response, error) {
			calls++
			require.Equal(t, "/v1/messages/count_tokens", r.URL.Path)
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"input_tokens":42}`)),
			}, nil
		})
		wrapped := &provisionalThenBoundLedger{MemCellLedgerAdapter: f.ledger, resolvedID: 911}
		wrapped.busyRemaining.Store(2)
		f.handler.gatewayService.SetCellLedger(wrapped)
		f.handler.SetCellGateway(cellgateway.New(f.handler.cfg, wrapped, nil))

		w := f.post("/v1/messages/count_tokens", cellRequest)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, 1, calls)
		require.Equal(t, `{"input_tokens":42}`, w.Body.String())
	})

	t.Run("provisional hold clears without binding still refuses continuation history", func(t *testing.T) {
		calls := 0
		f := cellGateway(t, func(*http.Request) (*http.Response, error) {
			calls++
			return nil, nil
		})
		wrapped := &provisionalThenBoundLedger{MemCellLedgerAdapter: f.ledger, resolvedID: 0}
		wrapped.busyRemaining.Store(1)
		f.handler.gatewayService.SetCellLedger(wrapped)
		f.handler.SetCellGateway(cellgateway.New(f.handler.cfg, wrapped, nil))

		historyBody := `{"model":"claude-sonnet-4.5","messages":[{"role":"user","content":"hi"},{"role":"assistant","content":"prior"},{"role":"user","content":"next"}]}`
		w := f.post("/v1/messages/count_tokens", historyBody)
		require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
		require.Contains(t, w.Body.String(), "conversation_not_resumable")
		require.Zero(t, calls)
	})
}
