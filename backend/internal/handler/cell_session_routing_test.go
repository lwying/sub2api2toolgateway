//go:build unit

package handler

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestCellRouterRoutesOnlyEligibleUnownedSideRequests(t *testing.T) {
	const history = `[{"role":"user","content":"hi"},{"role":"assistant","content":"hello"},{"role":"user","content":"suggest a title"}]`
	const toolBlocks = `[{"role":"user","content":"hi"},{"role":"assistant","content":[{"type":"tool_use","id":"t","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"t","content":"done"}]}]`
	for _, tc := range []struct {
		name, path, tools, messages string
		foreignOwner                bool
		status                      int
	}{
		{"side", "/v1/messages", `[]`, history, false, http.StatusOK},
		{"side without tools field", "/v1/messages", "", history, false, http.StatusOK},
		{"declared tools", "/v1/messages", `[{"name":"Read","input_schema":{"type":"object"}}]`, history, false, http.StatusBadRequest},
		{"duplicate tools", "/v1/messages", `[],"tools":[{"name":"Read","input_schema":{"type":"object"}}]`, history, false, http.StatusBadRequest},
		{"tool blocks", "/v1/messages", `[]`, toolBlocks, false, http.StatusBadRequest},
		{"count", "/v1/messages/count_tokens", `[]`, history, false, http.StatusBadRequest},
		{"foreign owner", "/v1/messages", `[]`, history, true, http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := `{"model":"claude-sonnet-4.5","messages":` + tc.messages
			if tc.tools != "" {
				body += `,"tools":` + tc.tools
			}
			body += `}`
			calls := 0
			f := cellGateway(t, func(r *http.Request) (*http.Response, error) {
				calls++
				require.Equal(t, "/v1/messages", r.URL.Path)
				require.Equal(t, "dummy-cell-key", r.Header.Get("X-Api-Key"))
				got, err := io.ReadAll(r.Body)
				require.NoError(t, err)
				require.Equal(t, body, string(got))
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"type":"message","stop_reason":"end_turn","usage":{"input_tokens":2,"output_tokens":1}}`))}, nil
			})
			if tc.foreignOwner {
				f.ledger.SeedSessionOwner("s3-session", f.key.UserID+777)
			}
			w := f.post(tc.path, body)
			require.Equal(t, tc.status, w.Code, w.Body.String())
			if tc.status == http.StatusBadRequest {
				require.Contains(t, w.Body.String(), "conversation_not_resumable")
				require.Zero(t, calls)
			} else {
				require.Equal(t, 1, calls)
				require.Zero(t, f.ledger.TotalBindings())
				require.Zero(t, f.ledger.TotalActiveHolds())
				require.Zero(t, f.ledger.TotalActivePosts())
			}
		})
	}
}

// A legacy selection may resolve to a Cell after a group fallback or concurrent
// reconfiguration. No native request may reach it without validated cell routing.
func TestCellRouterDeclinesLegacyCellSelection(t *testing.T) {
	for _, path := range []string{"/v1/messages", "/v1/messages/count_tokens"} {
		t.Run(path, func(t *testing.T) {
			calls := 0
			f := cellGateway(t, func(*http.Request) (*http.Response, error) {
				calls++
				return nil, errors.New("unexpected cell dispatch")
			})
			// Configure an empty ordinary ledger so Turnstile declines handling (GroupModeOrdinary),
			// causing the request to fall through into the ordinary multi-platform loop where
			// the leaked ToolGateway account in SchedulerSnapshot must be fail-closed with 503.
			emptyLedger := cellgateway.NewMemCellLedgerAdapter()
			f.handler.gatewayService.SetCellLedger(emptyLedger)
			f.handler.SetCellGateway(cellgateway.New(f.handler.cfg, emptyLedger, nil))
			f.ledger = nil
			w := f.post(path, cellRequest)
			require.Equal(t, http.StatusServiceUnavailable, w.Code)
			require.Zero(t, calls)
			require.Empty(t, f.charges.commands)
		})
	}
}

func TestCellRouterRejectsUnownedHistoryBeforeForward(t *testing.T) {
	f := cellGateway(t, func(*http.Request) (*http.Response, error) {
		t.Fatal("no Cell may receive the history")
		return nil, nil
	})
	for _, path := range []string{"/v1/messages", "/v1/messages/count_tokens"} {
		for _, tc := range []struct{ id, reason string }{{"", "invalid_request_error"}, {"valid-session", "conversation_not_resumable"}} {
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest("POST", path, strings.NewReader(`{"model":"claude-sonnet-4.5","messages":[{"role":"assistant","content":"prior"}]}`))
			c.Request.Header.Set("X-Claude-Code-Session-Id", tc.id)
			c.Set(string(middleware.ContextKeyAPIKey), f.key)
			c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID})
			if path == "/v1/messages" {
				f.handler.Messages(c)
			} else {
				f.handler.CountTokens(c)
			}
			require.Equal(t, 400, w.Code)
			require.Contains(t, w.Body.String(), tc.reason)
		}
	}
	require.Empty(t, f.usage.created)
	require.Empty(t, f.charges.commands)
}
