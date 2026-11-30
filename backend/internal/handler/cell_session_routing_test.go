//go:build unit

package handler

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type missingCellPin struct{ service.CellPinStore }

func (missingCellPin) GroupMode(context.Context, int64, string) (service.CellGroupMode, error) {
	return service.CellGroupDedicated, nil
}
func (missingCellPin) Lookup(context.Context, service.CellSessionKey) (int64, error) { return 0, nil }

func (missingCellPin) CellIDs(context.Context, int64) ([]int64, error) { return nil, nil }

type ordinaryCellGroup struct{ missingCellPin }

func (ordinaryCellGroup) GroupMode(context.Context, int64, string) (service.CellGroupMode, error) {
	return service.CellGroupOrdinary, nil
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
			f.handler.gatewayService.SetCellPins(ordinaryCellGroup{})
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
	f.handler.gatewayService.SetCellPins(missingCellPin{})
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
