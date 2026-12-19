//go:build unit

package handler

import (
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"syscall"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

// Bug #5 / #6 (stress-tester board #13): Cell failover must be driven only by
// PROOF that nothing ran on the first Cell (X-AGW-Segment-Outcome:
// refused_before_start, or a connect-phase dial failure before a single request
// byte left sub2api). Ambiguous outcomes (502/504 with unknown or absent
// outcome, mid-flight transport errors) must stay fail-closed and keep the
// provisional hold so a same-session retry can never double-execute.

const (
	sideTitleBody = `{"model":"claude-sonnet-4.5","max_tokens":64,"messages":[{"role":"user","content":"Generate a short title"}]}`
	mainToolsBody = cellRequest
)

func newTwoCellFixture(t *testing.T, cellA func() (*http.Response, error)) (cellGatewayFixture, *cellgateway.MemCellLedgerAdapter, *[]string) {
	t.Helper()
	f := cellGateway(t, func(*http.Request) (*http.Response, error) { return nil, nil })
	mk := func(id int64, name string, prio int) *service.Account {
		return &service.Account{
			ID: id, Name: name, Platform: service.PlatformAnthropic, Type: service.AccountTypeAPIKey,
			Status: service.StatusActive, Schedulable: true, Concurrency: 3, Priority: prio,
			Credentials:   map[string]any{"api_key": "key-" + name, "base_url": "https://node.example:8443"},
			Extra:         map[string]any{"tool_gateway_mode": true, "cell_id": name, "auth_mode": "env", "max_scopes": 12},
			AccountGroups: []service.AccountGroup{{AccountID: id, GroupID: 910}},
		}
	}
	a, b := mk(911, "cell-a", 1), mk(912, "cell-b", 2)
	seen := &[]string{}
	f.handler.gatewayService = service.NewGatewayService(
		nil,
		&fakeGroupRepo{group: f.key.Group},
		f.usage, f.charges, nil, nil, nil, &stickyWritebackCache{}, f.handler.cfg,
		service.NewSchedulerSnapshotService(&fakeSchedulerCache{accounts: []*service.Account{a, b}}, nil, nil, nil, nil),
		service.NewConcurrencyService(&fakeConcurrencyCache{}),
		service.NewBillingService(f.handler.cfg, nil),
		nil, nil, nil,
		nodeIngressStub{reply: func(r *http.Request) (*http.Response, error) {
			key := r.Header.Get("X-Api-Key")
			*seen = append(*seen, key)
			if key == "key-cell-a" {
				return cellA()
			}
			hdr := make(http.Header)
			hdr.Set("Content-Type", "application/json")
			hdr.Set("X-AGW-Operation-Id", "op-cell-b")
			hdr.Set("X-AGW-Segment-Outcome", "accepted")
			return &http.Response{StatusCode: http.StatusOK, Header: hdr, Body: io.NopCloser(strings.NewReader(
				`{"id":"msg_b","type":"message","role":"assistant","model":"claude-sonnet-4.5","content":[{"type":"text","text":"ok from cell-b"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`))}, nil
		}},
		&service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
	)
	ledger := newAdmittedMemLedger(t, f.key.Group, a, b)
	f.handler.gatewayService.SetCellLedger(ledger)
	f.ledger = ledger
	return f, ledger, seen
}

func postFresh(f cellGatewayFixture, body, session string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body))
	c.Request.Header = http.Header{"Content-Type": {"application/json"}, "Anthropic-Version": {"2023-06-01"}}
	if session != "" {
		c.Request.Header.Set("X-Claude-Code-Session-Id", session)
	}
	c.Set(string(middleware.ContextKeyAPIKey), f.key)
	c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 4})
	f.handler.Messages(c)
	return w
}

func cellAResp(status int, hdr map[string]string) func() (*http.Response, error) {
	return func() (*http.Response, error) {
		h := make(http.Header)
		h.Set("Content-Type", "application/json")
		for k, v := range hdr {
			h.Set(k, v)
		}
		return &http.Response{StatusCode: status, Header: h, Body: io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"api_error","message":"cell unavailable"}}`))}, nil
	}
}

// Bug #5: a fresh tool-less / side request refused before start on Cell A fails
// over to healthy Cell B, with Cell A's hold and post fully released.
func TestToolGatewayFreshSideRequestRefusedBeforeStartFailsOver(t *testing.T) {
	for _, status := range []int{http.StatusServiceUnavailable, http.StatusTooManyRequests, 529} {
		for _, session := range []string{"", "side-session-unbound"} {
			name := "headerless_synthetic"
			if session != "" {
				name = "unbound_session_header"
			}
			t.Run(name+"/"+http.StatusText(status), func(t *testing.T) {
				f, ledger, seen := newTwoCellFixture(t, cellAResp(status, map[string]string{"X-AGW-Segment-Outcome": "refused_before_start", "X-AGW-Operation-Id": "op-cell-a"}))
				w := postFresh(f, sideTitleBody, session)
				require.Equal(t, http.StatusOK, w.Code, "body=%s", w.Body.String())
				require.Contains(t, w.Body.String(), "ok from cell-b")
				require.Equal(t, []string{"key-cell-a", "key-cell-b"}, *seen)
				require.Zero(t, ledger.TotalActiveHolds(), "no leaked provisional/side holds")
				require.Zero(t, ledger.TotalActivePosts(), "no leaked run_posts")
				if session != "" {
					acct, hasBind := ledger.InspectBinding(910, session)
					if hasBind {
						require.NotEqual(t, int64(911), acct, "refused Cell must never be pinned")
					}
				}
				require.Empty(t, w.Header().Get("X-AGW-Segment-Outcome"))
				require.Empty(t, w.Header().Get("X-AGW-Operation-Id"))
			})
		}
	}
}

// Dual half of #5: a session already BOUND to Cell A (idle or running a parent
// hold) is hard-pinned; a refused side request must never hop Cells.
func TestToolGatewayBoundSideRequestRefusedBeforeStartNeverHops(t *testing.T) {
	for _, activeParent := range []bool{false, true} {
		name := "idle_bound"
		if activeParent {
			name = "active_parent_run"
		}
		t.Run(name, func(t *testing.T) {
			f, ledger, seen := newTwoCellFixture(t, cellAResp(http.StatusServiceUnavailable, map[string]string{"X-AGW-Segment-Outcome": "refused_before_start"}))
			if activeParent {
				ledger.SeedActiveParentHold(910, f.key.UserID, "pinned-parent", 911, false)
			} else {
				ledger.SeedSessionBinding(910, f.key.UserID, "pinned-parent", 911)
			}
			w := postFresh(f, sideTitleBody, "pinned-parent")
			require.Equal(t, http.StatusServiceUnavailable, w.Code, "body=%s", w.Body.String())
			require.Equal(t, []string{"key-cell-a"}, *seen, "hard-pinned session must never be dispatched to a sibling Cell")
			boundID, ok := ledger.InspectBinding(910, "pinned-parent")
			require.True(t, ok)
			require.Equal(t, int64(911), boundID)
			if activeParent {
				exists, provisional, _, _, terminalSeen, _ := ledger.InspectHoldView(911, "pinned-parent")
				require.True(t, exists, "parent run hold must survive a refused side request")
				require.False(t, provisional)
				require.False(t, terminalSeen)
			}
		})
	}
}

// Bug #6 safety half: ambiguous outcomes (502/504, unknown or absent outcome)
// MUST NOT fail over and MUST keep the provisional hold + post.
func TestToolGatewayAmbiguousOutcomeStaysFailClosedWithProvisionalHold(t *testing.T) {
	cases := []struct {
		name   string
		status int
		hdr    map[string]string
	}{
		{"502_unknown", http.StatusBadGateway, map[string]string{"X-AGW-Segment-Outcome": "unknown"}},
		{"502_absent_nginx_style", http.StatusBadGateway, nil},
		{"504_unknown", http.StatusGatewayTimeout, map[string]string{"X-AGW-Segment-Outcome": "unknown"}},
		{"504_absent", http.StatusGatewayTimeout, nil},
		{"500_absent", http.StatusInternalServerError, nil},
	}
	bodies := map[string]string{"main_with_tools": mainToolsBody, "side_toolless": sideTitleBody}
	for _, tc := range cases {
		for bodyName, body := range bodies {
			t.Run(tc.name+"/"+bodyName, func(t *testing.T) {
				f, ledger, seen := newTwoCellFixture(t, cellAResp(tc.status, tc.hdr))
				sid := "ambiguous-" + tc.name + "-" + bodyName
				w := postFresh(f, body, sid)
				require.GreaterOrEqual(t, w.Code, 500, "body=%s", w.Body.String())
				require.Equal(t, []string{"key-cell-a"}, *seen, "ambiguous outcome must not be replayed on a sibling Cell")
				if bodyName == "main_with_tools" {
					require.Equal(t, 1, ledger.TotalActiveHolds(), "provisional hold stays until the Cell outcome is known")
					exists, provisional, _, _, _, _ := ledger.InspectHoldView(911, sid)
					require.True(t, exists)
					require.True(t, provisional)
				}
			})
		}
	}
}

// Bug #6 sub2api half: a connect-phase dial failure toward Node Ingress proves
// zero request bytes left sub2api => release the reservation and fail over.
// Mid-flight transport errors keep the hold.
func TestToolGatewayIngressDialFailureFailsOverAndMidFlightTransportErrorDoesNot(t *testing.T) {
	dial := &url.Error{Op: "Post", URL: "https://node.example:8443/v1/messages", Err: &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}}
	readReset := &url.Error{Op: "Post", URL: "https://node.example:8443/v1/messages", Err: &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}}
	for _, body := range []string{mainToolsBody, sideTitleBody} {
		t.Run("dial_refused_fails_over", func(t *testing.T) {
			f, ledger, seen := newTwoCellFixture(t, func() (*http.Response, error) { return nil, dial })
			w := postFresh(f, body, "dial-failover-"+strings.TrimSpace(body[:20]))
			require.Equal(t, http.StatusOK, w.Code, "body=%s", w.Body.String())
			require.Contains(t, w.Body.String(), "ok from cell-b")
			require.Equal(t, []string{"key-cell-a", "key-cell-b"}, *seen)
			require.Zero(t, ledger.TotalActiveHolds())
			require.Zero(t, ledger.TotalActivePosts())
		})
		t.Run("read_reset_stays_fail_closed", func(t *testing.T) {
			f, ledger, seen := newTwoCellFixture(t, func() (*http.Response, error) { return nil, readReset })
			w := postFresh(f, body, "reset-closed-"+strings.TrimSpace(body[:20]))
			require.GreaterOrEqual(t, w.Code, 500, "body=%s", w.Body.String())
			require.Equal(t, []string{"key-cell-a"}, *seen)
			require.Equal(t, 1, ledger.TotalActiveHolds(), "mid-flight transport error must keep the hold")
		})
		t.Run("opaque_error_stays_fail_closed", func(t *testing.T) {
			f, ledger, seen := newTwoCellFixture(t, func() (*http.Response, error) { return nil, errors.New("connection reset by peer") })
			w := postFresh(f, body, "opaque-closed-"+strings.TrimSpace(body[:20]))
			require.GreaterOrEqual(t, w.Code, 500, "body=%s", w.Body.String())
			require.Equal(t, []string{"key-cell-a"}, *seen)
			require.Equal(t, 1, ledger.TotalActiveHolds())
		})
	}
}
