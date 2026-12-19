//go:build unit

package service

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type cellLifecycleTestRepo struct {
	AccountRepository
	account         *Account
	permanentErrors int
}

func (r *cellLifecycleTestRepo) GetByID(context.Context, int64) (*Account, error) {
	return r.account, nil
}

func (r *cellLifecycleTestRepo) SetError(context.Context, int64, string) error {
	r.permanentErrors++
	return nil
}

func lifecycleTestAccount() *Account {
	a := newAnthropicAPIKeyAccountForTest()
	a.Status = StatusActive
	a.Schedulable = true
	a.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "cell-01", "auth_mode": "login"}
	return a
}

type cellLifecycleTestPins struct {
	boundCellPinStoreStub
	accepted int
}

func (s *cellLifecycleTestPins) Accept(context.Context, CellPost) error {
	s.accepted++
	return nil
}

func TestCellSegmentReceiptSettlesOnlyRefusedPost(t *testing.T) {
	for _, tc := range []struct {
		name, outcome                          string
		status                                 int
		fresh, side, release, accept, failover bool
	}{
		{"fresh refusal", "refused_before_start", 429, true, false, true, false, true},
		{"bound refusal", "refused_before_start", 429, false, false, true, false, false},
		{"accepted", "accepted", 429, true, false, false, true, false},
		{"unknown", "unknown", 429, true, false, false, false, false},
		{"absent", "", 429, true, false, false, false, false},
		{"absent bad request", "", 400, true, false, false, false, false},
		{"absent unauthorized", "", 401, true, false, false, false, false},
		{"absent forbidden", "", 403, true, false, false, false, false},
		{"absent bound conflict", "", 409, false, false, false, false, false},
		{"absent side bad request", "", 400, true, true, false, false, false},
		{"unknown bad request", "unknown", 400, true, false, false, false, false},
		{"accepted conflict", "accepted", 409, false, false, false, true, false},
		{"unknown side request", "unknown", 503, true, true, false, false, false},
		{"refused side request", "refused_before_start", 529, true, true, true, false, true},
		{"refused bound side request", "refused_before_start", 529, false, true, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := lifecycleTestAccount()
			pins := &cellLifecycleTestPins{}
			h := make(http.Header)
			if tc.outcome != "" {
				h.Set("X-AGW-Segment-Outcome", tc.outcome)
			}
			upstream := &anthropicHTTPUpstreamRecorder{resp: &http.Response{StatusCode: tc.status, Header: h, Body: io.NopCloser(strings.NewReader(`{"type":"error"}`))}}
			s := &GatewayService{cfg: &config.Config{}, cellPins: pins, httpUpstream: upstream}
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
			c.Request.Header.Set(claudeCodeSessionHeader, "s")
			c.Request.Header.Set("X-AGW-Segment-Outcome", "refused_before_start")
			c.Request.Header.Set("X-AGW-Turn-Terminal", "true")
			post := CellPost{Account: a.ID, Target: cellTarget(a), Key: CellSessionKey{ID: "s"}, New: tc.fresh, SideRequest: tc.side}
			_, err := s.forwardCellMessages(t.Context(), c, a, &ParsedRequest{CellRoute: &CellRoute{post: post}, Body: NewRequestBodyRef([]byte("{}"))}, time.Now())
			if tc.failover {
				var failover *UpstreamFailoverError
				require.ErrorAs(t, err, &failover)
				require.True(t, failover.CellFirstPostRefused)
				require.False(t, c.Writer.Written())
			} else {
				require.ErrorIs(t, err, ErrCellResponseWritten)
				wantStatus := tc.status
				if wantStatus == http.StatusUnauthorized {
					wantStatus = http.StatusServiceUnavailable
				}
				require.Equal(t, wantStatus, w.Code)
			}
			if tc.release {
				require.Equal(t, []bool{true}, pins.finished)
			} else {
				require.Empty(t, pins.finished)
			}
			require.Equal(t, tc.accept, pins.accepted == 1)
			require.Empty(t, upstream.lastReq.Header.Get("X-AGW-Segment-Outcome"))
			require.Empty(t, upstream.lastReq.Header.Get("X-AGW-Turn-Terminal"))
			require.Empty(t, w.Header().Get("X-AGW-Segment-Outcome"))
			require.Empty(t, w.Header().Get("X-AGW-Turn-Terminal"))
		})
	}
}

func TestCell401IsolatedFromAccountError(t *testing.T) {
	for _, marker := range []string{"cell_key", ""} {
		t.Run("marker_"+marker, func(t *testing.T) {
			a := lifecycleTestAccount()
			if a.ID <= 0 {
				a.ID = 101
			}
			ledger := cellgateway.NewMemCellLedgerAdapter()
			ledger.PutAccount(*a.toCellGatewayAccount())
			repo := &cellLifecycleTestRepo{account: a}
			s := &GatewayService{accountRepo: repo, cellLedger: ledger, cfg: &config.Config{}, rateLimitService: &RateLimitService{accountRepo: repo}}
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
			h := make(http.Header)
			h.Set("X-AGW-Ingress-Auth-Refused", marker)
			resp := &http.Response{StatusCode: 401, Header: h, Body: io.NopCloser(strings.NewReader("internal secret"))}
			require.NoError(t, s.writeCellJSON(t.Context(), c, a, resp))
			require.Equal(t, 503, w.Code)
			require.Contains(t, w.Body.String(), "Service temporarily unavailable")
			require.NotContains(t, w.Body.String(), "internal secret")
			require.NotContains(t, w.Body.String(), "cell_route_unavailable")
			require.NotContains(t, w.Body.String(), "upstream_auth_unavailable")
			require.Empty(t, w.Header().Get("X-AGW-Operation-Id"))
			require.Equal(t, 401, c.GetInt(OpsUpstreamStatusCodeKey))
			require.Zero(t, repo.permanentErrors)
			updated, err := ledger.GetAccount(t.Context(), a.ID)
			require.NoError(t, err)
			if marker == "cell_key" {
				require.Equal(t, true, updated.Extra["route_auth_failed"])
				require.NotEmpty(t, updated.Extra["route_auth_failed_at"])
				require.Equal(t, "cell_route_unavailable", c.GetString(OpsUpstreamErrorMessageKey))
			} else {
				require.Nil(t, updated.Extra["route_auth_failed"])
				require.Equal(t, "upstream_auth_unavailable", c.GetString(OpsUpstreamErrorMessageKey))
			}
		})
	}
}

func TestCellAdmissionDistinguishesNewBoundAndToolResult(t *testing.T) {
	now := time.Now()
	a := lifecycleTestAccount()
	health := map[string]any{"state": "available", "sticky_only": true}
	a.Extra["upstream_health"] = health
	require.False(t, a.CellAdmits(CellPost{New: true}, now))
	require.True(t, a.CellAdmits(CellPost{}, now))
	health["state"] = "cooldown"
	health["until"] = now.Add(time.Minute).Format(time.RFC3339Nano)
	require.False(t, a.CellAdmits(CellPost{}, now))
	require.False(t, a.CellAdmits(CellPost{ToolResult: true}, now))
	require.False(t, a.CellAdmits(CellPost{ToolWait: true}, now))
	require.True(t, a.CellAdmits(CellPost{ToolResult: true, PenetratesHardCooldown: true}, now))
	require.False(t, a.CellAdmits(CellPost{CountOnly: true}, now))
	require.False(t, a.CellAdmits(CellPost{New: true, ToolResult: true}, now))
	health["state"] = "action_required"
	require.False(t, a.CellAdmits(CellPost{ToolResult: true}, now))
	health["state"] = "available"
	a.Schedulable = false
	a.Extra["node_schedulable"] = true
	require.False(t, a.IsSchedulable())
	require.False(t, a.CellAdmits(CellPost{Continuation: true, ToolResult: true}, now))
	a.Schedulable = true
	delete(a.Extra, "upstream_health")
	a.ExpiresAt = &now
	require.True(t, a.CellAdmits(CellPost{New: true}, now))
	a.AutoPauseOnExpired = true
	require.False(t, a.CellAdmits(CellPost{ToolResult: true}, now))
}

func TestCellDrainingRequiresActiveRunForToolResult(t *testing.T) {
	account := lifecycleTestAccount()
	account.Extra["node_schedulable"] = false
	account.Extra["node_reason"] = "draining_inflight"
	now := time.Now()
	require.False(t, account.CellAdmits(CellPost{Continuation: true, ToolWait: true}, now))
	require.True(t, account.cellAdmitsPost(CellPost{ToolResult: true}, now))
	require.False(t, account.CellAdmits(CellPost{ToolResult: true}, now))
	require.True(t, account.CellAdmits(CellPost{ToolResult: true, PenetratesHardCooldown: true}, now))
}

func TestCellRouteAuthFailureRemainsPersistent(t *testing.T) {
	a := lifecycleTestAccount()
	now := time.Now()
	a.Extra["route_auth_failed"] = true
	require.True(t, a.CellRouteAuthFailed())
	require.False(t, a.CellAdmits(CellPost{New: true}, now))
}

func TestCellHardCooldownIncludesMappedModelRateLimit(t *testing.T) {
	a := lifecycleTestAccount()
	a.Credentials["model_mapping"] = map[string]any{"alias": "actual"}
	now := time.Now()
	a.Extra[modelRateLimitsKey] = map[string]any{
		"actual": map[string]any{"rate_limit_reset_at": now.Add(time.Minute).Format(time.RFC3339Nano)},
	}
	require.True(t, a.CellHardCooldown("alias", now))
	require.False(t, a.CellAdmits(CellPost{Model: "alias", ToolWait: true}, now))
	require.False(t, a.CellAdmits(CellPost{Model: "alias", ToolResult: true}, now))
	require.True(t, a.CellAdmits(CellPost{Model: "alias", ToolResult: true, PenetratesHardCooldown: true}, now))
	require.False(t, a.CellHardCooldown("other", now))
}

func TestCellHardCooldownMatchesModelFamilyAndExactName(t *testing.T) {
	a := lifecycleTestAccount()
	now := time.Now()
	models := map[string]any{
		"sonnet":          map[string]any{"state": "rate_limited", "until": now.Add(time.Minute).Format(time.RFC3339Nano)},
		"claude-opus-4-5": map[string]any{"state": "overloaded"},
	}
	a.Extra["upstream_health"] = map[string]any{"model_cooldowns": models}
	require.True(t, a.CellHardCooldown("claude-sonnet-4-5", now))
	require.True(t, a.CellHardCooldown("Claude-Sonnet-4-5", now))
	require.False(t, a.CellAdmits(CellPost{Model: "claude-sonnet-4-5", New: true}, now))
	require.False(t, a.CellHardCooldown("claude-sonnet-4-5", now.Add(time.Minute)))
	require.True(t, a.CellHardCooldown("claude-opus-4-5", now))
	require.False(t, a.CellHardCooldown("claude-haiku-4-5", now))
}

func TestCellDispatchHonorsLockedCooldownException(t *testing.T) {
	original := lifecycleTestAccount()
	latest := lifecycleTestAccount()
	latest.Extra["upstream_health"] = map[string]any{"state": "cooldown"}
	route := &CellRoute{Selection: &AccountSelectionResult{Account: original}, post: CellPost{
		Account: original.ID, Target: cellTarget(original), ToolResult: true,
	}}
	require.False(t, route.Admits(latest), "a client tool result alone is insufficient")
	route.post.PenetratesHardCooldown = true
	require.True(t, route.Admits(latest))
	route.post.PenetratesHardCooldown = false
	require.False(t, route.Admits(latest))
	route.post.PenetratesHardCooldown = true
	for _, block := range []func(*Account){
		func(a *Account) { a.Schedulable = false },
		func(a *Account) { a.Extra["route_auth_failed"] = true },
		func(a *Account) { a.Extra["upstream_health"] = map[string]any{"state": "action_required"} },
		func(a *Account) { a.Extra["identity_state"] = "signed_out" },
		func(a *Account) { a.AutoPauseOnExpired, a.ExpiresAt = true, new(time.Now().Add(-time.Minute)) },
	} {
		blocked := lifecycleTestAccount()
		blocked.Extra["upstream_health"] = latest.Extra["upstream_health"]
		block(blocked)
		require.False(t, route.Admits(blocked))
	}
}

func TestCellStatelessTransportErrorRetainsHold(t *testing.T) {
	a := lifecycleTestAccount()
	pins := &cellLifecycleTestPins{}
	upstream := &anthropicHTTPUpstreamRecorder{err: errors.New("connection reset by peer")}
	s := &GatewayService{cfg: &config.Config{}, cellPins: pins, httpUpstream: upstream}
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	c.Request.Header.Set(claudeCodeSessionHeader, "side")
	r := &CellRoute{Selection: &AccountSelectionResult{ReleaseFunc: func() {}}, post: CellPost{
		Key: CellSessionKey{ID: "side"}, Account: a.ID, Target: cellTarget(a), New: true, SideRequest: true,
	}}
	p := &ParsedRequest{CellRoute: r, Body: NewRequestBodyRef([]byte("{}"))}
	_, err := s.forwardCellMessages(t.Context(), c, a, p, time.Now())
	require.ErrorContains(t, err, "node_ingress_transport_error")
	require.NotNil(t, upstream.lastReq)
	s.CloseCellRoute(t.Context(), r)
	require.Empty(t, pins.finished)
	require.Zero(t, pins.accepted)
}

func TestCellTransportErrorReleasesReservationOnlyOnConnectPhaseDialFailure(t *testing.T) {
	dial := &url.Error{Op: "Post", Err: &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}}
	for _, tc := range []struct {
		name            string
		err             error
		fresh, side     bool
		release, failov bool
	}{
		{"dial fresh", dial, true, false, true, true},
		{"dial fresh side", dial, true, true, true, true},
		{"dial bound never hops", dial, false, false, true, false},
		{"read reset fresh retains hold", &url.Error{Op: "Post", Err: &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}}, true, false, false, false},
		{"write fresh retains hold", &url.Error{Op: "Post", Err: &net.OpError{Op: "write", Net: "tcp", Err: syscall.EPIPE}}, true, false, false, false},
		{"proxyconnect retains hold", &url.Error{Op: "Post", Err: &net.OpError{Op: "proxyconnect", Net: "tcp", Err: syscall.ECONNREFUSED}}, true, false, false, false},
		{"opaque retains hold", errors.New("connection reset by peer"), true, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := lifecycleTestAccount()
			pins := &cellLifecycleTestPins{}
			s := &GatewayService{cfg: &config.Config{}, cellPins: pins, httpUpstream: &anthropicHTTPUpstreamRecorder{err: tc.err}}
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
			c.Request.Header.Set(claudeCodeSessionHeader, "s")
			post := CellPost{Account: a.ID, Target: cellTarget(a), Key: CellSessionKey{ID: "s"}, New: tc.fresh, SideRequest: tc.side}
			_, err := s.forwardCellMessages(t.Context(), c, a, &ParsedRequest{CellRoute: &CellRoute{post: post}, Body: NewRequestBodyRef([]byte("{}"))}, time.Now())
			var failover *UpstreamFailoverError
			require.Error(t, err)
			require.Equal(t, tc.failov, errors.As(err, &failover))
			if !tc.failov {
				require.ErrorContains(t, err, "node_ingress_transport_error")
			}
			if tc.failov {
				require.True(t, failover.CellFirstPostRefused)
				require.False(t, c.Writer.Written())
			}
			if tc.release {
				require.Equal(t, []bool{true}, pins.finished)
			} else {
				require.Empty(t, pins.finished)
			}
			require.Zero(t, pins.accepted)
		})
	}
}

func TestCellFirstCountFailureAlwaysReleasesReservation(t *testing.T) {
	for _, outcome := range []string{"", "accepted", "unknown", "refused_before_start"} {
		t.Run("outcome="+outcome, func(t *testing.T) {
			a := lifecycleTestAccount()
			pins := &cellLifecycleTestPins{}
			upstream := &anthropicHTTPUpstreamRecorder{resp: &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Header:     http.Header{"X-Agw-Segment-Outcome": {outcome}},
				Body:       io.NopCloser(strings.NewReader(`{"type":"error"}`)),
			}}
			s := &GatewayService{cfg: &config.Config{}, cellPins: pins, httpUpstream: upstream}
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages/count_tokens", nil)
			c.Request.Header.Set(claudeCodeSessionHeader, "count")
			p := &ParsedRequest{Body: NewRequestBodyRef([]byte("{}")), CellRoute: &CellRoute{post: CellPost{
				Key: CellSessionKey{ID: "count"}, Account: a.ID, Target: cellTarget(a), New: true, CountOnly: true,
			}}}
			require.NoError(t, s.ForwardCountTokens(t.Context(), c, a, p))
			require.Equal(t, http.StatusServiceUnavailable, w.Code)
			require.Len(t, pins.finished, 1)
			require.Zero(t, pins.accepted)
		})
	}
}

type cellScheduledPlanRepo struct {
	ScheduledTestPlanRepository
}

func (cellScheduledPlanRepo) UpdateAfterRun(context.Context, int64, time.Time, time.Time) error {
	return nil
}

type cellScheduledResultRepo struct {
	ScheduledTestResultRepository
	status string
}

func (r *cellScheduledResultRepo) Create(_ context.Context, result *ScheduledTestResult) (*ScheduledTestResult, error) {
	r.status = result.Status
	return result, nil
}

func (*cellScheduledResultRepo) PruneOldResults(context.Context, int64, int) error {
	return nil
}

func TestCellScheduledSuccessfulTestRecoversUpstream(t *testing.T) {
	for _, autoRecover := range []bool{true, false} {
		a := lifecycleTestAccount()
		if a.ID <= 0 {
			a.ID = 101
		}
		a.Extra["route_auth_failed"] = true
		a.Extra["upstream_health"] = map[string]any{"state": "cooldown"}
		var controlPath string
		node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			controlPath = r.URL.Path
			w.WriteHeader(http.StatusNoContent)
		}))
		defer node.Close()
		a.Credentials["control_base_url"] = node.URL
		a.Credentials["node_control_token"] = "node-secret"
		ledger := cellgateway.NewMemCellLedgerAdapter()
		ledger.PutAccount(*a.toCellGatewayAccount())
		repo := &cellLifecycleTestRepo{account: a}
		upstream := &anthropicHTTPUpstreamRecorder{resp: &http.Response{
			StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"text/event-stream"}},
			Body: io.NopCloser(strings.NewReader("data: {\"type\":\"message_start\",\"message\":{\"id\":\"probe\"}}\n\ndata: {\"type\":\"message_stop\"}\n\n")),
		}}
		plans := cellScheduledPlanRepo{}
		results := &cellScheduledResultRepo{}
		rateLimitSvc := &RateLimitService{accountRepo: repo}
		rateLimitSvc.SetCellLedger(ledger)
		rateLimitSvc.SetCellGateway(cellgateway.New(&config.Config{}, ledger, cellgateway.NewHTTPTransport()))
		runner := NewScheduledTestRunnerService(plans, NewScheduledTestService(plans, results),
			&AccountTestService{accountRepo: repo, cfg: &config.Config{}, httpUpstream: upstream},
			rateLimitSvc, nil)
		runner.runOnePlan(t.Context(), &ScheduledTestPlan{AccountID: a.ID, AutoRecover: autoRecover, CronExpression: "* * * * *"})
		require.Equal(t, "success", results.status)
		updated, err := ledger.GetAccount(t.Context(), a.ID)
		require.NoError(t, err)
		if autoRecover {
			require.Equal(t, "/api/v1/node-control/cells/cell-01/clear-upstream-state", controlPath)
			require.Equal(t, false, updated.Extra["route_auth_failed"])
			_, hasUpstreamHealth := updated.Extra["upstream_health"]
			require.False(t, hasUpstreamHealth)
		} else {
			require.Empty(t, controlPath)
			require.Equal(t, true, updated.Extra["route_auth_failed"])
			require.NotNil(t, updated.Extra["upstream_health"])
		}
	}
}

func TestCellSuccessfulTestCannotRecoverChangedCell(t *testing.T) {
	for name, change := range map[string]func(*Account){
		"key rotation":       func(a *Account) { a.Credentials["api_key"] = "rotated-key" },
		"new login binding":  func(a *Account) { a.Extra["account_binding_generation"] = float64(2) },
		"new control config": func(a *Account) { a.Credentials["node_control_token"] = "rotated-token" },
		"new auth rejection": func(a *Account) { a.Extra["route_auth_failed_at"] = "2026-12-09T00:00:00Z" },
	} {
		t.Run(name, func(t *testing.T) {
			tested := lifecycleTestAccount()
			if tested.ID <= 0 {
				tested.ID = 101
			}
			tested.Extra["route_auth_failed"] = true
			current := lifecycleTestAccount()
			current.ID = tested.ID
			current.Extra["route_auth_failed"] = true
			change(current)
			ledger := cellgateway.NewMemCellLedgerAdapter()
			ledger.PutAccount(*current.toCellGatewayAccount())
			repo := &cellLifecycleTestRepo{account: current}
			svc := &RateLimitService{accountRepo: repo}
			svc.SetCellLedger(ledger)
			svc.SetCellGateway(cellgateway.New(&config.Config{}, ledger, cellgateway.NewHTTPTransport()))
			_, err := svc.RecoverAccountAfterSuccessfulTest(t.Context(), current.ID, tested)
			require.NoError(t, err)
			updated, getErr := ledger.GetAccount(t.Context(), current.ID)
			require.NoError(t, getErr)
			require.Equal(t, true, updated.Extra["route_auth_failed"])
		})
	}
}

func TestCellConnectionRejectsMissingProxyAndEmptySSE(t *testing.T) {
	for _, kind := range []string{"expired proxy", "unloaded proxy", "empty stream", "done without message", "stop without message", "truncated message"} {
		t.Run(kind, func(t *testing.T) {
			a := lifecycleTestAccount()
			id := int64(7)
			switch kind {
			case "expired proxy":
				a.ProxyFallbackOriginID = &id
			case "unloaded proxy":
				a.ProxyID = &id
			}
			stream := ": heartbeat\n\n"
			switch kind {
			case "done without message":
				stream += "data: [DONE]\n\n"
			case "stop without message":
				stream += "data: {\"type\":\"message_stop\"}\n\n"
			case "truncated message":
				stream += "data: {\"type\":\"message_start\",\"message\":{\"id\":\"probe\"}}\n\n"
			}
			up := &anthropicHTTPUpstreamRecorder{resp: &http.Response{
				StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"text/event-stream"}},
				Body: io.NopCloser(strings.NewReader(stream)),
			}}
			svc := &AccountTestService{accountRepo: &cellLifecycleTestRepo{account: a}, cfg: &config.Config{}, httpUpstream: up}
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodPost, "/admin/accounts/1/test", nil)
			require.Error(t, svc.TestAccountConnection(c, a.ID, "claude-sonnet-4-5", "", AccountTestModeDefault))
			require.NotContains(t, w.Body.String(), `"success":true`)
			if kind == "expired proxy" || kind == "unloaded proxy" {
				require.Nil(t, up.lastReq)
				require.Contains(t, w.Body.String(), "proxy")
			} else {
				require.NotNil(t, up.lastReq)
				if kind == "truncated message" {
					require.Contains(t, w.Body.String(), "without message_stop")
				} else {
					require.Contains(t, w.Body.String(), "without a message event")
				}
			}
		})
	}
}
