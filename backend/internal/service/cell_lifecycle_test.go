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
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func (a *Account) cellAdmitsPost(p CellPost, now time.Time) bool {
	return a.CellAdmitsPostWithLatch(p, now, false)
}

func TestServiceCellPostAliasesCellGatewayCellPost(t *testing.T) {
	require.Equal(t, reflect.TypeOf(cellgateway.CellPost{}), reflect.TypeOf(CellPost{}),
		"service.CellPost must remain an exact type alias of cellgateway.CellPost")
	require.Equal(t, reflect.TypeOf(cellgateway.SessionKey{}), reflect.TypeOf(CellSessionKey{}))
	require.Equal(t, reflect.TypeOf(cellgateway.ClientEcosystem{}), reflect.TypeOf(CellClientEcosystem{}))
}

type cellLifecycleTestRepo struct {
	AccountRepository
	account         *Account
	permanentErrors int
}

func (r *cellLifecycleTestRepo) GetByID(context.Context, int64) (*Account, error) {
	return r.account, nil
}

func (r *cellLifecycleTestRepo) GetByIDs(context.Context, []int64) ([]*Account, error) {
	if r.account == nil {
		return nil, nil
	}
	return []*Account{r.account}, nil
}

func (r *cellLifecycleTestRepo) rows() ([]Account, error) {
	if r.account == nil {
		return nil, nil
	}
	return []Account{*r.account}, nil
}

func (r *cellLifecycleTestRepo) ListSchedulable(context.Context) ([]Account, error) {
	return r.rows()
}

func (r *cellLifecycleTestRepo) ListSchedulableByGroupID(context.Context, int64) ([]Account, error) {
	return r.rows()
}

func (r *cellLifecycleTestRepo) ListSchedulableByPlatform(context.Context, string) ([]Account, error) {
	return r.rows()
}

func (r *cellLifecycleTestRepo) ListSchedulableByPlatforms(context.Context, []string) ([]Account, error) {
	return r.rows()
}

func (r *cellLifecycleTestRepo) ListSchedulableByGroupIDAndPlatform(context.Context, int64, string) ([]Account, error) {
	return r.rows()
}

func (r *cellLifecycleTestRepo) ListSchedulableByGroupIDAndPlatforms(context.Context, int64, []string) ([]Account, error) {
	return r.rows()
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

func TestCellSegmentReceiptSettlesOnlyRefusedPost(t *testing.T) {
	const (
		mainToolsReq = `{"model":"claude-sonnet-5-5","tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hi"}]}`
		sideReq      = `{"model":"claude-sonnet-5-5","tools":[],"messages":[{"role":"user","content":"summarize"}]}`
	)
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
			const groupID int64 = 910
			a := lifecycleTestAccount()
			a.ID = 911
			a.Priority = 1
			a.Credentials["api_key"] = "cell-a-key"
			a.Extra["auth_mode"] = "env"
			b := lifecycleTestAccount()
			b.ID = 912
			b.Priority = 2
			b.Credentials["api_key"] = "cell-b-key"
			b.Extra["cell_id"] = "cell-02"
			b.Extra["auth_mode"] = "env"

			grp := &Group{ID: groupID, Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true}
			ledger := newServiceTestMemLedger(t, grp, a, b)
			if !tc.fresh {
				ledger.SeedSessionBinding(groupID, 1, "s", a.ID)
			}

			var seenKeys []string
			var firstReq *http.Request
			s := &GatewayService{
				cfg: &config.Config{},
				httpUpstream: funcHTTPUpstream{fn: func(req *http.Request) (*http.Response, error) {
					if firstReq == nil {
						firstReq = req
					}
					k := req.Header.Get("X-Api-Key")
					seenKeys = append(seenKeys, k)
					if k == "cell-a-key" {
						h := make(http.Header)
						h.Set("Content-Type", "application/json")
						if tc.outcome != "" {
							h.Set("X-AGW-Segment-Outcome", tc.outcome)
						}
						return &http.Response{StatusCode: tc.status, Header: h, Body: io.NopCloser(strings.NewReader(`{"type":"error"}`))}, nil
					}
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"accepted"}},
						Body:       io.NopCloser(strings.NewReader(`{"id":"msg_b","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)),
					}, nil
				}},
			}
			wireServiceTestTurnstile(s, ledger, a, b)

			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
			c.Request.Header.Set(claudeCodeSessionHeader, "s")
			c.Request.Header.Set("X-AGW-Segment-Outcome", "refused_before_start")
			c.Request.Header.Set("X-AGW-Turn-Terminal", "true")

			body := mainToolsReq
			if tc.side {
				body = sideReq
			}
			handled, _, _, _ := runServiceTurnstile(t.Context(), s, c, &APIKey{ID: 1, UserID: 1, GroupID: new(groupID), Group: grp}, []byte(body), "claude-sonnet-5-5", false, false, 1)
			require.True(t, handled)

			if tc.failover {
				require.Equal(t, []string{"cell-a-key", "cell-b-key"}, seenKeys)
				require.Equal(t, http.StatusOK, w.Code)
			} else {
				require.Equal(t, []string{"cell-a-key"}, seenKeys)
				wantStatus := tc.status
				if wantStatus == http.StatusUnauthorized {
					wantStatus = http.StatusServiceUnavailable
				}
				require.Equal(t, wantStatus, w.Code)
			}

			exists, provisional, _, _, _, _ := ledger.InspectHoldView(a.ID, "s")
			if tc.release {
				require.False(t, exists)
			} else if tc.accept {
				require.True(t, exists)
				require.False(t, provisional)
			} else {
				require.True(t, exists)
				require.Equal(t, 1, ledger.CountSessionPosts(a.ID, "s"))
			}
			require.NotNil(t, firstReq)
			require.Empty(t, firstReq.Header.Get("X-AGW-Segment-Outcome"))
			require.Empty(t, firstReq.Header.Get("X-AGW-Turn-Terminal"))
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
			repo := &cellLifecycleTestRepo{account: a}
			ledger := newServiceTestMemLedger(t, nil, a)
			h := make(http.Header)
			h.Set("Content-Type", "application/json")
			h.Set("X-AGW-Ingress-Auth-Refused", marker)
			resp := &http.Response{StatusCode: 401, Header: h, Body: io.NopCloser(strings.NewReader("internal secret"))}
			s := &GatewayService{
				accountRepo:      repo,
				cfg:              &config.Config{},
				rateLimitService: &RateLimitService{accountRepo: repo},
				httpUpstream:     &anthropicHTTPUpstreamRecorder{resp: resp},
			}
			wireServiceTestTurnstile(s, ledger, a)
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
			c.Request.Header.Set(claudeCodeSessionHeader, "sess-401")
			handled, _, _, err := runServiceTurnstile(t.Context(), s, c, nil, []byte(`{"model":"claude-sonnet-5-5","messages":[{"role":"user","content":"hi"}]}`), "claude-sonnet-5-5", false, false, 0)
			require.True(t, handled)
			require.NoError(t, err)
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
	now := time.Now()
	latest := lifecycleTestAccount()
	latest.Extra["upstream_health"] = map[string]any{"state": "cooldown"}
	post := CellPost{Account: latest.ID, Target: cellTarget(latest), ToolResult: true}
	require.False(t, latest.CellAdmits(post, now), "a client tool result alone is insufficient")
	post.PenetratesHardCooldown = true
	require.True(t, latest.CellAdmits(post, now))
	post.PenetratesHardCooldown = false
	require.False(t, latest.CellAdmits(post, now))
	post.PenetratesHardCooldown = true
	for _, block := range []func(*Account){
		func(a *Account) { a.Schedulable = false },
		func(a *Account) { a.Extra["route_auth_failed"] = true },
		func(a *Account) { a.Extra["upstream_health"] = map[string]any{"state": "action_required"} },
		func(a *Account) { a.Extra["identity_state"] = "signed_out" },
		func(a *Account) { a.AutoPauseOnExpired, a.ExpiresAt = true, new(now.Add(-time.Minute)) },
	} {
		blocked := lifecycleTestAccount()
		blocked.Extra["upstream_health"] = latest.Extra["upstream_health"]
		block(blocked)
		require.False(t, blocked.CellAdmits(post, now))
	}
}

func TestCellStatelessTransportErrorRetainsHold(t *testing.T) {
	a := lifecycleTestAccount()
	a.Extra["auth_mode"] = "env"
	ledger := newServiceTestMemLedger(t, nil, a)
	upstream := &anthropicHTTPUpstreamRecorder{err: errors.New("connection reset by peer")}
	s := &GatewayService{cfg: &config.Config{}, httpUpstream: upstream}
	wireServiceTestTurnstile(s, ledger, a)

	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	c.Request.Header.Set(claudeCodeSessionHeader, "side")
	handled, _, _, err := runServiceTurnstile(t.Context(), s, c, nil, []byte(`{"model":"claude-sonnet-5-5","tools":[],"messages":[{"role":"user","content":"title"}]}`), "claude-sonnet-5-5", false, false, 0)
	require.True(t, handled)
	require.ErrorContains(t, err, "node_ingress_transport_error")
	require.NotNil(t, upstream.lastReq)
	require.Equal(t, 1, ledger.TotalActiveHolds())
	require.Zero(t, ledger.TotalBindings())
}

func TestCellTransportErrorReleasesReservationOnlyOnConnectPhaseDialFailure(t *testing.T) {
	dial := &url.Error{Op: "Post", Err: &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}}
	const (
		mainBody = `{"model":"claude-sonnet-5-5","tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hi"}]}`
		sideBody = `{"model":"claude-sonnet-5-5","tools":[],"messages":[{"role":"user","content":"title"}]}`
	)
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
			const groupID int64 = 910
			a := lifecycleTestAccount()
			a.ID = 911
			a.Priority = 1
			a.Credentials["api_key"] = "cell-a-key"
			a.Extra["auth_mode"] = "env"
			b := lifecycleTestAccount()
			b.ID = 912
			b.Priority = 2
			b.Credentials["api_key"] = "cell-b-key"
			b.Extra["cell_id"] = "cell-02"
			b.Extra["auth_mode"] = "env"

			grp := &Group{ID: groupID, Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true}
			ledger := newServiceTestMemLedger(t, grp, a, b)
			if !tc.fresh {
				ledger.SeedSessionBinding(groupID, 1, "s", a.ID)
			}

			var seenKeys []string
			s := &GatewayService{
				cfg: &config.Config{},
				httpUpstream: funcHTTPUpstream{fn: func(req *http.Request) (*http.Response, error) {
					k := req.Header.Get("X-Api-Key")
					seenKeys = append(seenKeys, k)
					if k == "cell-a-key" {
						return nil, tc.err
					}
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"accepted"}},
						Body:       io.NopCloser(strings.NewReader(`{"id":"msg_b","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)),
					}, nil
				}},
			}
			wireServiceTestTurnstile(s, ledger, a, b)

			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
			c.Request.Header.Set(claudeCodeSessionHeader, "s")
			body := mainBody
			if tc.side {
				body = sideBody
			}
			handled, _, _, err := runServiceTurnstile(t.Context(), s, c, &APIKey{ID: 1, UserID: 1, GroupID: new(groupID), Group: grp}, []byte(body), "claude-sonnet-5-5", false, false, 1)
			require.True(t, handled)
			if tc.failov {
				require.NoError(t, err)
				require.Equal(t, []string{"cell-a-key", "cell-b-key"}, seenKeys)
				require.Equal(t, http.StatusOK, w.Code)
			} else {
				require.Error(t, err)
				require.Equal(t, []string{"cell-a-key"}, seenKeys)
			}
			exists, _, _, _, _, _ := ledger.InspectHoldView(a.ID, "s")
			if tc.release {
				require.False(t, exists)
			} else {
				require.True(t, exists)
			}
		})
	}
}

func TestCellFirstCountFailureAlwaysReleasesReservation(t *testing.T) {
	for _, outcome := range []string{"", "accepted", "unknown", "refused_before_start"} {
		t.Run("outcome="+outcome, func(t *testing.T) {
			a := lifecycleTestAccount()
			a.Extra["auth_mode"] = "env"
			ledger := newServiceTestMemLedger(t, nil, a)
			upstream := &anthropicHTTPUpstreamRecorder{resp: &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Header:     http.Header{"Content-Type": {"application/json"}, "X-Agw-Segment-Outcome": {outcome}},
				Body:       io.NopCloser(strings.NewReader(`{"type":"error"}`)),
			}}
			s := &GatewayService{cfg: &config.Config{}, httpUpstream: upstream}
			wireServiceTestTurnstile(s, ledger, a)
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages/count_tokens", nil)
			c.Request.Header.Set(claudeCodeSessionHeader, "count")
			handled, _, _, err := runServiceTurnstile(t.Context(), s, c, nil, []byte(`{"model":"claude-sonnet-5-5","messages":[{"role":"user","content":"hi"}]}`), "claude-sonnet-5-5", false, true, 0)
			require.True(t, handled)
			require.NoError(t, err)
			require.Equal(t, http.StatusServiceUnavailable, w.Code)
			require.Zero(t, ledger.TotalActiveHolds())
			require.Zero(t, ledger.TotalActivePosts())
			require.Zero(t, ledger.TotalBindings())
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

type cellTwoStageTestUpstream struct {
	*anthropicHTTPUpstreamRecorder
	modelsJSON string
}

func (u *cellTwoStageTestUpstream) Do(req *http.Request, proxyURL string, accountID int64, accountConcurrency int) (*http.Response, error) {
	if req != nil && req.Method == http.MethodGet && strings.HasSuffix(req.URL.Path, "/v1/models") {
		body := u.modelsJSON
		if body == "" {
			body = `{"data":[{"id":"claude-sonnet-5-6"},{"id":"claude-sonnet-5-5"},{"id":"claude-sonnet-4-5"}]}`
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"application/json"}},
			Body:       io.NopCloser(strings.NewReader(body)),
		}, nil
	}
	return u.anthropicHTTPUpstreamRecorder.Do(req, proxyURL, accountID, accountConcurrency)
}

func (u *cellTwoStageTestUpstream) DoWithTLS(req *http.Request, proxyURL string, accountID int64, accountConcurrency int, profile *tlsfingerprint.Profile) (*http.Response, error) {
	return u.Do(req, proxyURL, accountID, accountConcurrency)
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
		upstream := &cellTwoStageTestUpstream{
			anthropicHTTPUpstreamRecorder: &anthropicHTTPUpstreamRecorder{resp: &http.Response{
				StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"text/event-stream"}},
				Body: io.NopCloser(strings.NewReader("data: {\"type\":\"message_start\",\"message\":{\"id\":\"probe\"}}\n\ndata: {\"type\":\"message_stop\"}\n\n")),
			}},
		}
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
			up := &cellTwoStageTestUpstream{
				anthropicHTTPUpstreamRecorder: &anthropicHTTPUpstreamRecorder{resp: &http.Response{
					StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"text/event-stream"}},
					Body: io.NopCloser(strings.NewReader(stream)),
				}},
			}
			svc := &AccountTestService{accountRepo: &cellLifecycleTestRepo{account: a}, cfg: &config.Config{}, httpUpstream: up}
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodPost, "/admin/accounts/1/test", nil)
			require.Error(t, svc.TestAccountConnection(c, a.ID, "claude-sonnet-5-5", "", AccountTestModeDefault))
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

func TestCellContinuationTerminalRateLimitReleasesHold(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const (
		groupID      int64 = 920
		startBody          = `{"model":"claude-sonnet-5-5","stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"read a.txt"}]}`
		contBody           = `{"model":"claude-sonnet-5-5","stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"read a.txt"},{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"Read","input":{"path":"a.txt"}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok"}]}]}`
		toolUseReply       = `{"id":"msg_tool","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"tool_use","id":"toolu_1","name":"Read","input":{"path":"a.txt"}}],"stop_reason":"tool_use","usage":{"input_tokens":10,"output_tokens":5}}`
	)

	t.Run("continuation 429 with accepted + X-AGW-Turn-Terminal releases run_holds and strips X-AGW headers", func(t *testing.T) {
		a := lifecycleTestAccount()
		a.ID = 921
		a.Priority = 1
		a.Credentials["api_key"] = "cell-a-key"
		a.Extra["auth_mode"] = "env"
		b := lifecycleTestAccount()
		b.ID = 922
		b.Priority = 2
		b.Credentials["api_key"] = "cell-b-key"
		b.Extra["cell_id"] = "cell-02"
		b.Extra["auth_mode"] = "env"

		grp := &Group{ID: groupID, Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true}
		ledger := newServiceTestMemLedger(t, grp, a, b)

		var seenKeys []string
		step := 0
		s := &GatewayService{
			cfg: &config.Config{},
			httpUpstream: funcHTTPUpstream{fn: func(req *http.Request) (*http.Response, error) {
				seenKeys = append(seenKeys, req.Header.Get("X-Api-Key"))
				step++
				if step == 1 {
					h1 := make(http.Header)
					h1.Set("Content-Type", "application/json")
					h1.Set("X-AGW-Segment-Outcome", "accepted")
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     h1,
						Body:       io.NopCloser(strings.NewReader(toolUseReply)),
					}, nil
				}
				h2 := make(http.Header)
				h2.Set("Content-Type", "application/json")
				h2.Set("Retry-After", "25")
				h2.Set("X-AGW-Segment-Outcome", "accepted")
				h2.Set("X-AGW-Turn-Terminal", "true")
				h2.Set("X-AGW-Billable-Usage", `{"input_tokens":0,"output_tokens":0,"cache_creation_input_tokens":0,"cache_read_input_tokens":0}`)
				return &http.Response{
					StatusCode: http.StatusTooManyRequests,
					Header:     h2,
					Body:       io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"rate_limit_error","message":"upstream_rate_limited"}}`)),
				}, nil
			}},
		}
		wireServiceTestTurnstile(s, ledger, a, b)

		apiKey := &APIKey{ID: 1, UserID: 1, GroupID: new(groupID), Group: grp}

		// 1. Start turn -> tool_use leaves an active tool_wait run_hold on cell A.
		w1 := httptest.NewRecorder()
		c1, _ := gin.CreateTestContext(w1)
		c1.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		c1.Request.Header.Set(claudeCodeSessionHeader, "sess-cont-429-terminal")
		handled, _, _, err := runServiceTurnstile(t.Context(), s, c1, apiKey, []byte(startBody), "claude-sonnet-5-5", false, false, 1)
		require.True(t, handled)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, w1.Code)
		exists, provisional, _, _, _, _ := ledger.InspectHoldView(a.ID, "sess-cont-429-terminal")
		require.True(t, exists, "tool_use turn must hold session slot")
		require.False(t, provisional)

		// 2. Continuation receives 429 + accepted + X-AGW-Turn-Terminal: true -> sanitized 429, zero X-AGW-* headers, run_holds released immediately.
		w2 := httptest.NewRecorder()
		c2, _ := gin.CreateTestContext(w2)
		c2.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		c2.Request.Header.Set(claudeCodeSessionHeader, "sess-cont-429-terminal")
		handled, billingResult, _, err := runServiceTurnstile(t.Context(), s, c2, apiKey, []byte(contBody), "claude-sonnet-5-5", false, false, 1)
		require.True(t, handled)
		require.NoError(t, err)
		require.Nil(t, billingResult, "zero billable replay header must not double-bill")
		require.Equal(t, []string{"cell-a-key", "cell-a-key"}, seenKeys, "bound continuation must stay on cell A without failover")
		require.Equal(t, http.StatusTooManyRequests, w2.Code)
		require.Contains(t, w2.Body.String(), `"rate_limit_error"`)
		require.Equal(t, "25", w2.Header().Get("Retry-After"))
		for name := range w2.Header() {
			require.False(t, strings.HasPrefix(strings.ToLower(name), "x-agw-"), "must strip internal header %s", name)
		}
		exists, _, _, _, _, _ = ledger.InspectHoldView(a.ID, "sess-cont-429-terminal")
		require.False(t, exists, "terminal continuation 429 must immediately release run_holds")
		require.Zero(t, ledger.TotalActiveHolds())
		require.Zero(t, ledger.TotalActivePosts())
	})

	t.Run("negative control: continuation 409 without X-AGW-Turn-Terminal retains active run_hold", func(t *testing.T) {
		a := lifecycleTestAccount()
		a.ID = 923
		a.Credentials["api_key"] = "cell-a-key"
		a.Extra["auth_mode"] = "env"
		grp := &Group{ID: groupID, Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true}
		ledger := newServiceTestMemLedger(t, grp, a)

		step := 0
		s := &GatewayService{
			cfg: &config.Config{},
			httpUpstream: funcHTTPUpstream{fn: func(req *http.Request) (*http.Response, error) {
				step++
				if step == 1 {
					h1 := make(http.Header)
					h1.Set("Content-Type", "application/json")
					h1.Set("X-AGW-Segment-Outcome", "accepted")
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     h1,
						Body:       io.NopCloser(strings.NewReader(toolUseReply)),
					}, nil
				}
				h2 := make(http.Header)
				h2.Set("Content-Type", "application/json")
				h2.Set("X-AGW-Segment-Outcome", "accepted")
				return &http.Response{
					StatusCode: http.StatusConflict,
					Header:     h2,
					Body:       io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"invalid_request_error","message":"turn_interrupted"}}`)),
				}, nil
			}},
		}
		wireServiceTestTurnstile(s, ledger, a)
		apiKey := &APIKey{ID: 1, UserID: 1, GroupID: new(groupID), Group: grp}

		w1 := httptest.NewRecorder()
		c1, _ := gin.CreateTestContext(w1)
		c1.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		c1.Request.Header.Set(claudeCodeSessionHeader, "sess-cont-409-retain")
		handled, _, _, err := runServiceTurnstile(t.Context(), s, c1, apiKey, []byte(startBody), "claude-sonnet-5-5", false, false, 1)
		require.True(t, handled)
		require.NoError(t, err)

		w2 := httptest.NewRecorder()
		c2, _ := gin.CreateTestContext(w2)
		c2.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		c2.Request.Header.Set(claudeCodeSessionHeader, "sess-cont-409-retain")
		handled, _, _, err = runServiceTurnstile(t.Context(), s, c2, apiKey, []byte(contBody), "claude-sonnet-5-5", false, false, 1)
		require.True(t, handled)
		require.NoError(t, err)
		require.Equal(t, http.StatusConflict, w2.Code)
		exists, _, _, _, _, _ := ledger.InspectHoldView(a.ID, "sess-cont-409-retain")
		require.True(t, exists, "non-terminal 409 without X-AGW-Turn-Terminal must retain active run_hold")
	})
}

func TestSQDT01_ServiceCellAdmits_ZeroPenetrationOnThreshold_TransientOverloadAllowed(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	resetAt := now.Add(time.Hour)
	a := lifecycleTestAccount()
	a.ID = 955
	a.Credentials["account_scheduling_threshold"] = 95
	a.Extra["quota_snapshot"] = map[string]any{
		"windows": []any{
			map[string]any{
				"kind":        "five_hour",
				"utilization": 96.0,
				"freshness":   "fresh",
				"observed_at": now.Format(time.RFC3339Nano),
				"resets_at":   resetAt.Format(time.RFC3339Nano),
			},
		},
	}

	// Scheduling threshold MUST NOT be penetrated even with PenetratesHardCooldown=true.
	threshActive, threshUntil := a.CellSchedulingThresholdDetail("claude-sonnet-5-5", now, 0)
	require.True(t, threshActive)
	require.Equal(t, resetAt, threshUntil)
	baseState, _ := a.CellBaseHardCooldownDetail("claude-sonnet-5-5", now)
	require.Empty(t, baseState)

	require.False(t, a.CellAdmits(CellPost{
		Model:                  "claude-sonnet-5-5",
		ToolResult:             true,
		PenetratesHardCooldown: true,
	}, now))

	// Under 95% with transient OverloadUntil -> PenetratesHardCooldown=true MUST still be admitted.
	ovUntil := now.Add(5 * time.Minute)
	a.OverloadUntil = &ovUntil
	a.Extra["quota_snapshot"] = map[string]any{
		"windows": []any{
			map[string]any{
				"kind":        "five_hour",
				"utilization": 50.0,
				"freshness":   "fresh",
				"observed_at": now.Format(time.RFC3339Nano),
				"resets_at":   resetAt.Format(time.RFC3339Nano),
			},
		},
	}
	threshActive2, _ := a.CellSchedulingThresholdDetail("claude-sonnet-5-5", now, 0)
	require.False(t, threshActive2)
	baseState2, baseUntil2 := a.CellBaseHardCooldownDetail("claude-sonnet-5-5", now)
	require.Equal(t, "overloaded", baseState2)
	require.Equal(t, ovUntil, baseUntil2)

	require.True(t, a.CellAdmits(CellPost{
		Model:                  "claude-sonnet-5-5",
		ToolResult:             true,
		PenetratesHardCooldown: true,
	}, now))
}
