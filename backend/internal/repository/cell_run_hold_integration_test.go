//go:build integration

package repository

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/handler"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/server/routes"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestCellBeginMaxMainSessions(t *testing.T) {
	for _, tc := range []struct {
		name, capacity string
		limit          int
	}{
		{"explicit limit", `{"max_scopes":12,"max_main_sessions":2}`, 2},
		{"legacy fallback", `{"max_scopes":3}`, 3},
		{"zero fallback", `{"max_scopes":3,"max_main_sessions":0}`, 3},
		{"malformed fallback", `{"max_scopes":3,"max_main_sessions":"invalid"}`, 3},
		{"clamped to scopes", `{"max_scopes":2,"max_main_sessions":12}`, 2},
		{"oversized stored limit", `{"max_scopes":2,"max_main_sessions":"999999999999"}`, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := newCellRoutingLab(t)
			ctx := t.Context()
			account := l.ids[0]
			_, err := integrationDB.ExecContext(ctx, `UPDATE accounts SET extra=extra || $2::jsonb WHERE id=$1`, account, tc.capacity)
			require.NoError(t, err)
			var target []byte
			require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT target_digest FROM tool_gateway_cell_admissions WHERE account_id=$1`, account).Scan(&target))
			pins := NewCellPinStore(integrationDB, integrationRedis)
			newPost := func() *service.CellPost {
				return &service.CellPost{
					Key:     service.CellSessionKey{Group: l.group, User: l.key.UserID, ID: uuid.NewString()},
					Account: account, Target: [32]byte(target), Fence: uuid.NewString(), New: true,
				}
			}
			first := newPost()
			require.NoError(t, pins.Begin(ctx, first, false))
			require.NoError(t, pins.Accept(ctx, *first))
			for i := 1; i < tc.limit; i++ {
				require.NoError(t, pins.Begin(ctx, newPost(), false))
			}
			require.ErrorIs(t, pins.Begin(ctx, newPost(), false), service.ErrCellBusy)

			// A continuation and overlapping Subagent POSTs share the bound session key.
			bound := *first
			bound.New = false
			for _, continuation := range []bool{true, false, false} {
				bound.Continuation = continuation
				bound.Fence = uuid.NewString()
				require.NoError(t, pins.Begin(ctx, &bound, true))
			}
			var holds int
			require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT count(*) FROM tool_gateway_run_holds WHERE account_id=$1`, account).Scan(&holds))
			require.Equal(t, tc.limit, holds)
		})
	}
}

func TestCellHoldSurvivesToolWaitAndDisconnect(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprint(stream), func(t *testing.T) {
			l := newCellRoutingLab(t)
			ctx := context.Background()
			l.up.mode.Store(1)
			l.up.stream.Store(stream)
			session := uuid.NewString()
			r, err := l.route(ctx, session, false)
			require.NoError(t, err)
			original := r.Selection.Account.ID
			r.Selection.ReleaseFunc()
			for _, id := range l.ids {
				if id != original {
					_, err = integrationDB.Exec(`UPDATE accounts SET schedulable=false WHERE id=$1`, id)
					require.NoError(t, err)
				}
			}
			expectBusy := func() {
				c, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
				defer cancel()
				next, e := l.route(c, uuid.NewString(), false)
				if next != nil {
					next.Selection.ReleaseFunc()
				}
				require.Error(t, e)
			}
			expectBusy()
			// An overlapping refusal and an unknown transport outcome must not free this Run.
			l.up.mode.Store(4)
			_, err = l.route(ctx, session, true)
			require.ErrorIs(t, err, service.ErrCellResponseWritten)
			expectBusy()

			l.up.mode.Store(0)
			next, err := l.route(ctx, session, true)
			require.NoError(t, err)
			require.Equal(t, original, next.Selection.Account.ID)
			next.Selection.ReleaseFunc()
			fresh, err := l.route(ctx, uuid.NewString(), false)
			require.NoError(t, err)
			fresh.Selection.ReleaseFunc()
			l.up.mode.Store(2)
			_, err = l.route(ctx, session, true)
			require.Error(t, err)
			expectBusy()
			// A later terminal cannot settle a different POST's unknown outcome.
			l.up.mode.Store(0)
			next, err = l.route(ctx, session, true)
			require.NoError(t, err)
			next.Selection.ReleaseFunc()
			expectBusy()
		})
	}
}

func TestCellStatelessSideRequestsDoNotClaimOrReleaseMainRun(t *testing.T) {
	l := newCellRoutingLab(t)
	ctx := context.Background()
	const sideBody = `{"tools":[],"messages":[{"role":"user","content":"hi"},{"role":"assistant","content":"hello"},{"role":"user","content":"title?"}]}`

	main := uuid.NewString()
	l.up.mode.Store(1) // Leave the main Run waiting for a tool result.
	route, err := l.route(ctx, main, false)
	require.NoError(t, err)
	l.gateway.CloseCellRoute(ctx, route)
	mainAccount := route.Selection.Account.ID

	l.up.mode.Store(0)
	route, err = l.routeBody(ctx, main, sideBody)
	require.NoError(t, err)
	l.gateway.CloseCellRoute(ctx, route)
	require.Equal(t, mainAccount, route.Selection.Account.ID)

	ledger := func(id string) []int {
		t.Helper()
		digest := sha256.Sum256([]byte(id))
		var owners, bindings, holds, posts int
		require.NoError(t, integrationDB.QueryRow(`SELECT
			(SELECT count(*) FROM tool_gateway_session_owners WHERE session_digest=$1),
			(SELECT count(*) FROM tool_gateway_session_bindings WHERE session_id=$2),
			(SELECT count(*) FROM tool_gateway_run_holds WHERE session_digest=$1),
			(SELECT count(*) FROM tool_gateway_run_posts WHERE session_digest=$1)`, digest[:], id).Scan(&owners, &bindings, &holds, &posts))
		return []int{owners, bindings, holds, posts}
	}
	require.Equal(t, []int{1, 1, 1, 0}, ledger(main))
	side := uuid.NewString()
	route, err = l.routeBody(ctx, side, sideBody)
	require.NoError(t, err)
	l.gateway.CloseCellRoute(ctx, route)
	require.NotEqual(t, mainAccount, route.Selection.Account.ID, "the main Run still occupies its Cell")
	require.Equal(t, []int{0, 0, 0, 0}, ledger(side))
	pins := NewCellPinStore(integrationDB, integrationRedis)
	winner, err := pins.Lookup(ctx, service.CellSessionKey{Group: l.group, User: l.key.UserID, ID: side})
	require.NoError(t, err)
	require.Zero(t, winner)

	l.up.mode.Store(2)
	failed := uuid.NewString()
	_, err = l.routeBody(ctx, failed, sideBody)
	require.Error(t, err)
	require.Equal(t, []int{0, 0, 1, 1}, ledger(failed))
}

func TestCellAccepted429ReplayReleasesRunHold(t *testing.T) {
	l := newCellRoutingLab(t)
	ctx := t.Context()
	id := uuid.NewString()
	digest := sha256.Sum256([]byte(id))
	l.up.mode.Store(6) // 429 with a trusted accepted receipt.
	_, err := l.route(ctx, id, false)
	require.ErrorIs(t, err, service.ErrCellResponseWritten)
	var account int64
	var accepted bool
	var interimPosts int
	require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT account_id, accepted_order > 0,
		(SELECT count(*) FROM tool_gateway_run_posts WHERE session_digest=$1)
		FROM tool_gateway_run_holds WHERE session_digest=$1`, digest[:]).Scan(&account, &accepted, &interimPosts))
	require.True(t, accepted)
	require.Zero(t, interimPosts)
	l.up.mode.Store(0)
	route, err := l.route(ctx, id, false)
	require.NoError(t, err)
	l.gateway.CloseCellRoute(ctx, route)
	require.Equal(t, account, route.Selection.Account.ID)
	var holds, posts int
	require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT
		(SELECT count(*) FROM tool_gateway_run_holds WHERE session_digest=$1),
		(SELECT count(*) FROM tool_gateway_run_posts WHERE session_digest=$1)`, digest[:]).Scan(&holds, &posts))
	require.Zero(t, holds)
	require.Zero(t, posts)
}

func TestCellSideRequestWaitsForPendingSessionBinding(t *testing.T) {
	l := newCellRoutingLab(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	id := uuid.NewString()
	ac := l.ids[0]
	var digest []byte
	require.NoError(t, integrationDB.QueryRow(`SELECT target_digest FROM tool_gateway_cell_admissions WHERE account_id=$1`, ac).Scan(&digest))
	pins := NewCellPinStore(integrationDB, integrationRedis)
	post := service.CellPost{Key: service.CellSessionKey{Group: l.group, User: l.key.UserID, ID: id}, Account: ac, Target: [32]byte(digest), Fence: uuid.NewString(), New: true}
	require.NoError(t, pins.Begin(ctx, &post, false))

	type result struct {
		route *service.CellRoute
		err   error
	}
	done := make(chan result, 1)
	go func() {
		route, err := l.routeBody(ctx, id, `{"tools":[],"messages":[{"role":"user","content":"hi"},{"role":"assistant","content":"hello"},{"role":"user","content":"title?"}]}`)
		done <- result{route, err}
	}()
	select {
	case res := <-done:
		l.gateway.CloseCellRoute(ctx, res.route)
		t.Fatalf("side request returned before binding was confirmed: %v", res.err)
	case <-time.After(150 * time.Millisecond):
	}
	otherCtx, stopOther := context.WithTimeout(ctx, 2*time.Second)
	defer stopOther()
	other, err := l.route(otherCtx, uuid.NewString(), false)
	require.NoError(t, err, "an unrelated request can still use the idle Cell")
	l.gateway.CloseCellRoute(otherCtx, other)
	require.NotEqual(t, ac, other.Selection.Account.ID)
	require.NoError(t, pins.Accept(ctx, post))
	require.NoError(t, pins.ToolWait(ctx, post))
	require.NoError(t, pins.Wake(ctx, l.group))
	res := <-done
	require.NoError(t, res.err)
	l.gateway.CloseCellRoute(ctx, res.route)
	require.Equal(t, ac, res.route.Selection.Account.ID)
}

func TestCellFirstCount503DoesNotClaimOwnership(t *testing.T) {
	l := newCellRoutingLab(t)
	ctx := context.Background()
	id := uuid.NewString()
	l.up.count.Store(true)
	l.up.mode.Store(3)
	r, err := l.route(ctx, id, false)
	require.NoError(t, err)
	r.Selection.ReleaseFunc()
	d := sha256.Sum256([]byte(id))
	var owners, bindings, holds int
	require.NoError(t, integrationDB.QueryRow(`SELECT (SELECT count(*) FROM tool_gateway_session_owners WHERE session_digest=$1),(SELECT count(*) FROM tool_gateway_session_bindings WHERE session_id=$2),(SELECT count(*) FROM tool_gateway_run_holds WHERE session_digest=$1)`, d[:], id).Scan(&owners, &bindings, &holds))
	require.Equal(t, []int{0, 0, 0}, []int{owners, bindings, holds})
	require.Zero(t, integrationRedis.Exists(ctx, fmt.Sprintf("tg_pin:%d:%s", l.group, id)).Val())
	l.up.count.Store(false)
	l.up.mode.Store(0)
	first, err := l.route(ctx, id, false)
	require.NoError(t, err)
	l.gateway.CloseCellRoute(ctx, first)
}

func TestCellUnconfirmedAndMixedGroup(t *testing.T) {
	l := newCellRoutingLab(t)
	ctx := context.Background()
	_, err := integrationDB.Exec(`DELETE FROM tool_gateway_cell_admissions WHERE account_id IN ($1,$2)`, l.ids[0], l.ids[1])
	require.NoError(t, err)
	r, err := l.route(ctx, uuid.NewString(), false)
	require.ErrorIs(t, err, service.ErrCellUnavailable)
	require.Nil(t, r)
	admitFixtureCell(t, l.ids[0])
	id := uuid.NewString()
	r, err = l.route(ctx, id, false)
	require.NoError(t, err)
	r.Selection.ReleaseFunc()
	cl := testEntClient(t)
	normal := mustCreateAccount(t, cl, &service.Account{Name: uuid.NewString(), Type: service.AccountTypeAPIKey, Credentials: map[string]any{"api_key": "normal"}, Priority: 999})
	registerToolGatewayCleanup(t, &toolGatewayFixtureCleanup{accountIDs: []int64{normal.ID}})
	require.NoError(t, NewAccountRepository(cl, integrationDB, nil).BindGroups(ctx, normal.ID, []int64{l.group}))
	r, err = l.route(ctx, uuid.NewString(), false)
	require.NoError(t, err)
	require.Nil(t, r)
	a, err := l.gateway.SelectAccountForModel(ctx, &l.group, "", "claude-sonnet-4.5")
	require.NoError(t, err)
	require.Equal(t, normal.ID, a.ID)
	r, err = l.route(ctx, id, true)
	require.NoError(t, err)
	require.Equal(t, l.ids[0], r.Selection.Account.ID)
	r.Selection.ReleaseFunc()
}

func TestCellPublicPlatformDispatchRejectsPinnedHistory(t *testing.T) {
	l := newCellRoutingLab(t)
	ctx := context.Background()
	id := uuid.NewString()
	r, err := l.route(ctx, id, false)
	require.NoError(t, err)
	r.Selection.ReleaseFunc()
	l.key.Group.Platform = service.PlatformOpenAI
	cfg := &config.Config{}
	cfg.Gateway.MaxBodySize = 1 << 20
	h := handler.NewGatewayHandler(l.gateway, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, cfg, nil)
	engine := gin.New()
	routes.RegisterGatewayRoutes(engine, &handler.Handlers{Gateway: h, OpenAIGateway: &handler.OpenAIGatewayHandler{}, AsyncImage: handler.NewAsyncImageHandler(nil, nil)}, middleware.APIKeyAuthMiddleware(func(c *gin.Context) {
		c.Set(string(middleware.ContextKeyAPIKey), l.key)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: l.key.UserID, Concurrency: 2})
		c.Next()
	}), nil, nil, nil, nil, nil, cfg)
	for _, path := range []string{"/v1/messages", "/v1/messages/count_tokens"} {
		req := httptest.NewRequest("POST", path, strings.NewReader(`{"model":"gpt-test","messages":[{"role":"assistant","content":"history"}]}`))
		req.Header.Set("X-Claude-Code-Session-Id", id)
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, req)
		require.Equal(t, 503, w.Code, w.Body.String())
		require.Contains(t, w.Body.String(), "专属运行容器")
	}
}

func TestCellRejectedOverlapPreservesAcceptedResponse(t *testing.T) {
	l := newCellRoutingLab(t)
	ctx := context.Background()
	id := uuid.NewString()
	l.up.mode.Store(1)
	r, err := l.route(ctx, id, false)
	require.NoError(t, err)
	r.Selection.ReleaseFunc()
	s := NewCellPinStore(integrationDB, integrationRedis)
	var digest []byte
	require.NoError(t, integrationDB.QueryRow(`SELECT target_digest FROM tool_gateway_cell_admissions WHERE account_id=$1`, r.Selection.Account.ID).Scan(&digest))
	a := service.CellPost{Key: service.CellSessionKey{Group: l.group, User: l.key.UserID, ID: id}, Account: r.Selection.Account.ID, Target: [32]byte(digest), Fence: uuid.NewString()}
	b := a
	b.Fence = uuid.NewString()
	require.NoError(t, s.Begin(ctx, &a, true))
	require.NoError(t, s.Begin(ctx, &b, true))
	require.NoError(t, s.Finish(ctx, b, true))
	require.NoError(t, s.Accept(ctx, a))
	require.NoError(t, s.Finish(ctx, a, false))
	var n int
	require.NoError(t, integrationDB.QueryRow(`SELECT count(*) FROM tool_gateway_run_holds WHERE account_id=$1`, a.Account).Scan(&n))
	require.Zero(t, n)
}

func TestCellTerminalDoesNotDiscardAnUnresolvedPOST(t *testing.T) {
	l := newCellRoutingLab(t)
	ctx := context.Background()
	id := uuid.NewString()
	l.up.mode.Store(1)
	r, err := l.route(ctx, id, false)
	require.NoError(t, err)
	r.Selection.ReleaseFunc()
	s := NewCellPinStore(integrationDB, integrationRedis)
	var target []byte
	require.NoError(t, integrationDB.QueryRow(`SELECT target_digest FROM tool_gateway_cell_admissions WHERE account_id=$1`, r.Selection.Account.ID).Scan(&target))
	earlier := service.CellPost{Key: service.CellSessionKey{Group: l.group, User: l.key.UserID, ID: id}, Account: r.Selection.Account.ID, Target: [32]byte(target), Fence: uuid.NewString()}
	later := earlier
	later.Fence = uuid.NewString()
	require.NoError(t, s.Begin(ctx, &earlier, true))
	require.NoError(t, s.Begin(ctx, &later, true))
	require.NoError(t, s.Accept(ctx, later))
	require.NoError(t, s.Finish(ctx, later, false))
	var pending int
	require.NoError(t, integrationDB.QueryRow(`SELECT count(*) FROM tool_gateway_run_posts WHERE fence=$1`, earlier.Fence).Scan(&pending))
	require.Equal(t, 1, pending)
	require.NoError(t, s.Accept(ctx, earlier))
	require.NoError(t, s.Finish(ctx, earlier, false))
	require.NoError(t, integrationDB.QueryRow(`SELECT count(*) FROM tool_gateway_run_holds WHERE account_id=$1`, earlier.Account).Scan(&pending))
	require.Zero(t, pending)
}

func TestCellStaleResponseCannotClearNewHold(t *testing.T) {
	l := newCellRoutingLab(t)
	ctx := context.Background()
	l.up.mode.Store(1)
	id := uuid.NewString()
	r, err := l.route(ctx, id, false)
	require.NoError(t, err)
	r.Selection.ReleaseFunc()
	s := NewCellPinStore(integrationDB, integrationRedis)
	k := service.CellSessionKey{Group: l.group, User: l.key.UserID, ID: id}
	var target []byte
	require.NoError(t, integrationDB.QueryRow(`SELECT target_digest FROM tool_gateway_cell_admissions WHERE account_id=$1`, r.Selection.Account.ID).Scan(&target))
	old := service.CellPost{Key: k, Account: r.Selection.Account.ID, Target: [32]byte(target), Fence: uuid.NewString()}
	require.NoError(t, s.Begin(ctx, &old, true))
	require.NoError(t, s.Accept(ctx, old))
	newer := old
	newer.Fence = uuid.NewString()
	require.NoError(t, s.Begin(ctx, &newer, true))
	require.NoError(t, s.Accept(ctx, newer))
	require.NoError(t, s.Finish(ctx, old, false))
	var fence string
	require.NoError(t, integrationDB.QueryRow(`SELECT fence FROM tool_gateway_run_holds WHERE account_id=$1`, old.Account).Scan(&fence))
	require.Equal(t, newer.Fence, fence)
	require.True(t, errors.Is(s.Accept(ctx, old), service.ErrCellUnavailable))
}
