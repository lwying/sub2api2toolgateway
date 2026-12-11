//go:build integration

package repository

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

type toolGatewayFixtureCleanup struct {
	groupIDs   []int64
	userIDs    []int64
	apiKeyIDs  []int64
	accountIDs []int64
}

func registerToolGatewayCleanup(t *testing.T, cleanup *toolGatewayFixtureCleanup) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		accountIDs := append([]int64(nil), cleanup.accountIDs...)
		if len(cleanup.groupIDs) > 0 {
			rows, err := integrationDB.QueryContext(ctx,
				`SELECT DISTINCT account_id FROM account_groups WHERE group_id = ANY($1)`,
				pq.Array(cleanup.groupIDs),
			)
			require.NoError(t, err)
			for rows.Next() {
				var id int64
				require.NoError(t, rows.Scan(&id))
				accountIDs = append(accountIDs, id)
			}
			require.NoError(t, rows.Err())
			require.NoError(t, rows.Close())
		}

		apiKeyIDs := append([]int64(nil), cleanup.apiKeyIDs...)
		if len(cleanup.userIDs) > 0 || len(cleanup.groupIDs) > 0 {
			rows, err := integrationDB.QueryContext(ctx,
				`SELECT DISTINCT id FROM api_keys WHERE user_id = ANY($1) OR group_id = ANY($2)`,
				pq.Array(cleanup.userIDs), pq.Array(cleanup.groupIDs),
			)
			require.NoError(t, err)
			for rows.Next() {
				var id int64
				require.NoError(t, rows.Scan(&id))
				apiKeyIDs = append(apiKeyIDs, id)
			}
			require.NoError(t, rows.Err())
			require.NoError(t, rows.Close())
		}

		if len(cleanup.groupIDs) > 0 {
			_, err := integrationDB.ExecContext(ctx, `DELETE FROM tool_gateway_run_holds WHERE group_id = ANY($1)`, pq.Array(cleanup.groupIDs))
			require.NoError(t, err)
			_, err = integrationDB.ExecContext(ctx, `DELETE FROM tool_gateway_session_bindings WHERE group_id = ANY($1)`, pq.Array(cleanup.groupIDs))
			require.NoError(t, err)
			_, err = integrationDB.ExecContext(ctx, `DELETE FROM scheduler_outbox WHERE group_id = ANY($1)`, pq.Array(cleanup.groupIDs))
			require.NoError(t, err)
		}
		if len(cleanup.userIDs) > 0 {
			_, err := integrationDB.ExecContext(ctx, `DELETE FROM tool_gateway_run_holds WHERE user_id = ANY($1)`, pq.Array(cleanup.userIDs))
			require.NoError(t, err)
			_, err = integrationDB.ExecContext(ctx, `DELETE FROM tool_gateway_session_bindings WHERE user_id = ANY($1)`, pq.Array(cleanup.userIDs))
			require.NoError(t, err)
			_, err = integrationDB.ExecContext(ctx, `DELETE FROM tool_gateway_session_owners WHERE user_id = ANY($1)`, pq.Array(cleanup.userIDs))
			require.NoError(t, err)
			_, err = integrationDB.ExecContext(ctx, `DELETE FROM usage_logs WHERE user_id = ANY($1)`, pq.Array(cleanup.userIDs))
			require.NoError(t, err)
		}
		if len(apiKeyIDs) > 0 {
			_, err := integrationDB.ExecContext(ctx, `DELETE FROM usage_billing_dedup WHERE api_key_id = ANY($1)`, pq.Array(apiKeyIDs))
			require.NoError(t, err)
			_, err = integrationDB.ExecContext(ctx, `DELETE FROM usage_logs WHERE api_key_id = ANY($1)`, pq.Array(apiKeyIDs))
			require.NoError(t, err)
			_, err = integrationDB.ExecContext(ctx, `DELETE FROM api_keys WHERE id = ANY($1)`, pq.Array(apiKeyIDs))
			require.NoError(t, err)
		}
		if len(accountIDs) > 0 {
			_, err := integrationDB.ExecContext(ctx, `DELETE FROM tool_gateway_run_holds WHERE account_id = ANY($1)`, pq.Array(accountIDs))
			require.NoError(t, err)
			_, err = integrationDB.ExecContext(ctx, `DELETE FROM tool_gateway_session_bindings WHERE account_id = ANY($1)`, pq.Array(accountIDs))
			require.NoError(t, err)
			_, err = integrationDB.ExecContext(ctx, `DELETE FROM tool_gateway_cell_admissions WHERE account_id = ANY($1)`, pq.Array(accountIDs))
			require.NoError(t, err)
			_, err = integrationDB.ExecContext(ctx, `DELETE FROM usage_logs WHERE account_id = ANY($1)`, pq.Array(accountIDs))
			require.NoError(t, err)
			_, err = integrationDB.ExecContext(ctx, `DELETE FROM scheduler_outbox WHERE account_id = ANY($1)`, pq.Array(accountIDs))
			require.NoError(t, err)
			_, err = integrationDB.ExecContext(ctx, `DELETE FROM account_groups WHERE account_id = ANY($1)`, pq.Array(accountIDs))
			require.NoError(t, err)
			_, err = integrationDB.ExecContext(ctx, `DELETE FROM accounts WHERE id = ANY($1)`, pq.Array(accountIDs))
			require.NoError(t, err)
		}
		if len(cleanup.groupIDs) > 0 {
			_, err := integrationDB.ExecContext(ctx, `DELETE FROM account_groups WHERE group_id = ANY($1)`, pq.Array(cleanup.groupIDs))
			require.NoError(t, err)
			_, err = integrationDB.ExecContext(ctx, `DELETE FROM groups WHERE id = ANY($1)`, pq.Array(cleanup.groupIDs))
			require.NoError(t, err)
		}
		if len(cleanup.userIDs) > 0 {
			_, err := integrationDB.ExecContext(ctx, `DELETE FROM users WHERE id = ANY($1)`, pq.Array(cleanup.userIDs))
			require.NoError(t, err)
		}
		if integrationRedis != nil {
			for _, gid := range cleanup.groupIDs {
				for _, pattern := range []string{
					fmt.Sprintf("tg_pin:%d:*", gid),
					fmt.Sprintf("tg_wait:{%d}:*", gid),
				} {
					var cursor uint64
					for {
						keys, next, err := integrationRedis.Scan(ctx, cursor, pattern, 200).Result()
						require.NoError(t, err)
						if len(keys) > 0 {
							require.NoError(t, integrationRedis.Unlink(ctx, keys...).Err())
						}
						cursor = next
						if cursor == 0 {
							break
						}
					}
				}
			}
		}
	})
}

type cellRoutingLab struct {
	up      *cellHTTPRecorder
	gateway *service.GatewayService
	key     *service.APIKey
	ids     []int64
	group   int64
}

func newCellRoutingLab(t *testing.T) cellRoutingLab {
	t.Helper()
	ctx := context.Background()
	cl := testEntClient(t)
	accounts := NewAccountRepository(cl, integrationDB, nil)
	cleanup := &toolGatewayFixtureCleanup{}
	registerToolGatewayCleanup(t, cleanup)
	group := mustCreateGroup(t, cl, &service.Group{Name: uuid.NewString(), RateMultiplier: 1})
	cleanup.groupIDs = append(cleanup.groupIDs, group.ID)
	user := mustCreateUser(t, cl, &service.User{})
	cleanup.userIDs = append(cleanup.userIDs, user.ID)
	key := mustCreateApiKey(t, cl, &service.APIKey{UserID: user.ID, GroupID: &group.ID})
	cleanup.apiKeyIDs = append(cleanup.apiKeyIDs, key.ID)
	key.Group = group
	up := &cellHTTPRecorder{}
	gw := service.NewGatewayService(accounts, NewGroupRepository(cl, integrationDB), nil, nil, nil, nil, nil, nil, &config.Config{}, nil, service.NewConcurrencyService(NewConcurrencyCache(integrationRedis, 15, 30)), nil, nil, nil, nil, up, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	gw.SetCellPins(NewCellPinStore(integrationDB, integrationRedis))
	lab := cellRoutingLab{up: up, gateway: gw, key: key, group: group.ID}
	for i := range 2 {
		a := mustCreateAccount(t, cl, &service.Account{Name: uuid.NewString(), Type: service.AccountTypeAPIKey, Concurrency: 1, Extra: map[string]any{"tool_gateway_mode": true, "cell_id": fmt.Sprintf("g%d-c%d", group.ID, i)}, Credentials: map[string]any{"api_key": uuid.NewString(), "base_url": "https://node.example"}})
		cleanup.accountIDs = append(cleanup.accountIDs, a.ID)
		require.NoError(t, accounts.BindGroups(ctx, a.ID, []int64{group.ID}))
		admitFixtureCell(t, a.ID)
		lab.ids = append(lab.ids, a.ID)
	}
	return lab
}

// Short fixture names are unique to a lab; UUIDs can be deliberately shared across groups.
func (l cellRoutingLab) sessionID(id string) string {
	if len(id) == 256 {
		return id
	}
	if _, err := uuid.Parse(id); err == nil {
		return id
	}
	return fmt.Sprintf("lab-%d-%s", l.group, id)
}
func (l cellRoutingLab) route(ctx context.Context, id string, history bool) (*service.CellRoute, error) {
	body := `{"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hi"}]}`
	if history {
		body = `{"messages":[{"role":"user","content":[{"type":"tool_result"}]}]}`
	}
	return l.routeBody(ctx, id, body)
}

func (l cellRoutingLab) routeBody(ctx context.Context, id, body string) (*service.CellRoute, error) {
	hdr := http.Header{}
	hdr.Set("X-Claude-Code-Session-Id", l.sessionID(id))
	count := l.up.count.Load()
	route, err := l.gateway.RouteCell(ctx, l.key, hdr, []byte(body), "", "claude-sonnet-4.5", count)
	if err != nil || route == nil {
		return route, err
	}
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/v1/messages", strings.NewReader(body))
	c.Request.Header = hdr
	p := &service.ParsedRequest{CellRoute: route, Stream: l.up.stream.Load(), Model: "claude-sonnet-4.5", Body: service.NewRequestBodyRef([]byte(body))}
	if count {
		err = l.gateway.ForwardCountTokens(ctx, c, route.Selection.Account, p)
	} else {
		_, err = l.gateway.Forward(ctx, c, route.Selection.Account, p)
	}
	if err != nil {
		route.Selection.ReleaseFunc()
		return nil, err
	}
	return route, nil
}
func TestCellRoutingWarmSchedulerProjection(t *testing.T) {
	l := newCellRoutingLab(t)
	ctx := context.Background()
	cl := testEntClient(t)
	accounts := NewAccountRepository(cl, integrationDB, nil)
	groups := NewGroupRepository(cl, integrationDB)
	cache := NewSchedulerCache(integrationRedis)
	bucket := service.SchedulerBucket{GroupID: l.group, Platform: service.PlatformAnthropic, Mode: service.SchedulerModeMixed}
	candidates, err := accounts.GetByIDs(ctx, l.ids)
	require.NoError(t, err)
	rows := make([]service.Account, len(candidates))
	for i, a := range candidates {
		rows[i] = *a
	}
	token, err := cache.CaptureBucketWriteToken(ctx, bucket)
	require.NoError(t, err)
	require.NoError(t, cache.SetSnapshot(ctx, bucket, token, rows))
	snapshot, hit, err := cache.GetSnapshot(ctx, bucket)
	require.NoError(t, err)
	require.True(t, hit)
	require.Len(t, snapshot, 2)
	snap := service.NewSchedulerSnapshotService(cache, nil, accounts, groups, &config.Config{})
	l.gateway = service.NewGatewayService(accounts, groups, nil, nil, nil, nil, nil, nil, &config.Config{}, snap, service.NewConcurrencyService(NewConcurrencyCache(integrationRedis, 15, 30)), nil, nil, nil, nil, l.up, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	l.gateway.SetCellPins(NewCellPinStore(integrationDB, integrationRedis))
	route, err := l.route(ctx, uuid.NewString(), false)
	require.NoError(t, err)
	route.Selection.ReleaseFunc()
}

func TestCellRoutingDurableAndExclusive(t *testing.T) {
	l := newCellRoutingLab(t)
	ctx := context.Background()
	first, err := l.route(ctx, "first", false)
	require.NoError(t, err)
	defer first.Selection.ReleaseFunc()
	second, err := l.route(ctx, "second", false)
	require.NoError(t, err)
	defer second.Selection.ReleaseFunc()
	require.NotEqual(t, first.Selection.Account.ID, second.Selection.Account.ID)
	require.NoError(t, integrationRedis.Del(ctx, fmt.Sprintf("tg_pin:%d:%s", l.group, l.sessionID("first"))).Err())
	same, err := l.route(ctx, "first", true)
	require.NoError(t, err)
	require.Equal(t, first.Selection.Account.ID, same.Selection.Account.ID)
	same.Selection.ReleaseFunc()
	other := *l.key
	other.ID++
	l.key = &other
	rotated, err := l.route(ctx, "first", true)
	require.NoError(t, err)
	rotated.Selection.ReleaseFunc()
	l.key.UserID++
	_, err = l.route(ctx, "first", true)
	require.ErrorIs(t, err, service.ErrCellSessionOwner)
	l.key.UserID--
	_, err = integrationDB.Exec(`UPDATE accounts SET schedulable=false WHERE id=$1`, first.Selection.Account.ID)
	require.NoError(t, err)
	_, err = l.route(ctx, "first", true)
	require.ErrorIs(t, err, service.ErrCellUnavailable)
	_, err = l.route(ctx, "unknown", true)
	require.ErrorIs(t, err, service.ErrCellSessionOwner)
}
func TestCellQueueOrderingAndCancellation(t *testing.T) {
	l := newCellRoutingLab(t)
	ctx := context.Background()
	pins := NewCellPinStore(integrationDB, integrationRedis)
	one, err := pins.Join(ctx, l.group, 3)
	require.NoError(t, err)
	two, err := pins.Join(ctx, l.group, 3)
	require.NoError(t, err)
	three, err := pins.Join(ctx, l.group, 3)
	require.NoError(t, err)
	isFirst := func(w service.CellWaiter) bool { b, e := w.First(ctx); require.NoError(t, e); return b }
	require.True(t, isFirst(one))
	require.False(t, isFirst(two))
	require.False(t, isFirst(three))
	one.Close()
	require.True(t, isFirst(two))
	require.False(t, isFirst(three))
	two.Close()
	require.True(t, isFirst(three))
	three.Close()
	a, err := l.route(ctx, "held-a", false)
	require.NoError(t, err)
	defer a.Selection.ReleaseFunc()
	b, err := l.route(ctx, "held-b", false)
	require.NoError(t, err)
	defer b.Selection.ReleaseFunc()
	short, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	_, err = l.route(short, "cancelled", false)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Zero(t, integrationRedis.ZCard(ctx, fmt.Sprintf("tg_wait:{%d}:fifo", l.group)).Val())
	id, err := pins.Lookup(ctx, service.CellSessionKey{Group: l.group, User: l.key.UserID, ID: l.sessionID("cancelled")})
	require.NoError(t, err)
	require.Zero(t, id)
}

func TestCellRoutingExpiredSessionCannotInheritRetainedHistory(t *testing.T) {
	l := newCellRoutingLab(t)
	ctx := context.Background()
	session := uuid.NewString()
	r, err := l.route(ctx, session, false)
	require.NoError(t, err)
	r.Selection.ReleaseFunc()
	_, err = integrationDB.Exec(`UPDATE tool_gateway_session_bindings SET expires_at=now()-interval '1 second' WHERE group_id=$1 AND session_id=$2`, l.group, session)
	require.NoError(t, err)
	require.NoError(t, integrationRedis.Del(ctx, fmt.Sprintf("tg_pin:%d:%s", l.group, session)).Err())
	pins := NewCellPinStore(integrationDB, integrationRedis)
	require.NoError(t, pins.Prune(ctx))
	l.key.UserID++
	r, err = l.route(ctx, session, false)
	require.ErrorIs(t, err, service.ErrCellSessionOwner)
	require.Nil(t, r)
	other := newCellRoutingLab(t)
	r, err = other.route(ctx, session, false)
	require.ErrorIs(t, err, service.ErrCellSessionOwner)
	require.Nil(t, r)
	l.key.UserID--
	r, err = l.route(ctx, session, false)
	require.NoError(t, err)
	r.Selection.ReleaseFunc()
}

func TestCellRoutingRefusesRetargetedAccount(t *testing.T) {
	for _, field := range []string{"api_key", "base_url", "cell_id"} {
		t.Run(field, func(t *testing.T) {
			l := newCellRoutingLab(t)
			ctx := context.Background()
			session := uuid.NewString()
			r, err := l.route(ctx, session, false)
			require.NoError(t, err)
			r.Selection.ReleaseFunc()
			col := "credentials"
			value := "new-fixture-key"
			if field == "base_url" {
				value = "https://other.example"
			}
			if field == "cell_id" {
				col = "extra"
				value = "other-cell"
			}
			_, err = integrationDB.ExecContext(ctx, `UPDATE accounts SET `+col+`=`+col+` || jsonb_build_object($1::text,$2::text) WHERE id=$3`, field, value, r.Selection.Account.ID)
			require.NoError(t, err)
			for _, cold := range []bool{false, true} {
				if cold {
					require.NoError(t, integrationRedis.Del(ctx, fmt.Sprintf("tg_pin:%d:%s", l.group, session)).Err())
				}
				next, err := l.route(ctx, session, true)
				if next != nil {
					next.Selection.ReleaseFunc()
				}
				require.ErrorIs(t, err, service.ErrCellUnavailable)
				require.Nil(t, next)
			}
		})
	}
}

func TestCellRoutingBoundDoesNotFollowChangedPlatform(t *testing.T) {
	l := newCellRoutingLab(t)
	ctx := context.Background()
	r, err := l.route(ctx, "fixed", false)
	require.NoError(t, err)
	r.Selection.ReleaseFunc()
	l.key.Group.Platform = service.PlatformGemini
	r, err = l.route(ctx, "fixed", true)
	require.ErrorIs(t, err, service.ErrCellUnavailable)
	require.Nil(t, r)
}

func TestCellQueueCapacity(t *testing.T) {
	ctx := context.Background()
	s := NewCellPinStore(integrationDB, integrationRedis)
	l := newCellRoutingLab(t)
	a, err := s.Join(ctx, l.group, 1)
	require.NoError(t, err)
	defer a.Close()
	b, err := s.Join(ctx, l.group, 1)
	require.ErrorIs(t, err, service.ErrCellBusy)
	require.Nil(t, b)
}

func TestCellRoutingAllBusyWait(t *testing.T) {
	l := newCellRoutingLab(t)
	ctx := context.Background()
	a, err := l.route(ctx, "a", false)
	require.NoError(t, err)
	b, err := l.route(ctx, "b", false)
	require.NoError(t, err)
	defer b.Selection.ReleaseFunc()
	timer := time.AfterFunc(5*time.Second, a.Selection.ReleaseFunc)
	defer timer.Stop()
	start := time.Now()
	c, err := l.route(ctx, "c", false)
	require.NoError(t, err)
	defer c.Selection.ReleaseFunc()
	require.GreaterOrEqual(t, time.Since(start), 5*time.Second)
	require.Equal(t, a.Selection.Account.ID, c.Selection.Account.ID)
	start = time.Now()
	_, err = l.route(ctx, "d", false)
	require.ErrorIs(t, err, service.ErrCellBusy)
	require.GreaterOrEqual(t, time.Since(start), 30*time.Second)
	require.Less(t, time.Since(start), 34*time.Second)
	var n int
	require.NoError(t, integrationDB.QueryRow(`SELECT count(*) FROM tool_gateway_session_bindings WHERE group_id=$1 AND session_id=$2`, l.group, l.sessionID("d")).Scan(&n))
	require.Zero(t, n)
}

func TestCellSegmentReceiptPersistsOrReleasesFirstPostHold(t *testing.T) {
	for _, tc := range []struct {
		name  string
		mode  int32
		holds int
		bound bool
	}{
		{"refused", 5, 0, false},
		{"accepted", 6, 1, true},
		{"unknown", 7, 1, false},
		{"legacy_missing", 8, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := newCellRoutingLab(t)
			ctx := t.Context()
			session := uuid.NewString()
			h := make(http.Header)
			h.Set("X-Claude-Code-Session-Id", session)
			body := []byte(`{"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hi"}]}`)
			route, err := l.gateway.RouteCell(ctx, l.key, h, body, "", "claude-sonnet-4.5", false)
			require.NoError(t, err)
			l.up.mode.Store(tc.mode)
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
			c.Request.Header = h
			p := &service.ParsedRequest{CellRoute: route, Body: service.NewRequestBodyRef(body), Model: "claude-sonnet-4.5"}
			_, err = l.gateway.Forward(ctx, c, route.Selection.Account, p)
			l.gateway.CloseCellRoute(ctx, route)
			digest := sha256.Sum256([]byte(session))
			var holds, bound int
			require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT count(*) FROM tool_gateway_run_holds WHERE account_id=$1 AND session_digest=$2`, route.Selection.Account.ID, digest[:]).Scan(&holds))
			require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT count(*) FROM tool_gateway_session_bindings WHERE group_id=$1 AND session_id=$2`, l.group, session).Scan(&bound))
			require.Equal(t, tc.holds, holds)
			require.Equal(t, tc.bound, bound == 1)
			if tc.holds == 0 {
				var failover *service.UpstreamFailoverError
				require.ErrorAs(t, err, &failover)
				require.True(t, failover.CellFirstPostRefused)
				other, err := l.gateway.RouteCell(ctx, l.key, h, body, "", "claude-sonnet-4.5", false, map[int64]struct{}{route.Selection.Account.ID: {}})
				require.NoError(t, err)
				defer l.gateway.CloseCellRoute(ctx, other)
				require.NotEqual(t, route.Selection.Account.ID, other.Selection.Account.ID)
			} else {
				require.ErrorIs(t, err, service.ErrCellResponseWritten)
			}
		})
	}
}

func TestCellCooldownAllowsOriginalToolResultThroughBegin(t *testing.T) {
	l := newCellRoutingLab(t)
	ctx := t.Context()
	session := uuid.NewString()
	l.up.mode.Store(1)
	first, err := l.route(ctx, session, false)
	require.NoError(t, err)
	first.Selection.ReleaseFunc()
	_, err = integrationDB.ExecContext(ctx, `UPDATE accounts SET extra=extra||'{"upstream_health":{"state":"cooldown","sticky_only":true,"reason_code":"rate_limited"}}'::jsonb WHERE id=$1`, first.Selection.Account.ID)
	require.NoError(t, err)
	l.up.mode.Store(0)
	next, err := l.route(ctx, session, true)
	require.NoError(t, err)
	next.Selection.ReleaseFunc()
	require.Equal(t, first.Selection.Account.ID, next.Selection.Account.ID)
	next, err = l.routeBody(ctx, session, `{"messages":[{"role":"user","content":"new turn"}]}`)
	require.ErrorIs(t, err, service.ErrCellUnavailable)
	require.Nil(t, next)
}

func TestCellCooldownStartingAfterBeginAllowsOnlyActiveToolResult(t *testing.T) {
	l := newCellRoutingLab(t)
	ctx := t.Context()
	session := uuid.NewString()
	l.up.mode.Store(1)
	first, err := l.route(ctx, session, false)
	require.NoError(t, err)
	l.gateway.CloseCellRoute(ctx, first)

	header := http.Header{"X-Claude-Code-Session-Id": {session}}
	request := func(body string) *service.CellRoute {
		t.Helper()
		route, err := l.gateway.RouteCell(ctx, l.key, header, []byte(body), "", "claude-sonnet-4.5", false)
		require.NoError(t, err)
		t.Cleanup(func() { l.gateway.CloseCellRoute(context.Background(), route) })
		return route
	}
	tool := request(`{"messages":[{"role":"user","content":[{"type":"tool_result"}]}]}`)
	replay := request(`{"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hi"}]}`)
	fresh := request(`{"messages":[{"role":"user","content":"new turn"}]}`)
	accountID := first.Selection.Account.ID
	_, err = integrationDB.ExecContext(ctx, `UPDATE accounts SET extra=extra||'{"upstream_health":{"state":"cooldown"}}'::jsonb WHERE id=$1`, accountID)
	require.NoError(t, err)
	repo := NewAccountRepository(integrationEntClient, integrationDB, nil)
	latest, err := repo.GetByID(ctx, accountID)
	require.NoError(t, err)
	require.True(t, tool.Admits(latest))
	require.False(t, replay.Admits(latest))
	require.False(t, fresh.Admits(latest))
}

func TestCellCooldownRejectsUnheldToolResultAndOrdinaryRetry(t *testing.T) {
	l := newCellRoutingLab(t)
	ctx := t.Context()
	session := strings.Repeat("x", 220) + uuid.NewString()
	first, err := l.route(ctx, session, false)
	require.NoError(t, err)
	first.Selection.ReleaseFunc()
	_, err = integrationDB.ExecContext(ctx, `UPDATE accounts SET extra=extra||'{"upstream_health":{"state":"cooldown"}}'::jsonb WHERE id=$1`, first.Selection.Account.ID)
	require.NoError(t, err)

	forged, err := l.route(ctx, session, true)
	require.ErrorIs(t, err, service.ErrCellUnavailable)
	require.Nil(t, forged)
	replay, err := l.route(ctx, session, false)
	require.ErrorIs(t, err, service.ErrCellUnavailable)
	require.Nil(t, replay)
}

func TestCellCooldownRejectsInFlightOrdinaryRetry(t *testing.T) {
	l := newCellRoutingLab(t)
	ctx := t.Context()
	session := uuid.NewString()
	bound, err := l.route(ctx, session, false)
	require.NoError(t, err)
	bound.Selection.ReleaseFunc()
	header := make(http.Header)
	header.Set("X-Claude-Code-Session-Id", session)
	body := []byte(`{"messages":[{"role":"user","content":"next turn"}]}`)
	pending, err := l.gateway.RouteCell(ctx, l.key, header, body, "", "claude-sonnet-4.5", false)
	require.NoError(t, err)
	defer l.gateway.CloseCellRoute(ctx, pending)
	_, err = integrationDB.ExecContext(ctx, `UPDATE accounts SET extra=extra||'{"upstream_health":{"state":"cooldown"}}'::jsonb WHERE id=$1`, bound.Selection.Account.ID)
	require.NoError(t, err)
	other, err := l.gateway.RouteCell(ctx, l.key, header, body, "different=1", "claude-sonnet-4.5", false)
	require.ErrorIs(t, err, service.ErrCellUnavailable)
	require.Nil(t, other)
	replay, err := l.gateway.RouteCell(ctx, l.key, header, body, "", "claude-sonnet-4.5", false)
	require.ErrorIs(t, err, service.ErrCellUnavailable)
	require.Nil(t, replay)
}

func TestCellBoundRefusalReleasesOnlyExplicitlyRefusedHold(t *testing.T) {
	for _, tc := range []struct {
		name  string
		mode  int32
		holds int
	}{
		{"explicit", 4, 0},
		{"missing", 9, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := newCellRoutingLab(t)
			ctx := t.Context()
			session := uuid.NewString()
			first, err := l.route(ctx, session, false)
			require.NoError(t, err)
			first.Selection.ReleaseFunc()
			l.up.mode.Store(tc.mode)
			_, err = l.route(ctx, session, false)
			require.ErrorIs(t, err, service.ErrCellResponseWritten)
			digest := sha256.Sum256([]byte(session))
			var holds int
			require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT count(*) FROM tool_gateway_run_holds
				WHERE account_id=$1 AND session_digest=$2`, first.Selection.Account.ID, digest[:]).Scan(&holds))
			require.Equal(t, tc.holds, holds)
		})
	}
}
