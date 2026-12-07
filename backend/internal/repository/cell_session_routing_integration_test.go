//go:build integration

package repository

import (
	"context"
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
	"github.com/stretchr/testify/require"
)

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
	group := mustCreateGroup(t, cl, &service.Group{Name: uuid.NewString(), RateMultiplier: 1})
	user := mustCreateUser(t, cl, &service.User{})
	key := mustCreateApiKey(t, cl, &service.APIKey{UserID: user.ID, GroupID: &group.ID})
	key.Group = group
	up := &cellHTTPRecorder{}
	gw := service.NewGatewayService(accounts, NewGroupRepository(cl, integrationDB), nil, nil, nil, nil, nil, nil, &config.Config{}, nil, service.NewConcurrencyService(NewConcurrencyCache(integrationRedis, 15, 30)), nil, nil, nil, nil, up, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	gw.SetCellPins(NewCellPinStore(integrationDB, integrationRedis))
	lab := cellRoutingLab{up: up, gateway: gw, key: key, group: group.ID}
	for i := range 2 {
		a := mustCreateAccount(t, cl, &service.Account{Name: uuid.NewString(), Type: service.AccountTypeAPIKey, Extra: map[string]any{"tool_gateway_mode": true, "cell_id": fmt.Sprintf("g%d-c%d", group.ID, i)}, Credentials: map[string]any{"api_key": uuid.NewString(), "base_url": "https://node.example"}})
		require.NoError(t, accounts.BindGroups(ctx, a.ID, []int64{group.ID}))
		admitFixtureCell(t, a.ID)
		lab.ids = append(lab.ids, a.ID)
	}
	return lab
}

// Short fixture names are unique to a lab; UUIDs can be deliberately shared across groups.
func (l cellRoutingLab) sessionID(id string) string {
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
	route, err := l.gateway.RouteCell(ctx, l.key, hdr, []byte(body), "claude-sonnet-4.5", count)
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
