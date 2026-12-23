//go:build integration

package repository

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/handler"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

type cellHTTPRecorder struct {
	service.HTTPUpstream
	calls         [2]atomic.Int32
	mode          atomic.Int32
	stream, count atomic.Bool
}

func (u *cellHTTPRecorder) Do(r *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
	i := 0
	if r.Header.Get("X-Api-Key") == "fixture-1" {
		i = 1
	}
	u.calls[i].Add(1)
	h := http.Header{}
	h.Set("X-Request-Id", uuid.NewString())
	reason := "end_turn"
	status := 200
	switch u.mode.Load() {
	case 1:
		reason = "tool_use"
	case 2:
		return nil, errors.New("fixture transport unavailable")
	case 3:
		status = 503
	case 4:
		status = 409
		h.Set("X-AGW-Segment-Outcome", "refused_before_start")
	case 5, 6, 7, 8:
		status = 429
		outcome := map[int32]string{5: "refused_before_start", 6: "accepted", 7: "unknown"}[u.mode.Load()]
		if outcome != "" {
			h.Set("X-AGW-Segment-Outcome", outcome)
		}
	case 9:
		status = 409
	}
	body := fmt.Sprintf(`{"type":"message","stop_reason":%q,"model":"claude-sonnet-5-5","usage":{"input_tokens":3,"output_tokens":1}}`, reason)
	if u.stream.Load() {
		h.Set("Content-Type", "text/event-stream")
		body = fmt.Sprintf(`data: {"type":"message_delta","delta":{"stop_reason":%q}}

data: {"type":"message_stop"}

`, reason)
	}
	return &http.Response{StatusCode: status, Header: h, Body: io.NopCloser(strings.NewReader(body))}, nil
}
func TestCellRoutingHTTPRecoveryAndDrain(t *testing.T) {
	ctx := context.Background()
	cl := testEntClient(t)
	cfg := &config.Config{}
	accounts := NewAccountRepository(cl, integrationDB, nil)
	users := NewUserRepository(cl, integrationDB)
	cleanup := &toolGatewayFixtureCleanup{}
	registerToolGatewayCleanup(t, cleanup)
	group := mustCreateGroup(t, cl, &service.Group{Name: uuid.NewString(), RateMultiplier: 1})
	cleanup.groupIDs = append(cleanup.groupIDs, group.ID)
	user := mustCreateUser(t, cl, &service.User{Balance: 10})
	cleanup.userIDs = append(cleanup.userIDs, user.ID)
	key := mustCreateApiKey(t, cl, &service.APIKey{UserID: user.ID, GroupID: &group.ID})
	cleanup.apiKeyIDs = append(cleanup.apiKeyIDs, key.ID)
	key.Group = group
	key.User = user
	slots := service.NewConcurrencyService(NewConcurrencyCache(integrationRedis, 15, 30))
	bc := service.NewBillingCacheService(NewBillingCache(integrationRedis), users, nil, nil, nil, nil, cfg, nil)
	defer bc.Stop()
	up := &cellHTTPRecorder{}
	pins := newCellPinStore(integrationDB, integrationRedis)
	gw := service.NewGatewayService(accounts, NewGroupRepository(cl, integrationDB), NewUsageLogRepository(cl, integrationDB), NewUsageBillingRepository(cl, integrationDB), users, nil, nil, nil, cfg, nil, slots, service.NewBillingService(cfg, nil), nil, bc, nil, up, &service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	gw.SetCellLedger(NewCellLedgerAdapter(cl, integrationDB, integrationRedis, nil))
	h := handler.NewGatewayHandler(gw, nil, nil, nil, nil, slots, bc, nil, nil, nil, nil, nil, nil, cfg, nil)
	ids := map[int64]int{}
	for i := range 2 {
		a := mustCreateAccount(t, cl, &service.Account{Name: uuid.NewString(), Type: service.AccountTypeAPIKey, Concurrency: 1, Extra: map[string]any{"tool_gateway_mode": true, "cell_id": fmt.Sprint(i)}, Credentials: map[string]any{"base_url": "https://cell.example", "api_key": fmt.Sprintf("fixture-%d", i)}})
		cleanup.accountIDs = append(cleanup.accountIDs, a.ID)
		require.NoError(t, accounts.BindGroups(ctx, a.ID, []int64{group.ID}))
		admitFixtureCell(t, a.ID)
		ids[a.ID] = i
	}
	session := strings.Repeat("x", 220) + uuid.NewString() // exact 256-byte Cell wire limit
	post := func(id, role string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/v1/messages", strings.NewReader(fmt.Sprintf(`{"model":"claude-sonnet-5-5","tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":%q,"content":"test"}],"max_tokens":12}`, role)))
		c.Request.Header.Set("X-Claude-Code-Session-Id", id)
		c.Set(string(middleware.ContextKeyAPIKey), key)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: user.ID, Concurrency: 2})
		h.Messages(c)
		return w
	}
	w := post(session, "user")
	require.Equal(t, 200, w.Code, w.Body.String())
	k := service.CellSessionKey{Group: group.ID, User: user.ID, ID: session}
	winner, err := pins.Lookup(ctx, k)
	require.NoError(t, err)
	i, ok := ids[winner]
	require.True(t, ok)
	require.EqualValues(t, 1, up.calls[i].Load())
	require.NoError(t, integrationRedis.Del(ctx, pinKey(k)).Err())
	w = post(session, "assistant")
	require.Equal(t, 200, w.Code, w.Body.String())
	require.EqualValues(t, 2, up.calls[i].Load())
	_, err = integrationDB.Exec(`UPDATE accounts SET schedulable=false WHERE id=$1`, winner)
	require.NoError(t, err)
	w = post(session, "assistant")
	require.Equal(t, 503, w.Code)
	require.Contains(t, w.Body.String(), "Service temporarily unavailable. Please retry later or start a new conversation.")
	w = post(uuid.NewString(), "assistant")
	require.Equal(t, 400, w.Code)
	require.Contains(t, w.Body.String(), "conversation_not_resumable")
	require.EqualValues(t, 0, up.calls[1-i].Load())
	require.EqualValues(t, 2, up.calls[i].Load())
	// The empty queue budget must not consume a user balance or create a usage row.
	for id := range ids {
		held, err := slots.AcquireAccountSlot(ctx, id, 1)
		require.NoError(t, err)
		require.True(t, held.Acquired)
		defer held.ReleaseFunc()
	}
	balance := func() float64 {
		var b float64
		require.NoError(t, integrationDB.QueryRow(`SELECT balance FROM users WHERE id=$1`, user.ID).Scan(&b))
		return b
	}
	before := balance()
	started := time.Now()
	w = post(uuid.NewString(), "user")
	require.Equal(t, 503, w.Code, w.Body.String())
	require.GreaterOrEqual(t, time.Since(started), 30*time.Second)
	require.Equal(t, before, balance())
	require.EqualValues(t, 2, up.calls[i].Load())
	require.EqualValues(t, 0, up.calls[1-i].Load())
	var n int
	require.NoError(t, integrationDB.QueryRow(`SELECT count(*) FROM usage_logs WHERE user_id=$1 AND session_id=$2`, user.ID, session).Scan(&n))
	require.Equal(t, 2, n)
}
