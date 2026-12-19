//go:build integration

package repository

import (
	"context"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// Exercise the same Forward -> RecordUsage handoff as Messages, with the real
// HTTPS transport, parser, pricing, debit and usage log repositories.
func TestToolGatewayPostgresSettlement(t *testing.T) {
	ctx := context.Background()
	session := uuid.NewString()
	client := testEntClient(t)
	cfg := &config.Config{}
	cfg.Security.URLAllowlist.Enabled = true
	cfg.Security.URLAllowlist.AllowPrivateHosts = true
	cfg.Security.URLAllowlist.UpstreamHosts = []string{"127.0.0.1"}
	node := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/messages/count_tokens" || r.URL.Query().Has("busy") {
			status := http.StatusConflict
			if r.URL.Path == "/v1/messages/count_tokens" {
				status = http.StatusServiceUnavailable
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			fmt.Fprint(w, `{"error":"cell_state"}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("X-Request-Id", uuid.NewString())
		output, stop := 5, "tool_use"
		if r.URL.Query().Get("segment") == "2" {
			output, stop = 7, "end_turn"
		}
		fmt.Fprintf(w, "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":20,\"cache_creation_input_tokens\":4,\"cache_read_input_tokens\":10}}}\n\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":%q},\"usage\":{\"output_tokens\":%d}}\n\ndata: {\"type\":\"message_stop\"}\n\n", stop, output)
	}))
	defer node.Close()
	cfg.Gateway.ToolGatewayCAFile = filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(cfg.Gateway.ToolGatewayCAFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: node.Certificate().Raw}), 0600))
	cleanup := &toolGatewayFixtureCleanup{}
	registerToolGatewayCleanup(t, cleanup)
	group := mustCreateGroup(t, client, &service.Group{Name: session, RateMultiplier: 2})
	cleanup.groupIDs = append(cleanup.groupIDs, group.ID)
	user := mustCreateUser(t, client, &service.User{Balance: 5})
	cleanup.userIDs = append(cleanup.userIDs, user.ID)
	key := mustCreateApiKey(t, client, &service.APIKey{UserID: user.ID, GroupID: &group.ID, Key: uuid.NewString(), Name: "cell-test"})
	cleanup.apiKeyIDs = append(cleanup.apiKeyIDs, key.ID)
	key.Group = group
	account := mustCreateAccount(t, client, &service.Account{Name: session, Type: service.AccountTypeAPIKey, Credentials: map[string]any{"base_url": node.URL, "api_key": "dummy"}, Extra: map[string]any{"tool_gateway_mode": true, "cell_id": "cell-1", "auth_mode": "env"}})
	cleanup.accountIDs = append(cleanup.accountIDs, account.ID)
	accounts := NewAccountRepository(client, integrationDB, nil)
	usageLogs := NewUsageLogRepository(client, integrationDB)
	limits := service.NewRateLimitService(accounts, usageLogs, cfg, nil, nil)
	gw := service.NewGatewayService(accounts, nil, usageLogs, NewUsageBillingRepository(client, integrationDB), nil, nil, nil, nil, cfg, nil, nil, service.NewBillingService(cfg, nil), limits, nil, nil, NewHTTPUpstream(cfg), &service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	for i := 0; i < 3; i++ {
		for _, tc := range []struct {
			path   string
			status int
		}{{"/v1/messages?busy", 409}, {"/v1/messages/count_tokens", 503}} {
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest("POST", tc.path, nil)
			p := &service.ParsedRequest{Body: service.NewRequestBodyRef([]byte(`{"model":"claude-sonnet-4.5"}`))}
			if tc.status == 409 {
				r, err := gw.Forward(ctx, c, account, p)
				require.Nil(t, r)
				require.ErrorIs(t, err, service.ErrCellResponseWritten)
			} else {
				require.NoError(t, gw.ForwardCountTokens(ctx, c, account, p))
			}
			require.Equal(t, tc.status, w.Code)
		}
	}
	var healthy bool
	require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT status='active' AND schedulable AND coalesce(error_message,'')='' AND rate_limited_at IS NULL AND overload_until IS NULL AND temp_unschedulable_until IS NULL FROM accounts WHERE id=$1`, account.ID).Scan(&healthy))
	require.True(t, healthy)
	for i := 1; i <= 2; i++ {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", fmt.Sprintf("/v1/messages?segment=%d", i), nil)
		c.Request.Header.Set("X-Claude-Code-Session-Id", session)
		body := []byte(`{"model":"claude-sonnet-4.5","stream":true}`)
		p, err := service.ParseGatewayRequest(service.NewRequestBodyRef(body), service.PlatformAnthropic)
		require.NoError(t, err)
		result, err := gw.Forward(ctx, c, account, p)
		require.NoError(t, err)
		require.NoError(t, gw.RecordUsage(ctx, &service.RecordUsageInput{Result: result, Account: account, User: user, APIKey: key, SessionID: service.ClaudeCodeSessionIDFromHeader(c)}))
	}
	rows, err := integrationDB.QueryContext(ctx, `SELECT input_tokens,output_tokens,cache_creation_tokens,cache_read_tokens,actual_cost FROM usage_logs WHERE user_id=$1 AND account_id=$2 AND session_id=$3 ORDER BY id`, user.ID, account.ID, session)
	require.NoError(t, err)
	defer rows.Close()
	for i, wantCost := range []float64{0.000306, 0.000366} {
		require.True(t, rows.Next())
		var a, b, c, d int
		var cost float64
		require.NoError(t, rows.Scan(&a, &b, &c, &d, &cost))
		require.Equal(t, []int{20, 5 + 2*i, 4, 10}, []int{a, b, c, d})
		require.InDelta(t, wantCost, cost, 1e-10)
	}
	require.False(t, rows.Next())
	require.NoError(t, rows.Err())
	var balance float64
	require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT balance FROM users WHERE id=$1`, user.ID).Scan(&balance))
	require.InDelta(t, 4.999328, balance, 1e-10)
}
