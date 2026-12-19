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

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// Exercise the Turnstile.HandleSegment -> BillingReceipt -> RecordUsage handoff
// with real PostgreSQL + Redis ledger, HTTPS transport, SSE parser, pricing,
// debit, and usage log repositories.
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
			w.Header().Set("X-AGW-Segment-Outcome", "refused_before_start")
			w.WriteHeader(status)
			_, _ = fmt.Fprint(w, `{"error":"cell_state"}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("X-AGW-Segment-Outcome", "accepted")
		w.Header().Set("X-Request-Id", uuid.NewString())
		output, stop := 5, "tool_use"
		if r.URL.Query().Get("segment") == "2" {
			output, stop = 7, "end_turn"
			w.Header().Set("X-AGW-Turn-Terminal", "true")
		}
		_, _ = fmt.Fprintf(w, "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":20,\"cache_creation_input_tokens\":4,\"cache_read_input_tokens\":10}}}\n\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":%q},\"usage\":{\"output_tokens\":%d}}\n\ndata: {\"type\":\"message_stop\"}\n\n", stop, output)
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
	account := mustCreateAccount(t, client, &service.Account{Name: session, Type: service.AccountTypeAPIKey, Concurrency: 4, Credentials: map[string]any{"base_url": node.URL, "api_key": "dummy"}, Extra: map[string]any{"tool_gateway_mode": true, "cell_id": "cell-1", "auth_mode": "env"}})
	cleanup.accountIDs = append(cleanup.accountIDs, account.ID)
	accounts := NewAccountRepository(client, integrationDB, nil)
	require.NoError(t, accounts.BindGroups(ctx, account.ID, []int64{group.ID}))
	admitFixtureCell(t, account.ID)

	usageLogs := NewUsageLogRepository(client, integrationDB)
	limits := service.NewRateLimitService(accounts, usageLogs, cfg, nil, nil)
	slots := service.NewConcurrencyService(NewConcurrencyCache(integrationRedis, 15, 30))
	ledger := NewCellLedgerAdapter(client, integrationDB, integrationRedis, nil)
	gw := service.NewGatewayService(accounts, NewGroupRepository(client, integrationDB), usageLogs, NewUsageBillingRepository(client, integrationDB), nil, nil, nil, nil, cfg, nil, slots, service.NewBillingService(cfg, nil), limits, nil, nil, NewHTTPUpstream(cfg), &service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	gw.SetCellLedger(ledger)

	for i := 0; i < 3; i++ {
		for _, tc := range []struct {
			path      string
			rawQuery  string
			countOnly bool
			status    int
		}{
			{"/v1/messages", "busy=1", false, http.StatusConflict},
			{"/v1/messages/count_tokens", "", true, http.StatusServiceUnavailable},
		} {
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			target := tc.path
			if tc.rawQuery != "" {
				target += "?" + tc.rawQuery
			}
			c.Request = httptest.NewRequest(http.MethodPost, target, nil)
			c.Request.Header.Set("X-Claude-Code-Session-Id", fmt.Sprintf("%s-probe-%d", session, i))
			body := []byte(`{"model":"claude-sonnet-4.5","messages":[{"role":"user","content":"hi"}]}`)
			handled, receipt, _ := gw.CellGateway().HandleSegment(ctx, cellgateway.SegmentRequest{
				GroupID:   &group.ID,
				UserID:    user.ID,
				Path:      tc.path,
				RawQuery:  tc.rawQuery,
				Header:    c.Request.Header,
				Body:      body,
				Model:     "claude-sonnet-4.5",
				CountOnly: tc.countOnly,
				Response:  c.Writer,
				Hooks:     gw.BuildCellSegmentHooks(c, key, service.CellSegmentCallbacks{}, nil),
			})
			require.True(t, handled)
			require.Nil(t, receipt)
			require.Equal(t, tc.status, w.Code, w.Body.String())
		}
	}
	var healthy bool
	require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT status='active' AND schedulable AND coalesce(error_message,'')='' AND rate_limited_at IS NULL AND overload_until IS NULL AND temp_unschedulable_until IS NULL FROM accounts WHERE id=$1`, account.ID).Scan(&healthy))
	require.True(t, healthy)

	for i := 1; i <= 2; i++ {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		rawQuery := fmt.Sprintf("segment=%d", i)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages?"+rawQuery, nil)
		c.Request.Header.Set("X-Claude-Code-Session-Id", session)
		body := []byte(`{"model":"claude-sonnet-4.5","stream":true,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hi"}]}`)
		if i == 2 {
			body = []byte(`{"model":"claude-sonnet-4.5","stream":true,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"done"}]}]}`)
		}
		handled, receipt, err := gw.CellGateway().HandleSegment(ctx, cellgateway.SegmentRequest{
			GroupID:  &group.ID,
			UserID:   user.ID,
			Path:     "/v1/messages",
			RawQuery: rawQuery,
			Header:   c.Request.Header,
			Body:     body,
			Model:    "claude-sonnet-4.5",
			Stream:   true,
			Response: c.Writer,
			Hooks:    gw.BuildCellSegmentHooks(c, key, service.CellSegmentCallbacks{}, nil),
		})
		require.True(t, handled)
		require.NoError(t, err)
		require.NotNil(t, receipt)
		result := &service.ForwardResult{
			RequestID: receipt.RequestID,
			Model:     receipt.Model,
			Stream:    receipt.Stream,
			Duration:  receipt.Duration,
			Usage: service.ClaudeUsage{
				InputTokens:              receipt.Usage.InputTokens,
				OutputTokens:             receipt.Usage.OutputTokens,
				CacheReadInputTokens:     receipt.Usage.CacheReadInputTokens,
				CacheCreationInputTokens: receipt.Usage.CacheCreationInputTokens,
				CacheCreation5mTokens:    receipt.Usage.CacheCreation5mTokens,
				CacheCreation1hTokens:    receipt.Usage.CacheCreation1hTokens,
			},
		}
		require.NoError(t, gw.RecordUsage(ctx, &service.RecordUsageInput{
			Result:            result,
			Account:           account,
			User:              user,
			APIKey:            key,
			SessionID:         receipt.SessionID,
			ForceCacheBilling: false,
		}))
	}
	rows, err := integrationDB.QueryContext(ctx, `SELECT input_tokens,output_tokens,cache_creation_tokens,cache_read_tokens,actual_cost FROM usage_logs WHERE user_id=$1 AND account_id=$2 AND session_id=$3 ORDER BY id`, user.ID, account.ID, session)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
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
