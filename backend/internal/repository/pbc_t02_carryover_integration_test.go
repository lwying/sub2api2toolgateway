//go:build integration

package repository

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	adminhandler "github.com/Wei-Shaw/sub2api/internal/handler/admin"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestPBCT02_CarryoverSettlementPostgresIntegration(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ctx := context.Background()
	cleanup := &toolGatewayFixtureCleanup{}
	registerToolGatewayCleanup(t, cleanup)

	group := mustCreateGroup(t, integrationEntClient, &service.Group{Name: uuid.NewString(), RateMultiplier: 1.0})
	cleanup.groupIDs = append(cleanup.groupIDs, group.ID)
	user := mustCreateUser(t, integrationEntClient, &service.User{Balance: 10.0})
	cleanup.userIDs = append(cleanup.userIDs, user.ID)
	key := mustCreateApiKey(t, integrationEntClient, &service.APIKey{UserID: user.ID, GroupID: &group.ID, Key: uuid.NewString(), Name: "pbc-t02-key"})
	cleanup.apiKeyIDs = append(cleanup.apiKeyIDs, key.ID)

	cfg := &config.Config{Totp: config.TotpConfig{EncryptionKeyConfigured: true, EncryptionKey: strings.Repeat("56", 32)}}
	adminAccounts := NewAdminAccountRepository(integrationEntClient, integrationDB, nil)
	adminGroups := NewAdminGroupRepository(integrationEntClient, integrationDB)
	usageLogs := NewUsageLogRepository(integrationEntClient, integrationDB)
	usageBilling := NewUsageBillingRepository(integrationEntClient, integrationDB)
	pricing := service.NewPricingService(cfg, nil)
	billing := service.NewBillingService(cfg, pricing)
	ledger := NewCellLedgerAdapter(integrationEntClient, integrationDB, integrationRedis, nil)
	cellGw := service.ProvideCellGateway(cfg, ledger, nil)

	svc := service.ProvideAdminService(
		cfg, nil, adminGroups, adminAccounts, nil, nil, nil, nil, nil, nil, nil, nil, nil,
		integrationEntClient, nil, nil, nil, nil, nil, nil, nil, nil, nil, billing, nil, nil, nil,
		cellGw, usageBilling, usageLogs,
	)
	h := adminhandler.NewAccountHandler(svc, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)

	nodeID := "pbc-t02-node-" + uuid.NewString()[:8]
	postSync := func(payload map[string]any) service.ToolGatewaySyncResult {
		raw, err := json.Marshal(payload)
		require.NoError(t, err)
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/tool-gateway/cells/sync", bytes.NewReader(raw))
		c.Request.Header.Set("Content-Type", "application/json")
		h.SyncToolGatewayCells(c)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var reply struct {
			Code int
			Data service.ToolGatewaySyncResult
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &reply))
		require.Zero(t, reply.Code)
		return reply.Data
	}

	// 1. Register Cell-01 (legacy payload without carryover_receipts must remain 100% compatible).
	reg := postSync(map[string]any{
		"schema_version":   1,
		"node_id":          nodeID,
		"ingress_base_url": "https://pbc-t02.example:8443",
		"target_group_id":  group.ID,
		"cells": []map[string]any{
			{"cell_id": "cell-01", "api_key": "pbc-t02-secret", "concurrency": 1, "schedulable": true},
		},
	})
	require.Equal(t, 1, reg.Created)
	accountID := reg.Items[0].AccountID
	cleanup.accountIDs = append(cleanup.accountIDs, accountID)
	require.Empty(t, reg.Items[0].SettledCarryoverIDs)

	// Seed authoritative session ownership, binding, and a 0-token first-hop usage_logs row.
	sessionID := "pbc-t02-sess-" + uuid.NewString()
	sessDigest := sha256.Sum256([]byte(sessionID))
	_, err := integrationDB.ExecContext(ctx, `INSERT INTO tool_gateway_session_owners (session_digest, user_id) VALUES ($1, $2)`, sessDigest[:], user.ID)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = integrationDB.ExecContext(context.Background(), `DELETE FROM tool_gateway_session_owners WHERE session_digest = $1`, sessDigest[:])
	})
	now := time.Now().UTC()
	_, err = integrationDB.ExecContext(ctx, `INSERT INTO tool_gateway_session_bindings (group_id, session_id, user_id, account_id, expires_at, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6, $6)`,
		group.ID, sessionID, user.ID, accountID, now.Add(time.Hour), now.Add(-2*time.Minute))
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = integrationDB.ExecContext(context.Background(), `DELETE FROM tool_gateway_session_bindings WHERE group_id = $1 AND session_id = $2`, group.ID, sessionID)
	})
	firstHopReq := "pbc-t02-zero-" + uuid.NewString()[:8]
	_, err = usageLogs.Create(ctx, &service.UsageLog{
		UserID:      user.ID,
		APIKeyID:    key.ID,
		AccountID:   accountID,
		GroupID:     &group.ID,
		RequestID:   firstHopReq,
		Model:       "claude-sonnet-5",
		SessionID:   &sessionID,
		BillingType: service.BillingTypeBalance,
		RequestType: service.RequestTypeSync,
		CreatedAt:   now.Add(-1 * time.Minute),
	})
	require.NoError(t, err)

	// Long carryover_id (> 80 chars) verifies usage_billing_dedup verbatim VARCHAR(255)
	// AND usage_logs deterministic VARCHAR(64) hash mapping.
	validCarryID := "agw-carry:cell-01:" + strings.Repeat("a", 64) + ":5"
	forgedCarryID := "agw-carry:cell-01:" + strings.Repeat("b", 64) + ":1"
	t.Cleanup(func() {
		_, _ = integrationDB.ExecContext(context.Background(), `DELETE FROM usage_billing_dedup WHERE request_id IN ($1, $2)`, validCarryID, forgedCarryID)
	})

	// 2. First sync with valid receipt (from 0-token first hop) + forged/unattributed sibling receipt.
	syncPayload := func(carryID, sess string, outTok int64) map[string]any {
		return map[string]any{
			"schema_version":   1,
			"node_id":          nodeID,
			"ingress_base_url": "https://pbc-t02.example:8443",
			"target_group_id":  group.ID,
			"snapshot_only":    true,
			"cells": []map[string]any{
				{
					"cell_id": "cell-01",
					"carryover_receipts": []map[string]any{
						{
							"carryover_id":                carryID,
							"session_id":                  sess,
							"model":                       "claude-sonnet-5",
							"input_tokens":                1000,
							"output_tokens":               outTok,
							"cache_read_input_tokens":     20000,
							"cache_creation_input_tokens": 5000,
							"cache_creation_5m_tokens":    5000,
							"observed_at":                 now.Format(time.RFC3339),
						},
						{
							"carryover_id":  forgedCarryID,
							"session_id":    "forged-no-owner-" + uuid.NewString(),
							"model":         "claude-sonnet-5",
							"output_tokens": 500,
							"observed_at":   now.Format(time.RFC3339),
						},
					},
				},
			},
		}
	}

	first := postSync(syncPayload(validCarryID, sessionID, 40000))
	require.Equal(t, []string{validCarryID}, first.Items[0].SettledCarryoverIDs, "valid receipt settled; forged sibling must NOT be confirmed")

	// Verify exact balance deduction using claude-sonnet-5 embedded rates:
	// in: 1000 * 2e-6 = 0.002; out: 40000 * 1e-5 = 0.400; cr: 20000 * 1e-7 = 0.002; cw5m: 5000 * 2.5e-6 = 0.0125 => 0.4165
	var balance float64
	require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT balance FROM users WHERE id = $1`, user.ID).Scan(&balance))
	require.InDelta(t, 10.0-0.4165, balance, 1e-8)

	// Verify usage_logs row created with valid VARCHAR(64) request_id and correlated upstream_request_id.
	var logCount int
	require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM usage_logs WHERE user_id = $1 AND account_id = $2 AND session_id = $3 AND output_tokens = 40000`, user.ID, accountID, sessionID).Scan(&logCount))
	require.Equal(t, 1, logCount)

	// 3. Duplicate replay with identical tokens -> 0 extra debit, still returns settled_carryover_ids.
	dup := postSync(syncPayload(validCarryID, sessionID, 40000))
	require.Equal(t, []string{validCarryID}, dup.Items[0].SettledCarryoverIDs)
	require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT balance FROM users WHERE id = $1`, user.ID).Scan(&balance))
	require.InDelta(t, 10.0-0.4165, balance, 1e-8)

	// 4. Same carryover_id with mutated token count -> fingerprint conflict, Fail-Closed NOT confirmed.
	conflict := postSync(syncPayload(validCarryID, sessionID, 40001))
	require.Empty(t, conflict.Items[0].SettledCarryoverIDs)
	require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT balance FROM users WHERE id = $1`, user.ID).Scan(&balance))
	require.InDelta(t, 10.0-0.4165, balance, 1e-8)
}
