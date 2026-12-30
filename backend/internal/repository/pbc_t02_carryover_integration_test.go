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

func TestPBCT02_CarryoverMultiGroupFenceAndNullGroupAttribution(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ctx := context.Background()
	cleanup := &toolGatewayFixtureCleanup{}
	registerToolGatewayCleanup(t, cleanup)

	// Create two groups with distinct IDs (groupLow.ID < groupHigh.ID) and distinct multipliers (1.0 vs 2.5).
	groupLow := mustCreateGroup(t, integrationEntClient, &service.Group{Name: "pbc-multi-low-" + uuid.NewString()[:8], RateMultiplier: 1.0})
	cleanup.groupIDs = append(cleanup.groupIDs, groupLow.ID)
	groupHigh := mustCreateGroup(t, integrationEntClient, &service.Group{Name: "pbc-multi-high-" + uuid.NewString()[:8], RateMultiplier: 2.5})
	cleanup.groupIDs = append(cleanup.groupIDs, groupHigh.ID)
	require.Less(t, groupLow.ID, groupHigh.ID)

	user := mustCreateUser(t, integrationEntClient, &service.User{Balance: 20.0})
	cleanup.userIDs = append(cleanup.userIDs, user.ID)
	key := mustCreateApiKey(t, integrationEntClient, &service.APIKey{UserID: user.ID, GroupID: &groupHigh.ID, Key: uuid.NewString(), Name: "pbc-multi-key"})
	cleanup.apiKeyIDs = append(cleanup.apiKeyIDs, key.ID)

	cfg := &config.Config{Totp: config.TotpConfig{EncryptionKeyConfigured: true, EncryptionKey: strings.Repeat("57", 32)}}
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

	nodeID := "pbc-multi-node-" + uuid.NewString()[:8]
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

	// Register cell-01 and cell-02 into groupLow, then bind cell-01 to BOTH [groupLow, groupHigh].
	reg := postSync(map[string]any{
		"schema_version":   1,
		"node_id":          nodeID,
		"ingress_base_url": "https://pbc-multi.example:8443",
		"target_group_id":  groupLow.ID,
		"cells": []map[string]any{
			{"cell_id": "cell-01", "api_key": "pbc-multi-secret-1", "concurrency": 1, "schedulable": true},
			{"cell_id": "cell-02", "api_key": "pbc-multi-secret-2", "concurrency": 1, "schedulable": true},
		},
	})
	require.Equal(t, 2, reg.Created)
	acc1, acc2 := reg.Items[0].AccountID, reg.Items[1].AccountID
	cleanup.accountIDs = append(cleanup.accountIDs, acc1, acc2)
	_, err := integrationDB.ExecContext(ctx, `INSERT INTO account_groups(account_id, group_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`, acc1, groupHigh.ID)
	require.NoError(t, err)

	now := time.Now().UTC()

	// Case 1 (Security / Ownership Fence): Session bound in groupHigh to acc2 (rebound away from acc1),
	// with NO binding row in groupLow. Probing multi-group acc1 MUST NOT bypass groupHigh's binding fence!
	sessRebound := "pbc-multi-rebound-" + uuid.NewString()
	digestRebound := sha256.Sum256([]byte(sessRebound))
	_, err = integrationDB.ExecContext(ctx, `INSERT INTO tool_gateway_session_owners (session_digest, user_id) VALUES ($1, $2)`, digestRebound[:], user.ID)
	require.NoError(t, err)
	_, err = integrationDB.ExecContext(ctx, `INSERT INTO tool_gateway_session_bindings (group_id, session_id, user_id, account_id, expires_at, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6, $6)`,
		groupHigh.ID, sessRebound, user.ID, acc2, now.Add(time.Hour), now.Add(-2*time.Minute))
	require.NoError(t, err)
	_, err = usageLogs.Create(ctx, &service.UsageLog{
		UserID: user.ID, APIKeyID: key.ID, AccountID: acc1, GroupID: &groupHigh.ID,
		RequestID: "pbc-multi-reb-" + uuid.NewString()[:8], Model: "claude-sonnet-5",
		SessionID: &sessRebound, BillingType: service.BillingTypeBalance, RequestType: service.RequestTypeSync,
		CreatedAt: now.Add(-1 * time.Minute),
	})
	require.NoError(t, err)

	// Case 2 (NULL-group usage_logs attribution): Session bound in groupHigh to acc1 with ul.group_id IS NULL.
	// MUST resolve groupHigh (2.5x multiplier, NOT groupLow 1.0x) and record group_id = groupHigh.ID.
	sessNullGroup := "pbc-multi-nullgrp-" + uuid.NewString()
	digestNullGroup := sha256.Sum256([]byte(sessNullGroup))
	_, err = integrationDB.ExecContext(ctx, `INSERT INTO tool_gateway_session_owners (session_digest, user_id) VALUES ($1, $2)`, digestNullGroup[:], user.ID)
	require.NoError(t, err)
	_, err = integrationDB.ExecContext(ctx, `INSERT INTO tool_gateway_session_bindings (group_id, session_id, user_id, account_id, expires_at, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6, $6)`,
		groupHigh.ID, sessNullGroup, user.ID, acc1, now.Add(time.Hour), now.Add(-2*time.Minute))
	require.NoError(t, err)
	_, err = usageLogs.Create(ctx, &service.UsageLog{
		UserID: user.ID, APIKeyID: key.ID, AccountID: acc1, GroupID: nil,
		RequestID: "pbc-multi-null-" + uuid.NewString()[:8], Model: "claude-sonnet-5",
		SessionID: &sessNullGroup, BillingType: service.BillingTypeBalance, RequestType: service.RequestTypeSync,
		CreatedAt: now.Add(-1 * time.Minute),
	})
	require.NoError(t, err)

	carryRebound := "agw-carry:cell-01:multi-rebound:" + uuid.NewString()[:8]
	carryNullGrp := "agw-carry:cell-01:multi-nullgrp:" + uuid.NewString()[:8]
	carryUngrouped := "agw-carry:cell-01:multi-ungrouped:" + uuid.NewString()[:8]
	t.Cleanup(func() {
		_, _ = integrationDB.ExecContext(context.Background(), `DELETE FROM tool_gateway_session_owners WHERE session_digest IN ($1, $2)`, digestRebound[:], digestNullGroup[:])
		_, _ = integrationDB.ExecContext(context.Background(), `DELETE FROM tool_gateway_session_bindings WHERE session_id IN ($1, $2)`, sessRebound, sessNullGroup)
		_, _ = integrationDB.ExecContext(context.Background(), `DELETE FROM usage_billing_dedup WHERE request_id IN ($1, $2, $3)`, carryRebound, carryNullGrp, carryUngrouped)
	})

	syncRes := postSync(map[string]any{
		"schema_version":   1,
		"node_id":          nodeID,
		"ingress_base_url": "https://pbc-multi.example:8443",
		"target_group_id":  groupLow.ID,
		"snapshot_only":    true,
		"cells": []map[string]any{{
			"cell_id": "cell-01",
			"carryover_receipts": []map[string]any{
				{"carryover_id": carryRebound, "session_id": sessRebound, "model": "claude-sonnet-5", "output_tokens": 10000, "observed_at": now.Format(time.RFC3339)},
				{"carryover_id": carryNullGrp, "session_id": sessNullGroup, "model": "claude-sonnet-5", "output_tokens": 10000, "observed_at": now.Format(time.RFC3339)},
			},
		}},
	})
	require.Equal(t, []string{carryNullGrp}, syncRes.Items[0].SettledCarryoverIDs, "rebound session in groupHigh must fail closed; NULL-group session bound in groupHigh must settle")

	// Verify billing used groupHigh's 2.5x multiplier (10000 * 1e-5 * 2.5 = 0.25, NOT groupLow 0.10)
	// and recorded group_id = groupHigh.ID.
	var balance float64
	require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT balance FROM users WHERE id = $1`, user.ID).Scan(&balance))
	require.InDelta(t, 20.0-0.25, balance, 1e-8)
	var recordedGroupID int64
	require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT group_id FROM usage_logs WHERE user_id = $1 AND account_id = $2 AND session_id = $3 AND output_tokens = 10000`, user.ID, acc1, sessNullGroup).Scan(&recordedGroupID))
	require.Equal(t, groupHigh.ID, recordedGroupID)

	// Case 3 (Ungrouped existing Cell): remove all groups from acc1; carryover still resolves groupHigh (2.5x), not batch TargetGroupID (groupLow 1.0x).
	_, err = integrationDB.ExecContext(ctx, `DELETE FROM account_groups WHERE account_id = $1`, acc1)
	require.NoError(t, err)
	ungroupedRes := postSync(map[string]any{
		"schema_version":   1,
		"node_id":          nodeID,
		"ingress_base_url": "https://pbc-multi.example:8443",
		"target_group_id":  groupLow.ID,
		"snapshot_only":    true,
		"cells": []map[string]any{{
			"cell_id": "cell-01",
			"carryover_receipts": []map[string]any{
				{"carryover_id": carryUngrouped, "session_id": sessNullGroup, "model": "claude-sonnet-5", "output_tokens": 10000, "observed_at": now.Format(time.RFC3339)},
			},
		}},
	})
	require.Equal(t, []string{carryUngrouped}, ungroupedRes.Items[0].SettledCarryoverIDs)
	require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT balance FROM users WHERE id = $1`, user.ID).Scan(&balance))
	require.InDelta(t, 20.0-0.50, balance, 1e-8)

	// Case 4 (Expired binding + NULL group_id on ungrouped Cell): groupID == 0 must insert SQL NULL
	// into usage_logs.group_id (never &0 violating usage_logs_group_id_fkey) and settle cleanly.
	sessExpiredNull := "pbc-multi-expnull-" + uuid.NewString()
	digestExpiredNull := sha256.Sum256([]byte(sessExpiredNull))
	_, err = integrationDB.ExecContext(ctx, `INSERT INTO tool_gateway_session_owners (session_digest, user_id) VALUES ($1, $2)`, digestExpiredNull[:], user.ID)
	require.NoError(t, err)
	_, err = usageLogs.Create(ctx, &service.UsageLog{
		UserID: user.ID, APIKeyID: key.ID, AccountID: acc1, GroupID: nil,
		RequestID: "pbc-multi-exp-" + uuid.NewString()[:8], Model: "claude-sonnet-5",
		SessionID: &sessExpiredNull, BillingType: service.BillingTypeBalance, RequestType: service.RequestTypeSync,
		CreatedAt: now.Add(-1 * time.Minute),
	})
	require.NoError(t, err)
	carryExpNull := "agw-carry:cell-01:expnull:" + uuid.NewString()[:8]

	// Case 5 (Moved Cell from groupHigh to groupLow): binding in old groupHigh rebound to acc2 MUST fail closed,
	// while active binding in old groupHigh on acc1 with ul.group_id IS NULL still settles at groupHigh's 2.5x!
	_, err = integrationDB.ExecContext(ctx, `INSERT INTO account_groups(account_id, group_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`, acc1, groupLow.ID)
	require.NoError(t, err)
	carryMovedRebound := "agw-carry:cell-01:moved-rebound:" + uuid.NewString()[:8]
	carryMovedOldGrp := "agw-carry:cell-01:moved-oldgrp:" + uuid.NewString()[:8]

	// Case 6 (Mixed multi-row bindings: (groupLow, sessMixed)->acc2 AND (groupHigh, sessMixed)->acc1):
	// NULL-group log fails closed (ambiguous), while explicit groupHigh log settles cleanly to groupHigh.
	sessMixedNull := "pbc-multi-mixednull-" + uuid.NewString()
	digestMixedNull := sha256.Sum256([]byte(sessMixedNull))
	_, err = integrationDB.ExecContext(ctx, `INSERT INTO tool_gateway_session_owners (session_digest, user_id) VALUES ($1, $2)`, digestMixedNull[:], user.ID)
	require.NoError(t, err)
	_, err = integrationDB.ExecContext(ctx, `INSERT INTO tool_gateway_session_bindings (group_id, session_id, user_id, account_id, expires_at, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6, $6), ($7, $2, $3, $8, $5, $9, $9)`,
		groupLow.ID, sessMixedNull, user.ID, acc2, now.Add(time.Hour), now.Add(-5*time.Minute),
		groupHigh.ID, acc1, now.Add(-2*time.Minute))
	require.NoError(t, err)
	_, err = usageLogs.Create(ctx, &service.UsageLog{
		UserID: user.ID, APIKeyID: key.ID, AccountID: acc1, GroupID: nil,
		RequestID: "pbc-multi-mixn-" + uuid.NewString()[:8], Model: "claude-sonnet-5",
		SessionID: &sessMixedNull, BillingType: service.BillingTypeBalance, RequestType: service.RequestTypeSync,
		CreatedAt: now.Add(-1 * time.Minute),
	})
	require.NoError(t, err)
	carryMixedNull := "agw-carry:cell-01:mixed-null:" + uuid.NewString()[:8]

	// Case 7 (Two matched bindings on acc1: older groupLow has usage_log, newer groupHigh has none):
	// MUST still match the valid usage_log in groupLow instead of discarding older sibling bindings!
	sessTwoMatched := "pbc-multi-twomatch-" + uuid.NewString()
	digestTwoMatched := sha256.Sum256([]byte(sessTwoMatched))
	_, err = integrationDB.ExecContext(ctx, `INSERT INTO tool_gateway_session_owners (session_digest, user_id) VALUES ($1, $2)`, digestTwoMatched[:], user.ID)
	require.NoError(t, err)
	_, err = integrationDB.ExecContext(ctx, `INSERT INTO tool_gateway_session_bindings (group_id, session_id, user_id, account_id, expires_at, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6, $6), ($7, $2, $3, $4, $5, $8, $8)`,
		groupLow.ID, sessTwoMatched, user.ID, acc1, now.Add(time.Hour), now.Add(-30*time.Minute),
		groupHigh.ID, now.Add(-2*time.Minute))
	require.NoError(t, err)
	_, err = usageLogs.Create(ctx, &service.UsageLog{
		UserID: user.ID, APIKeyID: key.ID, AccountID: acc1, GroupID: &groupLow.ID,
		RequestID: "pbc-multi-twom-" + uuid.NewString()[:8], Model: "claude-sonnet-5",
		SessionID: &sessTwoMatched, BillingType: service.BillingTypeBalance, RequestType: service.RequestTypeSync,
		CreatedAt: now.Add(-25 * time.Minute),
	})
	require.NoError(t, err)
	carryTwoMatched := "agw-carry:cell-01:two-matched:" + uuid.NewString()[:8]

	t.Cleanup(func() {
		_, _ = integrationDB.ExecContext(context.Background(), `DELETE FROM tool_gateway_session_owners WHERE session_digest IN ($1, $2, $3)`, digestExpiredNull[:], digestMixedNull[:], digestTwoMatched[:])
		_, _ = integrationDB.ExecContext(context.Background(), `DELETE FROM tool_gateway_session_bindings WHERE session_id IN ($1, $2)`, sessMixedNull, sessTwoMatched)
		_, _ = integrationDB.ExecContext(context.Background(), `DELETE FROM usage_billing_dedup WHERE request_id IN ($1, $2, $3, $4, $5)`, carryExpNull, carryMovedRebound, carryMovedOldGrp, carryMixedNull, carryTwoMatched)
	})

	// First verify Case 4 on ungrouped acc1 (group_id = NULL in usage_logs, no FK error!):
	_, err = integrationDB.ExecContext(ctx, `DELETE FROM account_groups WHERE account_id = $1`, acc1)
	require.NoError(t, err)
	expNullRes := postSync(map[string]any{
		"schema_version":   1,
		"node_id":          nodeID,
		"ingress_base_url": "https://pbc-multi.example:8443",
		"target_group_id":  groupLow.ID,
		"snapshot_only":    true,
		"cells": []map[string]any{{
			"cell_id": "cell-01",
			"carryover_receipts": []map[string]any{
				{"carryover_id": carryExpNull, "session_id": sessExpiredNull, "model": "claude-sonnet-5", "output_tokens": 10000, "observed_at": now.Format(time.RFC3339)},
			},
		}},
	})
	require.Equal(t, []string{carryExpNull}, expNullRes.Items[0].SettledCarryoverIDs, "expired binding + NULL group_id must write SQL NULL without FK error")
	var expNullGroupID *int64
	require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT group_id FROM usage_logs WHERE user_id = $1 AND account_id = $2 AND session_id = $3 AND output_tokens = 10000`, user.ID, acc1, sessExpiredNull).Scan(&expNullGroupID))
	require.Nil(t, expNullGroupID, "ungrouped NULL-group settlement must persist SQL NULL group_id")

	// Now bind acc1 ONLY to groupLow (simulating moved Cell) and test Cases 5, 6, 7 together!
	_, err = integrationDB.ExecContext(ctx, `INSERT INTO account_groups(account_id, group_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`, acc1, groupLow.ID)
	require.NoError(t, err)
	edgeRes := postSync(map[string]any{
		"schema_version":   1,
		"node_id":          nodeID,
		"ingress_base_url": "https://pbc-multi.example:8443",
		"target_group_id":  groupLow.ID,
		"snapshot_only":    true,
		"cells": []map[string]any{{
			"cell_id": "cell-01",
			"carryover_receipts": []map[string]any{
				{"carryover_id": carryMovedRebound, "session_id": sessRebound, "model": "claude-sonnet-5", "output_tokens": 10000, "observed_at": now.Format(time.RFC3339)},
				{"carryover_id": carryMovedOldGrp, "session_id": sessNullGroup, "model": "claude-sonnet-5", "output_tokens": 10000, "observed_at": now.Format(time.RFC3339)},
				{"carryover_id": carryMixedNull, "session_id": sessMixedNull, "model": "claude-sonnet-5", "output_tokens": 10000, "observed_at": now.Format(time.RFC3339)},
				{"carryover_id": carryTwoMatched, "session_id": sessTwoMatched, "model": "claude-sonnet-5", "output_tokens": 10000, "observed_at": now.Format(time.RFC3339)},
			},
		}},
	})
	require.Equal(t, []string{carryMovedOldGrp, carryTwoMatched}, edgeRes.Items[0].SettledCarryoverIDs,
		"moved-cell rebound and mixed-binding NULL must fail closed; moved-cell old groupHigh binding and older sibling groupLow binding must settle")
	// Verify carryMovedOldGrp billed at groupHigh's 2.5x ($0.25) and carryTwoMatched at groupLow's 1.0x ($0.10), plus carryExpNull at default 1.0x ($0.10):
	// total deducted from 20.0: 0.25 (Case 2) + 0.25 (Case 3) + 0.10 (Case 4) + 0.25 (Case 5) + 0.10 (Case 7) = 0.95
	require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT balance FROM users WHERE id = $1`, user.ID).Scan(&balance))
	require.InDelta(t, 20.0-0.95, balance, 1e-8)
}
