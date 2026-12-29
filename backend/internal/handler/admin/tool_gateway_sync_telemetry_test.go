package admin

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type telemetrySyncGroupRepo struct {
	service.AdminGroupRepository
	group *service.Group
}

func (r *telemetrySyncGroupRepo) GetByID(_ context.Context, id int64) (*service.Group, error) {
	if r.group == nil || r.group.ID != id {
		return nil, service.ErrGroupNotFound
	}
	cp := *r.group
	return &cp, nil
}

func (r *telemetrySyncGroupRepo) GetByIDLite(ctx context.Context, id int64) (*service.Group, error) {
	return r.GetByID(ctx, id)
}

func TestSyncToolGatewayCellsPreservesASHT03TelemetryAndClearsOnRecovery(t *testing.T) {
	gin.SetMode(gin.TestMode)

	cfg := &config.Config{
		Totp: config.TotpConfig{
			EncryptionKey:           strings.Repeat("42", 32),
			EncryptionKeyConfigured: true,
		},
	}
	group := &service.Group{
		ID:       7,
		Hydrated: true,
		Name:     "tg-group",
		Platform: service.PlatformAnthropic,
		Status:   service.StatusActive,
	}
	ledger := cellgateway.NewMemCellLedgerAdapter()
	ledger.PutGroup(cellgateway.MemGroup{
		ID:       group.ID,
		Name:     group.Name,
		Platform: group.Platform,
	})
	cg := cellgateway.New(cfg, ledger, nil)

	adminSvc := service.NewAdminService(
		cfg, nil, &telemetrySyncGroupRepo{group: group}, nil, nil, nil, nil, nil,
		nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
	)
	adminSvc.(interface{ SetCellGateway(cellgateway.Turnstile) }).SetCellGateway(cg)
	h := NewAccountHandler(adminSvc, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)

	lastHealAt := time.Date(2026, 12, 29, 7, 44, 40, 0, time.UTC).Format(time.RFC3339Nano)
	initialBody := `{
		"schema_version": 1,
		"node_id": "us-node-01",
		"ingress_base_url": "https://ingress.example.test",
		"target_group_id": 7,
		"cells": [{
			"cell_id": "cell-01",
			"name": "us-node-01/us-login-01",
			"api_key": "agw_cell_test_key_0123456789",
			"concurrency": 2,
			"config_generation": 109,
			"revision": 1,
			"schedulable": true,
			"node_schedulable": true,
			"node_reason": "ready",
			"reason": "ready",
			"all_roles_running": true,
			"needs_recover": false,
			"readiness_latch": "runtime_failed",
			"runs_unknown": true,
			"unreconciled_count": 2,
			"safe_reconcilable_count": 1,
			"active_run_count": 1,
			"max_approval_wait_ms": 5000,
			"auto_heal_state": "circuit_open",
			"auto_heal_attempts": 3,
			"last_auto_heal_at": "` + lastHealAt + `",
			"last_auto_heal_error": "recover_requires_reconciliation",
			"node_control_capabilities": ["health_detail", "recover"]
		}]
	}`

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/tool-gateway/cells/sync", strings.NewReader(initialBody))
	c.Request.Header.Set("Content-Type", "application/json")
	h.SyncToolGatewayCells(c)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())

	var resp struct {
		Data service.ToolGatewaySyncResult `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	require.Len(t, resp.Data.Items, 1)
	accID := resp.Data.Items[0].AccountID
	require.Positive(t, accID)

	acc, err := ledger.GetAccount(context.Background(), accID)
	require.NoError(t, err)
	require.Equal(t, false, acc.Extra["node_schedulable"], "circuit_open must force node_schedulable=false")
	require.Equal(t, true, acc.Extra["all_roles_running"])
	require.Equal(t, false, acc.Extra["needs_recover"])
	require.Equal(t, "runtime_failed", acc.Extra["readiness_latch"])
	require.Equal(t, true, acc.Extra["runs_unknown"])
	require.EqualValues(t, 2, acc.Extra["unreconciled_count"])
	require.EqualValues(t, 1, acc.Extra["safe_reconcilable_count"])
	require.EqualValues(t, 1, acc.Extra["active_run_count"])
	require.EqualValues(t, 5000, acc.Extra["max_approval_wait_ms"])
	require.Equal(t, "circuit_open", acc.Extra["auto_heal_state"])
	require.EqualValues(t, 3, acc.Extra["auto_heal_attempts"])
	require.Equal(t, lastHealAt, acc.Extra["last_auto_heal_at"])
	require.Equal(t, "recover_requires_reconciliation", acc.Extra["last_auto_heal_error"])
	require.Equal(t, []any{"health_detail", "recover"}, acc.Extra["node_control_capabilities"])

	// Recovery sync must restore schedulability and clear stale error, latch, and timestamp.
	recoveryBody := `{
		"schema_version": 1,
		"node_id": "us-node-01",
		"ingress_base_url": "https://ingress.example.test",
		"target_group_id": 7,
		"snapshot_only": true,
		"cells": [{
			"cell_id": "cell-01",
			"name": "us-node-01/us-login-01",
			"config_generation": 111,
			"revision": 2,
			"schedulable": true,
			"node_schedulable": true,
			"node_reason": "ready",
			"reason": "ready",
			"all_roles_running": true,
			"needs_recover": false,
			"readiness_latch": "",
			"runs_unknown": false,
			"unreconciled_count": 0,
			"safe_reconcilable_count": 0,
			"active_run_count": 0,
			"max_approval_wait_ms": 0,
			"auto_heal_state": "idle",
			"auto_heal_attempts": 0,
			"last_auto_heal_error": "",
			"node_control_capabilities": ["health_detail", "recover"]
		}]
	}`

	w2 := httptest.NewRecorder()
	c2, _ := gin.CreateTestContext(w2)
	c2.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/tool-gateway/cells/sync", strings.NewReader(recoveryBody))
	c2.Request.Header.Set("Content-Type", "application/json")
	h.SyncToolGatewayCells(c2)
	require.Equal(t, http.StatusOK, w2.Code, w2.Body.String())

	acc2, err := ledger.GetAccount(context.Background(), accID)
	require.NoError(t, err)
	require.Equal(t, true, acc2.Extra["node_schedulable"])
	require.Equal(t, "ready", acc2.Extra["node_reason"])
	require.Equal(t, "idle", acc2.Extra["auto_heal_state"])
	require.EqualValues(t, 0, acc2.Extra["auto_heal_attempts"])
	require.Equal(t, "", acc2.Extra["last_auto_heal_error"])
	require.Equal(t, "", acc2.Extra["readiness_latch"])
	require.Equal(t, false, acc2.Extra["runs_unknown"])
	require.Nil(t, acc2.Extra["last_auto_heal_at"], "stale last_auto_heal_at must be cleared on idle recovery")
}
