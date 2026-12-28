//go:build unit

package cellgateway

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestASHT08CrossRepoWireParityModernAndLegacyCells(t *testing.T) {
	// Wire bundle emitted by agent-cli ASH-T06 Sub2APISyncBundle:
	// - cell-01: modern Cell with all 13 additive S3-07 fields and circuit_open.
	// - cell-02: legacy pre-ASH Cell omitting all 13 fields.
	const rawBundle = `{
		"schema_version": 1,
		"node_id": "us-node-01",
		"ingress_base_url": "https://ingress.example.test",
		"target_group_id": 1,
		"control_base_url": "https://control.example.test",
		"node_control_token": "parity-token-0123456789",
		"snapshot_only": true,
		"cells": [
			{
				"cell_id": "cell-01",
				"name": "us-node-01/cell-01",
				"concurrency": 3,
				"schedulable": true,
				"node_schedulable": true,
				"reason": "auto_heal_circuit_open",
				"node_reason": "auto_heal_circuit_open",
				"all_roles_running": false,
				"needs_recover": true,
				"readiness_latch": "termination_unconfirmed",
				"runs_unknown": true,
				"unreconciled_count": 4,
				"safe_reconcilable_count": 2,
				"active_run_count": 0,
				"max_approval_wait_ms": 960000,
				"auto_heal_state": "circuit_open",
				"auto_heal_attempts": 3,
				"last_auto_heal_at": "2026-12-28T05:00:00Z",
				"last_auto_heal_error": "recover_failed_x3",
				"node_control_capabilities": [
					"refresh_usage","reset_credits","clear_upstream_state",
					"health_detail","reconcile_history","recover",
					"reset_ledger","stop_run","self_heal_policy"
				]
			},
			{
				"cell_id": "cell-02",
				"name": "us-node-01/cell-02",
				"concurrency": 2,
				"schedulable": true,
				"node_schedulable": true,
				"reason": "ready",
				"node_reason": "ready"
			}
		]
	}`

	var batch NodeSyncBatch
	require.NoError(t, json.Unmarshal([]byte(rawBundle), &batch))
	norm, _, err := ValidateAndNormalizeSyncBatch(&batch, nil)
	require.NoError(t, err)
	require.Len(t, norm.Cells, 2)

	// Modern cell: all 13 fields projected cleanly & circuit_open FORCES node_schedulable = false.
	modernProj := norm.Cells[0].Projection()
	require.Equal(t, false, modernProj["node_schedulable"])
	require.Equal(t, "auto_heal_circuit_open", modernProj["node_reason"])
	require.Equal(t, false, modernProj["all_roles_running"])
	require.Equal(t, true, modernProj["needs_recover"])
	require.Equal(t, "termination_unconfirmed", modernProj["readiness_latch"])
	require.Equal(t, true, modernProj["runs_unknown"])
	require.Equal(t, 4, modernProj["unreconciled_count"])
	require.Equal(t, 2, modernProj["safe_reconcilable_count"])
	require.Equal(t, 0, modernProj["active_run_count"])
	require.Equal(t, int64(960000), modernProj["max_approval_wait_ms"])
	require.Equal(t, "circuit_open", modernProj["auto_heal_state"])
	require.Equal(t, 3, modernProj["auto_heal_attempts"])
	require.Equal(t, "2026-12-28T05:00:00Z", modernProj["last_auto_heal_at"])
	require.Equal(t, "recover_failed_x3", modernProj["last_auto_heal_error"])
	require.Len(t, modernProj["node_control_capabilities"], 9)

	// Legacy cell: zero error and stays schedulable.
	legacyProj := norm.Cells[1].Projection()
	require.Equal(t, true, legacyProj["node_schedulable"])
	require.Equal(t, "ready", legacyProj["node_reason"])
	require.NotContains(t, legacyProj, "auto_heal_state")

	// Verify all 6 control endpoints match agent-cli nodeControlHandler route patterns.
	got := map[string]bool{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got[r.Method+" "+r.URL.Path] = true
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	tr := NewHTTPTransportWithTimeouts(time.Second, 2*time.Second)
	for _, tc := range []struct {
		action ControlAction
		body   map[string]any
	}{
		{ControlActionHealthDetail, nil},
		{ControlActionReconcileHistory, map[string]any{}},
		{ControlActionRecover, map[string]any{"expected_generation": 2, "reset_breaker": true}},
		{ControlActionResetLedger, map[string]any{"force": false, "expected_generation": 2}},
		{ControlActionStopRun, map[string]any{
			"scope":        map[string]any{"tenant": "t1", "runtime": "rt1", "session": "s1"},
			"owner":        "own1",
			"incarnation":  "inc1",
			"run":          "run1",
			"fence":        1,
			"generation":   "gen-1",
			"operation_id": "op-1",
		}},
		{ControlActionGetSelfHealPolicy, nil},
		{ControlActionSetSelfHealPolicy, map[string]any{"auto_recover_enabled": true}},
	} {
		_, callErr := tr.CallControl(context.Background(), ControlCallRequest{
			ControlBaseURL:   srv.URL,
			NodeControlToken: "parity-token-0123456789",
			CellID:           "cell-01",
			Action:           tc.action,
			Body:             tc.body,
		})
		require.NoError(t, callErr, "action=%s", tc.action)
	}
	for _, want := range []string{
		"GET /api/v1/node-control/cells/cell-01/health-detail",
		"POST /api/v1/node-control/cells/cell-01/reconcile-history",
		"POST /api/v1/node-control/cells/cell-01/recover",
		"POST /api/v1/node-control/cells/cell-01/reset-ledger",
		"POST /api/v1/node-control/cells/cell-01/stop-run",
		"GET /api/v1/node-control/cells/cell-01/self-heal-policy",
		"POST /api/v1/node-control/cells/cell-01/self-heal-policy",
	} {
		require.True(t, got[want], "missing route %s", want)
	}
}
