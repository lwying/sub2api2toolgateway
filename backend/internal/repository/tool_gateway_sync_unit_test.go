//go:build unit

package repository

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

func TestCellSnapshotCannotUnpauseAdminOrRegressRevision(t *testing.T) {
	for _, tc := range []struct {
		name                            string
		revision, configGen, bindingGen int64
		action                          string
		identity                        *string
	}{
		{"ready", 11, 2, 3, "updated", nil},
		{"old revision", 9, 2, 3, "skipped_stale", nil},
		{"duplicate revision", 10, 2, 3, "skipped_stale", nil},
		{"old binding", 11, 2, 2, "skipped_stale", nil},
		{"old config", 11, 1, 3, "skipped_stale", nil},
		{"zero binding identity", 999, 2, 0, "skipped_stale", new("signed_out")},
		{"legacy readiness only", 11, 0, 0, "updated", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			mock.ExpectBegin()
			tx, err := db.BeginTx(t.Context(), nil)
			require.NoError(t, err)
			node, origin := "node-1", "https://node.example"
			mock.ExpectQuery("SELECT EXISTS").WithArgs(node, "cell-01").WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
			mock.ExpectQuery("SELECT a.id,a.name").WithArgs("cell-01", node, origin).
				WillReturnRows(sqlmock.NewRows([]string{"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "has_intercept_warmup", "hash", "paused_on_expiry"}).
					AddRow(int64(12), "name", node, origin, true, false, []byte(`{"node_schedulable":true,"revision":10,"config_generation":2,"account_binding_generation":3}`), "{44}", "digest", true, false, "hash", false))
			if tc.action == "updated" {
				mock.ExpectExec("UPDATE accounts SET name=\\$2, .*schedulable=\\$7").
					WithArgs(int64(12), "name", "{}", `{"account_binding_generation":3,"config_generation":2,"node_schedulable":true,"revision":11}`, false, 0, false, false).
					WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectExec("INSERT INTO scheduler_outbox").WillReturnResult(sqlmock.NewResult(0, 1))
			}
			enabled := true
			b := &service.ToolGatewaySyncInput{NodeID: node, IngressBaseURL: origin, TargetGroupID: 44, SnapshotOnly: true}
			out, err := applySyncCell(t.Context(), tx, b, service.ToolGatewaySyncCellInput{CellID: "cell-01", Revision: tc.revision, ConfigGeneration: tc.configGen, AccountBindingGeneration: tc.bindingGen, NodeSchedulable: &enabled, IdentityState: tc.identity}, nil)
			require.NoError(t, err)
			require.False(t, out.Schedulable)
			require.Equal(t, tc.action, out.Action)
			mock.ExpectRollback()
			require.NoError(t, tx.Rollback())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestCellLegacyNodePauseMovesToNodeBit(t *testing.T) {
	for _, tc := range []struct {
		name, extra       string
		expired, restored bool
	}{
		{"legacy", `{"sync_reason":"gateway_unready"}`, false, true},
		{"expiry pause", `{"sync_reason":"gateway_unready"}`, true, false},
		{"admin pause", `{"node_schedulable":false,"sync_reason":"gateway_unready"}`, false, false},
		{"legacy ready manually paused", `{"sync_reason":"ready"}`, false, false},
		{"no node reason", `{}`, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			mock.ExpectBegin()
			tx, err := db.BeginTx(t.Context(), nil)
			require.NoError(t, err)
			defer tx.Rollback()
			const node, origin = "node-1", "https://node.example"
			mock.ExpectQuery("SELECT EXISTS").WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
			mock.ExpectQuery("SELECT a.id,a.name").WillReturnRows(
				sqlmock.NewRows([]string{"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "has_intercept_warmup", "hash", "paused_on_expiry"}).
					AddRow(int64(12), "name", node, origin, true, false, []byte(tc.extra), "{44}", "digest", true, false, "hash", tc.expired))
			mock.ExpectExec("UPDATE accounts SET name=\\$2, .*schedulable=\\$7").
				WithArgs(int64(12), "name", "{}", sqlmock.AnyArg(), false, 0, tc.restored, false).
				WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectExec("INSERT INTO scheduler_outbox").WillReturnResult(sqlmock.NewResult(0, 1))
			ready := true
			b := &service.ToolGatewaySyncInput{NodeID: node, IngressBaseURL: origin, TargetGroupID: 44, SnapshotOnly: true}
			out, err := applySyncCell(t.Context(), tx, b, service.ToolGatewaySyncCellInput{CellID: "cell-01", NodeSchedulable: &ready}, nil)
			require.NoError(t, err)
			require.Equal(t, tc.restored, out.Schedulable)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestCellZeroBindingSnapshotsAreStale(t *testing.T) {
	extra := map[string]any{"account_binding_generation": json.Number("1"), "revision": json.Number("12")}
	for _, snapshot := range []service.ToolGatewaySyncCellInput{
		{IdentityState: new("signed_out")}, {QuotaSnapshot: map[string]any{}},
		{UpstreamHealth: map[string]any{}}, {ResetCredits: map[string]any{}}, {ResetCreditsSummary: map[string]any{}},
	} {
		snapshot.Revision = 999
		require.True(t, staleCellSync(extra, snapshot))
	}
	require.False(t, staleCellSync(extra, service.ToolGatewaySyncCellInput{Revision: 999, NodeSchedulable: new(true)}))
}

func TestCellZeroBindingStopIsNotStale(t *testing.T) {
	extra := map[string]any{"account_binding_generation": json.Number("3"), "revision": json.Number("12")}
	require.False(t, staleCellSync(extra, service.ToolGatewaySyncCellInput{
		Schedulable: new(false), Reason: "decommissioned", IdentityState: new("signed_out"),
	}))
	require.False(t, staleCellSync(extra, service.ToolGatewaySyncCellInput{NodeSchedulable: new(false), NodeReason: new("draining_inflight")}))
	require.True(t, staleCellSync(extra, service.ToolGatewaySyncCellInput{NodeSchedulable: new(false), NodeReason: new("draining_inflight"), Revision: 11}))
}

func TestCellKeylessCapacityAndControlSync(t *testing.T) {
	for _, snapshot := range []bool{true, false} {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		mock.ExpectBegin()
		tx, err := db.BeginTx(t.Context(), nil)
		require.NoError(t, err)
		defer tx.Rollback()
		const node, origin = "node-1", "https://node.example"
		mock.ExpectQuery("SELECT EXISTS").WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
		mock.ExpectQuery("SELECT a.id,a.name").WillReturnRows(
			sqlmock.NewRows([]string{"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "has_intercept_warmup", "hash", "paused_on_expiry"}).
				AddRow(int64(12), "name", node, origin, true, true, []byte(`{"max_scopes":2,"max_main_sessions":1}`), "{44}", "digest", true, false, "hash", false))
		mock.ExpectExec("UPDATE accounts SET name=\\$2, .*control_base_url.*node_control_token.*schedulable=\\$7").
			WithArgs(int64(12), "name", "{}", `{"max_main_sessions":4,"max_scopes":8}`, false, 4, true, !snapshot).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("INSERT INTO scheduler_outbox").WillReturnResult(sqlmock.NewResult(0, 1))
		batch := &service.ToolGatewaySyncInput{NodeID: node, IngressBaseURL: origin, TargetGroupID: 44, SnapshotOnly: snapshot}
		_, err = applySyncCell(t.Context(), tx, batch, service.ToolGatewaySyncCellInput{CellID: "cell-01", Concurrency: 3, MaxScopes: 8, MaxMainSessions: 4}, nil)
		require.NoError(t, err)
		require.NoError(t, mock.ExpectationsWereMet())
	}
}

func TestCSRT08ApplySyncCellNormalizesConcurrency(t *testing.T) {
	const node, origin = "node-1", "https://node.example"
	t.Run("create normalizes legacy MaxActive concurrency to effective max_main_sessions", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			inConcur   int
			maxScopes  int
			maxMain    int
			wantConcur int
		}{
			{"explicit_12_8_3", 8, 12, 3, 3},
			{"legacy_blank_9_3_0", 3, 9, 0, 9},
			{"single_session_1_0_0", 1, 0, 0, 1},
		} {
			t.Run(tc.name, func(t *testing.T) {
				db, mock, err := sqlmock.New()
				require.NoError(t, err)
				defer db.Close()
				mock.ExpectBegin()
				tx, err := db.BeginTx(t.Context(), nil)
				require.NoError(t, err)
				defer tx.Rollback()

				mock.ExpectQuery("SELECT EXISTS").WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
				mock.ExpectQuery("SELECT a.id,a.name").WillReturnRows(sqlmock.NewRows([]string{
					"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "has_intercept_warmup", "hash", "paused_on_expiry",
				}))
				mock.ExpectQuery("INSERT INTO accounts\\(name,platform,type,status,credentials,extra,concurrency\\)").
					WithArgs("cell-01", sqlmock.AnyArg(), sqlmock.AnyArg(), tc.wantConcur).
					WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(99)))
				mock.ExpectExec("INSERT INTO account_groups").WithArgs(int64(99), int64(44)).
					WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectExec("INSERT INTO scheduler_outbox").WillReturnResult(sqlmock.NewResult(0, 1))

				batch := &service.ToolGatewaySyncInput{NodeID: node, IngressBaseURL: origin, TargetGroupID: 44}
				_, err = applySyncCell(t.Context(), tx, batch, service.ToolGatewaySyncCellInput{
					CellID:          "cell-01",
					Name:            "cell-01",
					APIKey:          "agw_key",
					Concurrency:     tc.inConcur,
					MaxScopes:       tc.maxScopes,
					MaxMainSessions: tc.maxMain,
				}, stubCellEncryptor{})
				require.NoError(t, err)
				require.NoError(t, mock.ExpectationsWereMet())
			})
		}
	})

	t.Run("snapshot update normalizes concurrency and clears max_main_sessions when blank", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			snapshot   bool
			inConcur   int
			maxScopes  int
			maxMain    int
			wantExtra  string
			wantConcur int
		}{
			{"legacy_snapshot_8_12_2", true, 8, 12, 2, `{"max_main_sessions":2,"max_scopes":12}`, 2},
			{"snapshot_blank_3_9_0_clears_limit", true, 3, 9, 0, `{"max_scopes":9}`, 9},
			{"decommission_0_0_0_preserves_existing", false, 0, 0, 0, "", 0},
		} {
			t.Run(tc.name, func(t *testing.T) {
				db, mock, err := sqlmock.New()
				require.NoError(t, err)
				defer db.Close()
				mock.ExpectBegin()
				tx, err := db.BeginTx(t.Context(), nil)
				require.NoError(t, err)
				defer tx.Rollback()

				mock.ExpectQuery("SELECT EXISTS").WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
				mock.ExpectQuery("SELECT a.id,a.name").WillReturnRows(
					sqlmock.NewRows([]string{"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "has_intercept_warmup", "hash", "paused_on_expiry"}).
						AddRow(int64(12), "name", node, origin, true, true, []byte(`{"max_scopes":12,"max_main_sessions":3}`), "{44}", "digest", true, false, "hash", false))
				var extraArg any = tc.wantExtra
				if tc.wantExtra == "" {
					extraArg = sqlmock.AnyArg()
				}
				mock.ExpectExec("UPDATE accounts SET name=\\$2").
					WithArgs(int64(12), "name", "{}", extraArg, false, tc.wantConcur, true, !tc.snapshot).
					WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectExec("INSERT INTO scheduler_outbox").WillReturnResult(sqlmock.NewResult(0, 1))

				cell := service.ToolGatewaySyncCellInput{
					CellID:          "cell-01",
					Concurrency:     tc.inConcur,
					MaxScopes:       tc.maxScopes,
					MaxMainSessions: tc.maxMain,
				}
				if tc.name == "decommission_0_0_0_preserves_existing" {
					cell.Schedulable = new(false)
					cell.Reason = "decommissioned"
				}
				batch := &service.ToolGatewaySyncInput{NodeID: node, IngressBaseURL: origin, TargetGroupID: 44, SnapshotOnly: tc.snapshot}
				_, err = applySyncCell(t.Context(), tx, batch, cell, nil)
				require.NoError(t, err)
				require.NoError(t, mock.ExpectationsWereMet())
			})
		}
	})
}

func TestCellModelCooldownTransitionAlertsOnlyOnEntry(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectBegin()
	tx, err := db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	defer tx.Rollback()
	extra := map[string]any{}
	sonnet := map[string]any{"state": "rate_limited"}
	patch := map[string]any{"upstream_health": map[string]any{"model_cooldowns": map[string]any{"sonnet": sonnet}}}
	entry := mergeCellProjection(12, extra, patch, "nodeadm", "model-enter")
	require.NotNil(t, entry)
	require.Equal(t, "available", entry.FromState)
	require.Equal(t, "model_cooldown", entry.ToState)
	require.Equal(t, "sonnet", entry.Reason)
	mock.ExpectExec("INSERT INTO ops_error_logs").WillReturnResult(sqlmock.NewResult(0, 1))
	require.NoError(t, recordCellTransition(t.Context(), tx, entry))

	sonnet["until"] = time.Now().Add(-time.Minute).Format(time.RFC3339Nano)
	raw, err := json.Marshal(extra)
	require.NoError(t, err)
	require.NoError(t, decodeCellExtra(raw, &extra))
	exit := mergeCellProjection(12, extra, nil, "nodeadm", "model-exit")
	require.NotNil(t, exit)
	require.Equal(t, "model_cooldown", exit.FromState)
	require.Equal(t, "available", exit.ToState)
	require.NoError(t, recordCellTransition(t.Context(), tx, exit))
	require.Len(t, extra["state_transitions"], 2)
	require.Nil(t, mergeCellProjection(12, extra, nil, "nodeadm", "heartbeat"))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestCellStickyOnlyTransitionKeepsAuditWithoutOpsError(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectBegin()
	tx, err := db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	defer tx.Rollback()
	extra := map[string]any{}
	transition := mergeCellProjection(12, extra, map[string]any{"upstream_health": map[string]any{"sticky_only": true}}, "nodeadm", "quota-1")
	require.NotNil(t, transition)
	require.Equal(t, "sticky_only", transition.ToState)
	require.Len(t, extra["state_transitions"], 1)
	require.NoError(t, recordCellTransition(t.Context(), tx, transition))
	require.NoError(t, recordCellTransition(t.Context(), tx, &cellTransition{ToState: "available", At: time.Now()}))
	require.NoError(t, mock.ExpectationsWereMet())
	cooldown := map[string]any{"upstream_health": map[string]any{"state": "cooldown"}}
	transition = mergeCellProjection(12, cooldown, map[string]any{"upstream_health": map[string]any{"state": "cooldown", "sticky_only": true}}, "nodeadm", "quota-2")
	require.NotNil(t, transition)
	require.Equal(t, "cooldown+sticky_only", transition.ToState)
	require.NoError(t, recordCellTransition(t.Context(), tx, transition))
	signedOut := mergeCellProjection(12, extra, map[string]any{"identity_state": "signed_out"}, "nodeadm", "sign-out")
	require.NotNil(t, signedOut)
	mock.ExpectExec("INSERT INTO ops_error_logs").WillReturnResult(sqlmock.NewResult(0, 1))
	require.NoError(t, recordCellTransition(t.Context(), tx, signedOut))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestToServiceSyncInputPreservesAll13ASHT03TelemetryFields(t *testing.T) {
	allRoles := false
	needsRecover := true
	runsUnknown := true
	unreconciled := 4
	safeReconcilable := 2
	activeRuns := 1
	maxWaitMS := int64(960000)
	attempts := 3
	healAt := time.Date(2026, 12, 29, 7, 44, 40, 0, time.UTC)
	nodeSched := true

	batch := cellgateway.NodeSyncBatch{
		SchemaVersion:  cellgateway.SyncSchemaVersion,
		NodeID:         "us-node-01",
		IngressBaseURL: "https://ingress.example.test",
		TargetGroupID:  7,
		SnapshotOnly:   true,
		Cells: []cellgateway.NodeSyncCellInput{{
			CellID:           "cell-01",
			SubscriptionTier: new("max_20x"),
			Note:             new("美区主力20x-01"),
			NodeSchedulable:  &nodeSched,
			CellHealthTelemetry: cellgateway.CellHealthTelemetry{
				AllRolesRunning:         &allRoles,
				NeedsRecover:            &needsRecover,
				ReadinessLatch:          "termination_unconfirmed",
				RunsUnknown:             &runsUnknown,
				UnreconciledCount:       &unreconciled,
				SafeReconcilableCount:   &safeReconcilable,
				ActiveRunCount:          &activeRuns,
				MaxApprovalWaitMS:       &maxWaitMS,
				AutoHealState:           "circuit_open",
				AutoHealAttempts:        &attempts,
				LastAutoHealAt:          &healAt,
				LastAutoHealError:       "recover_requires_reconciliation",
				NodeControlCapabilities: []string{"health_detail", "recover"},
			},
		}},
	}

	svcBatch := toServiceSyncInput(&batch)
	require.NotNil(t, svcBatch)
	require.Len(t, svcBatch.Cells, 1)
	c := svcBatch.Cells[0]
	require.NotNil(t, c.SubscriptionTier)
	require.Equal(t, "max_20x", *c.SubscriptionTier)
	require.NotNil(t, c.Note)
	require.Equal(t, "美区主力20x-01", *c.Note)
	require.NotNil(t, c.AllRolesRunning)
	require.False(t, *c.AllRolesRunning)
	require.NotNil(t, c.NeedsRecover)
	require.True(t, *c.NeedsRecover)
	require.Equal(t, "termination_unconfirmed", c.ReadinessLatch)
	require.NotNil(t, c.RunsUnknown)
	require.True(t, *c.RunsUnknown)
	require.NotNil(t, c.UnreconciledCount)
	require.Equal(t, 4, *c.UnreconciledCount)
	require.NotNil(t, c.SafeReconcilableCount)
	require.Equal(t, 2, *c.SafeReconcilableCount)
	require.NotNil(t, c.ActiveRunCount)
	require.Equal(t, 1, *c.ActiveRunCount)
	require.NotNil(t, c.MaxApprovalWaitMS)
	require.Equal(t, int64(960000), *c.MaxApprovalWaitMS)
	require.Equal(t, "circuit_open", c.AutoHealState)
	require.NotNil(t, c.AutoHealAttempts)
	require.Equal(t, 3, *c.AutoHealAttempts)
	require.NotNil(t, c.LastAutoHealAt)
	require.True(t, healAt.Equal(*c.LastAutoHealAt))
	require.Equal(t, "recover_requires_reconciliation", c.LastAutoHealError)
	require.Equal(t, []string{"health_detail", "recover"}, c.NodeControlCapabilities)

	proj := c.Projection()
	require.Equal(t, false, proj["node_schedulable"])
	require.Equal(t, "auto_heal_circuit_open", proj["node_reason"])
	require.Equal(t, false, proj["all_roles_running"])
	require.Equal(t, true, proj["needs_recover"])
	require.Equal(t, "termination_unconfirmed", proj["readiness_latch"])
	require.Equal(t, true, proj["runs_unknown"])
	require.Equal(t, 4, proj["unreconciled_count"])
	require.Equal(t, 2, proj["safe_reconcilable_count"])
	require.Equal(t, 1, proj["active_run_count"])
	require.Equal(t, int64(960000), proj["max_approval_wait_ms"])
	require.Equal(t, "circuit_open", proj["auto_heal_state"])
	require.Equal(t, 3, proj["auto_heal_attempts"])
	require.Equal(t, healAt.UTC().Format(time.RFC3339Nano), proj["last_auto_heal_at"])
	require.Equal(t, "recover_requires_reconciliation", proj["last_auto_heal_error"])
	require.Equal(t, []string{"health_detail", "recover"}, proj["node_control_capabilities"])
}

func TestApplySyncCellPreservesPerCellGroups(t *testing.T) {
	const node, origin = "us-node-01", "https://us-node.example"

	t.Run("keyless status sync succeeds when account was moved out of target_group_id", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		mock.ExpectBegin()
		tx, err := db.BeginTx(t.Context(), nil)
		require.NoError(t, err)
		defer tx.Rollback()

		mock.ExpectQuery("SELECT EXISTS").WithArgs(node, "cell-01").WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
		mock.ExpectQuery("SELECT a.id,a.name").WithArgs("cell-01", node, origin).
			WillReturnRows(sqlmock.NewRows([]string{"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "has_intercept_warmup", "hash", "paused_on_expiry"}).
				AddRow(int64(7), "us-node-01/us-login-01", node, origin, true, true, []byte(`{"tool_gateway_mode":true,"node_id":"us-node-01","cell_id":"cell-01","node_schedulable":true}`), "{2}", "digest", true, false, "hash", false))
		mock.ExpectExec("UPDATE accounts SET name=\\$2").WillReturnResult(sqlmock.NewResult(0, 1))
		// Outbox payload must reflect the cell's actual group [2], not batch TargetGroupID 4.
		mock.ExpectExec("INSERT INTO scheduler_outbox").
			WithArgs(sqlmock.AnyArg(), int64(7), nil, []byte(`{"group_ids":[2]}`), sqlmock.AnyArg()).
			WillReturnResult(sqlmock.NewResult(0, 1))

		ready := true
		batch := &service.ToolGatewaySyncInput{NodeID: node, IngressBaseURL: origin, TargetGroupID: 4, SnapshotOnly: true}
		out, _, err := applySyncCellWithGroupPolicy(t.Context(), tx, batch, service.ToolGatewaySyncCellInput{
			CellID:          "cell-01",
			NodeSchedulable: &ready,
			Revision:        2,
		}, nil, true)
		require.NoError(t, err)
		require.Equal(t, "updated", out.Action)
		require.Equal(t, []int64{2}, out.GroupIDs)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("key rotation on existing managed cell preserves existing group without touching account_groups", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		mock.ExpectBegin()
		tx, err := db.BeginTx(t.Context(), nil)
		require.NoError(t, err)
		defer tx.Rollback()

		mock.ExpectQuery("SELECT EXISTS").WithArgs(node, "cell-01").WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
		mock.ExpectQuery("SELECT a.id,a.name").WithArgs("cell-01", node, origin).
			WillReturnRows(sqlmock.NewRows([]string{"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "has_intercept_warmup", "hash", "paused_on_expiry"}).
				AddRow(int64(7), "us-node-01/us-login-01", node, origin, true, true, []byte(`{"tool_gateway_mode":true,"node_id":"us-node-01","cell_id":"cell-01","node_schedulable":true}`), "{2}", "old-digest", true, false, "old-hash", false))
		mock.ExpectExec("UPDATE accounts SET name=\\$2").WillReturnResult(sqlmock.NewResult(0, 1))
		// Crucially: NO DELETE FROM account_groups and NO INSERT INTO account_groups!
		mock.ExpectExec("INSERT INTO scheduler_outbox").
			WithArgs(sqlmock.AnyArg(), int64(7), nil, []byte(`{"group_ids":[2]}`), sqlmock.AnyArg()).
			WillReturnResult(sqlmock.NewResult(0, 1))

		ready := true
		batch := &service.ToolGatewaySyncInput{NodeID: node, IngressBaseURL: origin, TargetGroupID: 4}
		out, _, err := applySyncCellWithGroupPolicy(t.Context(), tx, batch, service.ToolGatewaySyncCellInput{
			CellID:          "cell-01",
			Name:            "us-node-01/us-login-01",
			APIKey:          "agw_rotated_key",
			NodeSchedulable: &ready,
		}, stubCellEncryptor{}, true)
		require.NoError(t, err)
		require.Equal(t, "updated", out.Action)
		require.True(t, out.CredentialUpdated)
		require.Equal(t, []int64{2}, out.GroupIDs)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("non_residential_test login cell checks actual groups instead of batch TargetGroupID", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		mock.ExpectBegin()
		tx, err := db.BeginTx(t.Context(), nil)
		require.NoError(t, err)
		defer tx.Rollback()

		mock.ExpectQuery("SELECT EXISTS").WithArgs(node, "cell-nonres").WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
		mock.ExpectQuery("SELECT a.id,a.name").WithArgs("cell-nonres", node, origin).
			WillReturnRows(sqlmock.NewRows([]string{"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "has_intercept_warmup", "hash", "paused_on_expiry"}).
				AddRow(int64(8), "us-node-01/nonres", node, origin, true, true, []byte(`{"tool_gateway_mode":true,"node_id":"us-node-01","cell_id":"cell-nonres","auth_mode":"login","non_residential_test":true,"non_residential_test_blocked":true}`), "{10}", "digest", true, false, "hash", false))
		// Queries actual bound groups for account 8 -> non-prod group "tg-staging-test" -> unblocks!
		mock.ExpectQuery("SELECT g\\.name, COALESCE\\(g\\.description, ''\\)\\s+FROM groups g").
			WithArgs(int64(8)).
			WillReturnRows(sqlmock.NewRows([]string{"name", "description"}).AddRow("tg-staging-test", "non-prod"))
		mock.ExpectExec("UPDATE accounts SET name=\\$2").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("INSERT INTO scheduler_outbox").
			WithArgs(sqlmock.AnyArg(), int64(8), nil, []byte(`{"group_ids":[10]}`), sqlmock.AnyArg()).
			WillReturnResult(sqlmock.NewResult(0, 1))

		ready := true
		nonRes := true
		loginMode := "login"
		batch := &service.ToolGatewaySyncInput{NodeID: node, IngressBaseURL: origin, TargetGroupID: 4, SnapshotOnly: true}
		out, _, err := applySyncCellWithGroupPolicy(t.Context(), tx, batch, service.ToolGatewaySyncCellInput{
			CellID:             "cell-nonres",
			AuthMode:           &loginMode,
			NonResidentialTest: &nonRes,
			NodeSchedulable:    &ready,
		}, nil, true)
		require.NoError(t, err)
		require.Equal(t, "updated", out.Action)
		require.Empty(t, out.Message, "non-prod group must not trigger RC-05 block")
		require.Equal(t, []int64{10}, out.GroupIDs)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func withSyncDeadlockSleep(ctx context.Context, fn func(context.Context, time.Duration) error) context.Context {
	return context.WithValue(ctx, syncDeadlockSleepKey{}, fn)
}

func TestPLRT01_ApplyToolGatewaySyncDeadlock40P01RetryAndNoKeyUpdate(t *testing.T) {
	const (
		node   = "node-plr01"
		origin = "https://node-plr01.example"
		cellID = "cell-01"
	)
	hashA := strings.Repeat("a", 64)
	hashB := strings.Repeat("b", 64)
	ready := true
	loginAuth := "login"

	makeBatch := func(subj *string) *service.ToolGatewaySyncInput {
		return &service.ToolGatewaySyncInput{
			SchemaVersion:  1,
			NodeID:         node,
			IngressBaseURL: origin,
			TargetGroupID:  44,
			SnapshotOnly:   true,
			Cells: []service.ToolGatewaySyncCellInput{{
				CellID:                   cellID,
				AccountBindingGeneration: 1,
				Revision:                 2,
				AuthMode:                 &loginAuth,
				NodeSchedulable:          &ready,
				SubjectHash:              subj,
			}},
		}
	}

	expectSuccessfulSyncAttempt := func(mock sqlmock.Sqlmock, hash string) {
		mock.ExpectBegin()
		mock.ExpectQuery("SELECT DISTINCT LOWER\\(TRIM\\(COALESCE\\(a\\.extra->>'subject_hash',''\\)\\)\\)").
			WillReturnRows(sqlmock.NewRows([]string{"hash"}).AddRow(hash))
		mock.ExpectExec("SELECT pg_advisory_xact_lock").
			WithArgs(subjectHashLockKey(hash)).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery("SELECT platform, name, coalesce\\(description,''\\) FROM groups WHERE id=\\$1 AND deleted_at IS NULL FOR NO KEY UPDATE").
			WithArgs(int64(44)).
			WillReturnRows(sqlmock.NewRows([]string{"platform", "name", "description"}).AddRow("anthropic", "tg-prod", ""))
		mock.ExpectQuery("SELECT EXISTS\\(SELECT 1 FROM account_groups").
			WithArgs(int64(44)).
			WillReturnRows(sqlmock.NewRows([]string{"mixed"}).AddRow(false))
		mock.ExpectQuery("SELECT EXISTS\\(SELECT 1 FROM accounts").
			WithArgs(node, cellID).
			WillReturnRows(sqlmock.NewRows([]string{"reserved"}).AddRow(false))
		mock.ExpectQuery("SELECT a\\.id,a\\.name.*FOR NO KEY UPDATE OF a").
			WithArgs(cellID, node, origin).
			WillReturnRows(sqlmock.NewRows([]string{
				"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "has_intercept_warmup", "hash", "paused_on_expiry",
			}).AddRow(
				int64(101), "node-plr01/cell-01", node, origin, true, true,
				[]byte(`{"tool_gateway_mode":true,"node_id":"node-plr01","cell_id":"cell-01","auth_mode":"login","node_schedulable":true,"subject_hash":"`+hash+`"}`),
				"{44}", "digest", true, true, "hash", false,
			))
		mock.ExpectExec("UPDATE accounts SET name=\\$2").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("INSERT INTO scheduler_outbox").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery("SELECT\\s+a\\.id,\\s+a\\.status,\\s+a\\.schedulable.*FOR NO KEY UPDATE OF a").
			WithArgs(hash).
			WillReturnRows(sqlmock.NewRows([]string{"id", "status", "schedulable", "extra", "paused_on_expiry", "groups", "concurrency"}))
		mock.ExpectCommit()
	}

	t.Run("retries_up_to_3_times_on_40P01_with_exponential_backoff_and_fresh_tx", func(t *testing.T) {
		var recordedDelays []time.Duration
		ctx := withSyncDeadlockSleep(t.Context(), func(_ context.Context, d time.Duration) error {
			recordedDelays = append(recordedDelays, d)
			return nil
		})

		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		deadlockErr := &pq.Error{Code: "40P01", Message: "deadlock detected"}
		for range maxSyncDeadlockRetries {
			mock.ExpectBegin()
			mock.ExpectQuery("SELECT DISTINCT LOWER\\(TRIM\\(COALESCE\\(a\\.extra->>'subject_hash',''\\)\\)\\)").
				WillReturnRows(sqlmock.NewRows([]string{"hash"}).AddRow(hashA))
			mock.ExpectExec("SELECT pg_advisory_xact_lock").
				WithArgs(subjectHashLockKey(hashA)).
				WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectQuery("SELECT platform, name, coalesce\\(description,''\\) FROM groups WHERE id=\\$1 AND deleted_at IS NULL FOR NO KEY UPDATE").
				WithArgs(int64(44)).
				WillReturnError(deadlockErr)
			mock.ExpectRollback()
		}
		expectSuccessfulSyncAttempt(mock, hashA)

		repo := &accountRepository{sql: db}
		res, err := repo.ApplyToolGatewaySync(ctx, makeBatch(&hashA), nil)
		require.NoError(t, err)
		require.Equal(t, 1, res.Updated)
		require.Len(t, recordedDelays, maxSyncDeadlockRetries)
		for i, base := range syncDeadlockBaseDelays {
			require.GreaterOrEqual(t, recordedDelays[i], base)
			require.LessOrEqual(t, recordedDelays[i], base+base/4)
		}
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("retries_cleanly_when_commit_returns_40P01", func(t *testing.T) {
		sleeps := 0
		ctx := withSyncDeadlockSleep(t.Context(), func(_ context.Context, _ time.Duration) error {
			sleeps++
			return nil
		})

		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		// Attempt 1 completes all SQL statements and fails with 40P01 on tx.Commit().
		mock.ExpectBegin()
		mock.ExpectQuery("SELECT DISTINCT LOWER\\(TRIM\\(COALESCE\\(a\\.extra->>'subject_hash',''\\)\\)\\)").
			WillReturnRows(sqlmock.NewRows([]string{"hash"}).AddRow(hashA))
		mock.ExpectExec("SELECT pg_advisory_xact_lock").
			WithArgs(subjectHashLockKey(hashA)).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery("SELECT platform, name, coalesce\\(description,''\\) FROM groups WHERE id=\\$1 AND deleted_at IS NULL FOR NO KEY UPDATE").
			WithArgs(int64(44)).
			WillReturnRows(sqlmock.NewRows([]string{"platform", "name", "description"}).AddRow("anthropic", "tg-prod", ""))
		mock.ExpectQuery("SELECT EXISTS\\(SELECT 1 FROM account_groups").
			WithArgs(int64(44)).
			WillReturnRows(sqlmock.NewRows([]string{"mixed"}).AddRow(false))
		mock.ExpectQuery("SELECT EXISTS\\(SELECT 1 FROM accounts").
			WithArgs(node, cellID).
			WillReturnRows(sqlmock.NewRows([]string{"reserved"}).AddRow(false))
		mock.ExpectQuery("SELECT a\\.id,a\\.name.*FOR NO KEY UPDATE OF a").
			WithArgs(cellID, node, origin).
			WillReturnRows(sqlmock.NewRows([]string{
				"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "has_intercept_warmup", "hash", "paused_on_expiry",
			}).AddRow(
				int64(101), "node-plr01/cell-01", node, origin, true, true,
				[]byte(`{"tool_gateway_mode":true,"node_id":"node-plr01","cell_id":"cell-01","auth_mode":"login","node_schedulable":true,"subject_hash":"`+hashA+`"}`),
				"{44}", "digest", true, true, "hash", false,
			))
		mock.ExpectExec("UPDATE accounts SET name=\\$2").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("INSERT INTO scheduler_outbox").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery("SELECT\\s+a\\.id,\\s+a\\.status,\\s+a\\.schedulable.*FOR NO KEY UPDATE OF a").
			WithArgs(hashA).
			WillReturnRows(sqlmock.NewRows([]string{"id", "status", "schedulable", "extra", "paused_on_expiry", "groups", "concurrency"}))
		mock.ExpectCommit().WillReturnError(&pq.Error{Code: "40P01", Message: "deadlock detected on commit"})

		// Attempt 2 starts a fresh tx and commits cleanly.
		expectSuccessfulSyncAttempt(mock, hashA)

		repo := &accountRepository{sql: db}
		res, err := repo.ApplyToolGatewaySync(ctx, makeBatch(&hashA), nil)
		require.NoError(t, err)
		require.Equal(t, 1, res.Updated)
		require.Equal(t, 1, sleeps)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("stops_after_3_deadlock_retries_and_returns_40P01", func(t *testing.T) {
		sleeps := 0
		ctx := withSyncDeadlockSleep(t.Context(), func(_ context.Context, _ time.Duration) error {
			sleeps++
			return nil
		})

		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		deadlockErr := &pq.Error{Code: "40P01", Message: "deadlock detected"}
		for range maxSyncDeadlockRetries + 1 {
			mock.ExpectBegin()
			mock.ExpectQuery("SELECT DISTINCT LOWER\\(TRIM\\(COALESCE\\(a\\.extra->>'subject_hash',''\\)\\)\\)").
				WillReturnRows(sqlmock.NewRows([]string{"hash"}).AddRow(hashA))
			mock.ExpectExec("SELECT pg_advisory_xact_lock").
				WithArgs(subjectHashLockKey(hashA)).
				WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectQuery("SELECT platform, name, coalesce\\(description,''\\) FROM groups WHERE id=\\$1 AND deleted_at IS NULL FOR NO KEY UPDATE").
				WithArgs(int64(44)).
				WillReturnError(deadlockErr)
			mock.ExpectRollback()
		}

		repo := &accountRepository{sql: db}
		res, err := repo.ApplyToolGatewaySync(ctx, makeBatch(&hashA), nil)
		require.Error(t, err)
		require.Nil(t, res)
		require.True(t, isPGDeadlockError(err))
		require.Equal(t, maxSyncDeadlockRetries, sleeps)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("respects_context_cancel_during_deadlock_backoff", func(t *testing.T) {
		ctx := withSyncDeadlockSleep(t.Context(), func(_ context.Context, _ time.Duration) error {
			return context.Canceled
		})

		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		mock.ExpectBegin()
		mock.ExpectQuery("SELECT DISTINCT LOWER\\(TRIM\\(COALESCE\\(a\\.extra->>'subject_hash',''\\)\\)\\)").
			WillReturnRows(sqlmock.NewRows([]string{"hash"}).AddRow(hashA))
		mock.ExpectExec("SELECT pg_advisory_xact_lock").
			WithArgs(subjectHashLockKey(hashA)).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery("SELECT platform, name, coalesce\\(description,''\\) FROM groups WHERE id=\\$1 AND deleted_at IS NULL FOR NO KEY UPDATE").
			WithArgs(int64(44)).
			WillReturnError(&pq.Error{Code: "40P01", Message: "deadlock detected"})
		mock.ExpectRollback()

		repo := &accountRepository{sql: db}
		res, err := repo.ApplyToolGatewaySync(ctx, makeBatch(&hashA), nil)
		require.Error(t, err)
		require.Nil(t, res)
		require.ErrorIs(t, err, context.Canceled)
		require.True(t, isPGDeadlockError(err))
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("deadlock_retry_counter_is_independent_from_advisory_lock_retries", func(t *testing.T) {
		sleeps := 0
		ctx := withSyncDeadlockSleep(t.Context(), func(_ context.Context, _ time.Duration) error {
			sleeps++
			return nil
		})

		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		// Deadlock attempt 0: first advisory attempt hits missing lock (rolls back, retries advisory);
		// second advisory attempt hits 40P01 during reconcileCellSubjectConflictsWithLocked -> rolls back & triggers outer deadlock retry!
		mock.ExpectBegin()
		mock.ExpectQuery("SELECT DISTINCT LOWER\\(TRIM\\(COALESCE\\(a\\.extra->>'subject_hash',''\\)\\)\\)").
			WillReturnRows(sqlmock.NewRows([]string{"hash"}).AddRow(hashA))
		mock.ExpectExec("SELECT pg_advisory_xact_lock").
			WithArgs(subjectHashLockKey(hashA)).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery("SELECT platform, name, coalesce\\(description,''\\) FROM groups WHERE id=\\$1 AND deleted_at IS NULL FOR NO KEY UPDATE").
			WithArgs(int64(44)).
			WillReturnRows(sqlmock.NewRows([]string{"platform", "name", "description"}).AddRow("anthropic", "tg-prod", ""))
		mock.ExpectQuery("SELECT EXISTS\\(SELECT 1 FROM account_groups").
			WithArgs(int64(44)).
			WillReturnRows(sqlmock.NewRows([]string{"mixed"}).AddRow(false))
		mock.ExpectQuery("SELECT EXISTS\\(SELECT 1 FROM accounts").
			WithArgs(node, cellID).
			WillReturnRows(sqlmock.NewRows([]string{"reserved"}).AddRow(false))
		mock.ExpectQuery("SELECT a\\.id,a\\.name.*FOR NO KEY UPDATE OF a").
			WithArgs(cellID, node, origin).
			WillReturnRows(sqlmock.NewRows([]string{
				"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "has_intercept_warmup", "hash", "paused_on_expiry",
			}).AddRow(
				int64(101), "node-plr01/cell-01", node, origin, true, true,
				[]byte(`{"tool_gateway_mode":true,"node_id":"node-plr01","cell_id":"cell-01","auth_mode":"login","node_schedulable":true,"subject_hash":"`+hashB+`"}`),
				"{44}", "digest", true, true, "hash", false,
			))
		mock.ExpectExec("UPDATE accounts SET name=\\$2").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("INSERT INTO scheduler_outbox").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectRollback()

		// Advisory attempt 2 inside deadlock attempt 0: acquires lock for hashB, hits 40P01 in reconcile.
		mock.ExpectBegin()
		mock.ExpectQuery("SELECT DISTINCT LOWER\\(TRIM\\(COALESCE\\(a\\.extra->>'subject_hash',''\\)\\)\\)").
			WillReturnRows(sqlmock.NewRows([]string{"hash"}).AddRow(hashB))
		mock.ExpectExec("SELECT pg_advisory_xact_lock").
			WithArgs(subjectHashLockKey(hashB)).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery("SELECT platform, name, coalesce\\(description,''\\) FROM groups WHERE id=\\$1 AND deleted_at IS NULL FOR NO KEY UPDATE").
			WithArgs(int64(44)).
			WillReturnRows(sqlmock.NewRows([]string{"platform", "name", "description"}).AddRow("anthropic", "tg-prod", ""))
		mock.ExpectQuery("SELECT EXISTS\\(SELECT 1 FROM account_groups").
			WithArgs(int64(44)).
			WillReturnRows(sqlmock.NewRows([]string{"mixed"}).AddRow(false))
		mock.ExpectQuery("SELECT EXISTS\\(SELECT 1 FROM accounts").
			WithArgs(node, cellID).
			WillReturnRows(sqlmock.NewRows([]string{"reserved"}).AddRow(false))
		mock.ExpectQuery("SELECT a\\.id,a\\.name.*FOR NO KEY UPDATE OF a").
			WithArgs(cellID, node, origin).
			WillReturnRows(sqlmock.NewRows([]string{
				"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "has_intercept_warmup", "hash", "paused_on_expiry",
			}).AddRow(
				int64(101), "node-plr01/cell-01", node, origin, true, true,
				[]byte(`{"tool_gateway_mode":true,"node_id":"node-plr01","cell_id":"cell-01","auth_mode":"login","node_schedulable":true,"subject_hash":"`+hashB+`"}`),
				"{44}", "digest", true, true, "hash", false,
			))
		mock.ExpectExec("UPDATE accounts SET name=\\$2").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("INSERT INTO scheduler_outbox").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery("SELECT\\s+a\\.id,\\s+a\\.status,\\s+a\\.schedulable.*FOR NO KEY UPDATE OF a").
			WithArgs(hashB).
			WillReturnError(&pq.Error{Code: "40P01", Message: "deadlock detected"})
		mock.ExpectRollback()

		// Deadlock retry 1 succeeds with fresh tx & advisory budget.
		expectSuccessfulSyncAttempt(mock, hashB)

		repo := &accountRepository{sql: db}
		res, err := repo.ApplyToolGatewaySync(ctx, makeBatch(nil), nil)
		require.NoError(t, err)
		require.Equal(t, 1, res.Updated)
		require.Equal(t, 1, sleeps)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestPLRT08_ApplySyncCellWarmupInterceptDefaultAndPreserveExplicitFalse(t *testing.T) {
	const node, origin = "node-1", "https://node.example"
	loginMode := "login"
	ready := true

	t.Run("missing_key_on_existing_login_cell_defaults_true", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		mock.ExpectBegin()
		tx, err := db.BeginTx(t.Context(), nil)
		require.NoError(t, err)
		defer tx.Rollback()

		mock.ExpectQuery("SELECT EXISTS").WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
		mock.ExpectQuery("SELECT a.id,a.name").WillReturnRows(
			sqlmock.NewRows([]string{"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "has_intercept_warmup", "hash", "paused_on_expiry"}).
				AddRow(int64(12), "name", node, origin, true, true, []byte(`{"auth_mode":"login"}`), "{44}", "digest", true, false, "hash", false))
		mock.ExpectExec("UPDATE accounts SET name=\\$2").
			WithArgs(int64(12), "name", `{"intercept_warmup_requests":true}`, sqlmock.AnyArg(), false, 0, true, false).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("INSERT INTO scheduler_outbox").WillReturnResult(sqlmock.NewResult(0, 1))

		batch := &service.ToolGatewaySyncInput{NodeID: node, IngressBaseURL: origin, TargetGroupID: 44, SnapshotOnly: true}
		_, err = applySyncCell(t.Context(), tx, batch, service.ToolGatewaySyncCellInput{
			CellID: "cell-01", AuthMode: &loginMode, NodeSchedulable: &ready,
		}, nil)
		require.NoError(t, err)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("existing_key_on_login_cell_is_preserved_never_rebounded", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		mock.ExpectBegin()
		tx, err := db.BeginTx(t.Context(), nil)
		require.NoError(t, err)
		defer tx.Rollback()

		mock.ExpectQuery("SELECT EXISTS").WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
		mock.ExpectQuery("SELECT a.id,a.name").WillReturnRows(
			sqlmock.NewRows([]string{"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "has_intercept_warmup", "hash", "paused_on_expiry"}).
				AddRow(int64(12), "name", node, origin, true, true, []byte(`{"auth_mode":"login"}`), "{44}", "digest", true, true, "hash", false))
		mock.ExpectExec("UPDATE accounts SET name=\\$2").
			WithArgs(int64(12), "name", `{}`, sqlmock.AnyArg(), false, 0, true, false).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("INSERT INTO scheduler_outbox").WillReturnResult(sqlmock.NewResult(0, 1))

		batch := &service.ToolGatewaySyncInput{NodeID: node, IngressBaseURL: origin, TargetGroupID: 44, SnapshotOnly: true}
		_, err = applySyncCell(t.Context(), tx, batch, service.ToolGatewaySyncCellInput{
			CellID: "cell-01", AuthMode: &loginMode, NodeSchedulable: &ready,
		}, nil)
		require.NoError(t, err)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}
