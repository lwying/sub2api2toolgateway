//go:build unit

package repository

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/service"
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
			mock.ExpectQuery("SELECT a.id,a.name").WithArgs("cell-01", node, int64(44), origin).
				WillReturnRows(sqlmock.NewRows([]string{"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "hash", "member", "paused_on_expiry"}).
					AddRow(int64(12), "name", node, origin, true, false, []byte(`{"node_schedulable":true,"revision":10,"config_generation":2,"account_binding_generation":3}`), "{44}", "digest", true, "hash", true, false))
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
				sqlmock.NewRows([]string{"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "hash", "member", "paused_on_expiry"}).
					AddRow(int64(12), "name", node, origin, true, false, []byte(tc.extra), "{44}", "digest", true, "hash", true, tc.expired))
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
			sqlmock.NewRows([]string{"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "hash", "member", "paused_on_expiry"}).
				AddRow(int64(12), "name", node, origin, true, true, []byte(`{"max_scopes":2,"max_main_sessions":1}`), "{44}", "digest", true, "hash", true, false))
		mock.ExpectExec("UPDATE accounts SET name=\\$2, .*control_base_url.*node_control_token.*schedulable=\\$7").
			WithArgs(int64(12), "name", "{}", `{"max_main_sessions":4,"max_scopes":8}`, false, 3, true, !snapshot).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("INSERT INTO scheduler_outbox").WillReturnResult(sqlmock.NewResult(0, 1))
		batch := &service.ToolGatewaySyncInput{NodeID: node, IngressBaseURL: origin, TargetGroupID: 44, SnapshotOnly: snapshot}
		_, err = applySyncCell(t.Context(), tx, batch, service.ToolGatewaySyncCellInput{CellID: "cell-01", Concurrency: 3, MaxScopes: 8, MaxMainSessions: 4}, nil)
		require.NoError(t, err)
		require.NoError(t, mock.ExpectationsWereMet())
	}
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
