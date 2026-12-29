//go:build unit

package repository

import (
	"database/sql/driver"
	"encoding/json"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

type cellProjectionJSON struct {
	match func(map[string]any) bool
}

func (m cellProjectionJSON) Match(value driver.Value) bool {
	text, ok := value.(string)
	var extra map[string]any
	return ok && json.Unmarshal([]byte(text), &extra) == nil && m.match(extra)
}

func TestCellAdminProjectionSurvivesConcurrentHeartbeat(t *testing.T) {
	const observedAt = "2026-12-09T12:00:00Z"
	for _, tc := range []struct {
		name      string
		configure bool
		patch     map[string]any
		match     func(map[string]any) bool
	}{
		{
			name:  "explicit upstream clear",
			patch: map[string]any{"upstream_health": nil},
			match: func(extra map[string]any) bool {
				_, present := extra["upstream_health"]
				return !present
			},
		},
		{
			name:  "90 second cached usage refresh",
			patch: map[string]any{"quota_snapshot": map[string]any{"observed_at": observedAt, "subscription_type": "Claude Max"}},
			match: func(extra map[string]any) bool {
				quota, _ := extra["quota_snapshot"].(map[string]any)
				return quota["observed_at"] == observedAt && quota["subscription_type"] == "Claude Max"
			},
		},
		{
			name:      "concurrent capacity config update",
			configure: true,
			patch:     map[string]any{"upstream_health": nil},
			match: func(extra map[string]any) bool {
				_, present := extra["upstream_health"]
				return !present && extra["config_generation"] == float64(5) && extra["max_scopes"] == float64(8)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			expected := &service.Account{ID: 1,
				Credentials: map[string]any{"base_url": "https://ingress.example", "api_key": "fixture-key", "control_base_url": "http://nodeadm:9090", "node_control_token": "fixture-token"},
				Extra:       map[string]any{"cell_id": "cell-01", "account_binding_generation": float64(2), "config_generation": float64(4), "revision": float64(7)},
			}
			generation := 4
			if tc.configure {
				generation = 5
			}
			extra, err := json.Marshal(map[string]any{
				"cell_id": "cell-01", "account_binding_generation": 2, "config_generation": generation, "revision": 8, "max_scopes": 8,
				"upstream_health": map[string]any{"state": "cooldown", "updated_at": observedAt},
				"quota_snapshot":  map[string]any{"observed_at": observedAt},
			})
			require.NoError(t, err)
			mock.ExpectBegin()
			mock.ExpectQuery("SELECT a.extra.*FOR UPDATE").WithArgs(expected.ID).
				WillReturnRows(sqlmock.NewRows([]string{"extra", "target", "origin", "token"}).
					AddRow(extra, expected.CellTargetFingerprint(), expected.GetCredential("control_base_url"), expected.GetCredential("node_control_token")))
			mock.ExpectExec("UPDATE accounts SET extra").WithArgs(expected.ID, cellProjectionJSON{match: tc.match}).
				WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectExec("INSERT INTO scheduler_outbox").WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectCommit()
			repo := &accountRepository{sql: db}
			require.NoError(t, repo.UpdateCellProjection(t.Context(), expected, tc.patch, "admin", ""))
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestCellSnapshotFilterDropsOnlyOlderObservations(t *testing.T) {
	current := map[string]any{
		"upstream_health": map[string]any{"updated_at": "2026-12-09T12:00:03Z"},
		"quota_snapshot":  map[string]any{"observed_at": "2026-12-09T12:00:02Z"},
		"reset_credits":   map[string]any{"fetched_at": "2026-12-09T12:00:01Z"},
	}
	patch := map[string]any{
		"upstream_health": nil,
		"quota_snapshot":  map[string]any{"observed_at": "2026-12-09T12:00:01Z"},
		"reset_credits":   map[string]any{"state": "confirmed_zero"},
	}
	dropOlderCellSnapshots(current, patch, false)
	require.Equal(t, map[string]any{"upstream_health": nil, "reset_credits": map[string]any{"state": "confirmed_zero"}}, patch)
}

func TestCellAdminProjectionGuardsRecoverPendingSyncUnderRowLock(t *testing.T) {
	recoverPatch := func() map[string]any {
		return map[string]any{
			"config_generation":    int64(12),
			"auto_heal_state":      "idle",
			"auto_heal_attempts":   0,
			"last_auto_heal_error": "",
			"last_auto_heal_at":    nil,
			"node_reason":          "recover_pending_sync",
			"sync_reason":          "recover_pending_sync",
		}
	}
	expected := &service.Account{
		ID: 1,
		Credentials: map[string]any{
			"base_url":           "https://ingress.example",
			"api_key":            "fixture-key",
			"control_base_url":   "http://nodeadm:9090",
			"node_control_token": "fixture-token",
		},
		Extra: map[string]any{
			"cell_id":                    "cell-01",
			"account_binding_generation": float64(2),
			"config_generation":          float64(11),
			"revision":                   float64(7),
			"node_schedulable":           false,
			"node_reason":                "auto_heal_circuit_open",
			"sync_reason":                "auto_heal_circuit_open",
			"auto_heal_state":            "circuit_open",
		},
	}

	t.Run("writes recover_pending_sync when locked row is still auto_heal_circuit_open", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		lockedExtra, err := json.Marshal(map[string]any{
			"cell_id":                    "cell-01",
			"account_binding_generation": 2,
			"config_generation":          11,
			"revision":                   7,
			"node_schedulable":           false,
			"node_reason":                "auto_heal_circuit_open",
			"sync_reason":                "auto_heal_circuit_open",
			"auto_heal_state":            "circuit_open",
			"auto_heal_attempts":         3,
		})
		require.NoError(t, err)

		mock.ExpectBegin()
		mock.ExpectQuery("SELECT a.extra.*FOR UPDATE").WithArgs(expected.ID).
			WillReturnRows(sqlmock.NewRows([]string{"extra", "target", "origin", "token"}).
				AddRow(lockedExtra, expected.CellTargetFingerprint(), expected.GetCredential("control_base_url"), expected.GetCredential("node_control_token")))
		mock.ExpectExec("UPDATE accounts SET extra").WithArgs(expected.ID, cellProjectionJSON{
			match: func(extra map[string]any) bool {
				return extra["node_reason"] == "recover_pending_sync" &&
					extra["sync_reason"] == "recover_pending_sync" &&
					extra["auto_heal_state"] == "idle" &&
					extra["config_generation"] == float64(12) &&
					extra["node_schedulable"] == false
			},
		}).WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("INSERT INTO scheduler_outbox").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectCommit()

		repo := &accountRepository{sql: db}
		require.NoError(t, repo.UpdateCellProjection(t.Context(), expected, recoverPatch(), "admin", "op-rec-1"))
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("skips stale recover patch when post-RPC sync already committed ready", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		lockedExtra, err := json.Marshal(map[string]any{
			"cell_id":                    "cell-01",
			"account_binding_generation": 2,
			"config_generation":          12,
			"revision":                   8,
			"node_schedulable":           true,
			"node_reason":                "ready",
			"sync_reason":                "ready",
			"auto_heal_state":            "idle",
			"auto_heal_attempts":         0,
		})
		require.NoError(t, err)

		mock.ExpectBegin()
		mock.ExpectQuery("SELECT a.extra.*FOR UPDATE").WithArgs(expected.ID).
			WillReturnRows(sqlmock.NewRows([]string{"extra", "target", "origin", "token"}).
				AddRow(lockedExtra, expected.CellTargetFingerprint(), expected.GetCredential("control_base_url"), expected.GetCredential("node_control_token")))
		// All fields in recoverPatch are superseded by the committed ready sync -> no UPDATE, transaction rolls back cleanly.
		mock.ExpectRollback()

		repo := &accountRepository{sql: db}
		require.NoError(t, repo.UpdateCellProjection(t.Context(), expected, recoverPatch(), "admin", "op-rec-2"))
		require.NoError(t, mock.ExpectationsWereMet())
	})
}
