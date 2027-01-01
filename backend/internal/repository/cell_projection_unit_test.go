//go:build unit

package repository

import (
	"database/sql/driver"
	"encoding/json"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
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
			mock.ExpectQuery("SELECT a.extra.*FOR NO KEY UPDATE").WithArgs(expected.ID).
				WillReturnRows(sqlmock.NewRows([]string{"extra", "concurrency", "target", "origin", "token"}).
					AddRow(extra, 2, expected.CellTargetFingerprint(), expected.GetCredential("control_base_url"), expected.GetCredential("node_control_token")))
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
		mock.ExpectQuery("SELECT a.extra.*FOR NO KEY UPDATE").WithArgs(expected.ID).
			WillReturnRows(sqlmock.NewRows([]string{"extra", "concurrency", "target", "origin", "token"}).
				AddRow(lockedExtra, 2, expected.CellTargetFingerprint(), expected.GetCredential("control_base_url"), expected.GetCredential("node_control_token")))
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
		mock.ExpectQuery("SELECT a.extra.*FOR NO KEY UPDATE").WithArgs(expected.ID).
			WillReturnRows(sqlmock.NewRows([]string{"extra", "concurrency", "target", "origin", "token"}).
				AddRow(lockedExtra, 2, expected.CellTargetFingerprint(), expected.GetCredential("control_base_url"), expected.GetCredential("node_control_token")))
		// All fields in recoverPatch are superseded by the committed ready sync -> no UPDATE, transaction rolls back cleanly.
		mock.ExpectRollback()

		repo := &accountRepository{sql: db}
		require.NoError(t, repo.UpdateCellProjection(t.Context(), expected, recoverPatch(), "admin", "op-rec-2"))
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestTIST05_MergeCellProjectionTierAwareStickyDefaultsAndOverride(t *testing.T) {
	now := time.Now().UTC()
	obs := now.Add(-time.Minute).Format(time.RFC3339Nano)
	futureReset := now.Add(2 * time.Hour).Format(time.RFC3339Nano)
	makeQuotaPatch := func(util float64) map[string]any {
		return map[string]any{
			"quota_snapshot": map[string]any{
				"observed_at": obs,
				"windows": []any{
					map[string]any{"kind": "five_hour", "utilization": util, "freshness": "fresh", "observed_at": obs, "resets_at": futureReset},
				},
			},
		}
	}

	// Unoverridden Max 20x login Cell: NOT sticky at 91%, IS sticky at 93%.
	extra20 := map[string]any{"auth_mode": "login", "subscription_tier": cellgateway.SubscriptionTierMax20x}
	_ = mergeCellProjection(101, extra20, makeQuotaPatch(91.0), "nodeadm", "op-1")
	require.Nil(t, extra20["sticky_only_active"], "Max 20x at 91% must not set sticky_only_active under 93% default")
	_ = mergeCellProjection(101, extra20, makeQuotaPatch(93.0), "nodeadm", "op-2")
	require.Equal(t, true, extra20["sticky_only_active"], "Max 20x at 93% must set sticky_only_active")

	// Unoverridden Max 5x login Cell: NOT sticky at 88%, IS sticky at 90%.
	extra5 := map[string]any{"auth_mode": "login", "subscription_tier": cellgateway.SubscriptionTierMax5x}
	_ = mergeCellProjection(102, extra5, makeQuotaPatch(88.0), "nodeadm", "op-3")
	require.Nil(t, extra5["sticky_only_active"], "Max 5x at 88% must not set sticky_only_active under 90% default")
	_ = mergeCellProjection(102, extra5, makeQuotaPatch(90.0), "nodeadm", "op-4")
	require.Equal(t, true, extra5["sticky_only_active"], "Max 5x at 90% must set sticky_only_active")

	// Admin explicit 85/75 override on Max 20x: IS sticky at 86%.
	extraAdmin := map[string]any{
		"auth_mode":                              "login",
		"subscription_tier":                      cellgateway.SubscriptionTierMax20x,
		cellgateway.StickyOverrideSourceExtraKey: cellgateway.StickyOverrideSourceAdmin,
		cellgateway.AdminStickyEnterExtraKey:     85.0,
		cellgateway.AdminStickyExitExtraKey:      75.0,
	}
	_ = mergeCellProjection(103, extraAdmin, makeQuotaPatch(86.0), "nodeadm", "op-5")
	require.Equal(t, true, extraAdmin["sticky_only_active"], "Admin 85/75 override on Max 20x must set sticky_only_active at 86%")

	// R2-F1: Legacy login Cell (subscription_type="max", no subscription_tier, no max_main_sessions, Concurrency=4):
	// resolves to max_20x (93%/88%) -> NOT sticky at 91%, IS sticky at 93%.
	extraLegacyMax4 := map[string]any{
		"auth_mode":         "login",
		"subscription_type": "max",
	}
	_ = mergeCellProjectionWithConcurrency(104, extraLegacyMax4, 4, makeQuotaPatch(91.0), "nodeadm", "op-6")
	require.Nil(t, extraLegacyMax4["sticky_only_active"], "legacy max Concurrency=4 at 91% must NOT set sticky_only_active under 93% default")
	_ = mergeCellProjectionWithConcurrency(104, extraLegacyMax4, 4, makeQuotaPatch(93.0), "nodeadm", "op-7")
	require.Equal(t, true, extraLegacyMax4["sticky_only_active"], "legacy max Concurrency=4 at 93% must set sticky_only_active")
}
