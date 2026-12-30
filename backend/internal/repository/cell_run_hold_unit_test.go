//go:build unit

package repository

import (
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

func TestCellBeginRechecksCooldownEvidence(t *testing.T) {
	for _, tc := range []struct {
		name                                                       string
		toolResult, waiting, confirmed, allowed, cooling, draining bool
	}{
		{"tool wait during cooldown", true, true, false, true, true, false},
		{"confirmed run during cooldown", true, false, true, true, true, false},
		{"ended run during cooldown", true, false, false, false, true, false},
		{"tool wait during drain", true, true, true, true, false, true},
		{"forged result during drain", true, false, false, false, false, true},
		{"ordinary turn during drain", false, true, true, false, false, true},
		{"healthy unheld tool result", true, false, false, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			p := service.CellPost{
				Key:     service.CellSessionKey{Group: 1, User: 2, ID: "conversation"},
				Account: 3, Target: sha256.Sum256([]byte("target")),
				Fence: "fence", ToolResult: tc.toolResult, ToolWait: true,
			}
			session := sha256.Sum256([]byte(p.Key.ID))
			mock.ExpectBegin()
			mock.ExpectExec("SELECT pg_advisory_xact_lock").WillReturnResult(sqlmock.NewResult(0, 1))
			extra := `{"tool_gateway_mode":true}`
			if tc.cooling {
				extra = `{"tool_gateway_mode":true,"upstream_health":{"state":"cooldown"}}`
			}
			if tc.draining {
				extra = `{"tool_gateway_mode":true,"node_schedulable":false,"node_reason":"draining_inflight"}`
			}
			mock.ExpectQuery("SELECT LEAST").WillReturnRows(sqlmock.NewRows([]string{
				"max", "concurrency", "status", "schedulable", "auto_pause_on_expired", "expires", "rate_limit",
				"overload", "temp_unsched", "temp_unsched_reason", "extra", "model_mapping", "scheduling_threshold", "tool_wait", "confirmed",
			}).AddRow(1, 1, service.StatusActive, true, false, nil, nil, nil, nil, "",
				[]byte(extra), nil, nil, tc.waiting, tc.confirmed))
			if tc.allowed {
				mock.ExpectQuery("SELECT user_id FROM tool_gateway_session_owners").
					WillReturnRows(sqlmock.NewRows([]string{"user_id"}).AddRow(p.Key.User))
				mock.ExpectQuery("SELECT user_id,account_id,target_digest FROM tool_gateway_session_bindings").
					WillReturnRows(sqlmock.NewRows([]string{"user_id", "account_id", "target_digest"}).AddRow(p.Key.User, p.Account, p.Target[:]))
				hold := mock.ExpectQuery("SELECT provisional FROM tool_gateway_run_holds")
				if tc.confirmed || tc.waiting {
					hold.WillReturnRows(sqlmock.NewRows([]string{"provisional"}).AddRow(false))
				} else {
					hold.WillReturnError(sql.ErrNoRows)
					mock.ExpectQuery("SELECT COUNT\\(\\*\\) FROM tool_gateway_run_holds WHERE account_id=\\$1").
						WithArgs(p.Account).
						WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(0))
					mock.ExpectExec("INSERT INTO tool_gateway_run_holds").WillReturnResult(sqlmock.NewResult(0, 1))
				}
				mock.ExpectExec("INSERT INTO tool_gateway_run_posts").
					WithArgs(p.Fence, p.Account, session[:]).WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectCommit()
			} else {
				mock.ExpectRollback()
			}
			store := &cellPinStore{db: db}
			err = store.Begin(t.Context(), &p, true)
			if tc.allowed {
				require.NoError(t, err)
				require.Equal(t, tc.toolResult && (tc.confirmed || tc.waiting), p.PenetratesHardCooldown)
			} else {
				require.ErrorIs(t, err, service.ErrCellUnavailable)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestCellTerminalRetiresEarlierAcceptedPosts(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	p := service.CellPost{Key: service.CellSessionKey{Group: 1, User: 2, ID: "conversation"},
		Account: 3, Target: sha256.Sum256([]byte("target")), Fence: "replayed"}
	session := sha256.Sum256([]byte(p.Key.ID))
	mock.ExpectBegin()
	mock.ExpectExec("SELECT pg_advisory_xact_lock").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("DELETE FROM tool_gateway_run_posts t USING tool_gateway_run_holds h").
		WithArgs(p.Fence, p.Account, p.Target[:], p.Key.Group, p.Key.User, session[:]).
		WillReturnRows(sqlmock.NewRows([]string{"ordinal"}).AddRow(5))
	mock.ExpectExec("WITH terminal_hold AS .*DELETE FROM tool_gateway_run_posts t USING terminal_hold h .* AND t.accepted AND t.ordinal<h.accepted_order").
		WithArgs(p.Account, session[:], p.Fence, int64(5)).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("DELETE FROM tool_gateway_run_holds h .* NOT EXISTS").
		WithArgs(p.Account, p.Target[:], session[:]).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
	require.NoError(t, (&cellPinStore{db: db}).Finish(t.Context(), p, false))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestCellAcceptOnlyClearsTerminalOnNewerOrdinal(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	post := service.CellPost{Key: service.CellSessionKey{Group: 1, User: 2, ID: "conversation"},
		Account: 3, Target: sha256.Sum256([]byte("target")), Fence: "late", New: true, SideRequest: true}
	mock.ExpectBegin()
	mock.ExpectExec("SELECT pg_advisory_xact_lock").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("UPDATE tool_gateway_run_holds h SET .*terminal_seen=CASE WHEN t.ordinal>h.accepted_order THEN false ELSE h.terminal_seen END").
		WillReturnRows(sqlmock.NewRows([]string{"confirmed"}).AddRow(1))
	mock.ExpectExec("UPDATE tool_gateway_run_posts SET accepted=true").WithArgs(post.Fence).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
	require.NoError(t, (&cellPinStore{db: db}).Accept(t.Context(), post))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestCellRetainAndToolWaitRefreshUpdatedAt(t *testing.T) {
	p := service.CellPost{
		Key:     service.CellSessionKey{Group: 1, User: 2, ID: "conversation"},
		Account: 3, Target: sha256.Sum256([]byte("target")), Fence: "sub-fence",
	}
	session := sha256.Sum256([]byte(p.Key.ID))

	t.Run("Retain refreshes updated_at", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()
		mock.ExpectBegin()
		mock.ExpectExec("SELECT pg_advisory_xact_lock").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery("DELETE FROM tool_gateway_run_posts t USING tool_gateway_run_holds h").
			WithArgs(p.Fence, p.Account, p.Target[:], p.Key.Group, p.Key.User, session[:]).
			WillReturnRows(sqlmock.NewRows([]string{"ordinal"}).AddRow(7))
		mock.ExpectExec("UPDATE tool_gateway_run_holds SET updated_at=now\\(\\) WHERE account_id=\\$1 AND session_digest=\\$2").
			WithArgs(p.Account, session[:]).WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("DELETE FROM tool_gateway_run_holds h .* NOT EXISTS").
			WithArgs(p.Account, p.Target[:], session[:]).WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectCommit()
		require.NoError(t, (&cellPinStore{db: db}).Retain(t.Context(), p))
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("Rejected Finish does not extend updated_at", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()
		mock.ExpectBegin()
		mock.ExpectExec("SELECT pg_advisory_xact_lock").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery("DELETE FROM tool_gateway_run_posts t USING tool_gateway_run_holds h").
			WithArgs(p.Fence, p.Account, p.Target[:], p.Key.Group, p.Key.User, session[:]).
			WillReturnRows(sqlmock.NewRows([]string{"ordinal"}).AddRow(9))
		mock.ExpectExec("DELETE FROM tool_gateway_run_holds h .* NOT EXISTS").
			WithArgs(p.Account, p.Target[:], session[:]).WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectCommit()
		require.NoError(t, (&cellPinStore{db: db}).Finish(t.Context(), p, true))
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("ToolWait refreshes updated_at", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()
		mock.ExpectBegin()
		mock.ExpectExec("SELECT pg_advisory_xact_lock").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery("DELETE FROM tool_gateway_run_posts t USING tool_gateway_run_holds h").
			WithArgs(p.Fence, p.Account, p.Target[:], p.Key.Group, p.Key.User, session[:]).
			WillReturnRows(sqlmock.NewRows([]string{"ordinal"}).AddRow(8))
		mock.ExpectExec("UPDATE tool_gateway_run_holds SET terminal_seen=false,tool_wait=true,updated_at=now\\(\\)").
			WithArgs(p.Account, session[:], int64(8)).WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("DELETE FROM tool_gateway_run_holds h .* NOT EXISTS").
			WithArgs(p.Account, p.Target[:], session[:]).WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectCommit()
		require.NoError(t, (&cellPinStore{db: db}).ToolWait(t.Context(), p))
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("MarkTerminalKeepPost preserves post row and sets terminal_seen=true tool_wait=false", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()
		mock.ExpectBegin()
		mock.ExpectExec("SELECT pg_advisory_xact_lock").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("UPDATE tool_gateway_run_holds h\\s+SET terminal_seen=true, tool_wait=false, updated_at=now\\(\\)\\s+FROM tool_gateway_run_posts t").
			WithArgs(p.Account, p.Target[:], p.Key.Group, p.Key.User, session[:], p.Fence).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectCommit()
		require.NoError(t, (&cellPinStore{db: db}).MarkTerminalKeepPost(t.Context(), p))
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestCellPruneReclaimsStaleRunHolds(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	d1 := sha256.Sum256([]byte("stale-session-1"))
	d2 := sha256.Sum256([]byte("busy-session-2"))
	provSec := int64(cellProvisionalHoldTTL.Seconds())
	termSec := int64(cellTerminalHoldTTL.Seconds())
	activeSec := int64(cellActiveHoldTTL.Seconds())

	mock.ExpectExec("DELETE FROM tool_gateway_session_bindings WHERE ctid IN").
		WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectQuery("SELECT h.account_id, h.session_digest, h.group_id FROM tool_gateway_run_holds h WHERE").
		WithArgs(provSec, termSec, activeSec).
		WillReturnRows(sqlmock.NewRows([]string{"account_id", "session_digest", "group_id"}).
			AddRow(int64(8), d1[:], int64(2)).
			AddRow(int64(8), d2[:], int64(7)))

	// Candidate 1 acquires advisory lock and is deleted after rechecking staleness.
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT pg_try_advisory_xact_lock").
		WithArgs(cellSessionLockKey(d1)).
		WillReturnRows(sqlmock.NewRows([]string{"locked"}).AddRow(true))
	mock.ExpectExec("DELETE FROM tool_gateway_run_holds h WHERE h.account_id = \\$4 AND h.session_digest = \\$5 AND").
		WithArgs(provSec, termSec, activeSec, int64(8), d1[:]).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	// Candidate 2 skips cleanly when advisory lock is held by a concurrent hot-path transaction.
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT pg_try_advisory_xact_lock").
		WithArgs(cellSessionLockKey(d2)).
		WillReturnRows(sqlmock.NewRows([]string{"locked"}).AddRow(false))
	mock.ExpectRollback()

	require.NoError(t, (&cellPinStore{db: db}).Prune(t.Context()))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestGetToolGatewayActiveRunHoldCountMap(t *testing.T) {
	provSec := int64(cellProvisionalHoldTTL.Seconds())
	termSec := int64(cellTerminalHoldTTL.Seconds())
	activeSec := int64(cellActiveHoldTTL.Seconds())

	t.Run("batches active non-expired non-terminal holds and deduplicates input", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		mock.ExpectQuery("SELECT h\\.account_id, COUNT\\(\\*\\)::int\\s+FROM tool_gateway_run_holds h\\s+WHERE h\\.account_id = ANY\\(\\$4\\)\\s+AND NOT h\\.terminal_seen\\s+AND NOT \\(.*GROUP BY h\\.account_id").
			WithArgs(provSec, termSec, activeSec, pq.Array([]int64{10, 20})).
			WillReturnRows(sqlmock.NewRows([]string{"account_id", "count"}).
				AddRow(int64(10), 2))

		repo := &accountRepository{sql: db}
		got, err := repo.GetToolGatewayActiveRunHoldCountMap(t.Context(), []int64{10, 0, -5, 20, 10})
		require.NoError(t, err)
		require.Equal(t, 2, got[10])
		require.Equal(t, 0, got[20])
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("empty or non-positive input skips database query", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		repo := &accountRepository{sql: db}
		got, err := repo.GetToolGatewayActiveRunHoldCountMap(t.Context(), []int64{0, -1})
		require.NoError(t, err)
		require.Empty(t, got)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestCellPinStoreCellActivitySnapshots(t *testing.T) {
	provSec := int64(cellProvisionalHoldTTL.Seconds())
	termSec := int64(cellTerminalHoldTTL.Seconds())
	activeSec := int64(cellActiveHoldTTL.Seconds())

	t.Run("aggregates active holds and 2h distinct users from existing tables with zero schema migration", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		mock.ExpectQuery("WITH live_holds AS \\(.*tool_gateway_run_holds.*hold_counts AS \\(.*tool_gateway_session_bindings.*interval '2 hours'.*FULL OUTER JOIN recent_users").
			WithArgs(provSec, termSec, activeSec, pq.Array([]int64{101, 102}), int64(42)).
			WillReturnRows(sqlmock.NewRows([]string{"account_id", "active_holds", "total_holds", "recent_distinct_users"}).
				AddRow(int64(101), 1, 2, 2).
				AddRow(int64(102), 0, 1, 1))

		store := &cellPinStore{db: db}
		got, err := store.CellActivitySnapshots(t.Context(), 42, []int64{101, 0, -3, 102, 101})
		require.NoError(t, err)
		require.Equal(t, service.CellActivitySnapshot{ActiveHolds: 1, TotalHolds: 2, Recent2hDistinctUsers: 2}, got[101])
		require.Equal(t, service.CellActivitySnapshot{ActiveHolds: 0, TotalHolds: 1, Recent2hDistinctUsers: 1}, got[102])
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("empty or non-positive account IDs skip query", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		store := &cellPinStore{db: db}
		got, err := store.CellActivitySnapshots(t.Context(), 42, []int64{0, -1})
		require.NoError(t, err)
		require.Empty(t, got)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestCEAT02_CellPinStoreSettleParentToolWaitAndTurn2Clear(t *testing.T) {
	t.Run("SettleParentToolWait targets active parent hold with tool_wait=true and accepted_order < ordinal", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()
		p := service.CellPost{
			Key:      service.CellSessionKey{Group: 11, User: 22, ID: "sess-compact-pg"},
			Account:  33,
			Target:   sha256.Sum256([]byte("target-pg")),
			Fence:    "sub-compact-fence",
			SubScope: true,
		}
		session := sha256.Sum256([]byte(p.Key.ID))
		mock.ExpectBegin()
		mock.ExpectExec("SELECT pg_advisory_xact_lock").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery("DELETE FROM tool_gateway_run_posts t USING tool_gateway_run_holds h").
			WithArgs(p.Fence, p.Account, p.Target[:], p.Key.Group, p.Key.User, session[:]).
			WillReturnRows(sqlmock.NewRows([]string{"ordinal"}).AddRow(int64(9)))
		mock.ExpectExec("WITH settled_hold AS .*tool_wait=false.*\\(\\(fence=\\$6 AND accepted_order=\\$7\\) OR \\(tool_wait=true AND accepted_order<\\$7\\)\\)").
			WithArgs(p.Account, p.Target[:], p.Key.Group, p.Key.User, session[:], p.Fence, int64(9)).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("DELETE FROM tool_gateway_run_holds h .* NOT EXISTS").
			WithArgs(p.Account, p.Target[:], session[:]).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectCommit()
		require.NoError(t, (&cellPinStore{db: db}).SettleParentToolWait(t.Context(), p))
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("Accept for non-SubScope Turn 2 unconditionally clears tool_wait even when ToolResult=false", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()
		p := service.CellPost{
			Key:         service.CellSessionKey{Group: 11, User: 22, ID: "sess-turn2-pg"},
			Account:     33,
			Target:      sha256.Sum256([]byte("target-pg")),
			Fence:       "turn2-fence",
			ToolResult:  false,
			SubScope:    false,
			New:         true,
			SideRequest: true,
		}
		mock.ExpectBegin()
		mock.ExpectExec("SELECT pg_advisory_xact_lock").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery("UPDATE tool_gateway_run_holds h SET .*tool_wait=CASE WHEN t\\.ordinal>=h\\.accepted_order THEN false ELSE h\\.tool_wait END").
			WillReturnRows(sqlmock.NewRows([]string{"confirmed"}).AddRow(1))
		mock.ExpectExec("UPDATE tool_gateway_run_posts SET accepted=true").WithArgs(p.Fence).WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectCommit()
		require.NoError(t, (&cellPinStore{db: db}).Accept(t.Context(), p))
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestQENT03_PostgresBeginPassesAccountIDForJitterSeedParity(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	// Pick an account ID whose deterministic jitter differs from accountID=0 when cell_id is absent.
	resetsAt := time.Now().UTC().Add(-15 * time.Second).Truncate(time.Second)
	observedAt := resetsAt.Add(-5 * time.Minute)
	extraMap := map[string]any{
		"tool_gateway_mode": true,
		"quota_snapshot": map[string]any{
			"windows": []any{
				map[string]any{
					"kind":        "five_hour",
					"utilization": 98.0,
					"freshness":   "fresh",
					"observed_at": observedAt.Format(time.RFC3339),
					"resets_at":   resetsAt.Format(time.RFC3339),
				},
			},
		},
	}
	var chosenID int64
	var expectedUntil time.Time
	_, zeroUntil := cellgateway.EvaluateSchedulingThresholdCooldown(0, nil, extraMap, nil, time.Now().UTC(), 95)
	for id := int64(1); id <= 50; id++ {
		active, until := cellgateway.EvaluateSchedulingThresholdCooldown(id, nil, extraMap, nil, time.Now().UTC(), 95)
		if active && !until.Equal(zeroUntil) {
			chosenID = id
			expectedUntil = until
			break
		}
	}
	require.NotZero(t, chosenID, "expected an account ID with distinct deterministic jitter seed from ID=0")

	extraBytes, err := json.Marshal(extraMap)
	require.NoError(t, err)
	p := service.CellPost{
		Key:                         service.CellSessionKey{Group: 1, User: 2, ID: "sess-jitter-parity"},
		Account:                     chosenID,
		Target:                      sha256.Sum256([]byte("target-jitter")),
		Fence:                       "fence-jitter",
		PlatformSchedulingThreshold: 95,
	}

	mock.ExpectBegin()
	mock.ExpectExec("SELECT pg_advisory_xact_lock").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("SELECT LEAST").WillReturnRows(sqlmock.NewRows([]string{
		"max", "concurrency", "status", "schedulable", "auto_pause_on_expired", "expires", "rate_limit",
		"overload", "temp_unsched", "temp_unsched_reason", "extra", "model_mapping", "scheduling_threshold", "tool_wait", "confirmed",
	}).AddRow(2, 2, service.StatusActive, true, false, nil, nil, nil, nil, "",
		extraBytes, nil, nil, false, false))
	mock.ExpectRollback()

	err = (&cellPinStore{db: db}).Begin(t.Context(), &p, true)
	var cdErr *cellgateway.CooldownError
	require.True(t, errors.As(err, &cdErr), "expected CooldownError, got %v", err)
	require.Equal(t, "rate_limited", cdErr.State)
	require.Equal(t, expectedUntil, cdErr.Until, "PG Begin must seed jitter with p.Account (not zero ID)")
	require.NotEqual(t, zeroUntil, cdErr.Until)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestSQDT01_PostgresBeginStrictThresholdZeroPenetration(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	resetsAt := now.Add(30 * time.Minute)
	observedAt := now.Add(-1 * time.Minute)

	extra96, err := json.Marshal(map[string]any{
		"tool_gateway_mode": true,
		"quota_snapshot": map[string]any{
			"windows": []any{
				map[string]any{
					"kind":        "five_hour",
					"utilization": 96.0,
					"freshness":   "fresh",
					"observed_at": observedAt.Format(time.RFC3339),
					"resets_at":   resetsAt.Format(time.RFC3339),
				},
			},
		},
	})
	require.NoError(t, err)

	t.Run("bound_inflight_tool_result_rejected_with_CooldownError_at_96pct", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		p := service.CellPost{
			Key:        service.CellSessionKey{Group: 1, User: 2, ID: "sess-pg-96-tw"},
			Account:    31,
			Target:     sha256.Sum256([]byte("target-pg-96")),
			Fence:      "fence-96-tw",
			Model:      "claude-sonnet-5-5",
			ToolResult: true,
		}
		mock.ExpectBegin()
		mock.ExpectExec("SELECT pg_advisory_xact_lock").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery("SELECT LEAST").WillReturnRows(sqlmock.NewRows([]string{
			"max", "concurrency", "status", "schedulable", "auto_pause_on_expired", "expires", "rate_limit",
			"overload", "temp_unsched", "temp_unsched_reason", "extra", "model_mapping", "scheduling_threshold", "tool_wait", "confirmed",
		}).AddRow(2, 2, service.StatusActive, true, false, nil, nil, nil, nil, "",
			extra96, nil, []byte("95"), true, true))
		mock.ExpectRollback()

		err = (&cellPinStore{db: db}).Begin(t.Context(), &p, true)
		var cdErr *cellgateway.CooldownError
		require.ErrorAs(t, err, &cdErr, "bound active tool_result must return CooldownError at 96%%")
		require.Equal(t, "rate_limited", cdErr.State)
		require.Equal(t, resetsAt, cdErr.Until)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("fresh_session_race_returns_ErrCellUnavailable_not_CooldownError_at_96pct", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		p := service.CellPost{
			Key:     service.CellSessionKey{Group: 1, User: 2, ID: "sess-pg-96-fresh"},
			Account: 31,
			Target:  sha256.Sum256([]byte("target-pg-96")),
			Fence:   "fence-96-fresh",
			Model:   "claude-sonnet-5-5",
		}
		mock.ExpectBegin()
		mock.ExpectExec("SELECT pg_advisory_xact_lock").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery("SELECT LEAST").WillReturnRows(sqlmock.NewRows([]string{
			"max", "concurrency", "status", "schedulable", "auto_pause_on_expired", "expires", "rate_limit",
			"overload", "temp_unsched", "temp_unsched_reason", "extra", "model_mapping", "scheduling_threshold", "tool_wait", "confirmed",
		}).AddRow(2, 2, service.StatusActive, true, false, nil, nil, nil, nil, "",
			extra96, nil, []byte("95"), false, false))
		mock.ExpectRollback()

		err = (&cellPinStore{db: db}).Begin(t.Context(), &p, false)
		require.ErrorIs(t, err, service.ErrCellUnavailable)
		var cdErr *cellgateway.CooldownError
		require.False(t, errors.As(err, &cdErr), "fresh (!bound) Begin must return ErrCellUnavailable, not CooldownError")
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("transient_overload_without_threshold_breach_still_allows_inflight_tool_result", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		extra50, err := json.Marshal(map[string]any{
			"tool_gateway_mode": true,
			"quota_snapshot": map[string]any{
				"windows": []any{
					map[string]any{
						"kind":        "five_hour",
						"utilization": 50.0,
						"freshness":   "fresh",
						"observed_at": observedAt.Format(time.RFC3339),
						"resets_at":   resetsAt.Format(time.RFC3339),
					},
				},
			},
		})
		require.NoError(t, err)
		ovUntil := now.Add(5 * time.Minute)
		p := service.CellPost{
			Key:        service.CellSessionKey{Group: 1, User: 2, ID: "sess-pg-ov-tw"},
			Account:    31,
			Target:     sha256.Sum256([]byte("target-pg-ov")),
			Fence:      "fence-ov-tw",
			Model:      "claude-sonnet-5-5",
			ToolResult: true,
		}
		session := sha256.Sum256([]byte(p.Key.ID))
		mock.ExpectBegin()
		mock.ExpectExec("SELECT pg_advisory_xact_lock").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery("SELECT LEAST").WillReturnRows(sqlmock.NewRows([]string{
			"max", "concurrency", "status", "schedulable", "auto_pause_on_expired", "expires", "rate_limit",
			"overload", "temp_unsched", "temp_unsched_reason", "extra", "model_mapping", "scheduling_threshold", "tool_wait", "confirmed",
		}).AddRow(2, 2, service.StatusActive, true, false, nil, nil, ovUntil, nil, "",
			extra50, nil, []byte("95"), true, true))
		mock.ExpectQuery("SELECT user_id FROM tool_gateway_session_owners").
			WillReturnRows(sqlmock.NewRows([]string{"user_id"}).AddRow(p.Key.User))
		mock.ExpectQuery("SELECT user_id,account_id,target_digest FROM tool_gateway_session_bindings").
			WillReturnRows(sqlmock.NewRows([]string{"user_id", "account_id", "target_digest"}).AddRow(p.Key.User, p.Account, p.Target[:]))
		mock.ExpectQuery("SELECT provisional FROM tool_gateway_run_holds").
			WillReturnRows(sqlmock.NewRows([]string{"provisional"}).AddRow(false))
		mock.ExpectExec("INSERT INTO tool_gateway_run_posts").
			WithArgs(p.Fence, p.Account, session[:]).WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectCommit()

		err = (&cellPinStore{db: db}).Begin(t.Context(), &p, true)
		require.NoError(t, err)
		require.True(t, p.PenetratesHardCooldown)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestCellPinStoreTenantWarmAffinityCells(t *testing.T) {
	provSec := int64(cellProvisionalHoldTTL.Seconds())
	termSec := int64(cellTerminalHoldTTL.Seconds())
	activeSec := int64(cellActiveHoldTTL.Seconds())

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	t1 := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	t2 := t1.Add(-2 * time.Hour)
	mock.ExpectQuery("WITH affinity AS \\(.*has_active_user_hold.*last_seen_at.*ORDER BY MAX\\(tier\\) DESC, MAX\\(last_at\\) DESC, account_id ASC").
		WithArgs(provSec, termSec, activeSec, int64(42), int64(7001)).
		WillReturnRows(sqlmock.NewRows([]string{"account_id", "has_active_user_hold", "last_seen_at"}).
			AddRow(int64(101), true, t1).
			AddRow(int64(102), false, t2))

	store := &cellPinStore{db: db}
	entries, err := store.TenantWarmAffinityCells(t.Context(), 42, 7001)
	require.NoError(t, err)
	require.Equal(t, []service.CellWarmAffinityEntry{
		{AccountID: 101, HasActiveUserHold: true, LastSeenAt: t1, Rank: 0},
		{AccountID: 102, HasActiveUserHold: false, LastSeenAt: t2, Rank: 1},
	}, entries)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestTIST05_R2_F1_PostgresBeginLegacyMaxConcurrency4Admits91AndRejects93(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	resetsAt := now.Add(2 * time.Hour)
	observedAt := now.Add(-time.Minute)

	makeExtra := func(util float64) []byte {
		b, err := json.Marshal(map[string]any{
			"tool_gateway_mode": true,
			"auth_mode":         "login",
			"subscription_type": "max",
			"max_scopes":        9,
			"quota_snapshot": map[string]any{
				"observed_at": observedAt.Format(time.RFC3339),
				"windows": []any{
					map[string]any{
						"kind":        "five_hour",
						"utilization": util,
						"freshness":   "fresh",
						"observed_at": observedAt.Format(time.RFC3339),
						"resets_at":   resetsAt.Format(time.RFC3339),
					},
				},
			},
		})
		require.NoError(t, err)
		return b
	}

	t.Run("admits_fresh_session_at_91pct_when_concurrency_4_infers_max_20x", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		p := service.CellPost{
			Key:     service.CellSessionKey{Group: 1, User: 2, ID: "sess-pg-legacy-91"},
			Account: 41,
			Target:  sha256.Sum256([]byte("target-pg-legacy-91")),
			Fence:   "fence-legacy-91",
			Model:   "claude-sonnet-5-5",
		}
		session := sha256.Sum256([]byte(p.Key.ID))
		mock.ExpectBegin()
		mock.ExpectExec("SELECT pg_advisory_xact_lock").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery("SELECT LEAST").WillReturnRows(sqlmock.NewRows([]string{
			"max", "concurrency", "status", "schedulable", "auto_pause_on_expired", "expires", "rate_limit",
			"overload", "temp_unsched", "temp_unsched_reason", "extra", "model_mapping", "scheduling_threshold", "tool_wait", "confirmed",
		}).AddRow(4, 4, service.StatusActive, true, false, nil, nil, nil, nil, "",
			makeExtra(91.0), nil, nil, false, false))
		mock.ExpectQuery("SELECT user_id FROM tool_gateway_session_owners").WillReturnError(sql.ErrNoRows)
		mock.ExpectQuery("SELECT user_id,account_id,target_digest FROM tool_gateway_session_bindings").WillReturnError(sql.ErrNoRows)
		mock.ExpectQuery("SELECT provisional FROM tool_gateway_run_holds").WillReturnError(sql.ErrNoRows)
		mock.ExpectQuery("SELECT COUNT\\(\\*\\) FROM tool_gateway_run_holds WHERE account_id=\\$1").
			WithArgs(p.Account).WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(0))
		mock.ExpectExec("INSERT INTO tool_gateway_run_holds").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("INSERT INTO tool_gateway_run_posts").
			WithArgs(p.Fence, p.Account, session[:]).WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectCommit()

		require.NoError(t, (&cellPinStore{db: db}).Begin(t.Context(), &p, false))
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("rejects_fresh_session_at_93pct_when_concurrency_4_infers_max_20x", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		p := service.CellPost{
			Key:     service.CellSessionKey{Group: 1, User: 2, ID: "sess-pg-legacy-93"},
			Account: 41,
			Target:  sha256.Sum256([]byte("target-pg-legacy-93")),
			Fence:   "fence-legacy-93",
			Model:   "claude-sonnet-5-5",
		}
		mock.ExpectBegin()
		mock.ExpectExec("SELECT pg_advisory_xact_lock").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery("SELECT LEAST").WillReturnRows(sqlmock.NewRows([]string{
			"max", "concurrency", "status", "schedulable", "auto_pause_on_expired", "expires", "rate_limit",
			"overload", "temp_unsched", "temp_unsched_reason", "extra", "model_mapping", "scheduling_threshold", "tool_wait", "confirmed",
		}).AddRow(4, 4, service.StatusActive, true, false, nil, nil, nil, nil, "",
			makeExtra(93.0), nil, nil, false, false))
		mock.ExpectRollback()

		require.ErrorIs(t, (&cellPinStore{db: db}).Begin(t.Context(), &p, false), service.ErrCellUnavailable)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}
