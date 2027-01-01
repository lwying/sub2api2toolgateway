//go:build unit

package repository

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func reconcileCellSubjectConflicts(
	ctx context.Context,
	tx *sql.Tx,
	rawHashes []string,
	result *service.ToolGatewaySyncResult,
) ([]int64, error) {
	return reconcileCellSubjectConflictsWithLocked(ctx, tx, rawHashes, nil, result)
}

func TestReconcileCellSubjectConflictsDualActiveBlocksBothAndLogsOpsWithoutEmail(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	hash := strings.Repeat("a", 64)
	mock.ExpectBegin()
	tx, err := db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	defer tx.Rollback()

	mock.ExpectExec("SELECT pg_advisory_xact_lock").
		WithArgs(subjectHashLockKey(hash)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("SELECT\\s+a\\.id,\\s+a\\.status,\\s+a\\.schedulable").
		WithArgs(hash).
		WillReturnRows(sqlmock.NewRows([]string{"id", "status", "schedulable", "extra", "paused_on_expiry", "groups", "concurrency"}).
			AddRow(int64(101), service.StatusActive, true, []byte(`{"tool_gateway_mode":true,"node_id":"node-a","cell_id":"cell-01","auth_mode":"login","node_schedulable":true,"identity_state":"ready","subject_hash":"`+hash+`"}`), false, "{10}", 2).
			AddRow(int64(102), service.StatusActive, true, []byte(`{"tool_gateway_mode":true,"node_id":"node-b","cell_id":"cell-02","auth_mode":"login","node_schedulable":true,"identity_state":"ready","subject_hash":"`+hash+`"}`), false, "{20}", 2))

	// Both conflicting accounts must be marked schedulable=false and logged with duplicate_subject_fingerprint (zero plaintext email).
	for _, accID := range []int64{101, 102} {
		mock.ExpectExec("UPDATE accounts SET schedulable=false, extra=\\$2::jsonb, updated_at=now\\(\\) WHERE id=\\$1").
			WithArgs(accID, sqlmock.AnyArg()).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("INSERT INTO ops_error_logs").
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("INSERT INTO scheduler_outbox").
			WillReturnResult(sqlmock.NewResult(0, 1))
	}

	result := &service.ToolGatewaySyncResult{
		NodeID: "node-b",
		Items:  []service.ToolGatewaySyncItemResult{{CellID: "cell-02", AccountID: 102, Schedulable: true, Action: "updated"}},
	}
	touched, err := reconcileCellSubjectConflicts(t.Context(), tx, []string{hash}, result)
	require.NoError(t, err)
	require.Equal(t, []int64{101, 102}, touched)
	require.False(t, result.Items[0].Schedulable)
	require.Equal(t, service.CellDuplicateSubjectReason, result.Items[0].Message)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestReconcileCellSubjectConflictsMigrationExemption(t *testing.T) {
	hash := strings.Repeat("b", 64)
	for _, tc := range []struct {
		name      string
		oldStatus string
		oldSched  bool
		oldExtra  string
	}{
		{
			name:      "older slot manually unschedulable in sub2api",
			oldStatus: service.StatusActive,
			oldSched:  false,
			oldExtra:  `{"tool_gateway_mode":true,"node_id":"node-a","cell_id":"cell-01","auth_mode":"login","node_schedulable":true,"identity_state":"ready","subject_hash":"` + hash + `"}`,
		},
		{
			name:      "older slot stopped on node-a",
			oldStatus: service.StatusActive,
			oldSched:  true,
			oldExtra:  `{"tool_gateway_mode":true,"node_id":"node-a","cell_id":"cell-01","auth_mode":"login","node_schedulable":false,"identity_state":"ready","subject_hash":"` + hash + `"}`,
		},
		{
			name:      "older slot signed_out on node-a",
			oldStatus: service.StatusActive,
			oldSched:  true,
			oldExtra:  `{"tool_gateway_mode":true,"node_id":"node-a","cell_id":"cell-01","auth_mode":"login","node_schedulable":true,"identity_state":"signed_out","subject_hash":"` + hash + `"}`,
		},
		{
			name:      "older slot disabled status",
			oldStatus: service.StatusDisabled,
			oldSched:  true,
			oldExtra:  `{"tool_gateway_mode":true,"node_id":"node-a","cell_id":"cell-01","auth_mode":"login","node_schedulable":true,"identity_state":"ready","subject_hash":"` + hash + `"}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()

			mock.ExpectBegin()
			tx, err := db.BeginTx(t.Context(), nil)
			require.NoError(t, err)
			defer tx.Rollback()

			mock.ExpectExec("SELECT pg_advisory_xact_lock").
				WithArgs(subjectHashLockKey(hash)).
				WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectQuery("SELECT\\s+a\\.id,\\s+a\\.status,\\s+a\\.schedulable").
				WithArgs(hash).
				WillReturnRows(sqlmock.NewRows([]string{"id", "status", "schedulable", "extra", "paused_on_expiry", "groups", "concurrency"}).
					AddRow(int64(101), tc.oldStatus, tc.oldSched, []byte(tc.oldExtra), false, "{10}", 2).
					AddRow(int64(102), service.StatusActive, true, []byte(`{"tool_gateway_mode":true,"node_id":"node-b","cell_id":"cell-02","auth_mode":"login","node_schedulable":true,"identity_state":"ready","subject_hash":"`+hash+`"}`), false, "{10}", 2))
			// Critically: NO UPDATE, NO INSERT INTO ops_error_logs expected!

			result := &service.ToolGatewaySyncResult{
				NodeID: "node-b",
				Items:  []service.ToolGatewaySyncItemResult{{CellID: "cell-02", AccountID: 102, Schedulable: true, Action: "updated"}},
			}
			touched, err := reconcileCellSubjectConflicts(t.Context(), tx, []string{hash}, result)
			require.NoError(t, err)
			require.Empty(t, touched)
			require.True(t, result.Items[0].Schedulable)
			require.Empty(t, result.Items[0].Message)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestReconcileCellSubjectConflictsAutoRecoveryAfterConflictResolved(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	hash := strings.Repeat("d", 64)
	mock.ExpectBegin()
	tx, err := db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	defer tx.Rollback()

	mock.ExpectExec("SELECT pg_advisory_xact_lock").
		WithArgs(subjectHashLockKey(hash)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("SELECT\\s+a\\.id,\\s+a\\.status,\\s+a\\.schedulable").
		WithArgs(hash).
		WillReturnRows(sqlmock.NewRows([]string{"id", "status", "schedulable", "extra", "paused_on_expiry", "groups", "concurrency"}).
			AddRow(int64(101), service.StatusActive, false, []byte(`{"tool_gateway_mode":true,"node_id":"node-a","cell_id":"cell-01","auth_mode":"login","node_schedulable":false,"identity_state":"ready","duplicate_subject_conflict":true,"subject_hash":"`+hash+`"}`), false, "{10}", 2).
			AddRow(int64(102), service.StatusActive, false, []byte(`{"tool_gateway_mode":true,"node_id":"node-b","cell_id":"cell-02","auth_mode":"login","node_schedulable":true,"identity_state":"ready","duplicate_subject_conflict":true,"subject_hash":"`+hash+`"}`), false, "{10}", 2))

	// 101 clears conflict marker without re-enabling (node_schedulable=false).
	mock.ExpectExec("UPDATE accounts SET extra=\\$2::jsonb, updated_at=now\\(\\) WHERE id=\\$1").
		WithArgs(int64(101), sqlmock.AnyArg()).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("INSERT INTO scheduler_outbox").WillReturnResult(sqlmock.NewResult(0, 1))

	// 102 is the sole surviving node-active conflict-paused slot -> auto-recovers schedulable=true!
	mock.ExpectExec("UPDATE accounts SET schedulable=true, extra=\\$2::jsonb, updated_at=now\\(\\) WHERE id=\\$1").
		WithArgs(int64(102), sqlmock.AnyArg()).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("INSERT INTO scheduler_outbox").WillReturnResult(sqlmock.NewResult(0, 1))

	result := &service.ToolGatewaySyncResult{
		NodeID: "node-b",
		Items:  []service.ToolGatewaySyncItemResult{{CellID: "cell-02", AccountID: 102, Schedulable: false, Action: "updated", Message: service.CellDuplicateSubjectReason}},
	}
	touched, err := reconcileCellSubjectConflicts(t.Context(), tx, []string{hash}, result)
	require.NoError(t, err)
	require.Equal(t, []int64{101, 102}, touched)
	require.True(t, result.Items[0].Schedulable)
	require.Empty(t, result.Items[0].Message)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestInsertDuplicateSubjectOpsLogZeroPlaintextEmail(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	mock.ExpectBegin()
	tx, err := db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	defer tx.Rollback()

	hash := strings.Repeat("e", 64)
	row := &cellSubjectRow{id: 101, nodeID: "node-a", cellID: "cell-01"}
	mock.ExpectExec("INSERT INTO ops_error_logs").WillReturnResult(sqlmock.NewResult(0, 1))
	err = insertDuplicateSubjectOpsLog(t.Context(), tx, row, hash, []int64{101, 102}, time.Now().UTC())
	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestClearCellDuplicateSubjectConflictEnqueuesOutbox(t *testing.T) {
	t.Run("enqueues scheduler outbox when conflict marker was cleared", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		mock.ExpectExec("UPDATE accounts\\s+SET extra = extra - 'duplicate_subject_conflict'").
			WithArgs(int64(505)).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("INSERT INTO scheduler_outbox").
			WillReturnResult(sqlmock.NewResult(0, 1))

		repo := &accountRepository{sql: db}
		require.NoError(t, repo.ClearCellDuplicateSubjectConflict(t.Context(), 505))
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("skips outbox when no conflict marker existed", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		mock.ExpectExec("UPDATE accounts\\s+SET extra = extra - 'duplicate_subject_conflict'").
			WithArgs(int64(506)).
			WillReturnResult(sqlmock.NewResult(0, 0))

		repo := &accountRepository{sql: db}
		require.NoError(t, repo.ClearCellDuplicateSubjectConflict(t.Context(), 506))
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestApplySyncCellNonResidentialTestInProdVsTestGroup(t *testing.T) {
	const (
		node   = "node-1"
		origin = "https://node.example"
		cellID = "cell-test-01"
		apiKey = "agw_secret_test"
	)
	expectedDigestHex := service.CellTargetDigest(origin, cellID, apiKey)
	expectedDigest, err := hex.DecodeString(expectedDigestHex)
	require.NoError(t, err)
	nonRes := true
	authLogin := "login"

	t.Run("production group marks unschedulable, persists non_residential_test, and skips auto-admission", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		mock.ExpectBegin()
		tx, err := db.BeginTx(t.Context(), nil)
		require.NoError(t, err)
		defer tx.Rollback()

		mock.ExpectQuery("SELECT EXISTS").WithArgs(node, cellID).
			WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
		mock.ExpectQuery("SELECT a.id,a.name").WithArgs(cellID, node, origin).
			WillReturnRows(sqlmock.NewRows([]string{
				"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "has_intercept_warmup", "hash", "paused_on_expiry",
			}))
		mock.ExpectQuery("INSERT INTO accounts\\(name,platform,type,status,credentials,extra,concurrency,schedulable\\)").
			WithArgs("node-1/cell-test-01", sqlmock.AnyArg(), sqlmock.AnyArg(), 2).
			WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(801)))
		mock.ExpectExec("INSERT INTO account_groups").WithArgs(int64(801), int64(44)).
			WillReturnResult(sqlmock.NewResult(0, 1))
		// No INSERT INTO tool_gateway_cell_admissions!
		mock.ExpectExec("UPDATE accounts SET extra=\\$2::jsonb WHERE id=\\$1").
			WithArgs(int64(801), sqlmock.AnyArg()).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("INSERT INTO scheduler_outbox").
			WillReturnResult(sqlmock.NewResult(0, 1))

		b := &service.ToolGatewaySyncInput{NodeID: node, IngressBaseURL: origin, TargetGroupID: 44}
		c := service.ToolGatewaySyncCellInput{
			CellID:             cellID,
			Name:               "node-1/cell-test-01",
			APIKey:             apiKey,
			Concurrency:        2,
			AuthMode:           &authLogin,
			FreshEmptyVolume:   true,
			NonResidentialTest: &nonRes,
		}
		out, _, err := applySyncCellWithGroupPolicy(t.Context(), tx, b, c, stubCellEncryptor{}, true)
		require.NoError(t, err)
		require.Equal(t, "created", out.Action)
		require.False(t, out.Schedulable)
		require.False(t, out.Admitted)
		require.Equal(t, service.CellNonResidentialTestProdReason, out.Message)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("non-production test group allows admission and schedulability", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		mock.ExpectBegin()
		tx, err := db.BeginTx(t.Context(), nil)
		require.NoError(t, err)
		defer tx.Rollback()

		mock.ExpectQuery("SELECT EXISTS").WithArgs(node, cellID).
			WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
		mock.ExpectQuery("SELECT a.id,a.name").WithArgs(cellID, node, origin).
			WillReturnRows(sqlmock.NewRows([]string{
				"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "has_intercept_warmup", "hash", "paused_on_expiry",
			}))
		mock.ExpectQuery("INSERT INTO accounts\\(name,platform,type,status,credentials,extra,concurrency\\)").
			WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(802)))
		mock.ExpectExec("INSERT INTO account_groups").WithArgs(int64(802), int64(45)).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("INSERT INTO tool_gateway_cell_admissions\\(account_id, target_digest\\) VALUES \\(\\$1, \\$2\\) ON CONFLICT DO NOTHING").
			WithArgs(int64(802), expectedDigest).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("INSERT INTO scheduler_outbox").
			WillReturnResult(sqlmock.NewResult(0, 1))

		b := &service.ToolGatewaySyncInput{NodeID: node, IngressBaseURL: origin, TargetGroupID: 45}
		c := service.ToolGatewaySyncCellInput{
			CellID:             cellID,
			Name:               "node-1/cell-test-01",
			APIKey:             apiKey,
			Concurrency:        2,
			AuthMode:           &authLogin,
			FreshEmptyVolume:   true,
			NonResidentialTest: &nonRes,
		}
		out, _, err := applySyncCellWithGroupPolicy(t.Context(), tx, b, c, stubCellEncryptor{}, false)
		require.NoError(t, err)
		require.Equal(t, "created", out.Action)
		require.True(t, out.Schedulable)
		require.True(t, out.Admitted)
		require.Empty(t, out.Message)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestAdmitToolGatewayCellNonResidentialTestGroupGate(t *testing.T) {
	digestA := bytes.Repeat([]byte{0xaa}, 32)
	confirmedAt := time.Date(2026, 12, 15, 11, 0, 0, 0, time.UTC)
	accountCols := []string{
		"platform", "type", "tool_gateway_mode", "cell_id", "base_url",
		"has_plain_key", "has_sealed_creds", "target_digest", "group_ids", "non_residential_test_login",
	}

	t.Run("rejects non_residential_test login Cell bound to production group", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		mock.ExpectBegin()
		mock.ExpectQuery("SELECT\\s+a\\.platform").WithArgs(int64(901)).
			WillReturnRows(sqlmock.NewRows(accountCols).AddRow(
				service.PlatformAnthropic, service.AccountTypeAPIKey, true, "cell-test", "https://node.example",
				false, true, digestA, "{10}", true,
			))
		mock.ExpectQuery("SELECT g\\.name, COALESCE\\(g\\.description, ''\\)").WithArgs(int64(901)).
			WillReturnRows(sqlmock.NewRows([]string{"name", "description"}).AddRow("toolgateway-login-prod", ""))
		mock.ExpectRollback()

		repo := &accountRepository{sql: db}
		_, err = repo.AdmitToolGatewayCell(t.Context(), 901)
		require.Error(t, err)
		require.Equal(t, http.StatusBadRequest, infraerrors.Code(err))
		require.Equal(t, "NON_RESIDENTIAL_TEST_IN_PROD_GROUP", infraerrors.Reason(err))
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("allows non_residential_test login Cell bound to test group", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		mock.ExpectBegin()
		mock.ExpectQuery("SELECT\\s+a\\.platform").WithArgs(int64(902)).
			WillReturnRows(sqlmock.NewRows(accountCols).AddRow(
				service.PlatformAnthropic, service.AccountTypeAPIKey, true, "cell-test", "https://node.example",
				false, true, digestA, "{11}", true,
			))
		mock.ExpectQuery("SELECT g\\.name, COALESCE\\(g\\.description, ''\\)").WithArgs(int64(902)).
			WillReturnRows(sqlmock.NewRows([]string{"name", "description"}).AddRow("toolgateway-login-test", ""))
		mock.ExpectQuery("SELECT target_digest FROM tool_gateway_cell_admissions WHERE account_id = \\$1 FOR UPDATE").
			WithArgs(int64(902)).
			WillReturnError(sql.ErrNoRows)
		mock.ExpectQuery("INSERT INTO tool_gateway_cell_admissions\\(account_id, target_digest, confirmed_at\\)").
			WithArgs(int64(902), digestA).
			WillReturnRows(sqlmock.NewRows([]string{"confirmed_at"}).AddRow(confirmedAt))
		mock.ExpectExec("INSERT INTO scheduler_outbox").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectCommit()

		repo := &accountRepository{sql: db}
		res, err := repo.AdmitToolGatewayCell(t.Context(), 902)
		require.NoError(t, err)
		require.True(t, res.Admitted)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestCellPinStoreTenantAffinityCells(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	provSec := int64(cellProvisionalHoldTTL.Seconds())
	termSec := int64(cellTerminalHoldTTL.Seconds())
	activeSec := int64(cellActiveHoldTTL.Seconds())

	mock.ExpectQuery("WITH affinity AS \\(\\s+SELECT h\\.account_id, 2 AS tier.*tool_gateway_run_holds.*tool_gateway_session_bindings").
		WithArgs(provSec, termSec, activeSec, int64(12), int64(77)).
		WillReturnRows(sqlmock.NewRows([]string{"account_id"}).AddRow(int64(202)).AddRow(int64(101)))

	store := &cellPinStore{db: db}
	ids, err := store.TenantAffinityCells(t.Context(), 12, 77)
	require.NoError(t, err)
	require.Equal(t, []int64{202, 101}, ids)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestMergeCellProjectionPersistsStickyOnlyActiveWithConfigurableThreshold(t *testing.T) {
	futureReset := time.Now().Add(2 * time.Hour).Format(time.RFC3339Nano)
	obs := time.Now().Add(-time.Minute).Format(time.RFC3339Nano)
	extra := map[string]any{"sticky_only_enter_percent": json.Number("80"), "sticky_only_exit_percent": json.Number("75")}

	// Enters sticky_only at 82% under 80% threshold.
	tr1 := mergeCellProjection(12, extra, map[string]any{
		"quota_snapshot": map[string]any{
			"windows": []any{
				map[string]any{"kind": "five_hour", "utilization": 82.0, "freshness": "fresh", "observed_at": obs, "resets_at": futureReset},
			},
		},
	}, "nodeadm", "q-1")
	require.NotNil(t, tr1)
	require.Equal(t, "sticky_only", tr1.ToState)
	require.Equal(t, true, extra["sticky_only_active"])

	// Stays sticky_only at 78% due to 75% hysteresis.
	tr2 := mergeCellProjection(12, extra, map[string]any{
		"quota_snapshot": map[string]any{
			"windows": []any{
				map[string]any{"kind": "five_hour", "utilization": 78.0, "freshness": "fresh", "observed_at": obs, "resets_at": futureReset},
			},
		},
	}, "nodeadm", "q-2")
	require.Nil(t, tr2)
	require.Equal(t, true, extra["sticky_only_active"])

	// Clears sticky_only at 74% (< 75%).
	tr3 := mergeCellProjection(12, extra, map[string]any{
		"quota_snapshot": map[string]any{
			"windows": []any{
				map[string]any{"kind": "five_hour", "utilization": 74.0, "freshness": "fresh", "observed_at": obs, "resets_at": futureReset},
			},
		},
	}, "nodeadm", "q-3")
	require.NotNil(t, tr3)
	require.Equal(t, "available", tr3.ToState)
	_, hasSticky := extra["sticky_only_active"]
	require.False(t, hasSticky)
}

func TestCellPinStoreAcceptSubScopePreservesParentFenceWhenJoiningHold(t *testing.T) {
	t.Run("joined sub-scope only touches updated_at and does not clobber parent fence or accepted_order", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		exp := time.Now().UTC().Add(720 * time.Hour)
		post := service.CellPost{
			Key:         service.CellSessionKey{Group: 7, User: 11, ID: "sess-parent-fence"},
			Account:     8,
			Target:      [32]byte{0x11},
			Fence:       "fence-sub-1",
			New:         false,
			SubScope:    true,
			CreatedHold: false,
		}

		mock.ExpectBegin()
		mock.ExpectExec("SELECT pg_advisory_xact_lock").WillReturnResult(sqlmock.NewResult(0, 1))
		// Critically: must execute the non-clobbering UPDATE (only updated_at=now(), no fence=/accepted_order=).
		mock.ExpectQuery(`^UPDATE tool_gateway_run_holds h SET updated_at=now\(\)`).
			WillReturnRows(sqlmock.NewRows([]string{"?column?"}).AddRow(1))
		mock.ExpectExec(`UPDATE tool_gateway_run_posts SET accepted=true WHERE fence=\$1`).
			WithArgs("fence-sub-1").
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery(`UPDATE tool_gateway_session_bindings SET expires_at=`).
			WillReturnRows(sqlmock.NewRows([]string{"expires_at"}).AddRow(exp))
		mock.ExpectCommit()

		mr := miniredis.RunT(t)
		rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
		defer rdb.Close()
		store := &cellPinStore{db: db, redis: rdb}
		require.NoError(t, store.Accept(t.Context(), post))
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("self-created sub-scope hold updates fence and accepted_order so Finish can release it", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		exp := time.Now().UTC().Add(720 * time.Hour)
		post := service.CellPost{
			Key:         service.CellSessionKey{Group: 7, User: 11, ID: "sess-self-hold"},
			Account:     8,
			Target:      [32]byte{0x22},
			Fence:       "fence-sub-own",
			New:         false,
			SubScope:    true,
			CreatedHold: true,
		}

		mock.ExpectBegin()
		mock.ExpectExec("SELECT pg_advisory_xact_lock").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery(`UPDATE tool_gateway_run_holds h SET provisional=false,\s+fence=CASE`).
			WillReturnRows(sqlmock.NewRows([]string{"?column?"}).AddRow(1))
		mock.ExpectExec(`UPDATE tool_gateway_run_posts SET accepted=true WHERE fence=\$1`).
			WithArgs("fence-sub-own").
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery(`UPDATE tool_gateway_session_bindings SET expires_at=`).
			WillReturnRows(sqlmock.NewRows([]string{"expires_at"}).AddRow(exp))
		mock.ExpectCommit()

		mr := miniredis.RunT(t)
		rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
		defer rdb.Close()
		store := &cellPinStore{db: db, redis: rdb}
		require.NoError(t, store.Accept(t.Context(), post))
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

type extraWithoutStickyOnlyMatcher struct{}

func (extraWithoutStickyOnlyMatcher) Match(v driver.Value) bool {
	var raw []byte
	switch s := v.(type) {
	case string:
		raw = []byte(s)
	case []byte:
		raw = s
	default:
		return false
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return false
	}
	active, _ := m["sticky_only_active"].(bool)
	return !active
}

func TestTIST05_SubjectConflictAndSchedulablePreserveLegacyMax4Concurrency(t *testing.T) {
	now := time.Now().UTC()
	obs := now.Format(time.RFC3339Nano)
	futureReset := now.Add(2 * time.Hour).Format(time.RFC3339Nano)
	quotaJSON := `{"observed_at":"` + obs + `","windows":[{"kind":"five_hour","utilization":91.0,"freshness":"fresh","observed_at":"` + obs + `","resets_at":"` + futureReset + `"}]}`

	t.Run("reconcileCellSubjectConflictsWithLocked dual-active and auto-recovery keep sticky_only_active false at 91%", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		hash := strings.Repeat("c", 64)
		mock.ExpectBegin()
		tx, err := db.BeginTx(t.Context(), nil)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback() }()

		extraA := `{"tool_gateway_mode":true,"node_id":"node-a","cell_id":"cell-01","auth_mode":"login","subscription_type":"max","node_schedulable":true,"identity_state":"ready","subject_hash":"` + hash + `","quota_snapshot":` + quotaJSON + `}`
		extraB := `{"tool_gateway_mode":true,"node_id":"node-b","cell_id":"cell-02","auth_mode":"login","subscription_type":"max","node_schedulable":true,"identity_state":"ready","subject_hash":"` + hash + `","quota_snapshot":` + quotaJSON + `}`

		mock.ExpectExec("SELECT pg_advisory_xact_lock").
			WithArgs(subjectHashLockKey(hash)).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery("SELECT\\s+a\\.id,\\s+a\\.status,\\s+a\\.schedulable").
			WithArgs(hash).
			WillReturnRows(sqlmock.NewRows([]string{"id", "status", "schedulable", "extra", "paused_on_expiry", "groups", "concurrency"}).
				AddRow(int64(201), service.StatusActive, true, []byte(extraA), false, "{10}", 4).
				AddRow(int64(202), service.StatusActive, true, []byte(extraB), false, "{10}", 4))
		for _, accID := range []int64{201, 202} {
			mock.ExpectExec("UPDATE accounts SET schedulable=false, extra=\\$2::jsonb, updated_at=now\\(\\) WHERE id=\\$1").
				WithArgs(accID, extraWithoutStickyOnlyMatcher{}).
				WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectExec("INSERT INTO ops_error_logs").WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectExec("INSERT INTO scheduler_outbox").WillReturnResult(sqlmock.NewResult(0, 1))
		}
		_, err = reconcileCellSubjectConflicts(t.Context(), tx, []string{hash}, nil)
		require.NoError(t, err)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("SetCellSchedulable clearing duplicate conflict and auto-recovering partner keeps sticky_only_active false at 91%", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		hash := strings.Repeat("e", 64)
		extra201 := `{"tool_gateway_mode":true,"node_id":"node-a","cell_id":"cell-01","auth_mode":"login","subscription_type":"max","node_schedulable":true,"duplicate_subject_conflict":true,"subject_hash":"` + hash + `","quota_snapshot":` + quotaJSON + `}`
		extra202 := `{"tool_gateway_mode":true,"node_id":"node-b","cell_id":"cell-02","auth_mode":"login","subscription_type":"max","node_schedulable":true,"duplicate_subject_conflict":true,"subject_hash":"` + hash + `","quota_snapshot":` + quotaJSON + `}`

		mock.ExpectBegin()
		mock.ExpectQuery("SELECT a\\.platform, a\\.type, a\\.extra FROM accounts a WHERE a\\.id = \\$1 AND a\\.deleted_at IS NULL$").
			WithArgs(int64(201)).
			WillReturnRows(sqlmock.NewRows([]string{"platform", "type", "extra"}).AddRow("anthropic", "apikey", []byte(extra201)))
		mock.ExpectExec("SELECT pg_advisory_xact_lock").
			WithArgs(subjectHashLockKey(hash)).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery("SELECT\\s+a\\.name,.*FROM accounts a\\s+WHERE a\\.id = \\$1 AND a\\.deleted_at IS NULL\\s+FOR UPDATE").
			WithArgs(int64(201)).
			WillReturnRows(sqlmock.NewRows([]string{
				"name", "platform", "type", "status", "schedulable", "concurrency", "priority",
				"auto_pause_on_expired", "expires_at", "rate_limit_reset_at", "overload_until", "temp_unschedulable_until", "temp_unschedulable_reason",
				"credentials", "extra", "groups",
			}).AddRow(
				"slot-a", "anthropic", "apikey", "active", false, 4, 0,
				false, nil, nil, nil, nil, "",
				[]byte(`{"base_url":"https://node-a.example","api_key":"k"}`), []byte(extra201), "{10}",
			))
		mock.ExpectExec("UPDATE accounts SET schedulable = \\$2, extra = \\$3::jsonb").
			WithArgs(int64(201), false, extraWithoutStickyOnlyMatcher{}).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("INSERT INTO scheduler_outbox").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery("SELECT\\s+a\\.id,\\s+a\\.status,\\s+a\\.schedulable").
			WithArgs(hash).
			WillReturnRows(sqlmock.NewRows([]string{"id", "status", "schedulable", "extra", "paused_on_expiry", "groups", "concurrency"}).
				AddRow(int64(201), "active", false, []byte(`{"tool_gateway_mode":true,"node_id":"node-a","cell_id":"cell-01","auth_mode":"login","subscription_type":"max","node_schedulable":true,"subject_hash":"`+hash+`","quota_snapshot":`+quotaJSON+`}`), false, "{10}", 4).
				AddRow(int64(202), "active", false, []byte(extra202), false, "{20}", 4))
		mock.ExpectExec("UPDATE accounts SET schedulable=true, extra=\\$2::jsonb, updated_at=now\\(\\) WHERE id=\\$1").
			WithArgs(int64(202), extraWithoutStickyOnlyMatcher{}).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("INSERT INTO scheduler_outbox").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectCommit()

		repo := &accountRepository{sql: db}
		acc, handled, err := repo.SetCellSchedulable(t.Context(), 201, false)
		require.NoError(t, err)
		require.True(t, handled)
		require.False(t, acc.Schedulable)
		active, _ := acc.Extra["sticky_only_active"].(bool)
		require.False(t, active)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}
