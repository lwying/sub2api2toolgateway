package repository

import (
	"bytes"
	"database/sql"
	"encoding/hex"
	"net/http"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

type stubCellEncryptor struct{}

func (stubCellEncryptor) Encrypt(plaintext string) (string, error) {
	return "sealed:" + plaintext, nil
}

func (stubCellEncryptor) Decrypt(ciphertext string) (string, error) {
	return ciphertext, nil
}

func TestApplySyncCellFreshEmptyVolumeAutoAdmission(t *testing.T) {
	const (
		node   = "node-1"
		origin = "https://node.example"
		cellID = "cell-01"
		apiKey = "agw_secret_initial"
	)
	expectedDigestHex := service.CellTargetDigest(origin, cellID, apiKey)
	expectedDigest, err := hex.DecodeString(expectedDigestHex)
	require.NoError(t, err)
	require.Len(t, expectedDigest, 32)

	t.Run("fresh create with fresh_empty_volume=true auto-admits", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		mock.ExpectBegin()
		tx, err := db.BeginTx(t.Context(), nil)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback() }()

		mock.ExpectQuery("SELECT EXISTS").WithArgs(node, cellID).
			WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
		mock.ExpectQuery("SELECT a.id,a.name").WithArgs(cellID, node, int64(44), origin).
			WillReturnRows(sqlmock.NewRows([]string{
				"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "hash", "member", "paused_on_expiry",
			}))
		mock.ExpectQuery("INSERT INTO accounts").
			WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(701)))
		mock.ExpectExec("DELETE FROM account_groups").WithArgs(int64(701), int64(44)).
			WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("INSERT INTO account_groups").WithArgs(int64(701), int64(44)).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("INSERT INTO tool_gateway_cell_admissions\\(account_id, target_digest\\) VALUES \\(\\$1, \\$2\\) ON CONFLICT DO NOTHING").
			WithArgs(int64(701), expectedDigest).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("INSERT INTO scheduler_outbox").
			WillReturnResult(sqlmock.NewResult(0, 1))

		b := &service.ToolGatewaySyncInput{NodeID: node, IngressBaseURL: origin, TargetGroupID: 44}
		c := service.ToolGatewaySyncCellInput{
			CellID:           cellID,
			Name:             "node-1/cell-01",
			APIKey:           apiKey,
			Concurrency:      2,
			FreshEmptyVolume: true,
		}
		out, err := applySyncCell(t.Context(), tx, b, c, stubCellEncryptor{})
		require.NoError(t, err)
		require.Equal(t, "created", out.Action)
		require.Equal(t, int64(701), out.AccountID)
		require.True(t, out.Admitted)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("fresh create with fresh_empty_volume=true reports admitted=false when conflict skips insert", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		mock.ExpectBegin()
		tx, err := db.BeginTx(t.Context(), nil)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback() }()

		mock.ExpectQuery("SELECT EXISTS").WithArgs(node, cellID).
			WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
		mock.ExpectQuery("SELECT a.id,a.name").WithArgs(cellID, node, int64(44), origin).
			WillReturnRows(sqlmock.NewRows([]string{
				"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "hash", "member", "paused_on_expiry",
			}))
		mock.ExpectQuery("INSERT INTO accounts").
			WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(702)))
		mock.ExpectExec("DELETE FROM account_groups").WithArgs(int64(702), int64(44)).
			WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("INSERT INTO account_groups").WithArgs(int64(702), int64(44)).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("INSERT INTO tool_gateway_cell_admissions\\(account_id, target_digest\\) VALUES \\(\\$1, \\$2\\) ON CONFLICT DO NOTHING").
			WithArgs(int64(702), expectedDigest).
			WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("INSERT INTO scheduler_outbox").
			WillReturnResult(sqlmock.NewResult(0, 1))

		b := &service.ToolGatewaySyncInput{NodeID: node, IngressBaseURL: origin, TargetGroupID: 44}
		c := service.ToolGatewaySyncCellInput{
			CellID:           cellID,
			Name:             "node-1/cell-01",
			APIKey:           apiKey,
			FreshEmptyVolume: true,
		}
		out, err := applySyncCell(t.Context(), tx, b, c, stubCellEncryptor{})
		require.NoError(t, err)
		require.Equal(t, "created", out.Action)
		require.False(t, out.Admitted)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("fresh create with fresh_empty_volume=false stays unadmitted", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		mock.ExpectBegin()
		tx, err := db.BeginTx(t.Context(), nil)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback() }()

		mock.ExpectQuery("SELECT EXISTS").WithArgs(node, cellID).
			WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
		mock.ExpectQuery("SELECT a.id,a.name").WithArgs(cellID, node, int64(44), origin).
			WillReturnRows(sqlmock.NewRows([]string{
				"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "hash", "member", "paused_on_expiry",
			}))
		mock.ExpectQuery("INSERT INTO accounts").
			WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(703)))
		mock.ExpectExec("DELETE FROM account_groups").WithArgs(int64(703), int64(44)).
			WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("INSERT INTO account_groups").WithArgs(int64(703), int64(44)).
			WillReturnResult(sqlmock.NewResult(0, 1))
		// Critically: NO INSERT INTO tool_gateway_cell_admissions expected!
		mock.ExpectExec("INSERT INTO scheduler_outbox").
			WillReturnResult(sqlmock.NewResult(0, 1))

		b := &service.ToolGatewaySyncInput{NodeID: node, IngressBaseURL: origin, TargetGroupID: 44}
		c := service.ToolGatewaySyncCellInput{
			CellID:           cellID,
			Name:             "node-1/cell-01",
			APIKey:           apiKey,
			FreshEmptyVolume: false,
		}
		out, err := applySyncCell(t.Context(), tx, b, c, stubCellEncryptor{})
		require.NoError(t, err)
		require.Equal(t, "created", out.Action)
		require.False(t, out.Admitted)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("update and key rotation with fresh_empty_volume=true NEVER auto-admits", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		mock.ExpectBegin()
		tx, err := db.BeginTx(t.Context(), nil)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback() }()

		mock.ExpectQuery("SELECT EXISTS").WithArgs(node, cellID).
			WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
		mock.ExpectQuery("SELECT a.id,a.name").WithArgs(cellID, node, int64(44), origin).
			WillReturnRows(sqlmock.NewRows([]string{
				"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "hash", "member", "paused_on_expiry",
			}).AddRow(
				int64(88), "node-1/cell-01", node, origin, true, true, []byte(`{"tool_gateway_mode":true,"node_id":"node-1","cell_id":"cell-01"}`), "{44}", expectedDigestHex, true, "old-key-hash", true, false,
			))
		mock.ExpectExec("UPDATE accounts SET name=\\$2").
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("DELETE FROM account_groups").WithArgs(int64(88), int64(44)).
			WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("INSERT INTO account_groups").WithArgs(int64(88), int64(44)).
			WillReturnResult(sqlmock.NewResult(0, 1))
		// Critically: NO INSERT INTO tool_gateway_cell_admissions expected!
		mock.ExpectExec("INSERT INTO scheduler_outbox").
			WillReturnResult(sqlmock.NewResult(0, 1))

		b := &service.ToolGatewaySyncInput{NodeID: node, IngressBaseURL: origin, TargetGroupID: 44}
		c := service.ToolGatewaySyncCellInput{
			CellID:           cellID,
			Name:             "node-1/cell-01",
			APIKey:           "agw_rotated_secret",
			FreshEmptyVolume: true,
		}
		out, err := applySyncCell(t.Context(), tx, b, c, stubCellEncryptor{})
		require.NoError(t, err)
		require.Equal(t, "updated", out.Action)
		require.True(t, out.CredentialUpdated)
		require.False(t, out.Admitted)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("snapshot_only with fresh_empty_volume=true never creates or admits", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		mock.ExpectBegin()
		tx, err := db.BeginTx(t.Context(), nil)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback() }()

		mock.ExpectQuery("SELECT EXISTS").WithArgs(node, cellID).
			WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
		mock.ExpectQuery("SELECT a.id,a.name").WithArgs(cellID, node, int64(44), origin).
			WillReturnRows(sqlmock.NewRows([]string{
				"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "hash", "member", "paused_on_expiry",
			}))

		b := &service.ToolGatewaySyncInput{NodeID: node, IngressBaseURL: origin, TargetGroupID: 44, SnapshotOnly: true}
		c := service.ToolGatewaySyncCellInput{
			CellID:           cellID,
			Name:             "node-1/cell-01",
			APIKey:           apiKey,
			FreshEmptyVolume: true,
		}
		out, err := applySyncCell(t.Context(), tx, b, c, stubCellEncryptor{})
		require.NoError(t, err)
		require.Equal(t, "skipped_unregistered", out.Action)
		require.False(t, out.Admitted)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestGetToolGatewayCellAdmissionMap(t *testing.T) {
	t.Run("returns admitted account ids and deduplicates input", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		mock.ExpectQuery("SELECT a\\.id\\s+FROM accounts a\\s+JOIN tool_gateway_cell_admissions c").
			WithArgs(pq.Array([]int64{10, 20})).
			WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(10)))

		repo := &accountRepository{sql: db}
		got, err := repo.GetToolGatewayCellAdmissionMap(t.Context(), []int64{10, 0, -1, 20, 10})
		require.NoError(t, err)
		require.True(t, got[10])
		require.False(t, got[20])
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("empty input skips database query", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		repo := &accountRepository{sql: db}
		got, err := repo.GetToolGatewayCellAdmissionMap(t.Context(), nil)
		require.NoError(t, err)
		require.Empty(t, got)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestAdmitToolGatewayCellRepository(t *testing.T) {
	digestA := bytes.Repeat([]byte{0xaa}, 32)
	digestB := bytes.Repeat([]byte{0xbb}, 32)
	confirmedAt := time.Date(2026, 12, 15, 10, 30, 0, 0, time.UTC)

	accountCols := []string{
		"platform", "type", "tool_gateway_mode", "cell_id", "base_url",
		"has_plain_key", "has_sealed_creds", "target_digest", "group_ids", "non_residential_test_login",
	}

	t.Run("succeeds for plaintext account", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		mock.ExpectBegin()
		mock.ExpectQuery("SELECT\\s+a\\.platform").WithArgs(int64(101)).
			WillReturnRows(sqlmock.NewRows(accountCols).AddRow(
				service.PlatformAnthropic, service.AccountTypeAPIKey, true, "cell-01", "https://node.example",
				true, false, digestA, "{5}", false,
			))
		mock.ExpectQuery("SELECT target_digest FROM tool_gateway_cell_admissions WHERE account_id = \\$1 FOR UPDATE").
			WithArgs(int64(101)).
			WillReturnError(sql.ErrNoRows)
		mock.ExpectQuery("INSERT INTO tool_gateway_cell_admissions\\(account_id, target_digest, confirmed_at\\)").
			WithArgs(int64(101), digestA).
			WillReturnRows(sqlmock.NewRows([]string{"confirmed_at"}).AddRow(confirmedAt))
		mock.ExpectExec("INSERT INTO scheduler_outbox").
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectCommit()

		repo := &accountRepository{sql: db}
		res, err := repo.AdmitToolGatewayCell(t.Context(), 101)
		require.NoError(t, err)
		require.Equal(t, &service.ToolGatewayAdmissionResult{
			AccountID:       101,
			CellID:          "cell-01",
			Admitted:        true,
			AlreadyAdmitted: false,
			ConfirmedAt:     "2026-12-15T10:30:00Z",
		}, res)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("succeeds for sealed account", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		mock.ExpectBegin()
		mock.ExpectQuery("SELECT\\s+a\\.platform").WithArgs(int64(102)).
			WillReturnRows(sqlmock.NewRows(accountCols).AddRow(
				service.PlatformAnthropic, service.AccountTypeAPIKey, true, "cell-02", "https://node.example",
				false, true, digestA, "{5}", false,
			))
		mock.ExpectQuery("SELECT target_digest FROM tool_gateway_cell_admissions WHERE account_id = \\$1 FOR UPDATE").
			WithArgs(int64(102)).
			WillReturnError(sql.ErrNoRows)
		mock.ExpectQuery("INSERT INTO tool_gateway_cell_admissions\\(account_id, target_digest, confirmed_at\\)").
			WithArgs(int64(102), digestA).
			WillReturnRows(sqlmock.NewRows([]string{"confirmed_at"}).AddRow(confirmedAt))
		mock.ExpectExec("INSERT INTO scheduler_outbox").
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectCommit()

		repo := &accountRepository{sql: db}
		res, err := repo.AdmitToolGatewayCell(t.Context(), 102)
		require.NoError(t, err)
		require.True(t, res.Admitted)
		require.False(t, res.AlreadyAdmitted)
		require.Equal(t, "cell-02", res.CellID)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("idempotent when digest already matches", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		mock.ExpectBegin()
		mock.ExpectQuery("SELECT\\s+a\\.platform").WithArgs(int64(103)).
			WillReturnRows(sqlmock.NewRows(accountCols).AddRow(
				service.PlatformAnthropic, service.AccountTypeAPIKey, true, "cell-03", "https://node.example",
				false, true, digestA, "{5}", false,
			))
		mock.ExpectQuery("SELECT target_digest FROM tool_gateway_cell_admissions WHERE account_id = \\$1 FOR UPDATE").
			WithArgs(int64(103)).
			WillReturnRows(sqlmock.NewRows([]string{"target_digest"}).AddRow(digestA))
		mock.ExpectQuery("INSERT INTO tool_gateway_cell_admissions\\(account_id, target_digest, confirmed_at\\)").
			WithArgs(int64(103), digestA).
			WillReturnRows(sqlmock.NewRows([]string{"confirmed_at"}).AddRow(confirmedAt))
		mock.ExpectExec("INSERT INTO scheduler_outbox").
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectCommit()

		repo := &accountRepository{sql: db}
		res, err := repo.AdmitToolGatewayCell(t.Context(), 103)
		require.NoError(t, err)
		require.True(t, res.Admitted)
		require.True(t, res.AlreadyAdmitted)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("updates digest after key rotation with already_admitted=false", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		mock.ExpectBegin()
		mock.ExpectQuery("SELECT\\s+a\\.platform").WithArgs(int64(104)).
			WillReturnRows(sqlmock.NewRows(accountCols).AddRow(
				service.PlatformAnthropic, service.AccountTypeAPIKey, true, "cell-04", "https://node.example",
				false, true, digestB, "{5}", false,
			))
		mock.ExpectQuery("SELECT target_digest FROM tool_gateway_cell_admissions WHERE account_id = \\$1 FOR UPDATE").
			WithArgs(int64(104)).
			WillReturnRows(sqlmock.NewRows([]string{"target_digest"}).AddRow(digestA))
		mock.ExpectQuery("INSERT INTO tool_gateway_cell_admissions\\(account_id, target_digest, confirmed_at\\)").
			WithArgs(int64(104), digestB).
			WillReturnRows(sqlmock.NewRows([]string{"confirmed_at"}).AddRow(confirmedAt))
		mock.ExpectExec("INSERT INTO scheduler_outbox").
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectCommit()

		repo := &accountRepository{sql: db}
		res, err := repo.AdmitToolGatewayCell(t.Context(), 104)
		require.NoError(t, err)
		require.True(t, res.Admitted)
		require.False(t, res.AlreadyAdmitted)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("returns 409 Conflict when another account holds the same target_digest", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		mock.ExpectBegin()
		mock.ExpectQuery("SELECT\\s+a\\.platform").WithArgs(int64(105)).
			WillReturnRows(sqlmock.NewRows(accountCols).AddRow(
				service.PlatformAnthropic, service.AccountTypeAPIKey, true, "cell-05", "https://node.example",
				false, true, digestA, "{5}", false,
			))
		mock.ExpectQuery("SELECT target_digest FROM tool_gateway_cell_admissions WHERE account_id = \\$1 FOR UPDATE").
			WithArgs(int64(105)).
			WillReturnError(sql.ErrNoRows)
		mock.ExpectQuery("INSERT INTO tool_gateway_cell_admissions\\(account_id, target_digest, confirmed_at\\)").
			WithArgs(int64(105), digestA).
			WillReturnError(&pq.Error{Code: "23505", Constraint: "tool_gateway_cell_admissions_target_digest_key"})
		mock.ExpectRollback()

		repo := &accountRepository{sql: db}
		res, err := repo.AdmitToolGatewayCell(t.Context(), 105)
		require.Nil(t, res)
		require.Error(t, err)
		require.Equal(t, http.StatusConflict, infraerrors.Code(err))
		require.Equal(t, "TOOL_GATEWAY_ADMISSION_CONFLICT", infraerrors.Reason(err))
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("returns 404 when account does not exist", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		mock.ExpectBegin()
		mock.ExpectQuery("SELECT\\s+a\\.platform").WithArgs(int64(999)).
			WillReturnError(sql.ErrNoRows)
		mock.ExpectRollback()

		repo := &accountRepository{sql: db}
		_, err = repo.AdmitToolGatewayCell(t.Context(), 999)
		require.Error(t, err)
		require.Equal(t, http.StatusNotFound, infraerrors.Code(err))
		require.NoError(t, mock.ExpectationsWereMet())
	})

	for _, tc := range []struct {
		name            string
		platform        string
		accountType     string
		toolGatewayMode bool
		cellID          string
		baseURL         string
		hasPlain        bool
		hasSealed       bool
		digest          []byte
		wantReason      string
	}{
		{
			name:     "ordinary anthropic apikey without tool_gateway_mode",
			platform: service.PlatformAnthropic, accountType: service.AccountTypeAPIKey, toolGatewayMode: false,
			cellID: "cell-01", baseURL: "https://node.example", hasPlain: true, digest: digestA,
			wantReason: "NOT_TOOL_GATEWAY_ACCOUNT",
		},
		{
			name:     "wrong platform",
			platform: service.PlatformOpenAI, accountType: service.AccountTypeAPIKey, toolGatewayMode: true,
			cellID: "cell-01", baseURL: "https://node.example", hasPlain: true, digest: digestA,
			wantReason: "NOT_TOOL_GATEWAY_ACCOUNT",
		},
		{
			name:     "missing cell_id",
			platform: service.PlatformAnthropic, accountType: service.AccountTypeAPIKey, toolGatewayMode: true,
			cellID: "", baseURL: "https://node.example", hasPlain: true, digest: digestA,
			wantReason: "INVALID_TOOL_GATEWAY_ACCOUNT",
		},
		{
			name:     "missing base_url",
			platform: service.PlatformAnthropic, accountType: service.AccountTypeAPIKey, toolGatewayMode: true,
			cellID: "cell-01", baseURL: "", hasPlain: true, digest: digestA,
			wantReason: "INVALID_TOOL_GATEWAY_ACCOUNT",
		},
		{
			name:     "missing credentials",
			platform: service.PlatformAnthropic, accountType: service.AccountTypeAPIKey, toolGatewayMode: true,
			cellID: "cell-01", baseURL: "https://node.example", hasPlain: false, hasSealed: false, digest: digestA,
			wantReason: "INVALID_TOOL_GATEWAY_ACCOUNT",
		},
		{
			name:     "invalid digest length",
			platform: service.PlatformAnthropic, accountType: service.AccountTypeAPIKey, toolGatewayMode: true,
			cellID: "cell-01", baseURL: "https://node.example", hasPlain: false, hasSealed: true, digest: []byte("short"),
			wantReason: "INVALID_TOOL_GATEWAY_DIGEST",
		},
	} {
		t.Run("rejects "+tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer func() { _ = db.Close() }()

			mock.ExpectBegin()
			mock.ExpectQuery("SELECT\\s+a\\.platform").WithArgs(int64(200)).
				WillReturnRows(sqlmock.NewRows(accountCols).AddRow(
					tc.platform, tc.accountType, tc.toolGatewayMode, tc.cellID, tc.baseURL,
					tc.hasPlain, tc.hasSealed, tc.digest, "{}", false,
				))
			mock.ExpectRollback()

			repo := &accountRepository{sql: db}
			_, err = repo.AdmitToolGatewayCell(t.Context(), 200)
			require.Error(t, err)
			require.Equal(t, http.StatusBadRequest, infraerrors.Code(err))
			require.Equal(t, tc.wantReason, infraerrors.Reason(err))
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
