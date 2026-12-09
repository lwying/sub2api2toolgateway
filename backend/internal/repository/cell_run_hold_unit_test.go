//go:build unit

package repository

import (
	"crypto/sha256"
	"database/sql"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/service"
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
				"max", "status", "schedulable", "auto_pause_on_expired", "expires", "rate_limit",
				"overload", "temp_unsched", "extra", "model_mapping", "tool_wait", "confirmed",
			}).AddRow(1, service.StatusActive, true, false, nil, nil, nil, nil,
				[]byte(extra), nil, tc.waiting, tc.confirmed))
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
					mock.ExpectQuery("SELECT COUNT").WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(0))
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
