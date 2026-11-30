package repository

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

func (s *cellPinStore) Admitted(ctx context.Context, account int64, target [32]byte) (bool, error) {
	var ok bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM tool_gateway_cell_admissions WHERE account_id=$1 AND target_digest=$2)`, account, target[:]).Scan(&ok)
	return ok, err
}

// Begin reserves the destination without granting a permanent owner or a 30d
// route. A lost connection leaves its reservation intact. Operators may reconcile
// an unknown run, but HTTP cancellation, a cache miss and clock time cannot.
func (s *cellPinStore) Begin(ctx context.Context, p service.CellPost, bound bool) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	d := sha256.Sum256([]byte(p.Key.ID))
	// Recheck admission and current destination in the same transaction as the hold.
	var admitted int
	err = tx.QueryRowContext(ctx, `SELECT 1 FROM tool_gateway_cell_admissions c JOIN accounts a ON a.id=c.account_id JOIN account_groups g ON g.account_id=a.id
 WHERE c.account_id=$1 AND g.group_id=$2 AND c.target_digest=$3 AND c.target_digest=tool_gateway_target_digest(a.credentials,a.extra) AND a.deleted_at IS NULL AND a.schedulable AND a.status='active' AND `+sqlCellMember+` FOR SHARE OF c,a,g`, p.Account, p.Key.Group, p.Target[:]).Scan(&admitted)
	if errors.Is(err, sql.ErrNoRows) {
		return service.ErrCellUnavailable
	}
	if err != nil {
		return err
	}
	var owner int64
	err = tx.QueryRowContext(ctx, `SELECT user_id FROM tool_gateway_session_owners WHERE session_digest=$1`, d[:]).Scan(&owner)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if err == nil && owner != p.Key.User {
		return service.ErrCellSessionOwner
	}
	var target []byte
	var id, user int64
	err = tx.QueryRowContext(ctx, `SELECT user_id,account_id,target_digest FROM tool_gateway_session_bindings WHERE group_id=$1 AND session_id=$2 AND expires_at>clock_timestamp() FOR SHARE`, p.Key.Group, p.Key.ID).Scan(&user, &id, &target)
	switch {
	case err == nil:
		if user != p.Key.User {
			return service.ErrCellSessionOwner
		}
		if !bound {
			return service.ErrCellBusy
		}
		if p.Account != id || !bytes.Equal(target, p.Target[:]) {
			return service.ErrCellUnavailable
		}
	case !errors.Is(err, sql.ErrNoRows):
		return err
	case bound:
		return service.ErrCellUnavailable
	}
	if bound && p.CountOnly {
		return tx.Commit()
	} // a read-only count must never replace a live Run fence
	row, err := tx.ExecContext(ctx, `INSERT INTO tool_gateway_run_holds(account_id,target_digest,group_id,user_id,session_digest,fence,provisional) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING`, p.Account, p.Target[:], p.Key.Group, p.Key.User, d[:], p.Fence, !bound)
	if err != nil {
		return err
	}
	n, err := row.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		if !bound {
			return service.ErrCellBusy
		}
		row, err = tx.ExecContext(ctx, `UPDATE tool_gateway_run_holds SET fence=$6,fresh_hold=false WHERE account_id=$1 AND target_digest=$2 AND group_id=$3 AND user_id=$4 AND session_digest=$5 AND NOT provisional`, p.Account, p.Target[:], p.Key.Group, p.Key.User, d[:], p.Fence)
		if err != nil {
			return err
		}
		n, err = row.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return service.ErrCellBusy
		}
	}
	return tx.Commit()
}

// Confirm the original reservation at 2xx headers before publishing an executable
// block. Keep the Run hold until an independently observed terminal response.
func (s *cellPinStore) Accept(ctx context.Context, p service.CellPost) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	d := sha256.Sum256([]byte(p.Key.ID))
	var exp time.Time
	if !p.CountOnly || p.New {
		var confirmed int
		err = tx.QueryRowContext(ctx, `UPDATE tool_gateway_run_holds SET provisional=false WHERE account_id=$1 AND target_digest=$2 AND group_id=$3 AND user_id=$4 AND session_digest=$5 AND fence=$6 RETURNING 1`, p.Account, p.Target[:], p.Key.Group, p.Key.User, d[:], p.Fence).Scan(&confirmed)
		if errors.Is(err, sql.ErrNoRows) {
			return service.ErrCellUnavailable
		}
		if err != nil {
			return err
		}
	}
	if p.New {
		if _, err = tx.ExecContext(ctx, `INSERT INTO tool_gateway_session_owners(session_digest,user_id) VALUES($1,$2) ON CONFLICT DO NOTHING`, d[:], p.Key.User); err != nil {
			return err
		}
		var owner int64
		if err = tx.QueryRowContext(ctx, `SELECT user_id FROM tool_gateway_session_owners WHERE session_digest=$1`, d[:]).Scan(&owner); err != nil {
			return err
		}
		if owner != p.Key.User {
			return service.ErrCellSessionOwner
		}
		err = tx.QueryRowContext(ctx, `INSERT INTO tool_gateway_session_bindings AS b(group_id,session_id,user_id,account_id,target_digest,expires_at) VALUES($1,$2,$3,$4,$5,clock_timestamp()+interval '720 hours') ON CONFLICT(group_id,session_id) DO UPDATE SET account_id=excluded.account_id,target_digest=excluded.target_digest,expires_at=excluded.expires_at,created_at=now(),updated_at=now() WHERE b.user_id=excluded.user_id AND b.expires_at<=clock_timestamp() RETURNING expires_at`, p.Key.Group, p.Key.ID, p.Key.User, p.Account, p.Target[:]).Scan(&exp)
	} else {
		err = tx.QueryRowContext(ctx, `UPDATE tool_gateway_session_bindings SET expires_at=clock_timestamp()+interval '720 hours',updated_at=clock_timestamp() WHERE group_id=$1 AND session_id=$2 AND user_id=$3 AND account_id=$4 AND target_digest=$5 AND expires_at>clock_timestamp() RETURNING expires_at`, p.Key.Group, p.Key.ID, p.Key.User, p.Account, p.Target[:]).Scan(&exp)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return service.ErrCellUnavailable
	}
	if err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	return s.cache(ctx, p.Key, p.Account, exp)
}
func (s *cellPinStore) Finish(ctx context.Context, p service.CellPost, rejected bool) error {
	// A refusal only releases this POST's fresh hold. It cannot terminate an older
	// Run waiting for a tool result. A late terminal reply cannot release a newer fence.
	_, err := s.db.ExecContext(ctx, `DELETE FROM tool_gateway_run_holds WHERE account_id=$1 AND target_digest=$2 AND fence=$3 AND (NOT $4::boolean OR fresh_hold)`, p.Account, p.Target[:], p.Fence, rejected)
	return err
}
