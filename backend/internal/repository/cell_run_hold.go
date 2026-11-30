package repository

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

func (s *cellPinStore) Admitted(ctx context.Context, account int64, target [32]byte) (bool, error) {
	var ok bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM tool_gateway_cell_admissions WHERE account_id=$1 AND target_digest=$2)`, account, target[:]).Scan(&ok)
	return ok, err
}

// Hash collisions only serialize unrelated requests. The full digest remains
// the identity in all ownership and reservation predicates.
func lockCellSession(ctx context.Context, tx *sql.Tx, d [32]byte) error {
	_, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, int64(binary.BigEndian.Uint64(d[:8])))
	return err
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
	// Serialize even a missing owner/route. The same transaction-scoped lock is
	// taken by Begin, Accept and Finish; no lock is held during upstream I/O.
	if err = lockCellSession(ctx, tx, d); err != nil {
		return err
	}
	// Recheck admission and current destination in the same transaction as the hold.
	var admitted int
	err = tx.QueryRowContext(ctx, `SELECT 1 FROM tool_gateway_cell_admissions c JOIN accounts a ON a.id=c.account_id JOIN account_groups g ON g.account_id=a.id
 WHERE c.account_id=$1 AND g.group_id=$2 AND c.target_digest=$3 AND c.target_digest=tool_gateway_target_digest(a.credentials,a.extra) AND a.deleted_at IS NULL AND a.status='active' AND (a.schedulable OR ($4 AND a.extra->>'sync_reason'='draining_inflight' AND EXISTS (SELECT 1 FROM tool_gateway_run_holds h WHERE h.account_id=a.id AND h.target_digest=c.target_digest AND h.group_id=g.group_id AND h.user_id=$5 AND h.session_digest=$6 AND NOT h.provisional))) AND `+sqlCellMember+` FOR SHARE OF c,a,g`, p.Account, p.Key.Group, p.Target[:], bound && p.Continuation && !p.CountOnly, p.Key.User, d[:]).Scan(&admitted)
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
		var match int
		err = tx.QueryRowContext(ctx, `SELECT 1 FROM tool_gateway_run_holds WHERE account_id=$1 AND target_digest=$2 AND group_id=$3 AND user_id=$4 AND session_digest=$5 AND NOT provisional FOR UPDATE`, p.Account, p.Target[:], p.Key.Group, p.Key.User, d[:]).Scan(&match)
		if errors.Is(err, sql.ErrNoRows) {
			return service.ErrCellBusy
		}
		if err != nil {
			return err
		}
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO tool_gateway_run_posts(fence,account_id) VALUES($1,$2)`, p.Fence, p.Account); err != nil {
		return err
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
	// Serialize even a missing owner/route. The same transaction-scoped lock is
	// taken by Begin, Accept and Finish; no lock is held during upstream I/O.
	if err = lockCellSession(ctx, tx, d); err != nil {
		return err
	}
	var exp time.Time
	if !p.CountOnly || p.New {
		var confirmed int
		err = tx.QueryRowContext(ctx, `UPDATE tool_gateway_run_holds h SET provisional=false,
          fence=CASE WHEN t.ordinal>=h.accepted_order THEN t.fence ELSE h.fence END,
          terminal_seen=false,
          accepted_order=GREATEST(h.accepted_order,t.ordinal)
          FROM tool_gateway_run_posts t WHERE h.account_id=$1 AND h.target_digest=$2 AND h.group_id=$3 AND h.user_id=$4 AND h.session_digest=$5 AND t.account_id=h.account_id AND t.fence=$6 RETURNING 1`, p.Account, p.Target[:], p.Key.Group, p.Key.User, d[:], p.Fence).Scan(&confirmed)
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

// Complete just this POST. A rejected overlap cannot cancel an earlier success.
// A later terminal can retire a previous proven tool wait, not another unresolved POST.
func (s *cellPinStore) ToolWait(ctx context.Context, p service.CellPost) error {
	return s.completePost(ctx, p, false, true)
}
func (s *cellPinStore) Finish(ctx context.Context, p service.CellPost, rejected bool) error {
	return s.completePost(ctx, p, !rejected, false)
}
func (s *cellPinStore) completePost(ctx context.Context, p service.CellPost, terminal, waiting bool) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	d := sha256.Sum256([]byte(p.Key.ID))
	if err = lockCellSession(ctx, tx, d); err != nil {
		return err
	}
	var ordinal int64
	err = tx.QueryRowContext(ctx, `DELETE FROM tool_gateway_run_posts t USING tool_gateway_run_holds h WHERE t.fence=$1 AND t.account_id=$2 AND h.account_id=t.account_id AND h.target_digest=$3 AND h.group_id=$4 AND h.user_id=$5 AND h.session_digest=$6 RETURNING t.ordinal`, p.Fence, p.Account, p.Target[:], p.Key.Group, p.Key.User, d[:]).Scan(&ordinal)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if waiting {
		_, err = tx.ExecContext(ctx, `UPDATE tool_gateway_run_holds SET terminal_seen=false WHERE account_id=$1`, p.Account)
		if err != nil {
			return err
		}
	}
	if terminal {
		_, err = tx.ExecContext(ctx, `UPDATE tool_gateway_run_holds SET terminal_seen=true WHERE account_id=$1 AND fence=$2 AND accepted_order=$3`, p.Account, p.Fence, ordinal)
		if err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, `DELETE FROM tool_gateway_run_holds h WHERE account_id=$1 AND target_digest=$2 AND (terminal_seen OR accepted_order=0 AND fresh_hold AND provisional) AND NOT EXISTS(SELECT 1 FROM tool_gateway_run_posts t WHERE t.account_id=h.account_id)`, p.Account, p.Target[:])
	if err != nil {
		return err
	}
	return tx.Commit()
}
