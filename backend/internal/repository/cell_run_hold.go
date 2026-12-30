package repository

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
	"github.com/redis/go-redis/v9"
)

func (s *cellPinStore) IsGroupStickyLatched(ctx context.Context, accountID, groupID int64) (bool, error) {
	if s == nil || s.redis == nil || accountID <= 0 || groupID <= 0 {
		return false, nil
	}
	v, err := s.redis.Get(ctx, cellgateway.StickyLatchKey(accountID, groupID)).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return v == "1", nil
}

func (s *cellPinStore) Admitted(ctx context.Context, account int64, target [32]byte) (bool, error) {
	var ok bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM tool_gateway_cell_admissions WHERE account_id=$1 AND target_digest=$2)`, account, target[:]).Scan(&ok)
	return ok, err
}

func cellSessionLockKey(d [32]byte) int64 {
	return int64(binary.BigEndian.Uint64(d[:8]))
}

func cellSessionLockKeyBytes(d []byte) int64 {
	return int64(binary.BigEndian.Uint64(d[:8]))
}

// Hash collisions only serialize unrelated requests. The full digest remains
// the identity in all ownership and reservation predicates.
func lockCellSession(ctx context.Context, tx *sql.Tx, d [32]byte) error {
	_, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, cellSessionLockKey(d))
	return err
}

// Begin reserves the destination without granting a permanent owner or a 30d
// route. For a resumable run, a lost connection leaves its reservation intact.
// Operators may reconcile an unknown run; HTTP cancellation does not settle it.
func (s *cellPinStore) Begin(ctx context.Context, post *service.CellPost, bound bool) error {
	p := *post
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	d := sha256.Sum256([]byte(p.Key.ID))
	// Serialize even a missing owner/route. The same transaction-scoped lock is
	// taken by Begin, Accept and Finish; no lock is held during upstream I/O.
	if err = lockCellSession(ctx, tx, d); err != nil {
		return err
	}
	// Recheck admission and current destination in the same transaction as the hold.
	// Locking c FOR UPDATE serializes concurrent new-session holds against the effective limit.
	var maxMainSessions int
	a := service.Account{ID: p.Account, Platform: service.PlatformAnthropic, Type: service.AccountTypeAPIKey}
	var extra, modelMapping []byte
	var confirmedRun bool
	var schedulingThreshold []byte
	err = tx.QueryRowContext(ctx, `SELECT LEAST(capacity.max_scopes,
		CASE WHEN (a.extra->>'max_main_sessions') ~ '^[0-9]+$' THEN
			COALESCE(NULLIF(LEAST((a.extra->>'max_main_sessions')::numeric, 64), 0), capacity.max_scopes)
		ELSE capacity.max_scopes END),
	a.concurrency,a.status,a.schedulable,a.auto_pause_on_expired,a.expires_at,a.rate_limit_reset_at,a.overload_until,a.temp_unschedulable_until,COALESCE(a.temp_unschedulable_reason,''),a.extra,a.credentials->'model_mapping',a.credentials->'account_scheduling_threshold',
	EXISTS(SELECT 1 FROM tool_gateway_run_holds h WHERE h.account_id=a.id AND h.target_digest=c.target_digest AND h.group_id=g.group_id AND h.user_id=$4 AND h.session_digest=$5 AND NOT h.provisional AND NOT h.terminal_seen AND h.tool_wait),
	EXISTS(SELECT 1 FROM tool_gateway_run_holds h WHERE h.account_id=a.id AND h.target_digest=c.target_digest AND h.group_id=g.group_id AND h.user_id=$4 AND h.session_digest=$5 AND NOT h.provisional AND NOT h.terminal_seen AND h.accepted_order>0)
 FROM tool_gateway_cell_admissions c JOIN accounts a ON a.id=c.account_id JOIN account_groups g ON g.account_id=a.id
 CROSS JOIN LATERAL (SELECT GREATEST(1, CASE WHEN (a.extra->>'max_scopes') ~ '^[0-9]+$' THEN LEAST((a.extra->>'max_scopes')::int, 64) ELSE 1 END) AS max_scopes) capacity
 WHERE c.account_id=$1 AND g.group_id=$2 AND c.target_digest=$3 AND c.target_digest=tool_gateway_target_digest(a.credentials,a.extra) AND a.deleted_at IS NULL AND `+sqlCellMember+` FOR UPDATE OF c FOR SHARE OF a,g`, p.Account, p.Key.Group, p.Target[:], p.Key.User, d[:]).Scan(
		&maxMainSessions, &a.Concurrency, &a.Status, &a.Schedulable, &a.AutoPauseOnExpired, &a.ExpiresAt, &a.RateLimitResetAt, &a.OverloadUntil, &a.TempUnschedulableUntil, &a.TempUnschedulableReason, &extra, &modelMapping, &schedulingThreshold, &p.ToolWait, &confirmedRun)
	if errors.Is(err, sql.ErrNoRows) {
		return service.ErrCellUnavailable
	}
	if err != nil {
		return err
	}
	if err := json.Unmarshal(extra, &a.Extra); err != nil {
		return err
	}
	if len(modelMapping) > 0 || len(schedulingThreshold) > 0 {
		a.Credentials = map[string]any{}
		if len(modelMapping) > 0 {
			var mapping any
			if err := json.Unmarshal(modelMapping, &mapping); err != nil {
				return err
			}
			a.Credentials["model_mapping"] = mapping
		}
		if len(schedulingThreshold) > 0 {
			var thresholdVal any
			if err := json.Unmarshal(schedulingThreshold, &thresholdVal); err != nil {
				return err
			}
			a.Credentials["account_scheduling_threshold"] = thresholdVal
		}
	}
	p.New = !bound
	now := time.Now()
	p.PenetratesHardCooldown = bound && !p.CountOnly && p.ToolResult && (confirmedRun || p.ToolWait)
	var wasGroupSticky bool
	if p.New {
		wasGroupSticky, _ = s.IsGroupStickyLatched(ctx, p.Account, p.Key.Group)
	}
	if !a.CellAdmitsPostWithLatch(p, now, wasGroupSticky) {
		return service.ErrCellUnavailable
	}
	if threshActive, threshUntil := a.CellSchedulingThresholdDetail(p.Model, now, p.PlatformSchedulingThreshold); threshActive {
		if bound {
			return &cellgateway.CooldownError{State: "rate_limited", Until: threshUntil, Reason: "account_scheduling_threshold"}
		}
		return service.ErrCellUnavailable
	}
	if !p.PenetratesHardCooldown {
		if !a.CellNodeSchedulable() {
			return service.ErrCellUnavailable
		}
		if cdState, cdUntil := a.CellBaseHardCooldownDetail(p.Model, now); cdState != "" {
			if bound && (cdState == "rate_limited" || cdState == "overloaded") {
				return &cellgateway.CooldownError{State: cdState, Until: cdUntil}
			}
			return service.ErrCellUnavailable
		}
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

	var existingProvisional bool
	holdErr := tx.QueryRowContext(ctx, `SELECT provisional FROM tool_gateway_run_holds WHERE account_id=$1 AND target_digest=$2 AND group_id=$3 AND user_id=$4 AND session_digest=$5 FOR UPDATE`, p.Account, p.Target[:], p.Key.Group, p.Key.User, d[:]).Scan(&existingProvisional)
	switch {
	case holdErr == nil:
		if !bound || existingProvisional {
			return service.ErrCellBusy
		}
		p.CreatedHold = false
	case errors.Is(holdErr, sql.ErrNoRows):
		var activeHolds int
		if err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM tool_gateway_run_holds WHERE account_id=$1`, p.Account).Scan(&activeHolds); err != nil {
			return err
		}
		if activeHolds >= maxMainSessions {
			return service.ErrCellBusy
		}
		row, err := tx.ExecContext(ctx, `INSERT INTO tool_gateway_run_holds(account_id,target_digest,group_id,user_id,session_digest,fence,provisional) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING`, p.Account, p.Target[:], p.Key.Group, p.Key.User, d[:], p.Fence, !bound)
		if err != nil {
			return err
		}
		n, err := row.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return service.ErrCellBusy
		}
		p.CreatedHold = true
	default:
		return holdErr
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO tool_gateway_run_posts(fence,account_id,session_digest) VALUES($1,$2,$3)`, p.Fence, p.Account, d[:]); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	*post = p
	return nil
}

// Confirm the original reservation at 2xx headers before publishing an executable
// block. A resumable run keeps its hold until a terminal response is observed.
func (s *cellPinStore) Accept(ctx context.Context, p service.CellPost) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	d := sha256.Sum256([]byte(p.Key.ID))
	// Serialize even a missing owner/route. The same transaction-scoped lock is
	// taken by Begin, Accept and Finish; no lock is held during upstream I/O.
	if err = lockCellSession(ctx, tx, d); err != nil {
		return err
	}
	var exp time.Time
	if !p.CountOnly || p.New {
		var confirmed int
		if p.SubScope && !p.CreatedHold {
			// A bound sub-scope/side request that joined an active parent hold must
			// NEVER overwrite the parent's fence or accepted_order; otherwise the
			// parent's later Finish(fence, accepted_order) would match 0 rows and leak the hold.
			err = tx.QueryRowContext(ctx, `UPDATE tool_gateway_run_holds h SET updated_at=now()
              FROM tool_gateway_run_posts t WHERE h.account_id=$1 AND h.target_digest=$2 AND h.group_id=$3 AND h.user_id=$4 AND h.session_digest=$5 AND t.account_id=h.account_id AND t.session_digest=h.session_digest AND t.fence=$6 RETURNING 1`, p.Account, p.Target[:], p.Key.Group, p.Key.User, d[:], p.Fence).Scan(&confirmed)
		} else {
			err = tx.QueryRowContext(ctx, `UPDATE tool_gateway_run_holds h SET provisional=false,
              fence=CASE WHEN t.ordinal>=h.accepted_order THEN t.fence ELSE h.fence END,
              terminal_seen=CASE WHEN t.ordinal>h.accepted_order THEN false ELSE h.terminal_seen END,
              tool_wait=CASE WHEN t.ordinal>=h.accepted_order THEN false ELSE h.tool_wait END,
              accepted_order=GREATEST(h.accepted_order,t.ordinal),
              updated_at=now()
              FROM tool_gateway_run_posts t WHERE h.account_id=$1 AND h.target_digest=$2 AND h.group_id=$3 AND h.user_id=$4 AND h.session_digest=$5 AND t.account_id=h.account_id AND t.session_digest=h.session_digest AND t.fence=$6 RETURNING 1`, p.Account, p.Target[:], p.Key.Group, p.Key.User, d[:], p.Fence).Scan(&confirmed)
		}
		if errors.Is(err, sql.ErrNoRows) {
			return service.ErrCellUnavailable
		}
		if err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE tool_gateway_run_posts SET accepted=true WHERE fence=$1`, p.Fence); err != nil {
			return err
		}
	}
	if p.New && p.SideRequest {
		return tx.Commit()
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
// A terminal response can retire earlier accepted POSTs. Unknown POSTs remain fenced.
func (s *cellPinStore) ToolWait(ctx context.Context, p service.CellPost) error {
	return s.completePost(ctx, p, false, true, false, false)
}
func (s *cellPinStore) Retain(ctx context.Context, p service.CellPost) error {
	return s.completePost(ctx, p, false, false, true, false)
}
func (s *cellPinStore) Finish(ctx context.Context, p service.CellPost, rejected bool) error {
	return s.completePost(ctx, p, !rejected, false, false, false)
}
func (s *cellPinStore) SettleParentToolWait(ctx context.Context, p service.CellPost) error {
	return s.completePost(ctx, p, false, false, false, true)
}

// MarkTerminalKeepPost implements the Plan A zero-migration short fence:
// keeps the tool_gateway_run_posts row intact so physical Cell concurrency
// remains protected by cellTerminalHoldTTL (5m), while marking terminal_seen=true
// and tool_wait=false so active views (NOT terminal_seen) recover immediately.
func (s *cellPinStore) MarkTerminalKeepPost(ctx context.Context, p service.CellPost) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	d := sha256.Sum256([]byte(p.Key.ID))
	if err = lockCellSession(ctx, tx, d); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE tool_gateway_run_holds h
		SET terminal_seen=true, tool_wait=false, updated_at=now()
		FROM tool_gateway_run_posts t
		WHERE h.account_id=$1 AND h.target_digest=$2 AND h.group_id=$3 AND h.user_id=$4 AND h.session_digest=$5
		  AND t.account_id=h.account_id AND t.session_digest=h.session_digest
		  AND t.fence=$6 AND h.fence=$6 AND h.accepted_order=t.ordinal`,
		p.Account, p.Target[:], p.Key.Group, p.Key.User, d[:], p.Fence)
	if err != nil {
		return err
	}
	return tx.Commit()
}
func (s *cellPinStore) completePost(ctx context.Context, p service.CellPost, terminal, waiting, touchHold, settleParent bool) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	d := sha256.Sum256([]byte(p.Key.ID))
	if err = lockCellSession(ctx, tx, d); err != nil {
		return err
	}
	var ordinal int64
	err = tx.QueryRowContext(ctx, `DELETE FROM tool_gateway_run_posts t USING tool_gateway_run_holds h WHERE t.fence=$1 AND t.account_id=$2 AND t.session_digest=$6 AND h.account_id=t.account_id AND h.session_digest=t.session_digest AND h.target_digest=$3 AND h.group_id=$4 AND h.user_id=$5 RETURNING t.ordinal`, p.Fence, p.Account, p.Target[:], p.Key.Group, p.Key.User, d[:]).Scan(&ordinal)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if waiting && p.SubScope && !p.CreatedHold {
		return tx.Commit()
	}
	if waiting {
		_, err = tx.ExecContext(ctx, `UPDATE tool_gateway_run_holds SET terminal_seen=false,tool_wait=true,updated_at=now() WHERE account_id=$1 AND session_digest=$2 AND accepted_order=$3`, p.Account, d[:], ordinal)
		if err != nil {
			return err
		}
	}
	if settleParent {
		_, err = tx.ExecContext(ctx, `WITH settled_hold AS (
			UPDATE tool_gateway_run_holds SET terminal_seen=true,tool_wait=false,updated_at=now()
			WHERE account_id=$1 AND target_digest=$2 AND group_id=$3 AND user_id=$4 AND session_digest=$5
				AND ((fence=$6 AND accepted_order=$7) OR (tool_wait=true AND accepted_order<$7))
			RETURNING account_id,session_digest,accepted_order
		)
		DELETE FROM tool_gateway_run_posts t USING settled_hold h
		WHERE t.account_id=h.account_id AND t.session_digest=h.session_digest
			AND t.accepted AND t.ordinal<h.accepted_order`, p.Account, p.Target[:], p.Key.Group, p.Key.User, d[:], p.Fence, ordinal)
		if err != nil {
			return err
		}
	} else if terminal {
		_, err = tx.ExecContext(ctx, `WITH terminal_hold AS (
			UPDATE tool_gateway_run_holds SET terminal_seen=true,updated_at=now()
			WHERE account_id=$1 AND session_digest=$2 AND fence=$3 AND accepted_order=$4
			RETURNING account_id,session_digest,accepted_order
		)
		DELETE FROM tool_gateway_run_posts t USING terminal_hold h
		WHERE t.account_id=h.account_id AND t.session_digest=h.session_digest
			AND t.accepted AND t.ordinal<h.accepted_order`, p.Account, d[:], p.Fence, ordinal)
		if err != nil {
			return err
		}
	} else if touchHold {
		_, err = tx.ExecContext(ctx, `UPDATE tool_gateway_run_holds SET updated_at=now() WHERE account_id=$1 AND session_digest=$2`, p.Account, d[:])
		if err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, `DELETE FROM tool_gateway_run_holds h WHERE h.account_id=$1 AND h.target_digest=$2 AND h.session_digest=$3 AND (h.terminal_seen OR h.accepted_order=0 AND h.fresh_hold) AND NOT EXISTS(SELECT 1 FROM tool_gateway_run_posts t WHERE t.account_id=h.account_id AND t.session_digest=h.session_digest)`, p.Account, p.Target[:], d[:])
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (s *cellPinStore) HasToolWait(ctx context.Context, k service.CellSessionKey, account int64, target [32]byte) (bool, error) {
	d := sha256.Sum256([]byte(k.ID))
	var waiting bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(
		SELECT 1 FROM tool_gateway_run_holds
		WHERE account_id=$1 AND target_digest=$2 AND group_id=$3 AND user_id=$4
			AND session_digest=$5 AND NOT provisional AND tool_wait)`, account, target[:], k.Group, k.User, d[:]).Scan(&waiting)
	return waiting, err
}

// TenantWarmAffinityCells returns candidate Cell affinity entries ordered by
// descending soft affinity for (group_id, user_id), carrying HasActiveUserHold,
// LastSeenAt, and Rank (0-based). Reuses existing tables with zero schema migrations.
func (s *cellPinStore) TenantWarmAffinityCells(ctx context.Context, groupID, userID int64) ([]service.CellWarmAffinityEntry, error) {
	if s == nil || s.db == nil || groupID <= 0 || userID <= 0 {
		return nil, nil
	}
	provSec := int64(cellProvisionalHoldTTL / time.Second)
	termSec := int64(cellTerminalHoldTTL / time.Second)
	activeSec := int64(cellActiveHoldTTL / time.Second)
	rows, err := s.db.QueryContext(ctx, `WITH affinity AS (
		SELECT h.account_id, 2 AS tier, MAX(h.updated_at) AS last_at
		FROM tool_gateway_run_holds h
		WHERE h.group_id = $4 AND h.user_id = $5
		  AND NOT h.terminal_seen
		  AND NOT `+sqlStaleRunHoldPredicate+`
		GROUP BY h.account_id
		UNION ALL
		SELECT b.account_id, 1 AS tier, MAX(b.updated_at) AS last_at
		FROM tool_gateway_session_bindings b
		WHERE b.group_id = $4 AND b.user_id = $5
		  AND b.expires_at > clock_timestamp()
		GROUP BY b.account_id
	)
	SELECT account_id,
	       (MAX(tier) >= 2) AS has_active_user_hold,
	       MAX(last_at) AS last_seen_at
	FROM affinity
	GROUP BY account_id
	ORDER BY MAX(tier) DESC, MAX(last_at) DESC, account_id ASC
	LIMIT 16`, provSec, termSec, activeSec, groupID, userID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var entries []service.CellWarmAffinityEntry
	for rows.Next() {
		var entry service.CellWarmAffinityEntry
		if err := rows.Scan(&entry.AccountID, &entry.HasActiveUserHold, &entry.LastSeenAt); err != nil {
			return nil, err
		}
		entry.Rank = len(entries)
		entries = append(entries, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return entries, nil
}

// TenantAffinityCells returns candidate Cell account IDs ordered by descending
// soft affinity for (group_id, user_id), prioritizing active non-expired
// tool_gateway_run_holds ahead of recent unexpired tool_gateway_session_bindings.
// Reuses existing tables/columns with zero PostgreSQL schema migrations.
func (s *cellPinStore) TenantAffinityCells(ctx context.Context, groupID, userID int64) ([]int64, error) {
	if s == nil || s.db == nil || groupID <= 0 || userID <= 0 {
		return nil, nil
	}
	provSec := int64(cellProvisionalHoldTTL / time.Second)
	termSec := int64(cellTerminalHoldTTL / time.Second)
	activeSec := int64(cellActiveHoldTTL / time.Second)
	rows, err := s.db.QueryContext(ctx, `WITH affinity AS (
		SELECT h.account_id, 2 AS tier, MAX(h.updated_at) AS last_at
		FROM tool_gateway_run_holds h
		WHERE h.group_id = $4 AND h.user_id = $5
		  AND NOT h.terminal_seen
		  AND NOT `+sqlStaleRunHoldPredicate+`
		GROUP BY h.account_id
		UNION ALL
		SELECT b.account_id, 1 AS tier, MAX(b.updated_at) AS last_at
		FROM tool_gateway_session_bindings b
		WHERE b.group_id = $4 AND b.user_id = $5
		  AND b.expires_at > clock_timestamp()
		GROUP BY b.account_id
	)
	SELECT account_id
	FROM affinity
	GROUP BY account_id
	ORDER BY MAX(tier) DESC, MAX(last_at) DESC, account_id ASC
	LIMIT 16`, provSec, termSec, activeSec, groupID, userID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return ids, nil
}

// CellActivitySnapshots returns a batched per-Cell map of active non-expired
// run holds (NOT terminal_seen), total non-expired physical run holds (including
// terminal_seen 5-minute short fences, 1:1 with Begin capacity), and recent 2h
// distinct users with zero PostgreSQL schema migrations.
func (s *cellPinStore) CellActivitySnapshots(ctx context.Context, groupID int64, accountIDs []int64) (map[int64]service.CellActivitySnapshot, error) {
	out := make(map[int64]service.CellActivitySnapshot)
	if len(accountIDs) == 0 {
		return out, nil
	}
	seen := make(map[int64]struct{}, len(accountIDs))
	ids := make([]int64, 0, len(accountIDs))
	for _, id := range accountIDs {
		if id <= 0 {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return out, nil
	}
	if s == nil || s.db == nil {
		return out, nil
	}
	provSec := int64(cellProvisionalHoldTTL / time.Second)
	termSec := int64(cellTerminalHoldTTL / time.Second)
	activeSec := int64(cellActiveHoldTTL / time.Second)
	rows, err := s.db.QueryContext(ctx, `WITH live_holds AS (
		SELECT h.account_id, h.group_id, h.user_id, h.terminal_seen
		FROM tool_gateway_run_holds h
		WHERE h.account_id = ANY($4)
		  AND NOT `+sqlStaleRunHoldPredicate+`
	),
	hold_counts AS (
		SELECT account_id,
		       COUNT(*) FILTER (WHERE NOT terminal_seen)::int AS active_holds,
		       COUNT(*)::int AS total_holds
		FROM live_holds
		GROUP BY account_id
	),
	recent_users AS (
		SELECT account_id, COUNT(DISTINCT user_id)::int AS recent_distinct_users
		FROM (
			SELECT b.account_id, b.user_id
			FROM tool_gateway_session_bindings b
			WHERE b.account_id = ANY($4)
			  AND ($5::bigint = 0 OR b.group_id = $5)
			  AND b.expires_at > clock_timestamp()
			  AND b.updated_at >= clock_timestamp() - interval '2 hours'
			UNION
			SELECT lh.account_id, lh.user_id
			FROM live_holds lh
			WHERE NOT lh.terminal_seen
			  AND ($5::bigint = 0 OR lh.group_id = $5)
		) u
		GROUP BY account_id
	)
	SELECT COALESCE(a.account_id, r.account_id) AS account_id,
	       COALESCE(a.active_holds, 0)::int AS active_holds,
	       COALESCE(a.total_holds, 0)::int AS total_holds,
	       COALESCE(r.recent_distinct_users, 0)::int AS recent_distinct_users
	FROM hold_counts a
	FULL OUTER JOIN recent_users r ON r.account_id = a.account_id`, provSec, termSec, activeSec, pq.Array(ids), groupID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var id int64
		var snap service.CellActivitySnapshot
		if err := rows.Scan(&id, &snap.ActiveHolds, &snap.TotalHolds, &snap.Recent2hDistinctUsers); err != nil {
			return nil, err
		}
		out[id] = snap
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// GetToolGatewayActiveRunHoldCountMap returns a batched map of active,
// non-expired, non-terminal main-session run-hold counts from PostgreSQL
// tool_gateway_run_holds for the requested ToolGateway Cell account IDs.
func (r *accountRepository) GetToolGatewayActiveRunHoldCountMap(ctx context.Context, accountIDs []int64) (map[int64]int, error) {
	counts := make(map[int64]int)
	if len(accountIDs) == 0 {
		return counts, nil
	}
	seen := make(map[int64]struct{}, len(accountIDs))
	ids := make([]int64, 0, len(accountIDs))
	for _, id := range accountIDs {
		if id <= 0 {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return counts, nil
	}
	if r == nil || r.sql == nil {
		return nil, errors.New("cell run hold lookup requires SQL connection")
	}
	provSec := int64(cellProvisionalHoldTTL / time.Second)
	termSec := int64(cellTerminalHoldTTL / time.Second)
	activeSec := int64(cellActiveHoldTTL / time.Second)
	rows, err := r.sql.QueryContext(ctx, `SELECT h.account_id, COUNT(*)::int
		FROM tool_gateway_run_holds h
		WHERE h.account_id = ANY($4)
		  AND NOT h.terminal_seen
		  AND NOT `+sqlStaleRunHoldPredicate+`
		GROUP BY h.account_id`, provSec, termSec, activeSec, pq.Array(ids))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var id int64
		var count int
		if err := rows.Scan(&id, &count); err != nil {
			return nil, err
		}
		counts[id] = count
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return counts, nil
}
