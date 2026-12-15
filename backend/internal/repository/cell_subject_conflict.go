package repository

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
)

func subjectHashLockKey(subjectHash string) int64 {
	sum := sha256.Sum256([]byte("tg_subject:" + subjectHash))
	return int64(binary.BigEndian.Uint64(sum[:8]))
}

type cellSubjectRow struct {
	id                    int64
	status                string
	schedulable           bool
	pausedOnExpiry        bool
	extra                 map[string]any
	groups                pq.Int64Array
	nodeID                string
	cellID                string
	nodeSchedulable       bool
	identityState         string
	duplicateConflict     bool
	nonResidentialBlocked bool
}

func (r cellSubjectRow) slotKey() string {
	if r.nodeID == "" && r.cellID == "" {
		return fmt.Sprintf("account:%d", r.id)
	}
	return r.nodeID + "\x00" + r.cellID
}

func (r cellSubjectRow) isNodeActive() bool {
	return r.status == service.StatusActive &&
		r.nodeSchedulable &&
		r.identityState != "signed_out" &&
		!r.nonResidentialBlocked
}

func (r cellSubjectRow) isSimultaneouslyActive() bool {
	return r.isNodeActive() && r.schedulable
}

func distinctCellSubjectSlots(rows []*cellSubjectRow) int {
	seen := make(map[string]struct{}, len(rows))
	for _, r := range rows {
		seen[r.slotKey()] = struct{}{}
	}
	return len(seen)
}

func decodeCellSubjectRow(id int64, status string, schedulable, pausedOnExpiry bool, rawExtra []byte, groups pq.Int64Array) (*cellSubjectRow, error) {
	extra := map[string]any{}
	if len(rawExtra) > 0 {
		if err := decodeCellExtra(rawExtra, &extra); err != nil {
			return nil, err
		}
	}
	acc := &service.Account{Status: status, Schedulable: schedulable, Extra: extra}
	identity := acc.GetExtraString("identity_state")
	if identity == "" {
		if health, ok := extra["upstream_health"].(map[string]any); ok {
			identity, _ = health["identity_state"].(string)
		}
	}
	return &cellSubjectRow{
		id:                    id,
		status:                status,
		schedulable:           schedulable,
		pausedOnExpiry:        pausedOnExpiry,
		extra:                 extra,
		groups:                groups,
		nodeID:                strings.TrimSpace(acc.GetExtraString("node_id")),
		cellID:                strings.TrimSpace(acc.GetExtraString("cell_id")),
		nodeSchedulable:       acc.CellNodeSchedulable(),
		identityState:         strings.TrimSpace(identity),
		duplicateConflict:     acc.CellDuplicateSubjectConflict(),
		nonResidentialBlocked: acc.CellNonResidentialTestBlocked(),
	}, nil
}

// reconcileCellSubjectConflicts enforces global cross-node uniqueness for
// simultaneously active login Cells sharing a 64-hex subject_hash:
//   - >= 2 distinct (node_id, cell_id) simultaneously active/schedulable login
//     Cells -> mark all conflicting active accounts unschedulable and log
//     duplicate_subject_fingerprint to ops_error_logs (zero plaintext email).
//   - Migration exemption: disabled/unschedulable/signed_out older slots do not
//     block a single active slot on a new node.
//   - Auto-recovery: once conflict is resolved so only 1 distinct node-active
//     slot remains among conflict-paused accounts, automatically clear the
//     conflict marker and restore schedulability (unless paused on expiry).
func reconcileCellSubjectConflicts(
	ctx context.Context,
	tx *sql.Tx,
	rawHashes []string,
	result *service.ToolGatewaySyncResult,
) ([]int64, error) {
	seen := make(map[string]struct{}, len(rawHashes))
	hashes := make([]string, 0, len(rawHashes))
	for _, raw := range rawHashes {
		h := service.NormalizeCellSubjectHash(raw)
		if h == "" {
			continue
		}
		if _, dup := seen[h]; dup {
			continue
		}
		seen[h] = struct{}{}
		hashes = append(hashes, h)
	}
	if len(hashes) == 0 {
		return nil, nil
	}
	sort.Strings(hashes)

	var touchedIDs []int64
	touchedSet := make(map[int64]struct{})
	markTouched := func(id int64) {
		if _, exists := touchedSet[id]; !exists {
			touchedSet[id] = struct{}{}
			touchedIDs = append(touchedIDs, id)
		}
	}

	now := time.Now().UTC()
	for _, hash := range hashes {
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, subjectHashLockKey(hash)); err != nil {
			return nil, err
		}
		rows, err := tx.QueryContext(ctx, `SELECT
				a.id,
				a.status,
				a.schedulable,
				a.extra,
				(a.auto_pause_on_expired AND a.expires_at IS NOT NULL AND a.expires_at <= now()),
				ARRAY(SELECT g.group_id FROM account_groups g WHERE g.account_id = a.id ORDER BY g.group_id)::text
			FROM accounts a
			WHERE a.deleted_at IS NULL
			  AND `+sqlCellMember+`
			  AND COALESCE(NULLIF(a.extra->>'auth_mode',''), 'login') = 'login'
			  AND LOWER(TRIM(COALESCE(a.extra->>'subject_hash',''))) = $1
			ORDER BY a.id
			FOR UPDATE OF a`, hash)
		if err != nil {
			return nil, err
		}
		var matched []*cellSubjectRow
		for rows.Next() {
			var (
				id             int64
				status         string
				schedulable    bool
				rawExtra       []byte
				pausedOnExpiry bool
				groups         pq.Int64Array
			)
			if err := rows.Scan(&id, &status, &schedulable, &rawExtra, &pausedOnExpiry, &groups); err != nil {
				_ = rows.Close()
				return nil, err
			}
			row, err := decodeCellSubjectRow(id, status, schedulable, pausedOnExpiry, rawExtra, groups)
			if err != nil {
				_ = rows.Close()
				return nil, err
			}
			matched = append(matched, row)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()

		var activeNow []*cellSubjectRow
		for _, r := range matched {
			if r.isSimultaneouslyActive() {
				activeNow = append(activeNow, r)
			}
		}

		if distinctCellSubjectSlots(activeNow) >= 2 {
			conflictAccountIDs := make([]int64, 0, len(activeNow))
			for _, r := range activeNow {
				conflictAccountIDs = append(conflictAccountIDs, r.id)
			}
			for _, r := range activeNow {
				alreadyConflicted := r.duplicateConflict
				patch := map[string]any{
					"duplicate_subject_conflict":        true,
					"duplicate_subject_conflict_reason": service.CellDuplicateSubjectReason,
					"duplicate_subject_conflict_at":     now.Format(time.RFC3339Nano),
				}
				_ = mergeCellProjection(r.id, r.extra, patch, "sub2api", "")
				encoded, err := json.Marshal(r.extra)
				if err != nil {
					return nil, err
				}
				if _, err := tx.ExecContext(ctx, `UPDATE accounts SET schedulable=false, extra=$2::jsonb, updated_at=now() WHERE id=$1`, r.id, string(encoded)); err != nil {
					return nil, err
				}
				if !alreadyConflicted {
					if err := insertDuplicateSubjectOpsLog(ctx, tx, r, hash, conflictAccountIDs, now); err != nil {
						return nil, err
					}
				}
				if err := enqueueSchedulerOutbox(ctx, tx, service.SchedulerOutboxEventAccountChanged, &r.id, nil, buildSchedulerGroupPayload(r.groups)); err != nil {
					return nil, err
				}
				markTouched(r.id)
				if result != nil {
					for i := range result.Items {
						if result.Items[i].AccountID == r.id {
							result.Items[i].Schedulable = false
							result.Items[i].Message = service.CellDuplicateSubjectReason
						}
					}
				}
			}
			continue
		}

		// Fewer than 2 simultaneously active distinct slots: clear stale conflict
		// markers on slots that are no longer node-active, and auto-recover a
		// sole surviving conflict-paused slot once the duplicate is gone.
		for _, r := range matched {
			if r.duplicateConflict && !r.isNodeActive() {
				if err := updateCellClearDuplicateConflict(ctx, tx, r, false); err != nil {
					return nil, err
				}
				markTouched(r.id)
			}
		}

		if len(activeNow) == 1 {
			sole := activeNow[0]
			if sole.duplicateConflict {
				if err := updateCellClearDuplicateConflict(ctx, tx, sole, false); err != nil {
					return nil, err
				}
				markTouched(sole.id)
			}
			continue
		}

		// len(activeNow) == 0: check whether exactly 1 distinct node-active slot
		// remains among accounts that were previously auto-paused by conflict.
		var recoveryCandidates []*cellSubjectRow
		for _, r := range matched {
			if r.duplicateConflict && r.isNodeActive() && !r.pausedOnExpiry {
				recoveryCandidates = append(recoveryCandidates, r)
			}
		}
		if len(recoveryCandidates) > 0 && distinctCellSubjectSlots(recoveryCandidates) == 1 {
			for _, r := range recoveryCandidates {
				if err := updateCellClearDuplicateConflict(ctx, tx, r, true); err != nil {
					return nil, err
				}
				markTouched(r.id)
				if result != nil {
					for i := range result.Items {
						if result.Items[i].AccountID == r.id {
							result.Items[i].Schedulable = true
							if result.Items[i].Message == service.CellDuplicateSubjectReason {
								result.Items[i].Message = ""
							}
						}
					}
				}
			}
		}
	}
	return touchedIDs, nil
}

func updateCellClearDuplicateConflict(ctx context.Context, tx *sql.Tx, r *cellSubjectRow, restoreSchedulable bool) error {
	patch := map[string]any{
		"duplicate_subject_conflict":        nil,
		"duplicate_subject_conflict_reason": nil,
		"duplicate_subject_conflict_at":     nil,
	}
	_ = mergeCellProjection(r.id, r.extra, patch, "sub2api", "")
	encoded, err := json.Marshal(r.extra)
	if err != nil {
		return err
	}
	if restoreSchedulable {
		_, err = tx.ExecContext(ctx, `UPDATE accounts SET schedulable=true, extra=$2::jsonb, updated_at=now() WHERE id=$1`, r.id, string(encoded))
	} else {
		_, err = tx.ExecContext(ctx, `UPDATE accounts SET extra=$2::jsonb, updated_at=now() WHERE id=$1`, r.id, string(encoded))
	}
	if err != nil {
		return err
	}
	return enqueueSchedulerOutbox(ctx, tx, service.SchedulerOutboxEventAccountChanged, &r.id, nil, buildSchedulerGroupPayload(r.groups))
}

func insertDuplicateSubjectOpsLog(ctx context.Context, tx *sql.Tx, r *cellSubjectRow, subjectHash string, conflictIDs []int64, now time.Time) error {
	prefix := subjectHash
	if len(prefix) > 12 {
		prefix = prefix[:12]
	}
	// Never include plaintext email or raw secrets in ops_error_logs.
	payload := map[string]any{
		"reason":                  service.CellDuplicateSubjectReason,
		"account_id":              r.id,
		"node_id":                 service.CellSafeCode(r.nodeID),
		"cell_id":                 service.CellSafeCode(r.cellID),
		"subject_hash_prefix":     prefix,
		"conflict_count":          len(conflictIDs),
		"conflicting_account_ids": conflictIDs,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	entry := &service.OpsInsertErrorLogInput{
		AccountID:    &r.id,
		Platform:     service.PlatformAnthropic,
		ErrorPhase:   "upstream",
		ErrorType:    service.CellDuplicateSubjectReason,
		Severity:     "P1",
		StatusCode:   409,
		ErrorMessage: service.CellDuplicateSubjectReason,
		ErrorBody:    string(body),
		ErrorSource:  "provider",
		ErrorOwner:   "provider",
		CreatedAt:    now,
	}
	_, err = tx.ExecContext(ctx, insertOpsErrorLogSQL, opsInsertErrorLogArgs(entry)...)
	return err
}

// HasActiveDuplicateCellSubject reports whether another distinct (node_id, cell_id)
// login Cell account is simultaneously active/schedulable with the same 64-hex subject_hash.
func (r *accountRepository) HasActiveDuplicateCellSubject(ctx context.Context, excludeAccountID int64, subjectHash, nodeID, cellID string) (bool, error) {
	hash := service.NormalizeCellSubjectHash(subjectHash)
	if hash == "" || r == nil || r.sql == nil {
		return false, nil
	}
	rows, err := r.sql.QueryContext(ctx, `SELECT EXISTS(
		SELECT 1
		FROM accounts a
		WHERE a.deleted_at IS NULL
		  AND a.id <> $1
		  AND `+sqlCellMember+`
		  AND a.status = 'active'
		  AND a.schedulable = true
		  AND COALESCE((a.extra->>'node_schedulable')::boolean, true) = true
		  AND COALESCE(NULLIF(a.extra->>'auth_mode',''), 'login') = 'login'
		  AND COALESCE(NULLIF(a.extra->>'identity_state',''), COALESCE(a.extra->'upstream_health'->>'identity_state','')) <> 'signed_out'
		  AND COALESCE((a.extra->>'non_residential_test_blocked')::boolean, false) = false
		  AND LOWER(TRIM(COALESCE(a.extra->>'subject_hash',''))) = $2
		  AND (COALESCE(a.extra->>'node_id','') <> $3 OR COALESCE(a.extra->>'cell_id','') <> $4)
	)`, excludeAccountID, hash, strings.TrimSpace(nodeID), strings.TrimSpace(cellID))
	if err != nil {
		return false, err
	}
	defer func() { _ = rows.Close() }()
	var exists bool
	if rows.Next() {
		if err := rows.Scan(&exists); err != nil {
			return false, err
		}
	}
	return exists, rows.Err()
}

// ClearCellDuplicateSubjectConflict removes the duplicate_subject_conflict markers
// from an account's extra JSONB after an admin explicitly pauses or re-enables it,
// and publishes a scheduler outbox + snapshot refresh so Redis never retains a stale flag.
func (r *accountRepository) ClearCellDuplicateSubjectConflict(ctx context.Context, accountID int64) error {
	if accountID <= 0 || r == nil || r.sql == nil {
		return nil
	}
	if scoped := r.accountTransactionScope(ctx); scoped != r {
		return scoped.ClearCellDuplicateSubjectConflict(ctx, accountID)
	}
	res, err := r.sql.ExecContext(ctx, `UPDATE accounts
		SET extra = extra - 'duplicate_subject_conflict' - 'duplicate_subject_conflict_reason' - 'duplicate_subject_conflict_at',
		    updated_at = now()
		WHERE id = $1 AND deleted_at IS NULL
		  AND (extra ? 'duplicate_subject_conflict' OR extra ? 'duplicate_subject_conflict_reason' OR extra ? 'duplicate_subject_conflict_at')`, accountID)
	if err != nil {
		return err
	}
	if affected, affErr := res.RowsAffected(); affErr == nil && affected == 0 {
		return nil
	}
	if err := enqueueSchedulerOutbox(ctx, r.sql, service.SchedulerOutboxEventAccountChanged, &accountID, nil, nil); err != nil {
		return err
	}
	r.syncSchedulerAccountSnapshot(ctx, accountID)
	return nil
}
