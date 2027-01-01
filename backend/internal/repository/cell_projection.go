package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

type cellTransition struct {
	AccountID   int64     `json:"account_id"`
	BindingGen  any       `json:"binding_gen"`
	FromState   string    `json:"from_state"`
	ToState     string    `json:"to_state"`
	Reason      string    `json:"reason"`
	OperationID string    `json:"operation_id,omitempty"`
	Actor       string    `json:"actor"`
	At          time.Time `json:"at"`
}

func mergeCellProjection(id int64, extra, patch map[string]any, actor, operationID string) *cellTransition {
	return mergeCellProjectionWithConcurrency(id, extra, 0, patch, actor, operationID)
}

func mergeCellProjectionWithConcurrency(id int64, extra map[string]any, concurrency int, patch map[string]any, actor, operationID string) *cellTransition {
	from, oldReason := service.CellLifecycleStateWithConcurrency(extra, concurrency)
	history, _ := extra["state_transitions"].([]any)
	if len(history) > 0 {
		// A deadline can pass between snapshots. Compare against the last
		// audited model cooldown so its expiry is visible on the next update.
		var lastState, lastReason string
		switch last := history[len(history)-1].(type) {
		case *cellTransition:
			lastState, lastReason = last.ToState, last.Reason
		case map[string]any:
			lastState, _ = last["to_state"].(string)
			lastReason, _ = last["reason"].(string)
		}
		if strings.Contains(lastState, "model_cooldown") {
			from, oldReason = lastState, lastReason
		}
	}
	if actor == "nodeadm" {
		cellgateway.MigrateLegacyStickyExtra(extra)
	}
	for key, value := range patch {
		if value == nil {
			delete(extra, key)
		} else {
			extra[key] = value
		}
	}
	if quota, ok := extra["quota_snapshot"].(map[string]any); ok && quota != nil {
		acc := &service.Account{ID: id, Extra: extra, Concurrency: concurrency}
		if acc.CellStickyOnly(time.Now().UTC(), nil) {
			extra["sticky_only_active"] = true
		} else {
			delete(extra, "sticky_only_active")
		}
	} else {
		delete(extra, "sticky_only_active")
	}
	to, reason := service.CellLifecycleStateWithConcurrency(extra, concurrency)
	if from == to && oldReason == reason {
		return nil
	}
	t := &cellTransition{AccountID: id, BindingGen: extra["account_binding_generation"], FromState: from, ToState: to,
		Reason: reason, OperationID: service.CellSafeCode(operationID), Actor: actor, At: time.Now().UTC()}
	if len(history) >= 20 {
		history = history[len(history)-19:]
	}
	extra["state_transitions"] = append(history, t)
	return t
}

func recordCellTransition(ctx context.Context, tx *sql.Tx, t *cellTransition) error {
	previous := strings.Split(t.FromState, "+")
	alert := false
	for _, state := range strings.Split(t.ToState, "+") {
		switch state {
		case "cooldown", "action_required", "route_auth_failed", "identity_changed", "duplicate_subject", "signed_out", "model_cooldown":
			alert = alert || !slices.Contains(previous, state)
		}
	}
	if !alert {
		return nil
	}
	body, err := json.Marshal(t)
	if err != nil {
		return err
	}
	entry := &service.OpsInsertErrorLogInput{
		RequestID: t.OperationID, AccountID: &t.AccountID, Platform: service.PlatformAnthropic, ErrorPhase: "upstream",
		ErrorType: "api_error", Severity: "P2", StatusCode: 503, ErrorMessage: t.ToState, ErrorBody: string(body),
		ErrorSource: "provider", ErrorOwner: "provider", CreatedAt: t.At,
	}
	_, err = tx.ExecContext(ctx, insertOpsErrorLogSQL, opsInsertErrorLogArgs(entry)...)
	return err
}

// UpdateCellProjection keeps node snapshots and local control actions serialized
// on the same account row. An in-flight response cannot update a rotated Cell.
func (r *accountRepository) UpdateCellProjection(ctx context.Context, expected *service.Account, patch map[string]any, actor, operationID string) error {
	db, ok := r.sql.(*sql.DB)
	if !ok {
		return errors.New("cell projection requires transactional PostgreSQL")
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var raw []byte
	var concurrency int
	var target, origin, token string
	err = tx.QueryRowContext(ctx, `SELECT a.extra,a.concurrency,encode(tool_gateway_target_digest(a.credentials,a.extra),'hex'),
		coalesce(a.credentials->>'control_base_url',''),coalesce(a.credentials->>'node_control_token','')
		FROM accounts a WHERE a.id=$1 AND a.deleted_at IS NULL AND `+sqlCellMember+` FOR NO KEY UPDATE`, expected.ID).
		Scan(&raw, &concurrency, &target, &origin, &token)
	if err != nil {
		return err
	}
	extra := map[string]any{}
	if err = decodeCellExtra(raw, &extra); err != nil {
		return err
	}
	if target != expected.CellTargetFingerprint() || (actor == "admin" &&
		(origin != expected.GetCredential("control_base_url") || token != expected.GetCredential("node_control_token") ||
			!sameCellProjectionVersion(extra, expected.Extra, "account_binding_generation"))) {
		return infraerrors.Conflict("CELL_PROJECTION_CHANGED", "Cell projection changed while the action was in progress")
	}
	if actor == "admin" {
		patch = maps.Clone(patch)
		current := &service.Account{Extra: extra}
		if current.GetExtraString("route_auth_failed_at") != expected.GetExtraString("route_auth_failed_at") {
			delete(patch, "route_auth_failed")
			delete(patch, "route_auth_failed_at")
		}
		dropOlderCellSnapshots(extra, patch, false)
		cellgateway.GuardAdminProjectionPatch(extra, expected.Extra, patch)
		if len(patch) == 0 {
			return nil
		}
	}
	transition := mergeCellProjectionWithConcurrency(expected.ID, extra, concurrency, patch, actor, operationID)
	encoded, err := json.Marshal(extra)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE accounts SET extra=$2::jsonb,updated_at=now() WHERE id=$1`, expected.ID, string(encoded)); err != nil {
		return err
	}
	if transition != nil {
		if err := recordCellTransition(ctx, tx, transition); err != nil {
			return err
		}
	}
	if err := enqueueSchedulerOutbox(ctx, tx, service.SchedulerOutboxEventAccountChanged, &expected.ID, nil, nil); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	r.syncSchedulerAccountSnapshot(ctx, expected.ID)
	if r.redis != nil {
		refreshAccountStickyLatches(ctx, db, r.redis, expected.ID)
	}
	return nil
}

func sameCellProjectionVersion(current, expected map[string]any, key string) bool {
	old, ok := expected[key].(float64)
	if !ok {
		return cellExtraInt(current, key) == 0
	}
	return float64(cellExtraInt(current, key)) == old
}

func dropOlderCellSnapshots(current, patch map[string]any, requireNewer bool) {
	for key, clock := range map[string]string{"upstream_health": "updated_at", "quota_snapshot": "observed_at", "reset_credits": "fetched_at"} {
		incoming, ok := patch[key]
		if !ok || incoming == nil {
			continue
		}
		currentAt := cellSnapshotTime(current[key], clock)
		incomingAt := cellSnapshotTime(incoming, clock)
		if (requireNewer && !incomingAt.After(currentAt)) || (!incomingAt.IsZero() && incomingAt.Before(currentAt)) {
			delete(patch, key)
		}
	}
}

func cellSnapshotTime(value any, key string) time.Time {
	snapshot, _ := value.(map[string]any)
	raw, _ := snapshot[key].(string)
	valueAt, _ := time.Parse(time.RFC3339Nano, raw)
	return valueAt
}
