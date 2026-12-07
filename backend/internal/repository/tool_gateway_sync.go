package repository

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"github.com/lib/pq"
	"sort"

	"time"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

// ApplyToolGatewaySync is a batch transaction. The group row lock serializes
// imports into a group, the identity indexes arbitrate competing inserts from
// other groups/processes, and row locks serialize updates. No network I/O here.
func (r *accountRepository) ApplyToolGatewaySync(parent context.Context, b *service.ToolGatewaySyncInput, cipher service.SecretEncryptor) (*service.ToolGatewaySyncResult, error) {
	db, ok := r.sql.(*sql.DB)
	if !ok {
		return nil, errors.New("sync requires transactional PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var platform string
	if err = tx.QueryRowContext(ctx, `SELECT platform FROM groups WHERE id=$1 AND deleted_at IS NULL FOR UPDATE`, b.TargetGroupID).Scan(&platform); err != nil {
		return nil, err
	}
	if platform != service.PlatformAnthropic {
		return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_GROUP", "Anthropic group required")
	}
	var mixed bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM account_groups g JOIN accounts a ON a.id=g.account_id WHERE g.group_id=$1 AND a.deleted_at IS NULL AND NOT `+sqlCellMember+`)`, b.TargetGroupID).Scan(&mixed); err != nil {
		return nil, err
	}
	if mixed {
		return nil, infraerrors.BadRequest("TOOL_GATEWAY_MIXED_GROUP_FORBIDDEN", "dedicated group required")
	}
	result := &service.ToolGatewaySyncResult{NodeID: b.NodeID, Items: make([]service.ToolGatewaySyncItemResult, len(b.Cells))}
	order := make([]int, len(b.Cells))
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(i, j int) bool { return b.Cells[order[i]].CellID < b.Cells[order[j]].CellID })
	for _, i := range order {
		item, err := applySyncCell(ctx, tx, b, b.Cells[i], cipher)
		if err != nil {
			return nil, err
		}
		result.Items[i] = item
		switch item.Action {
		case "created":
			result.Created++
		case "updated":
			result.Updated++
		default:
			result.Skipped++
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	for _, item := range result.Items {
		if item.AccountID > 0 {
			r.syncSchedulerAccountSnapshot(ctx, item.AccountID)
		}
	}
	return result, nil
}

func applySyncCell(ctx context.Context, tx *sql.Tx, b *service.ToolGatewaySyncInput, c service.ToolGatewaySyncCellInput, cipher service.SecretEncryptor) (service.ToolGatewaySyncItemResult, error) {
	out := service.ToolGatewaySyncItemResult{CellID: c.CellID}
	conflict := func() error {
		return infraerrors.Conflict("TOOL_GATEWAY_SYNC_CONFLICT", "conflicting Cell identity or group; reconcile before registration")
	}
	// Look up ONLY the two candidate keys. The second branch includes legacy manual Cells.
	var reserved bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM accounts a WHERE a.deleted_at IS NULL AND a.extra->>'node_id'=$1 AND a.extra->>'cell_id'=$2 AND NOT `+sqlCellMember+`)`, b.NodeID, c.CellID).Scan(&reserved); err != nil {
		return out, err
	}
	if reserved {
		return out, conflict()
	}
	rows, err := tx.QueryContext(ctx, `SELECT a.id,a.name,coalesce(a.extra->>'node_id',''),coalesce(a.credentials->>'base_url',''),tool_gateway_sync_origin(a.credentials->>'base_url')=tool_gateway_sync_origin($4),a.schedulable,ARRAY(SELECT old.group_id FROM account_groups old WHERE old.account_id=a.id ORDER BY old.group_id)::text,coalesce(a.credentials->>'cell_target_digest',''),a.credentials ? 'cell_key_ciphertext',coalesce(a.credentials->>'cell_key_sha256',encode(sha256(convert_to(a.credentials->>'api_key','UTF8')),'hex'),''),EXISTS(SELECT 1 FROM account_groups g WHERE g.account_id=a.id AND g.group_id=$3) FROM accounts a WHERE a.deleted_at IS NULL AND `+sqlCellMember+` AND a.extra->>'cell_id'=$1 AND (a.extra->>'node_id'=$2 OR tool_gateway_sync_origin(a.credentials->>'base_url')=tool_gateway_sync_origin($4)) ORDER BY a.id FOR UPDATE OF a`, c.CellID, b.NodeID, b.TargetGroupID, b.IngressBaseURL)
	if err != nil {
		return out, err
	}
	var node, origin, digest string
	var oldGroups pq.Int64Array
	var sealed, member, sameOrigin bool
	matches := 0
	for rows.Next() {
		matches++
		if err = rows.Scan(&out.AccountID, &out.Name, &node, &origin, &sameOrigin, &out.Schedulable, &oldGroups, &digest, &sealed, &out.KeySHA256, &member); err != nil {
			rows.Close()
			return out, err
		}
	}
	if err = rows.Err(); err != nil {
		rows.Close()
		return out, err
	}
	rows.Close()
	if matches > 1 || matches == 1 && ((node != "" && node != b.NodeID) || !sameOrigin) {
		return out, conflict()
	}
	if c.Schedulable != nil {
		out.Schedulable = *c.Schedulable
	}
	if c.APIKey == "" && (matches == 0 || node == "") {
		out.AccountID = 0
		out.Schedulable = false
		out.KeySHA256 = ""
		out.Action = "skipped_unregistered"
		return out, nil
	}
	if c.APIKey == "" && !member {
		return out, conflict()
	}
	if c.APIKey == "" { // Never project or re-save credentials for a notification.
		_, err = tx.ExecContext(ctx, `UPDATE accounts SET schedulable=$2, extra=
			(CASE WHEN $4::int>0 THEN extra-'max_main_sessions' ELSE extra END)-'sync_reason'
			|| CASE WHEN $3::text='' THEN '{}'::jsonb ELSE jsonb_build_object('sync_reason',$3::text) END
			|| CASE WHEN $4::int>0 THEN jsonb_build_object('max_scopes',$4::int) ELSE '{}'::jsonb END
			|| CASE WHEN $5::int>0 THEN jsonb_build_object('max_main_sessions',$5::int) ELSE '{}'::jsonb END,
			updated_at=now() WHERE id=$1`, out.AccountID, out.Schedulable, c.Reason, c.MaxScopes, c.MaxMainSessions)
		out.Action = "updated"
	} else {
		if cipher == nil {
			return out, errors.New("missing Cell credential encryption")
		}
		if matches == 0 {
			origin = b.IngressBaseURL
		}
		target := service.CellTargetDigest(origin, c.CellID, c.APIKey)
		ksum := sha256.Sum256([]byte(c.APIKey))
		verifiedKeyHash := hex.EncodeToString(ksum[:])
		cred := map[string]any{}
		if !sealed || target != digest || out.KeySHA256 != verifiedKeyHash {
			encrypted, e := cipher.Encrypt(c.APIKey)
			if e != nil {
				return out, errors.New("could not seal Cell credential")
			}
			out.KeySHA256 = verifiedKeyHash
			cred = map[string]any{"cell_key_sha256": verifiedKeyHash, "base_url": origin, "cell_key_ciphertext": encrypted, "cell_target_digest": target}
			out.CredentialUpdated = true
		}
		credJSON, _ := json.Marshal(cred)
		extra := map[string]any{"node_id": b.NodeID, "cell_id": c.CellID, "tool_gateway_mode": true}
		if c.MaxScopes > 0 {
			extra["max_scopes"] = c.MaxScopes
		}
		if c.MaxMainSessions > 0 {
			extra["max_main_sessions"] = c.MaxMainSessions
		}
		if c.Reason != "" {
			extra["sync_reason"] = c.Reason
		}
		extraJSON, _ := json.Marshal(extra)
		if matches == 0 {
			out.Action = "created"
			out.Name = c.Name
			err = tx.QueryRowContext(ctx, `INSERT INTO accounts(name,platform,type,status,credentials,extra,concurrency,schedulable) VALUES ($1,'anthropic','apikey','active',$2::jsonb,$3::jsonb,$4,$5) RETURNING id`, out.Name, string(credJSON), string(extraJSON), max(1, c.Concurrency), out.Schedulable).Scan(&out.AccountID)
		} else {
			out.Action = "updated"
			if c.Name != "" {
				out.Name = c.Name
			}
			_, err = tx.ExecContext(ctx, `UPDATE accounts SET name=$2,credentials=CASE WHEN $3::jsonb='{}'::jsonb THEN credentials ELSE (credentials-'api_key') || $3::jsonb END,extra=(extra-'sync_reason'-'max_main_sessions')||$4::jsonb,concurrency=CASE WHEN $5::int>0 THEN $5 ELSE concurrency END,schedulable=$6,updated_at=now() WHERE id=$1`, out.AccountID, out.Name, string(credJSON), string(extraJSON), c.Concurrency, out.Schedulable)
		}
		if err == nil {
			_, err = tx.ExecContext(ctx, `DELETE FROM account_groups WHERE account_id=$1 AND group_id<>$2`, out.AccountID, b.TargetGroupID)
		}
		if err == nil {
			_, err = tx.ExecContext(ctx, `INSERT INTO account_groups(account_id,group_id) VALUES($1,$2) ON CONFLICT DO NOTHING`, out.AccountID, b.TargetGroupID)
		}
	}
	if err != nil {
		var pg interface{ SQLState() string }
		if errors.As(err, &pg) && pg.SQLState() == "23505" {
			return out, conflict()
		}
		return out, err
	}
	err = enqueueSchedulerOutbox(ctx, tx, service.SchedulerOutboxEventAccountChanged, &out.AccountID, nil, buildSchedulerGroupPayload(append(oldGroups, b.TargetGroupID)))
	return out, err
}
