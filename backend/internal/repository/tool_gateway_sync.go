package repository

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/lib/pq"
	"maps"
	"math/rand/v2"
	"sort"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

const (
	maxSyncAdvisoryAttempts = 4
	maxSyncDeadlockRetries  = 3
)

var syncDeadlockBaseDelays = [maxSyncDeadlockRetries]time.Duration{
	20 * time.Millisecond,
	60 * time.Millisecond,
	150 * time.Millisecond,
}

type syncDeadlockSleepKey struct{}

func syncDeadlockSleepFromContext(ctx context.Context) func(context.Context, time.Duration) error {
	if ctx != nil {
		if fn, ok := ctx.Value(syncDeadlockSleepKey{}).(func(context.Context, time.Duration) error); ok && fn != nil {
			return fn
		}
	}
	return defaultSyncDeadlockSleep
}

func defaultSyncDeadlockSleep(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(delay)
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func syncDeadlockBackoffDelay(retryIdx int) time.Duration {
	if retryIdx < 0 {
		retryIdx = 0
	}
	if retryIdx >= len(syncDeadlockBaseDelays) {
		retryIdx = len(syncDeadlockBaseDelays) - 1
	}
	base := syncDeadlockBaseDelays[retryIdx]
	jitterSpan := base / 4
	if jitterSpan <= 0 {
		return base
	}
	return base + time.Duration(rand.Int64N(int64(jitterSpan)+1))
}

// ApplyToolGatewaySync is a batch transaction. To eliminate PostgreSQL 40P01
// AB-BA deadlocks across concurrent groups sharing a subject_hash or concurrent
// usage_logs foreign-key FOR KEY SHARE checks, it pre-reads existing subject_hash
// values by (node_id OR tool_gateway_sync_origin(base_url)), merges them with
// inbound subject_hash values, acquires pg_advisory_xact_lock in ascending key
// order BEFORE locking groups/accounts with FOR NO KEY UPDATE, and wraps the
// full BeginTx..Commit cycle in bounded 40P01 exponential-backoff retries.
func (r *accountRepository) ApplyToolGatewaySync(parent context.Context, b *service.ToolGatewaySyncInput, cipher service.SecretEncryptor) (*service.ToolGatewaySyncResult, error) {
	db, ok := r.sql.(*sql.DB)
	if !ok {
		return nil, errors.New("sync requires transactional PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()

	cellIDs := make([]string, 0, len(b.Cells))
	knownHashes := make(map[string]struct{}, len(b.Cells)*2)
	for i := range b.Cells {
		if b.Cells[i].CellID != "" {
			cellIDs = append(cellIDs, b.Cells[i].CellID)
		}
		if b.Cells[i].SubjectHash != nil {
			if h := service.NormalizeCellSubjectHash(*b.Cells[i].SubjectHash); h != "" {
				knownHashes[h] = struct{}{}
			}
		}
	}

	sleepFn := syncDeadlockSleepFromContext(ctx)
	var (
		result        *service.ToolGatewaySyncResult
		reconciledIDs []int64
	)
	for deadlockRetry := 0; ; deadlockRetry++ {
		var err error
		result, reconciledIDs, err = applyToolGatewaySyncTx(ctx, db, b, cipher, cellIDs, knownHashes)
		if err == nil {
			break
		}
		if !isPGDeadlockError(err) || deadlockRetry >= maxSyncDeadlockRetries {
			return nil, err
		}
		delay := syncDeadlockBackoffDelay(deadlockRetry)
		if sleepErr := sleepFn(ctx, delay); sleepErr != nil {
			return nil, fmt.Errorf("tool gateway sync deadlock retry canceled after %w: %w", err, sleepErr)
		}
	}

	syncedIDs := make(map[int64]struct{}, len(result.Items)+len(reconciledIDs))
	var stickyIDs []int64
	for _, item := range result.Items {
		if !item.Stale && (item.Action == "created" || item.Action == "updated") {
			syncedIDs[item.AccountID] = struct{}{}
			stickyIDs = append(stickyIDs, item.AccountID)
			r.syncSchedulerAccountSnapshot(ctx, item.AccountID)
		}
	}
	for _, id := range reconciledIDs {
		if _, done := syncedIDs[id]; !done {
			syncedIDs[id] = struct{}{}
			r.syncSchedulerAccountSnapshot(ctx, id)
		}
	}
	if r.redis != nil && len(stickyIDs) > 0 {
		refreshAccountStickyLatches(ctx, db, r.redis, stickyIDs...)
	}
	return result, nil
}

func applyToolGatewaySyncTx(
	ctx context.Context,
	db *sql.DB,
	b *service.ToolGatewaySyncInput,
	cipher service.SecretEncryptor,
	cellIDs []string,
	knownHashes map[string]struct{},
) (*service.ToolGatewaySyncResult, []int64, error) {
	var (
		result        *service.ToolGatewaySyncResult
		reconciledIDs []int64
		committed     bool
	)
	for attempt := 0; attempt < maxSyncAdvisoryAttempts; attempt++ {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return nil, nil, err
		}

		attemptHashes := make(map[string]struct{}, len(knownHashes)+len(cellIDs))
		maps.Copy(attemptHashes, knownHashes)
		if len(cellIDs) > 0 {
			preRows, preErr := tx.QueryContext(ctx, `SELECT DISTINCT LOWER(TRIM(COALESCE(a.extra->>'subject_hash','')))
				FROM accounts a
				WHERE a.deleted_at IS NULL
				  AND `+sqlCellMember+`
				  AND a.extra->>'cell_id' = ANY($1)
				  AND (a.extra->>'node_id' = $2 OR tool_gateway_sync_origin(a.credentials->>'base_url') = tool_gateway_sync_origin($3))`,
				pq.Array(cellIDs), b.NodeID, b.IngressBaseURL)
			if preErr != nil {
				_ = tx.Rollback()
				return nil, nil, preErr
			}
			for preRows.Next() {
				var rawHash string
				if scanErr := preRows.Scan(&rawHash); scanErr != nil {
					_ = preRows.Close()
					_ = tx.Rollback()
					return nil, nil, scanErr
				}
				if h := service.NormalizeCellSubjectHash(rawHash); h != "" {
					attemptHashes[h] = struct{}{}
				}
			}
			if rowsErr := preRows.Err(); rowsErr != nil {
				_ = preRows.Close()
				_ = tx.Rollback()
				return nil, nil, rowsErr
			}
			_ = preRows.Close()
		}

		lockedKeys, err := acquireOrderedSubjectAdvisoryLocks(ctx, tx, attemptHashes)
		if err != nil {
			_ = tx.Rollback()
			return nil, nil, err
		}

		var platform, groupName, groupDesc string
		if err = tx.QueryRowContext(ctx, `SELECT platform, name, coalesce(description,'') FROM groups WHERE id=$1 AND deleted_at IS NULL FOR NO KEY UPDATE`, b.TargetGroupID).Scan(&platform, &groupName, &groupDesc); err != nil {
			_ = tx.Rollback()
			return nil, nil, err
		}
		if platform != service.PlatformAnthropic {
			_ = tx.Rollback()
			return nil, nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_GROUP", "Anthropic group required")
		}
		isProdGroup := service.IsToolGatewayProductionGroup(groupName, groupDesc)
		var mixed bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM account_groups g JOIN accounts a ON a.id=g.account_id WHERE g.group_id=$1 AND a.deleted_at IS NULL AND NOT `+sqlCellMember+`)`, b.TargetGroupID).Scan(&mixed); err != nil {
			_ = tx.Rollback()
			return nil, nil, err
		}
		if mixed {
			_ = tx.Rollback()
			return nil, nil, infraerrors.BadRequest("TOOL_GATEWAY_MIXED_GROUP_FORBIDDEN", "dedicated group required")
		}

		result = &service.ToolGatewaySyncResult{NodeID: b.NodeID, Items: make([]service.ToolGatewaySyncItemResult, len(b.Cells))}
		order := make([]int, len(b.Cells))
		for i := range order {
			order[i] = i
		}
		sort.Slice(order, func(i, j int) bool { return b.Cells[order[i]].CellID < b.Cells[order[j]].CellID })

		var affectedSubjectHashes []string
		cellErr := error(nil)
		for _, i := range order {
			item, hashes, err := applySyncCellWithGroupPolicy(ctx, tx, b, b.Cells[i], cipher, isProdGroup)
			if err != nil {
				cellErr = err
				break
			}
			result.Items[i] = item
			affectedSubjectHashes = append(affectedSubjectHashes, hashes...)
			switch item.Action {
			case "created":
				result.Created++
			case "updated":
				result.Updated++
			default:
				result.Skipped++
			}
		}
		if cellErr != nil {
			_ = tx.Rollback()
			return nil, nil, cellErr
		}

		missingAdvisoryLock := false
		for _, rawHash := range affectedSubjectHashes {
			if h := service.NormalizeCellSubjectHash(rawHash); h != "" {
				if _, held := lockedKeys[subjectHashLockKey(h)]; !held {
					knownHashes[h] = struct{}{}
					missingAdvisoryLock = true
				}
			}
		}
		if missingAdvisoryLock {
			_ = tx.Rollback()
			continue
		}

		reconciledIDs = nil
		if len(affectedSubjectHashes) > 0 {
			reconciledIDs, err = reconcileCellSubjectConflictsWithLocked(ctx, tx, affectedSubjectHashes, lockedKeys, result)
			if err != nil {
				_ = tx.Rollback()
				return nil, nil, err
			}
		}
		if err = tx.Commit(); err != nil {
			_ = tx.Rollback()
			return nil, nil, err
		}
		committed = true
		break
	}
	if !committed {
		return nil, nil, errors.New("ApplyToolGatewaySync exceeded bounded advisory lock retry limit")
	}
	return result, reconciledIDs, nil
}

func applySyncCell(ctx context.Context, tx *sql.Tx, b *service.ToolGatewaySyncInput, c service.ToolGatewaySyncCellInput, cipher service.SecretEncryptor) (service.ToolGatewaySyncItemResult, error) {
	out, _, err := applySyncCellWithGroupPolicy(ctx, tx, b, c, cipher, true)
	return out, err
}

func applySyncCellWithGroupPolicy(ctx context.Context, tx *sql.Tx, b *service.ToolGatewaySyncInput, c service.ToolGatewaySyncCellInput, cipher service.SecretEncryptor, isProdGroup bool) (service.ToolGatewaySyncItemResult, []string, error) {
	out := service.ToolGatewaySyncItemResult{CellID: c.CellID}
	if b.SnapshotOnly {
		c.APIKey = ""
		c.FreshEmptyVolume = false
	}
	c.StickyOnlyEnterPercent, c.StickyOnlyExitPercent = cellgateway.InheritBatchStickyThresholds(
		c.StickyOnlyEnterPercent,
		c.StickyOnlyExitPercent,
		b.StickyOnlyEnterPercent,
		b.StickyOnlyExitPercent,
	)
	conflict := func() error {
		return infraerrors.Conflict("TOOL_GATEWAY_SYNC_CONFLICT", fmt.Sprintf("conflicting Cell identity for %s; reconcile before registration", c.CellID))
	}
	// Look up ONLY the two candidate keys. The second branch includes legacy manual Cells.
	var reserved bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM accounts a WHERE a.deleted_at IS NULL AND a.extra->>'node_id'=$1 AND a.extra->>'cell_id'=$2 AND NOT `+sqlCellMember+`)`, b.NodeID, c.CellID).Scan(&reserved); err != nil {
		return out, nil, err
	}
	if reserved {
		return out, nil, conflict()
	}
	rows, err := tx.QueryContext(ctx, `SELECT a.id,a.name,coalesce(a.extra->>'node_id',''),coalesce(a.credentials->>'base_url',''),tool_gateway_sync_origin(a.credentials->>'base_url')=tool_gateway_sync_origin($3),a.schedulable,a.extra,ARRAY(SELECT old.group_id FROM account_groups old JOIN groups og ON og.id=old.group_id AND og.deleted_at IS NULL WHERE old.account_id=a.id ORDER BY old.group_id)::text,coalesce(a.credentials->>'cell_target_digest',''),a.credentials ? 'cell_key_ciphertext',a.credentials ? 'intercept_warmup_requests',coalesce(a.credentials->>'cell_key_sha256',encode(sha256(convert_to(a.credentials->>'api_key','UTF8')),'hex'),''),
		(a.auto_pause_on_expired AND a.expires_at IS NOT NULL AND a.expires_at <= now())
		FROM accounts a WHERE a.deleted_at IS NULL AND `+sqlCellMember+` AND a.extra->>'cell_id'=$1 AND (a.extra->>'node_id'=$2 OR tool_gateway_sync_origin(a.credentials->>'base_url')=tool_gateway_sync_origin($3)) ORDER BY a.id FOR NO KEY UPDATE OF a`, c.CellID, b.NodeID, b.IngressBaseURL)
	if err != nil {
		return out, nil, err
	}
	var node, origin, digest string
	var oldGroups pq.Int64Array
	var sealed, hasInterceptWarmupKey, sameOrigin, adminSchedulable, pausedOnExpiry bool
	var rawExtra []byte
	matches := 0
	for rows.Next() {
		matches++
		if err = rows.Scan(&out.AccountID, &out.Name, &node, &origin, &sameOrigin, &adminSchedulable, &rawExtra, &oldGroups, &digest, &sealed, &hasInterceptWarmupKey, &out.KeySHA256, &pausedOnExpiry); err != nil {
			_ = rows.Close()
			return out, nil, err
		}
	}
	if err = rows.Err(); err != nil {
		_ = rows.Close()
		return out, nil, err
	}
	_ = rows.Close()
	if matches > 1 || matches == 1 && ((node != "" && node != b.NodeID) || !sameOrigin) {
		return out, nil, conflict()
	}
	if c.APIKey == "" && (matches == 0 || node == "") {
		out.AccountID = 0
		out.KeySHA256 = ""
		out.Action = "skipped_unregistered"
		return out, nil, nil
	}
	bindTargetGroup := c.APIKey != "" && (matches == 0 || (node == "" && len(oldGroups) == 0))
	var effectiveGroups []int64
	if bindTargetGroup {
		effectiveGroups = []int64{b.TargetGroupID}
	} else {
		effectiveGroups = append([]int64(nil), oldGroups...)
	}
	extra := map[string]any{}
	if matches > 0 {
		if err := decodeCellExtra(rawExtra, &extra); err != nil {
			return out, nil, err
		}
	}
	current := &service.Account{Extra: extra}
	oldSubjectHash := current.CellSubjectHash()
	_, hasNodeSchedulable := extra["node_schedulable"]
	legacyReason := current.GetExtraString("sync_reason")
	legacyNodePause := matches > 0 && !adminSchedulable && !hasNodeSchedulable &&
		legacyReason != "" && legacyReason != "ready" && !pausedOnExpiry
	if legacyNodePause {
		extra["node_schedulable"] = false
		adminSchedulable = true
	}
	out.Schedulable = (matches == 0 || adminSchedulable) && current.CellNodeSchedulable()
	if staleCellSync(extra, c) {
		out.Stale = true
		out.Action = "skipped_stale"
		// Nodeadm schema 1 verifies the acknowledgement against the legacy
		// field it sent and only recognizes "updated" for existing records.
		if c.Schedulable != nil {
			out.Action = "updated"
			out.Schedulable = *c.Schedulable
		}
		return out, nil, nil
	}
	out.GroupIDs = effectiveGroups
	patch := c.Projection()
	forcedSched, hasForcedSched := patch["node_schedulable"].(bool)
	if hasForcedSched {
		out.Schedulable = (matches == 0 || adminSchedulable) && forcedSched
	}
	if c.Schedulable != nil && (!hasForcedSched || forcedSched) {
		out.Schedulable = *c.Schedulable
	}
	cred := map[string]any{}
	clearControl := !b.SnapshotOnly && (b.ControlBaseURL == "" || b.NodeControlToken == "")
	if b.ControlBaseURL != "" && b.NodeControlToken != "" {
		cred["control_base_url"] = b.ControlBaseURL
		cred["node_control_token"] = b.NodeControlToken
	}
	var targetDigestBytes []byte
	if c.APIKey != "" {
		if cipher == nil {
			return out, nil, errors.New("missing Cell credential encryption")
		}
		if matches == 0 {
			origin = b.IngressBaseURL
		}
		target := service.CellTargetDigest(origin, c.CellID, c.APIKey)
		targetDigestBytes, _ = hex.DecodeString(target)
		ksum := sha256.Sum256([]byte(c.APIKey))
		verifiedKeyHash := hex.EncodeToString(ksum[:])
		keyChanged := out.KeySHA256 != verifiedKeyHash
		if !sealed || target != digest || keyChanged {
			encrypted, e := cipher.Encrypt(c.APIKey)
			if e != nil {
				return out, nil, errors.New("could not seal Cell credential")
			}
			out.KeySHA256 = verifiedKeyHash
			maps.Copy(cred, map[string]any{"cell_key_sha256": verifiedKeyHash, "base_url": origin, "cell_key_ciphertext": encrypted, "cell_target_digest": target})
			out.CredentialUpdated = true
			if keyChanged {
				patch["route_auth_failed"] = false
				patch["route_auth_failed_at"] = nil
			}
		}
		maps.Copy(patch, map[string]any{"node_id": b.NodeID, "cell_id": c.CellID, "tool_gateway_mode": true})
	}
	if c.MaxScopes > 0 {
		patch["max_scopes"] = c.MaxScopes
	}
	if c.MaxMainSessions > 0 {
		patch["max_main_sessions"] = c.MaxMainSessions
	} else if c.MaxScopes > 0 || (!b.SnapshotOnly && c.APIKey != "") {
		delete(extra, "max_main_sessions")
	}
	configGen := cellExtraInt(extra, "config_generation")
	if c.ConfigGeneration > configGen {
		for _, key := range []string{cellgateway.EgressFingerprintExtraKey, cellgateway.EgressCorrelationExtraKey} {
			if _, present := patch[key]; !present {
				patch[key] = nil
			}
		}
	}
	binding := cellExtraInt(extra, "account_binding_generation")
	if c.AccountBindingGeneration > binding {
		for _, key := range []string{"quota_snapshot", "reset_credits", "upstream_health", "subject_hash", "subscription_type", "subscription_tier", "login_expires_at", "login_expires_supported", "identity_state", cellgateway.EgressFingerprintExtraKey, cellgateway.EgressCorrelationExtraKey} {
			if _, present := patch[key]; !present {
				patch[key] = nil
			}
		}
	} else {
		if c.AccountBindingGeneration < binding {
			for _, key := range []string{"account_binding_generation", "auth_mode", "quota_snapshot", "reset_credits", "upstream_health", "subject_hash", "subscription_type", "subscription_tier", "login_expires_at", "login_expires_supported", "identity_state", cellgateway.EgressFingerprintExtraKey, cellgateway.EgressCorrelationExtraKey} {
				delete(patch, key)
			}
		}
		hadQuotaSnap := patch["quota_snapshot"] != nil
		dropOlderCellSnapshots(extra, patch, false)
		if hadQuotaSnap && patch["quota_snapshot"] == nil && (c.SubscriptionTier == nil || cellgateway.NormalizeCellSubscriptionTier(*c.SubscriptionTier) == "") {
			delete(patch, cellgateway.SubscriptionTierExtraKey)
		}
	}
	// Reject non_residential_test login Cells in production groups (RC-05):
	// persist non_residential_test in extra, force unschedulable with clear
	// reason code, and never auto-admit into production groups.
	effNonResTest, _ := extra["non_residential_test"].(bool)
	if v, ok := patch["non_residential_test"].(bool); ok {
		effNonResTest = v
	}
	effAuthMode := current.GetExtraString("auth_mode")
	if v, ok := patch["auth_mode"].(string); ok {
		effAuthMode = v
	}
	if strings.EqualFold(strings.TrimSpace(effAuthMode), "login") && (matches == 0 || !hasInterceptWarmupKey) {
		cred["intercept_warmup_requests"] = true
	}
	blockedNonResProd := false
	if effNonResTest && effAuthMode != "env" {
		if bindTargetGroup || (len(effectiveGroups) == 1 && effectiveGroups[0] == b.TargetGroupID) {
			blockedNonResProd = isProdGroup
		} else if len(effectiveGroups) > 0 {
			gRows, gErr := tx.QueryContext(ctx, `SELECT g.name, COALESCE(g.description, '')
				FROM groups g
				JOIN account_groups ag ON ag.group_id = g.id
				WHERE ag.account_id = $1 AND g.deleted_at IS NULL`, out.AccountID)
			if gErr != nil {
				return out, nil, gErr
			}
			for gRows.Next() {
				var gName, gDesc string
				if scanErr := gRows.Scan(&gName, &gDesc); scanErr != nil {
					_ = gRows.Close()
					return out, nil, scanErr
				}
				if service.IsToolGatewayProductionGroup(gName, gDesc) {
					blockedNonResProd = true
					break
				}
			}
			if rowsErr := gRows.Err(); rowsErr != nil {
				_ = gRows.Close()
				return out, nil, rowsErr
			}
			_ = gRows.Close()
		}
	}
	if blockedNonResProd {
		patch["non_residential_test_blocked"] = true
		patch["node_reason"] = service.CellNonResidentialTestProdReason
		patch["sync_reason"] = service.CellNonResidentialTestProdReason
		adminSchedulable = false
		out.Schedulable = false
		out.Message = service.CellNonResidentialTestProdReason
	} else if current.CellNonResidentialTestBlocked() {
		patch["non_residential_test_blocked"] = nil
	}
	// If a previously conflict-paused Cell rebounds to a different subject_hash
	// (or drops its subject_hash), clear its old conflict flag cleanly.
	effSubjectHash := oldSubjectHash
	if rawSubj, exists := patch["subject_hash"]; exists {
		if rawSubj == nil {
			effSubjectHash = ""
		} else if s, ok := rawSubj.(string); ok {
			effSubjectHash = service.NormalizeCellSubjectHash(s)
		}
	}
	if current.CellDuplicateSubjectConflict() && oldSubjectHash != effSubjectHash {
		patch["duplicate_subject_conflict"] = nil
		patch["duplicate_subject_conflict_reason"] = nil
		patch["duplicate_subject_conflict_at"] = nil
		if !pausedOnExpiry && !blockedNonResProd {
			adminSchedulable = true
		}
	}
	credJSON, _ := json.Marshal(cred)
	effConcurrency := cellgateway.EffectiveSyncedCellConcurrency(c.Concurrency, c.MaxScopes, c.MaxMainSessions)
	projConcurrency := effConcurrency
	if projConcurrency <= 0 && matches > 0 && (patch["quota_snapshot"] != nil || extra["quota_snapshot"] != nil) &&
		cellgateway.ExtraInt64(extra, "max_main_sessions") <= 0 &&
		strings.EqualFold(strings.TrimSpace(effAuthMode), "login") {
		_ = tx.QueryRowContext(ctx, `SELECT concurrency FROM accounts WHERE id=$1`, out.AccountID).Scan(&projConcurrency)
	}
	transition := mergeCellProjectionWithConcurrency(out.AccountID, extra, projConcurrency, patch, "nodeadm", c.OperationID)
	extraJSON, err := json.Marshal(extra)
	if err != nil {
		return out, nil, err
	}
	if matches == 0 {
		out.Action = "created"
		out.Name = c.Name
		var initialNotes *string
		if c.Note != nil {
			if sanitized := cellgateway.SanitizeCellNote(*c.Note); sanitized != "" {
				initialNotes = &sanitized
			}
		}
		switch {
		case blockedNonResProd && initialNotes != nil:
			err = tx.QueryRowContext(ctx, `INSERT INTO accounts(name,notes,platform,type,status,credentials,extra,concurrency,schedulable)
				VALUES ($1,$2,'anthropic','apikey','active',$3::jsonb,$4::jsonb,$5,false) RETURNING id`,
				out.Name, *initialNotes, string(credJSON), string(extraJSON), max(1, effConcurrency)).Scan(&out.AccountID)
		case blockedNonResProd:
			err = tx.QueryRowContext(ctx, `INSERT INTO accounts(name,platform,type,status,credentials,extra,concurrency,schedulable)
				VALUES ($1,'anthropic','apikey','active',$2::jsonb,$3::jsonb,$4,false) RETURNING id`,
				out.Name, string(credJSON), string(extraJSON), max(1, effConcurrency)).Scan(&out.AccountID)
		case initialNotes != nil:
			err = tx.QueryRowContext(ctx, `INSERT INTO accounts(name,notes,platform,type,status,credentials,extra,concurrency)
				VALUES ($1,$2,'anthropic','apikey','active',$3::jsonb,$4::jsonb,$5) RETURNING id`,
				out.Name, *initialNotes, string(credJSON), string(extraJSON), max(1, effConcurrency)).Scan(&out.AccountID)
		default:
			err = tx.QueryRowContext(ctx, `INSERT INTO accounts(name,platform,type,status,credentials,extra,concurrency)
				VALUES ($1,'anthropic','apikey','active',$2::jsonb,$3::jsonb,$4) RETURNING id`,
				out.Name, string(credJSON), string(extraJSON), max(1, effConcurrency)).Scan(&out.AccountID)
		}
	} else {
		out.Action = "updated"
		if c.APIKey != "" {
			out.Name = c.Name
		}
		_, err = tx.ExecContext(ctx, `UPDATE accounts SET name=$2,
			credentials=(CASE WHEN $5 THEN credentials-'api_key' ELSE credentials END
				- CASE WHEN $8 THEN ARRAY['control_base_url','node_control_token'] ELSE ARRAY[]::text[] END) || $3::jsonb,
			extra=$4::jsonb,concurrency=CASE WHEN $6::int>0 THEN $6 ELSE concurrency END,
			schedulable=$7,updated_at=now()
			WHERE id=$1`, out.AccountID, out.Name, string(credJSON), string(extraJSON), out.CredentialUpdated, effConcurrency, adminSchedulable, clearControl)
	}
	if err == nil && bindTargetGroup {
		_, err = tx.ExecContext(ctx, `INSERT INTO account_groups(account_id,group_id) VALUES($1,$2) ON CONFLICT DO NOTHING`, out.AccountID, b.TargetGroupID)
	}
	if err == nil && !blockedNonResProd && matches == 0 && !b.SnapshotOnly && c.APIKey != "" && c.FreshEmptyVolume && len(targetDigestBytes) == 32 {
		var res sql.Result
		res, err = tx.ExecContext(ctx, `INSERT INTO tool_gateway_cell_admissions(account_id, target_digest) VALUES ($1, $2) ON CONFLICT DO NOTHING`, out.AccountID, targetDigestBytes)
		if err == nil {
			if affected, affErr := res.RowsAffected(); affErr == nil && affected > 0 {
				out.Admitted = true
			}
		}
	}
	if err == nil && transition != nil {
		transition.AccountID = out.AccountID
		if matches == 0 {
			// The database only allocates the ID after the initial insert.
			extraJSON, err = json.Marshal(extra)
			if err == nil {
				_, err = tx.ExecContext(ctx, `UPDATE accounts SET extra=$2::jsonb WHERE id=$1`, out.AccountID, string(extraJSON))
			}
		}
		if err == nil {
			err = recordCellTransition(ctx, tx, transition)
		}
	}
	if err != nil {
		var pg interface{ SQLState() string }
		if errors.As(err, &pg) && pg.SQLState() == "23505" {
			return out, nil, conflict()
		}
		return out, nil, err
	}
	err = enqueueSchedulerOutbox(ctx, tx, service.SchedulerOutboxEventAccountChanged, &out.AccountID, nil, buildSchedulerGroupPayload(effectiveGroups))
	var hashes []string
	if oldSubjectHash != "" {
		hashes = append(hashes, oldSubjectHash)
	}
	if effSubjectHash != "" && effSubjectHash != oldSubjectHash {
		hashes = append(hashes, effSubjectHash)
	}
	return out, hashes, err
}

func decodeCellExtra(raw []byte, into *map[string]any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	return decoder.Decode(into)
}

func cellExtraInt(extra map[string]any, key string) int64 {
	value, _ := extra[key].(json.Number)
	n, _ := value.Int64()
	return n
}

func staleCellSync(extra map[string]any, c service.ToolGatewaySyncCellInput) bool {
	// A generation-less legacy heartbeat can report readiness, but cannot
	// update identity or observations tied to a newer account binding.
	hasBindingSnapshot := c.AuthMode != nil || c.SubscriptionType != nil || c.SubscriptionTier != nil || c.LoginExpiresAt != nil ||
		c.LoginExpiresSupported != nil || c.SubjectHash != nil || c.IdentityState != nil ||
		c.UpstreamHealth != nil || c.QuotaSnapshot != nil || c.ResetCredits != nil || c.ResetCreditsSummary != nil
	enabled, reason := c.NodeSchedulable, c.Reason
	if enabled == nil {
		enabled = c.Schedulable
	}
	if c.NodeReason != nil {
		reason = *c.NodeReason
	}
	stop := enabled != nil && !*enabled && (reason == "decommissioned" || reason == "retired" || c.AccountBindingGeneration == 0 && !hasBindingSnapshot)
	return (c.ConfigGeneration > 0 && c.ConfigGeneration < cellExtraInt(extra, "config_generation")) ||
		(!stop && (c.AccountBindingGeneration != 0 || hasBindingSnapshot) && c.AccountBindingGeneration < cellExtraInt(extra, "account_binding_generation")) ||
		((!stop || c.Revision != 0) && cellExtraInt(extra, "revision") > 0 && c.Revision <= cellExtraInt(extra, "revision"))
}
