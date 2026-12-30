package repository

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
)

// ResolveCarryoverAttribution traces a session_id + (group_ids, account_id) back
// to its authoritative active (user, api_key, group, subscription, account)
// billing owner using:
//  1. tool_gateway_session_owners PRIMARY KEY (session_digest)
//  2. tool_gateway_session_bindings across ALL groups for session_id atomically
//     (preventing moved-Cell binding-fence bypass, cross-group NULL misattribution,
//     and multi-binding ambiguity)
//  3. usage_logs composite index idx_usage_logs_account_created_at (account_id, created_at)
//
// Zero-token historical usage_logs rows are intentionally INCLUDED because a
// session's first hop may carry 0 billable tokens while already recording the
// real api_key_id and subscription_id.
func (r *usageLogRepository) ResolveCarryoverAttribution(
	ctx context.Context,
	groupIDs []int64,
	accountID int64,
	sessionID string,
	observedAt time.Time,
) (*service.ToolGatewayCarryoverAttribution, error) {
	if r == nil || r.sql == nil || accountID <= 0 {
		return nil, service.ErrCarryoverAttributionNotFound
	}
	sess := strings.TrimSpace(sessionID)
	if sess == "" {
		return nil, service.ErrCarryoverAttributionNotFound
	}

	candidateGroups := service.CarryoverCandidateGroupIDs(groupIDs)

	// 1. Authoritative permanent session owner check (PK lookup).
	digest := sha256.Sum256([]byte(sess))
	var ownerUserID int64
	err := r.queryOneRow(
		ctx,
		`SELECT user_id FROM tool_gateway_session_owners WHERE session_digest = $1`,
		[]any{digest[:]},
		&ownerUserID,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, service.ErrCarryoverAttributionNotFound
	}
	if err != nil {
		return nil, err
	}

	// 2. Active session binding check across ALL groups for session_id so moving a
	// Cell to another group cannot bypass an active binding fence in its prior group
	// or misattribute a NULL-group usage row to the Cell's new group.
	bindRows, bindErr := r.sql.QueryContext(
		ctx,
		`SELECT group_id, user_id, account_id, created_at
		 FROM tool_gateway_session_bindings
		 WHERE session_id = $1
		 ORDER BY created_at DESC, group_id ASC`,
		sess,
	)
	if bindErr != nil {
		return nil, bindErr
	}
	type bindingRow struct {
		groupID   int64
		createdAt time.Time
	}
	var (
		matchedBindings  []bindingRow
		otherAccountRows int
	)
	for bindRows.Next() {
		var (
			bGroupID   int64
			bUserID    int64
			bAccountID int64
			bCreatedAt time.Time
		)
		if scanErr := bindRows.Scan(&bGroupID, &bUserID, &bAccountID, &bCreatedAt); scanErr != nil {
			_ = bindRows.Close()
			return nil, scanErr
		}
		if bUserID != ownerUserID {
			_ = bindRows.Close()
			return nil, service.ErrCarryoverAttributionNotFound
		}
		if bAccountID == accountID {
			matchedBindings = append(matchedBindings, bindingRow{groupID: bGroupID, createdAt: bCreatedAt})
		} else {
			otherAccountRows++
		}
	}
	if rowsErr := bindRows.Err(); rowsErr != nil {
		_ = bindRows.Close()
		return nil, rowsErr
	}
	_ = bindRows.Close()

	var (
		lowerBound          time.Time
		matchedGroupIDs     = []int64{}
		matchedLowerBounds  = []time.Time{}
		allowNullGroupMatch bool
		fallbackGroupID     int64
	)
	switch {
	case len(matchedBindings) == 1 && otherAccountRows == 0:
		// Single unambiguous active binding on this Cell: allow both explicit and
		// legacy NULL-group usage_logs rows, anchored to this binding's window.
		g := matchedBindings[0].groupID
		boundLower := matchedBindings[0].createdAt.UTC().Add(-10 * time.Minute)
		matchedGroupIDs = []int64{g}
		matchedLowerBounds = []time.Time{boundLower}
		allowNullGroupMatch = true
		fallbackGroupID = g
		lowerBound = boundLower
	case len(matchedBindings) >= 1:
		// Multiple active bindings exist for this session (either across multiple
		// groups on this Cell or mixed with another Cell in another group). Require
		// ul.group_id to match one of this Cell's bound groups and enforce each
		// bound group's own created_at window (fail closed on ambiguous NULL-group rows).
		matchedGroupIDs = make([]int64, 0, len(matchedBindings))
		matchedLowerBounds = make([]time.Time, 0, len(matchedBindings))
		for _, b := range matchedBindings {
			boundLower := b.createdAt.UTC().Add(-10 * time.Minute)
			matchedGroupIDs = append(matchedGroupIDs, b.groupID)
			matchedLowerBounds = append(matchedLowerBounds, boundLower)
			if lowerBound.IsZero() || boundLower.Before(lowerBound) {
				lowerBound = boundLower
			}
		}
		allowNullGroupMatch = false
		fallbackGroupID = 0
	case otherAccountRows > 0:
		// Active binding(s) exist for this session but none belong to accountID -> fail closed.
		return nil, service.ErrCarryoverAttributionNotFound
	default:
		// No active binding row (expired/pruned >30d): fall back to 35d usage_logs.
		anchor := observedAt.UTC()
		if anchor.IsZero() {
			anchor = time.Now().UTC()
		}
		lowerBound = anchor.Add(-35 * 24 * time.Hour)
		allowNullGroupMatch = true
		if len(candidateGroups) == 1 {
			fallbackGroupID = candidateGroups[0]
		}
	}

	// 3. Index-friendly lookup on idx_usage_logs_account_created_at(account_id, created_at).
	// Explicitly does NOT filter out 0-token or 0-cost rows.
	var (
		apiKeyID       int64
		logGroupID     sql.NullInt64
		subscriptionID sql.NullInt64
		billingType    int8
		accountRate    float64
		accountType    string
		groupRate      float64
	)
	err = r.queryOneRow(
		ctx,
		`SELECT ul.api_key_id, ul.group_id, ul.subscription_id, ul.billing_type,
		        COALESCE(ul.account_rate_multiplier, 1.0),
		        a.type,
		        COALESCE(g.rate_multiplier, 1.0)
		 FROM usage_logs ul
		 JOIN users u ON u.id = ul.user_id AND u.deleted_at IS NULL
		 JOIN api_keys ak ON ak.id = ul.api_key_id AND ak.deleted_at IS NULL
		 JOIN accounts a ON a.id = ul.account_id AND a.deleted_at IS NULL
		 LEFT JOIN groups g ON g.id = COALESCE(ul.group_id, NULLIF($4::bigint, 0))
		 WHERE ul.account_id = $1
		   AND ul.created_at >= $2
		   AND ul.session_id = $3
		   AND ul.user_id = $5
		   AND (
		       cardinality($6::bigint[]) = 0
		       OR ($7::boolean AND ul.group_id IS NULL)
		       OR EXISTS (
		           SELECT 1
		           FROM unnest($6::bigint[], $8::timestamptz[]) AS b(gid, min_created_at)
		           WHERE b.gid = ul.group_id AND ul.created_at >= b.min_created_at
		       )
		   )
		 ORDER BY ul.created_at DESC, ul.id DESC
		 LIMIT 1`,
		[]any{accountID, lowerBound, sess, fallbackGroupID, ownerUserID, pq.Array(matchedGroupIDs), allowNullGroupMatch, pq.Array(matchedLowerBounds)},
		&apiKeyID, &logGroupID, &subscriptionID, &billingType, &accountRate, &accountType, &groupRate,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, service.ErrCarryoverAttributionNotFound
	}
	if err != nil {
		return nil, err
	}

	resolvedGroupID := fallbackGroupID
	if logGroupID.Valid && logGroupID.Int64 > 0 {
		resolvedGroupID = logGroupID.Int64
	}
	var subPtr *int64
	if subscriptionID.Valid && subscriptionID.Int64 > 0 {
		v := subscriptionID.Int64
		subPtr = &v
	}
	return &service.ToolGatewayCarryoverAttribution{
		UserID:                ownerUserID,
		APIKeyID:              apiKeyID,
		GroupID:               resolvedGroupID,
		SubscriptionID:        subPtr,
		BillingType:           billingType,
		AccountType:           accountType,
		AccountRateMultiplier: accountRate,
		GroupRateMultiplier:   groupRate,
	}, nil
}

func (r *usageLogRepository) queryOneRow(ctx context.Context, query string, args []any, dest ...any) error {
	rows, err := r.sql.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return err
		}
		return sql.ErrNoRows
	}
	if err := rows.Scan(dest...); err != nil {
		return err
	}
	return rows.Err()
}
