package repository

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

// ResolveCarryoverAttribution traces a session_id + (group_id, account_id) back
// to its authoritative active (user, api_key, group, subscription, account)
// billing owner using:
//  1. tool_gateway_session_owners PRIMARY KEY (session_digest)
//  2. tool_gateway_session_bindings PRIMARY KEY (group_id, session_id)
//  3. usage_logs composite index idx_usage_logs_account_created_at (account_id, created_at)
//
// Zero-token historical usage_logs rows are intentionally INCLUDED because a
// session's first hop may carry 0 billable tokens while already recording the
// real api_key_id and subscription_id.
func (r *usageLogRepository) ResolveCarryoverAttribution(
	ctx context.Context,
	groupID, accountID int64,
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

	// 2. Active session binding check (PK lookup on (group_id, session_id)) to
	// derive a tight created_at lower bound and reject mismatched account/user.
	var lowerBound time.Time
	var (
		bindUserID    int64
		bindAccountID int64
		bindCreatedAt time.Time
	)
	bindErr := r.queryOneRow(
		ctx,
		`SELECT user_id, account_id, created_at FROM tool_gateway_session_bindings WHERE group_id = $1 AND session_id = $2`,
		[]any{groupID, sess},
		&bindUserID, &bindAccountID, &bindCreatedAt,
	)
	switch {
	case bindErr == nil:
		if bindUserID != ownerUserID || bindAccountID != accountID {
			return nil, service.ErrCarryoverAttributionNotFound
		}
		lowerBound = bindCreatedAt.UTC().Add(-10 * time.Minute)
	case errors.Is(bindErr, sql.ErrNoRows):
		anchor := observedAt.UTC()
		if anchor.IsZero() {
			anchor = time.Now().UTC()
		}
		lowerBound = anchor.Add(-35 * 24 * time.Hour)
	default:
		return nil, bindErr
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
		 LEFT JOIN groups g ON g.id = COALESCE(ul.group_id, $4)
		 WHERE ul.account_id = $1
		   AND ul.created_at >= $2
		   AND ul.session_id = $3
		   AND ul.user_id = $5
		 ORDER BY ul.created_at DESC, ul.id DESC
		 LIMIT 1`,
		[]any{accountID, lowerBound, sess, groupID, ownerUserID},
		&apiKeyID, &logGroupID, &subscriptionID, &billingType, &accountRate, &accountType, &groupRate,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, service.ErrCarryoverAttributionNotFound
	}
	if err != nil {
		return nil, err
	}

	resolvedGroupID := groupID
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
