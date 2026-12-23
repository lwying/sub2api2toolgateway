package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"time"

	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
	"github.com/redis/go-redis/v9"
)

// PostgresRedisCellLedgerAdapter implements cellgateway.CellLedgerPort over
// PostgreSQL tool_gateway_* / accounts tables and Redis tg_pin:* / tg_sticky:* / tg_wait:*
// with zero PostgreSQL schema migrations and 100% tg_pin:<group>:<id> wire compatibility.
type PostgresRedisCellLedgerAdapter struct {
	client   *dbent.Client
	db       *sql.DB
	redis    *redis.Client
	accounts *accountRepository
	pins     *cellPinStore
}

var _ cellgateway.CellLedgerPort = (*PostgresRedisCellLedgerAdapter)(nil)

// NewCellLedgerAdapter constructs the PostgreSQL + Redis CellLedgerPort adapter.
func NewCellLedgerAdapter(
	client *dbent.Client,
	sqlDB *sql.DB,
	rdb *redis.Client,
	schedulerCache service.SchedulerCache,
) cellgateway.CellLedgerPort {
	return NewPostgresRedisCellLedgerAdapter(client, sqlDB, rdb, schedulerCache)
}

// NewPostgresRedisCellLedgerAdapter constructs a concrete *PostgresRedisCellLedgerAdapter.
func NewPostgresRedisCellLedgerAdapter(
	client *dbent.Client,
	sqlDB *sql.DB,
	rdb *redis.Client,
	schedulerCache service.SchedulerCache,
) *PostgresRedisCellLedgerAdapter {
	accRepo := &accountRepository{
		client:         client,
		sql:            sqlDB,
		redis:          rdb,
		schedulerCache: schedulerCache,
	}
	return &PostgresRedisCellLedgerAdapter{
		client:   client,
		db:       sqlDB,
		redis:    rdb,
		accounts: accRepo,
		pins:     newCellPinStore(sqlDB, rdb),
	}
}

// SelectAndLease reserves a Cell segment and drives fn through the sealed three-stage typestate.
func (a *PostgresRedisCellLedgerAdapter) SelectAndLease(
	ctx context.Context,
	req cellgateway.LeaseRequest,
	fn func(ctx context.Context, seg *cellgateway.ProvisionalSegment) (cellgateway.LeaseDisposition, error),
) error {
	if a == nil || a.db == nil || a.pins == nil {
		return cellgateway.ErrCellUnavailable
	}
	acc, err := a.GetAccount(ctx, req.Post.Account)
	if err != nil {
		if errors.Is(err, service.ErrAccountNotFound) {
			return cellgateway.ErrCellUnavailable
		}
		return err
	}
	if acc == nil {
		return cellgateway.ErrCellUnavailable
	}
	if req.Post.Target == ([32]byte{}) {
		req.Post.Target = acc.TargetDigest()
	}
	if req.Post.Fence == "" {
		req.Post.Fence = cellgateway.NewFenceUUID()
	}
	if !req.Bound && req.Post.StickyPolicy == nil && req.Post.Key.Group > 0 {
		req.Post.StickyPolicy = a.resolveGroupStickyPolicy(ctx, req.Post.Key.Group)
	}
	if !req.Post.PlatformSchedulingThresholdSet && req.Post.PlatformSchedulingThreshold == 0 {
		req.Post.PlatformSchedulingThreshold = a.resolvePlatformSchedulingThreshold(ctx)
	}

	svcPost := toServiceCellPost(req.Post)
	if err := a.pins.Begin(ctx, &svcPost, req.Bound); err != nil {
		return err
	}

	ops := cellgateway.SegmentBackendOps{
		Accept: func(c context.Context, p cellgateway.CellPost) error {
			return a.pins.Accept(c, toServiceCellPost(p))
		},
		AbortOrPreBind: func(c context.Context, p cellgateway.CellPost) error {
			return a.pins.Finish(c, toServiceCellPost(p), true)
		},
		CompleteTerminal: func(c context.Context, p cellgateway.CellPost) error {
			return a.pins.Finish(c, toServiceCellPost(p), false)
		},
		CompleteToolWait: func(c context.Context, p cellgateway.CellPost) error {
			return a.pins.ToolWait(c, toServiceCellPost(p))
		},
		Retain: func(c context.Context, p cellgateway.CellPost) error {
			return a.pins.Retain(c, toServiceCellPost(p))
		},
		SettleParentToolWait: func(c context.Context, p cellgateway.CellPost) error {
			return a.pins.SettleParentToolWait(c, toServiceCellPost(p))
		},
		MarkTerminalKeepPost: func(c context.Context, p cellgateway.CellPost) error {
			return a.pins.MarkTerminalKeepPost(c, toServiceCellPost(p))
		},
	}
	return cellgateway.DriveThreeStageLease(ctx, fromServiceCellPost(svcPost), *acc, ops, fn)
}

func (a *PostgresRedisCellLedgerAdapter) resolveGroupStickyPolicy(ctx context.Context, groupID int64) *cellgateway.StickyPolicy {
	if a == nil || a.db == nil || groupID <= 0 {
		return nil
	}
	var rawPolicies string
	err := a.db.QueryRowContext(ctx, `SELECT value FROM settings WHERE key = $1`, cellgateway.SettingKeyGroupStickyPolicies).Scan(&rawPolicies)
	var policies map[string]cellgateway.StickyPolicy
	if err == nil && rawPolicies != "" {
		policies = cellgateway.ParseGroupStickyPoliciesJSON(rawPolicies)
	}
	var desc string
	_ = a.db.QueryRowContext(ctx, `SELECT COALESCE(description, '') FROM groups WHERE id = $1 AND deleted_at IS NULL`, groupID).Scan(&desc)
	return cellgateway.ResolveGroupStickyPolicyFromSources(policies, groupID, desc)
}

func (a *PostgresRedisCellLedgerAdapter) resolvePlatformSchedulingThreshold(ctx context.Context) int {
	if a == nil || a.db == nil {
		return 0
	}
	var rawThresholds string
	err := a.db.QueryRowContext(ctx, `SELECT value FROM settings WHERE key = $1`, cellgateway.SettingKeyAccountSchedulingThresholds).Scan(&rawThresholds)
	if err != nil || rawThresholds == "" {
		return 0
	}
	return cellgateway.ParsePlatformSchedulingThresholdJSON(rawThresholds, "anthropic")
}

// SnapshotFleet reads group mode, session route, candidate accounts, affinity, activity, and sticky latches.
func (a *PostgresRedisCellLedgerAdapter) SnapshotFleet(ctx context.Context, req cellgateway.FleetSnapshotRequest) (*cellgateway.FleetSnapshot, error) {
	if a == nil || a.db == nil || a.pins == nil {
		return nil, errors.New("cell ledger requires SQL connection")
	}
	snap := &cellgateway.FleetSnapshot{
		Activity:      make(map[int64]cellgateway.ActivitySnapshot),
		StickyLatches: make(map[int64]bool),
	}
	if req.GroupID > 0 {
		if cached, ok := cellgateway.PreflightFromContext(ctx); ok {
			snap.Mode = cached.Mode
		} else {
			mode, err := a.GroupMode(ctx, req.GroupID, req.SessionID)
			if err != nil {
				return nil, err
			}
			snap.Mode = mode
		}
	}
	if req.SessionID != "" && req.GroupID > 0 && req.UserID > 0 {
		boundID, err := a.LookupSession(ctx, cellgateway.SessionKey{
			Group: req.GroupID,
			User:  req.UserID,
			ID:    req.SessionID,
		})
		if err != nil {
			return nil, err
		}
		snap.BoundAccountID = boundID
	}

	candidateIDs := req.CandidateAccountIDs
	if len(candidateIDs) == 0 {
		ids, err := a.CellIDs(ctx, req.GroupID)
		if err != nil {
			return nil, err
		}
		candidateIDs = ids
	}
	if len(candidateIDs) > 0 {
		accs, err := a.loadAccountsSQL(ctx, candidateIDs)
		if err != nil {
			return nil, err
		}
		snap.Accounts = accs
		loadedIDs := make([]int64, 0, len(accs))
		for i := range accs {
			loadedIDs = append(loadedIDs, accs[i].ID)
			if req.GroupID > 0 {
				if latched, lErr := a.IsGroupStickyLatched(ctx, accs[i].ID, req.GroupID); lErr == nil && latched {
					snap.StickyLatches[accs[i].ID] = true
				}
			}
		}
		if len(loadedIDs) > 0 {
			actMap, actErr := a.pins.CellActivitySnapshots(ctx, req.GroupID, loadedIDs)
			if actErr == nil {
				for id, act := range actMap {
					snap.Activity[id] = cellgateway.ActivitySnapshot{
						ActiveHolds:           act.ActiveHolds,
						Recent2hDistinctUsers: act.Recent2hDistinctUsers,
					}
				}
			}
		}
	}
	if req.GroupID > 0 && req.UserID > 0 {
		aff, affErr := a.pins.TenantAffinityCells(ctx, req.GroupID, req.UserID)
		if affErr == nil {
			snap.TenantAffinity = aff
		}
	}
	return snap, nil
}

// LookupSession returns a confirmed bound Cell account ID (0 if unbound, ErrCellBusy if provisional).
func (a *PostgresRedisCellLedgerAdapter) LookupSession(ctx context.Context, key cellgateway.SessionKey) (int64, error) {
	return a.pins.Lookup(ctx, service.CellSessionKey{Group: key.Group, User: key.User, ID: key.ID})
}

// GroupMode classifies groupID for ToolGateway routing.
func (a *PostgresRedisCellLedgerAdapter) GroupMode(ctx context.Context, groupID int64, sessionID string) (cellgateway.GroupMode, error) {
	m, err := a.pins.GroupMode(ctx, groupID, sessionID)
	if err != nil {
		return cellgateway.GroupModeOrdinary, err
	}
	switch m {
	case service.CellGroupDedicated:
		return cellgateway.GroupModeDedicated, nil
	case service.CellGroupMixed:
		return cellgateway.GroupModeMixed, nil
	default:
		return cellgateway.GroupModeOrdinary, nil
	}
}

// CellIDs returns non-deleted ToolGateway Cell account IDs in groupID (or all when groupID == 0).
func (a *PostgresRedisCellLedgerAdapter) CellIDs(ctx context.Context, groupID int64) ([]int64, error) {
	return a.pins.CellIDs(ctx, groupID)
}

// IsAdmitted checks whether accountID has an active admission matching target.
func (a *PostgresRedisCellLedgerAdapter) IsAdmitted(ctx context.Context, accountID int64, target [32]byte) (bool, error) {
	return a.pins.Admitted(ctx, accountID, target)
}

// GetAccount loads a single account directly from PostgreSQL (including non-ToolGateway accounts for control checks).
func (a *PostgresRedisCellLedgerAdapter) GetAccount(ctx context.Context, accountID int64) (*cellgateway.CellAccount, error) {
	if a == nil || a.db == nil {
		return nil, errors.New("cell ledger requires SQL connection")
	}
	accs, err := a.loadAccountsSQL(ctx, []int64{accountID})
	if err != nil {
		return nil, err
	}
	if len(accs) == 0 {
		return nil, service.ErrAccountNotFound
	}
	out := accs[0]
	return &out, nil
}

func (a *PostgresRedisCellLedgerAdapter) loadAccountsSQL(ctx context.Context, ids []int64) ([]cellgateway.CellAccount, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := a.db.QueryContext(ctx, `SELECT
			a.id,
			a.name,
			a.platform,
			a.type,
			a.status,
			a.schedulable,
			a.concurrency,
			a.priority,
			a.auto_pause_on_expired,
			a.expires_at,
			a.rate_limit_reset_at,
			a.overload_until,
			a.temp_unschedulable_until,
			COALESCE(a.temp_unschedulable_reason, ''),
			a.credentials,
			a.extra,
			ARRAY(SELECT g.group_id FROM account_groups g WHERE g.account_id = a.id ORDER BY g.group_id)::text,
			COALESCE(p.protocol, ''),
			COALESCE(p.host, ''),
			COALESCE(p.port, 0),
			COALESCE(p.username, ''),
			COALESCE(p.password, '')
		FROM accounts a
		LEFT JOIN proxies p ON p.id = a.proxy_id AND p.deleted_at IS NULL
		WHERE a.id = ANY($1) AND a.deleted_at IS NULL
		ORDER BY a.id`, pq.Array(ids))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var out []cellgateway.CellAccount
	for rows.Next() {
		var (
			acc                    cellgateway.CellAccount
			expiresAt              sql.NullTime
			rateLimitResetAt       sql.NullTime
			overloadUntil          sql.NullTime
			tempUnschedulableUntil sql.NullTime
			rawCreds               []byte
			rawExtra               []byte
			groupIDs               pq.Int64Array
			proxyProto, proxyHost  string
			proxyPort              int
			proxyUser, proxyPass   string
		)
		if err := rows.Scan(
			&acc.ID, &acc.Name, &acc.Platform, &acc.Type, &acc.Status, &acc.Schedulable,
			&acc.Concurrency, &acc.Priority, &acc.AutoPauseOnExpired,
			&expiresAt, &rateLimitResetAt, &overloadUntil, &tempUnschedulableUntil, &acc.TempUnschedulableReason,
			&rawCreds, &rawExtra, &groupIDs,
			&proxyProto, &proxyHost, &proxyPort, &proxyUser, &proxyPass,
		); err != nil {
			return nil, err
		}
		acc.Credentials = map[string]any{}
		if len(rawCreds) > 0 {
			if err := json.Unmarshal(rawCreds, &acc.Credentials); err != nil {
				return nil, err
			}
		}
		acc.Extra = map[string]any{}
		if len(rawExtra) > 0 {
			if err := json.Unmarshal(rawExtra, &acc.Extra); err != nil {
				return nil, err
			}
		}
		acc.GroupIDs = append([]int64(nil), groupIDs...)
		if expiresAt.Valid {
			t := expiresAt.Time
			acc.ExpiresAt = &t
		}
		if rateLimitResetAt.Valid {
			t := rateLimitResetAt.Time
			acc.RateLimitResetAt = &t
		}
		if overloadUntil.Valid {
			t := overloadUntil.Time
			acc.OverloadUntil = &t
		}
		if tempUnschedulableUntil.Valid {
			t := tempUnschedulableUntil.Time
			acc.TempUnschedulableUntil = &t
		}
		if proxyProto != "" && proxyHost != "" && proxyPort > 0 {
			acc.ProxyURL = formatSQLProxyURL(proxyProto, proxyHost, proxyPort, proxyUser, proxyPass)
		}
		svcAcc := service.Account{Platform: acc.Platform, Type: acc.Type, Extra: acc.Extra}
		acc.QuotaExceeded = svcAcc.SupportsAccountQuota() && svcAcc.IsQuotaExceeded()
		out = append(out, acc)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func formatSQLProxyURL(protocol, host string, port int, username, password string) string {
	u := &url.URL{
		Scheme: protocol,
		Host:   fmt.Sprintf("%s:%d", host, port),
	}
	if username != "" && password != "" {
		u.User = url.UserPassword(username, password)
	} else if username != "" {
		u.User = url.User(username)
	}
	return u.String()
}

// JoinQueue joins the bounded Redis FIFO admission queue for groupID.
func (a *PostgresRedisCellLedgerAdapter) JoinQueue(ctx context.Context, groupID int64, capacity int) (cellgateway.QueueWaiter, error) {
	return a.pins.Join(ctx, groupID, capacity)
}

// WakeQueue publishes a Redis wake notification on groupID's topic.
func (a *PostgresRedisCellLedgerAdapter) WakeQueue(ctx context.Context, groupID int64) error {
	return a.pins.Wake(ctx, groupID)
}

// Prune reclaims expired session bindings and stale run holds under session advisory locks.
func (a *PostgresRedisCellLedgerAdapter) Prune(ctx context.Context) error {
	return a.pins.Prune(ctx)
}

// IsGroupStickyLatched reads the Redis per-(account, group) hysteresis latch tg_sticky:<acc>:<grp>.
func (a *PostgresRedisCellLedgerAdapter) IsGroupStickyLatched(ctx context.Context, accountID, groupID int64) (bool, error) {
	return a.pins.IsGroupStickyLatched(ctx, accountID, groupID)
}

// InspectFleetStatus returns batched admission and active run-hold count maps.
func (a *PostgresRedisCellLedgerAdapter) InspectFleetStatus(ctx context.Context, accountIDs []int64) (cellgateway.FleetStatusMaps, error) {
	admitted, err := a.accounts.GetToolGatewayCellAdmissionMap(ctx, accountIDs)
	if err != nil {
		return cellgateway.FleetStatusMaps{}, err
	}
	holds, err := a.accounts.GetToolGatewayActiveRunHoldCountMap(ctx, accountIDs)
	if err != nil {
		return cellgateway.FleetStatusMaps{}, err
	}
	return cellgateway.FleetStatusMaps{
		Admitted:       admitted,
		ActiveRunHolds: holds,
	}, nil
}

// AdmitCell validates and records a Cell target admission in PostgreSQL.
func (a *PostgresRedisCellLedgerAdapter) AdmitCell(ctx context.Context, accountID int64) (*cellgateway.AdmissionReceipt, error) {
	res, err := a.accounts.AdmitToolGatewayCell(ctx, accountID)
	if err != nil {
		return nil, err
	}
	return &cellgateway.AdmissionReceipt{
		AccountID:       res.AccountID,
		CellID:          res.CellID,
		Admitted:        res.Admitted,
		AlreadyAdmitted: res.AlreadyAdmitted,
		ConfirmedAt:     res.ConfirmedAt,
	}, nil
}

// SyncNodeBatch executes a deadlock-free batch sync and updates Redis tg_sticky:<acc>:<grp> latches.
func (a *PostgresRedisCellLedgerAdapter) SyncNodeBatch(
	ctx context.Context,
	batch *cellgateway.NodeSyncBatch,
	cipher cellgateway.SecretEncryptor,
) (*cellgateway.NodeSyncReceipt, error) {
	svcBatch := toServiceSyncInput(batch)
	res, err := a.accounts.ApplyToolGatewaySync(ctx, svcBatch, cipher)
	if err != nil {
		return nil, err
	}
	out := &cellgateway.NodeSyncReceipt{
		NodeID:  res.NodeID,
		Created: res.Created,
		Updated: res.Updated,
		Skipped: res.Skipped,
		Items:   make([]cellgateway.NodeSyncItemResult, len(res.Items)),
	}
	for i, it := range res.Items {
		out.Items[i] = cellgateway.NodeSyncItemResult{
			Stale:             it.Stale,
			KeySHA256:         it.KeySHA256,
			CellID:            it.CellID,
			AccountID:         it.AccountID,
			Name:              it.Name,
			Schedulable:       it.Schedulable,
			Action:            it.Action,
			CredentialUpdated: it.CredentialUpdated,
			Admitted:          it.Admitted,
			Message:           it.Message,
		}
	}
	return out, nil
}

// SetCellSchedulable toggles Cell schedulability under subjectHashLockKey with duplicate check and auto-recovery.
func (a *PostgresRedisCellLedgerAdapter) SetCellSchedulable(ctx context.Context, accountID int64, schedulable bool) (*cellgateway.CellAccount, bool, error) {
	return a.accounts.SetCellSchedulable(ctx, accountID, schedulable)
}

// UpdateCellProjection atomically merges a Cell observation patch and refreshes Redis tg_sticky:<acc>:<grp> latches.
func (a *PostgresRedisCellLedgerAdapter) UpdateCellProjection(
	ctx context.Context,
	expected *cellgateway.CellAccount,
	patch map[string]any,
	actor, operationID string,
) error {
	if expected == nil {
		return errors.New("nil expected CellAccount")
	}
	svcExpected := &service.Account{
		ID:          expected.ID,
		Platform:    expected.Platform,
		Type:        expected.Type,
		Credentials: expected.Credentials,
		Extra:       expected.Extra,
	}
	return a.accounts.UpdateCellProjection(ctx, svcExpected, patch, actor, operationID)
}

// refreshAccountStickyLatches updates Redis tg_sticky:<acc>:<grp> hysteresis latches
// (with TTL max(untilReset+jitter, 5m)) across every bound group for the given accounts.
func refreshAccountStickyLatches(ctx context.Context, db *sql.DB, rdb *redis.Client, accountIDs ...int64) {
	if db == nil || rdb == nil || len(accountIDs) == 0 {
		return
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
		return
	}

	lCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()

	var policies map[string]cellgateway.StickyPolicy
	var rawSettings string
	if err := db.QueryRowContext(lCtx, `SELECT value FROM settings WHERE key = $1`, cellgateway.SettingKeyGroupStickyPolicies).Scan(&rawSettings); err == nil && rawSettings != "" {
		policies = cellgateway.ParseGroupStickyPoliciesJSON(rawSettings)
	}

	rows, err := db.QueryContext(lCtx, `SELECT a.id, a.extra, g.id, COALESCE(g.description, '')
		FROM accounts a
		JOIN account_groups ag ON ag.account_id = a.id
		JOIN groups g ON g.id = ag.group_id
		WHERE a.id = ANY($1)
		  AND a.deleted_at IS NULL
		  AND g.deleted_at IS NULL
		  AND `+sqlCellMember, pq.Array(ids))
	if err != nil {
		return
	}
	defer func() { _ = rows.Close() }()

	type groupEntry struct {
		accID     int64
		extra     map[string]any
		groupID   int64
		groupDesc string
	}
	var entries []groupEntry
	for rows.Next() {
		var (
			accID     int64
			rawExtra  []byte
			groupID   int64
			groupDesc string
		)
		if scanErr := rows.Scan(&accID, &rawExtra, &groupID, &groupDesc); scanErr != nil {
			return
		}
		extra := map[string]any{}
		if len(rawExtra) > 0 {
			if decErr := decodeCellExtra(rawExtra, &extra); decErr != nil {
				continue
			}
		}
		entries = append(entries, groupEntry{
			accID:     accID,
			extra:     extra,
			groupID:   groupID,
			groupDesc: groupDesc,
		})
	}
	if rows.Err() != nil {
		return
	}

	now := time.Now().UTC()
	for _, e := range entries {
		key := cellgateway.StickyLatchKey(e.accID, e.groupID)
		wasSticky := false
		if v, getErr := rdb.Get(lCtx, key).Result(); getErr == nil && v == "1" {
			wasSticky = true
		}
		groupPolicy := cellgateway.ResolveGroupStickyPolicyFromSources(policies, e.groupID, e.groupDesc)
		latched, ttl := cellgateway.ComputeGroupStickyLatchState(e.accID, e.extra, now, groupPolicy, wasSticky)
		if latched {
			_ = rdb.Set(lCtx, key, "1", ttl).Err()
		} else if wasSticky {
			_ = rdb.Del(lCtx, key).Err()
		}
	}
}

func toServiceCellPost(p cellgateway.CellPost) service.CellPost {
	return service.CellPost{
		Model:                          p.Model,
		ToolResult:                     p.ToolResult,
		ToolWait:                       p.ToolWait,
		PenetratesHardCooldown:         p.PenetratesHardCooldown,
		Continuation:                   p.Continuation,
		HistoryForkSeed:                p.HistoryForkSeed,
		Key:                            service.CellSessionKey{Group: p.Key.Group, User: p.Key.User, ID: p.Key.ID},
		Account:                        p.Account,
		Target:                         p.Target,
		Fence:                          p.Fence,
		CountOnly:                      p.CountOnly,
		New:                            p.New,
		SideRequest:                    p.SideRequest,
		SubScope:                       p.SubScope,
		CreatedHold:                    p.CreatedHold,
		StickyPolicy:                   p.StickyPolicy,
		PlatformSchedulingThreshold:    p.PlatformSchedulingThreshold,
		PlatformSchedulingThresholdSet: p.PlatformSchedulingThresholdSet,
		ClientEcosystem: service.CellClientEcosystem{
			OS:      service.CellClientOS(p.ClientEcosystem.OS),
			Surface: service.CellClientSurface(p.ClientEcosystem.Surface),
		},
	}
}

func fromServiceCellPost(p service.CellPost) cellgateway.CellPost {
	return cellgateway.CellPost{
		Model:                          p.Model,
		ToolResult:                     p.ToolResult,
		ToolWait:                       p.ToolWait,
		PenetratesHardCooldown:         p.PenetratesHardCooldown,
		Continuation:                   p.Continuation,
		HistoryForkSeed:                p.HistoryForkSeed,
		Key:                            cellgateway.SessionKey{Group: p.Key.Group, User: p.Key.User, ID: p.Key.ID},
		Account:                        p.Account,
		Target:                         p.Target,
		Fence:                          p.Fence,
		CountOnly:                      p.CountOnly,
		New:                            p.New,
		SideRequest:                    p.SideRequest,
		SubScope:                       p.SubScope,
		CreatedHold:                    p.CreatedHold,
		StickyPolicy:                   p.StickyPolicy,
		PlatformSchedulingThreshold:    p.PlatformSchedulingThreshold,
		PlatformSchedulingThresholdSet: p.PlatformSchedulingThresholdSet,
		ClientEcosystem: cellgateway.ClientEcosystem{
			OS:      cellgateway.ClientOS(p.ClientEcosystem.OS),
			Surface: cellgateway.ClientSurface(p.ClientEcosystem.Surface),
		},
	}
}

func toServiceSyncInput(b *cellgateway.NodeSyncBatch) *service.ToolGatewaySyncInput {
	if b == nil {
		return nil
	}
	cells := make([]service.ToolGatewaySyncCellInput, len(b.Cells))
	for i, c := range b.Cells {
		cells[i] = service.ToolGatewaySyncCellInput{
			ConfigGeneration:         c.ConfigGeneration,
			AccountBindingGeneration: c.AccountBindingGeneration,
			Revision:                 c.Revision,
			ObservedAt:               c.ObservedAt,
			AuthMode:                 c.AuthMode,
			SubscriptionType:         c.SubscriptionType,
			LoginExpiresAt:           c.LoginExpiresAt,
			LoginExpiresSupported:    c.LoginExpiresSupported,
			SubjectHash:              c.SubjectHash,
			IdentityState:            c.IdentityState,
			NodeSchedulable:          c.NodeSchedulable,
			NodeReason:               c.NodeReason,
			UpstreamHealth:           c.UpstreamHealth,
			QuotaSnapshot:            c.QuotaSnapshot,
			ResetCredits:             c.ResetCredits,
			ResetCreditsSummary:      c.ResetCreditsSummary,
			OperationID:              c.OperationID,
			CellID:                   c.CellID,
			Name:                     c.Name,
			APIKey:                   c.APIKey,
			Concurrency:              c.Concurrency,
			MaxScopes:                c.MaxScopes,
			MaxMainSessions:          c.MaxMainSessions,
			Schedulable:              c.Schedulable,
			Reason:                   c.Reason,
			FreshEmptyVolume:         c.FreshEmptyVolume,
			NonResidentialTest:       c.NonResidentialTest,
			HistoryFork:              c.HistoryFork,
			MainOnly:                 c.MainOnly,
			StickyOnlyEnterPercent:   c.StickyOnlyEnterPercent,
			StickyOnlyExitPercent:    c.StickyOnlyExitPercent,
		}
	}
	return &service.ToolGatewaySyncInput{
		ControlBaseURL:         b.ControlBaseURL,
		NodeControlToken:       b.NodeControlToken,
		SnapshotOnly:           b.SnapshotOnly,
		SchemaVersion:          b.SchemaVersion,
		NodeID:                 b.NodeID,
		IngressBaseURL:         b.IngressBaseURL,
		TargetGroupID:          b.TargetGroupID,
		StickyOnlyEnterPercent: b.StickyOnlyEnterPercent,
		StickyOnlyExitPercent:  b.StickyOnlyExitPercent,
		Cells:                  cells,
	}
}
