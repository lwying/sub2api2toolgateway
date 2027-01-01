//go:build unit

package repository

import (
	"crypto/sha256"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestCellPinStoreSubScopeToolWaitRetiresOnlyPostWithoutTouchingParentHold(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	p := service.CellPost{
		Key:         service.CellSessionKey{Group: 7, User: 11, ID: "sess-parent-active"},
		Account:     8,
		Target:      sha256.Sum256([]byte("target")),
		Fence:       "00000000-0000-0000-0000-000000000099",
		SubScope:    true,
		CreatedHold: false,
	}
	session := sha256.Sum256([]byte(p.Key.ID))

	mock.ExpectBegin()
	mock.ExpectExec("SELECT pg_advisory_xact_lock").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("DELETE FROM tool_gateway_run_posts t USING tool_gateway_run_holds h").
		WithArgs(p.Fence, p.Account, p.Target[:], p.Key.Group, p.Key.User, session[:]).
		WillReturnRows(sqlmock.NewRows([]string{"ordinal"}).AddRow(4))
	// Critically: NO UPDATE tool_gateway_run_holds and NO DELETE FROM tool_gateway_run_holds!
	mock.ExpectCommit()

	store := &cellPinStore{db: db}
	require.NoError(t, store.ToolWait(t.Context(), p))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestApplyToolGatewaySyncLocksSubjectHashesBeforeGroupAndAccountForUpdateAndRetriesOnRace(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	const (
		node   = "node-1"
		origin = "https://node.example"
		cellID = "cell-01"
	)
	hashA := strings.Repeat("a", 64)
	hashB := strings.Repeat("b", 64)
	hashC := strings.Repeat("c", 64) // Concurrently written between pre-read and FOR UPDATE on attempt 1!

	keysAttempt1 := []int64{subjectHashLockKey(hashA), subjectHashLockKey(hashB)}
	slices.Sort(keysAttempt1)

	// Attempt 1: pre-read returns hashA; inbound has hashB; advisory locks acquired BEFORE groups FOR UPDATE;
	// then accounts FOR UPDATE reveals concurrent hashC -> bounded rollback & retry!
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT DISTINCT LOWER\\(TRIM\\(COALESCE\\(a\\.extra->>'subject_hash',''\\)\\)\\)").
		WillReturnRows(sqlmock.NewRows([]string{"hash"}).AddRow(hashA))
	for _, k := range keysAttempt1 {
		mock.ExpectExec("SELECT pg_advisory_xact_lock").WithArgs(k).WillReturnResult(sqlmock.NewResult(0, 1))
	}
	mock.ExpectQuery("SELECT platform, name, coalesce\\(description,''\\) FROM groups WHERE id=\\$1 AND deleted_at IS NULL FOR NO KEY UPDATE").
		WithArgs(int64(44)).
		WillReturnRows(sqlmock.NewRows([]string{"platform", "name", "description"}).AddRow("anthropic", "tg-prod", ""))
	mock.ExpectQuery("SELECT EXISTS\\(SELECT 1 FROM account_groups").
		WithArgs(int64(44)).
		WillReturnRows(sqlmock.NewRows([]string{"mixed"}).AddRow(false))
	mock.ExpectQuery("SELECT EXISTS\\(SELECT 1 FROM accounts").
		WithArgs(node, cellID).
		WillReturnRows(sqlmock.NewRows([]string{"reserved"}).AddRow(false))
	mock.ExpectQuery("SELECT a\\.id,a\\.name").
		WithArgs(cellID, node, origin).
		WillReturnRows(sqlmock.NewRows([]string{
			"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "has_intercept_warmup", "hash", "paused_on_expiry",
		}).AddRow(
			int64(101), "node-1/cell-01", node, origin, true, true,
			[]byte(`{"tool_gateway_mode":true,"node_id":"node-1","cell_id":"cell-01","auth_mode":"login","node_schedulable":true,"subject_hash":"`+hashC+`"}`),
			"{44}", "digest", true, true, "hash", false,
		))
	mock.ExpectExec("UPDATE accounts SET name=\\$2").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("INSERT INTO scheduler_outbox").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectRollback()

	// Attempt 2: now locks hashB AND hashC in ascending int64 order BEFORE groups FOR UPDATE and commits!
	keysAttempt2 := []int64{subjectHashLockKey(hashB), subjectHashLockKey(hashC)}
	slices.Sort(keysAttempt2)

	mock.ExpectBegin()
	mock.ExpectQuery("SELECT DISTINCT LOWER\\(TRIM\\(COALESCE\\(a\\.extra->>'subject_hash',''\\)\\)\\)").
		WillReturnRows(sqlmock.NewRows([]string{"hash"}).AddRow(hashC))
	for _, k := range keysAttempt2 {
		mock.ExpectExec("SELECT pg_advisory_xact_lock").WithArgs(k).WillReturnResult(sqlmock.NewResult(0, 1))
	}
	mock.ExpectQuery("SELECT platform, name, coalesce\\(description,''\\) FROM groups WHERE id=\\$1 AND deleted_at IS NULL FOR NO KEY UPDATE").
		WithArgs(int64(44)).
		WillReturnRows(sqlmock.NewRows([]string{"platform", "name", "description"}).AddRow("anthropic", "tg-prod", ""))
	mock.ExpectQuery("SELECT EXISTS\\(SELECT 1 FROM account_groups").
		WithArgs(int64(44)).
		WillReturnRows(sqlmock.NewRows([]string{"mixed"}).AddRow(false))
	mock.ExpectQuery("SELECT EXISTS\\(SELECT 1 FROM accounts").
		WithArgs(node, cellID).
		WillReturnRows(sqlmock.NewRows([]string{"reserved"}).AddRow(false))
	mock.ExpectQuery("SELECT a\\.id,a\\.name").
		WithArgs(cellID, node, origin).
		WillReturnRows(sqlmock.NewRows([]string{
			"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "has_intercept_warmup", "hash", "paused_on_expiry",
		}).AddRow(
			int64(101), "node-1/cell-01", node, origin, true, true,
			[]byte(`{"tool_gateway_mode":true,"node_id":"node-1","cell_id":"cell-01","auth_mode":"login","node_schedulable":true,"subject_hash":"`+hashC+`"}`),
			"{44}", "digest", true, true, "hash", false,
		))
	mock.ExpectExec("UPDATE accounts SET name=\\$2").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("INSERT INTO scheduler_outbox").WillReturnResult(sqlmock.NewResult(0, 1))

	// reconcileCellSubjectConflicts reuses the already-held advisory locks in ascending int64 lock-key order!
	orderedHashes := []string{hashB, hashC}
	slices.SortFunc(orderedHashes, func(a, b string) int {
		ka, kb := subjectHashLockKey(a), subjectHashLockKey(b)
		if ka < kb {
			return -1
		}
		if ka > kb {
			return 1
		}
		return strings.Compare(a, b)
	})
	for _, h := range orderedHashes {
		mock.ExpectQuery("SELECT\\s+a\\.id,\\s+a\\.status,\\s+a\\.schedulable").
			WithArgs(h).
			WillReturnRows(sqlmock.NewRows([]string{"id", "status", "schedulable", "extra", "paused_on_expiry", "groups", "concurrency"}))
	}
	mock.ExpectCommit()

	ready := true
	repo := &accountRepository{sql: db}
	res, err := repo.ApplyToolGatewaySync(t.Context(), &service.ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         node,
		IngressBaseURL: origin,
		TargetGroupID:  44,
		SnapshotOnly:   true,
		Cells: []service.ToolGatewaySyncCellInput{{
			CellID:                   cellID,
			AccountBindingGeneration: 1,
			Revision:                 2,
			NodeSchedulable:          &ready,
			SubjectHash:              &hashB,
		}},
	}, nil)
	require.NoError(t, err)
	require.Equal(t, 1, res.Updated)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestSetCellSchedulableLocksSubjectHashBeforeForUpdateAndAutoRecoversSoleSurvivor(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	hash := strings.Repeat("f", 64)
	extra101 := `{"tool_gateway_mode":true,"node_id":"node-a","cell_id":"cell-01","auth_mode":"login","node_schedulable":true,"duplicate_subject_conflict":true,"subject_hash":"` + hash + `"}`
	extra102 := `{"tool_gateway_mode":true,"node_id":"node-b","cell_id":"cell-02","auth_mode":"login","node_schedulable":true,"duplicate_subject_conflict":true,"subject_hash":"` + hash + `"}`

	mock.ExpectBegin()
	// 1. Pre-read WITHOUT FOR UPDATE
	mock.ExpectQuery("SELECT a\\.platform, a\\.type, a\\.extra FROM accounts a WHERE a\\.id = \\$1 AND a\\.deleted_at IS NULL$").
		WithArgs(int64(101)).
		WillReturnRows(sqlmock.NewRows([]string{"platform", "type", "extra"}).AddRow("anthropic", "apikey", []byte(extra101)))
	// 2. Advisory lock BEFORE accounts FOR UPDATE
	mock.ExpectExec("SELECT pg_advisory_xact_lock").
		WithArgs(subjectHashLockKey(hash)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	// 3. Target row FOR UPDATE
	mock.ExpectQuery("SELECT\\s+a\\.name,.*FROM accounts a\\s+WHERE a\\.id = \\$1 AND a\\.deleted_at IS NULL\\s+FOR UPDATE").
		WithArgs(int64(101)).
		WillReturnRows(sqlmock.NewRows([]string{
			"name", "platform", "type", "status", "schedulable", "concurrency", "priority",
			"auto_pause_on_expired", "expires_at", "rate_limit_reset_at", "overload_until", "temp_unschedulable_until", "temp_unschedulable_reason",
			"credentials", "extra", "groups",
		}).AddRow(
			"slot-a", "anthropic", "apikey", "active", false, 2, 0,
			false, nil, nil, nil, nil, "",
			[]byte(`{"base_url":"https://node-a.example","api_key":"k"}`), []byte(extra101), "{10}",
		))
	// 4. Disable 101 and clear its conflict marker
	mock.ExpectExec("UPDATE accounts SET schedulable = \\$2, extra = \\$3::jsonb").
		WithArgs(int64(101), false, sqlmock.AnyArg()).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("INSERT INTO scheduler_outbox").WillReturnResult(sqlmock.NewResult(0, 1))
	// 5. Reconcile under the already-held advisory lock -> auto-recovers partner 102!
	mock.ExpectQuery("SELECT\\s+a\\.id,\\s+a\\.status,\\s+a\\.schedulable").
		WithArgs(hash).
		WillReturnRows(sqlmock.NewRows([]string{"id", "status", "schedulable", "extra", "paused_on_expiry", "groups", "concurrency"}).
			AddRow(int64(101), "active", false, []byte(`{"tool_gateway_mode":true,"node_id":"node-a","cell_id":"cell-01","auth_mode":"login","node_schedulable":true,"subject_hash":"`+hash+`"}`), false, "{10}", 2).
			AddRow(int64(102), "active", false, []byte(extra102), false, "{20}", 2))
	mock.ExpectExec("UPDATE accounts SET schedulable=true, extra=\\$2::jsonb, updated_at=now\\(\\) WHERE id=\\$1").
		WithArgs(int64(102), sqlmock.AnyArg()).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("INSERT INTO scheduler_outbox").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	repo := &accountRepository{sql: db}
	acc, handled, err := repo.SetCellSchedulable(t.Context(), 101, false)
	require.NoError(t, err)
	require.True(t, handled)
	require.False(t, acc.Schedulable)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestFilterSchedulerExtraProjectsNodeStickyAndOverrideSource(t *testing.T) {
	filtered := filterSchedulerExtra(map[string]any{
		"sticky_only_enter_percent":      84.0,
		"sticky_only_exit_percent":       75.0,
		"sticky_only_override_source":    "admin",
		"node_sticky_only_enter_percent": 82.0,
		"node_sticky_only_exit_percent":  75.0,
		"sticky_only_active":             true,
		"unprojected_private_note":       "drop-me",
	})
	require.Equal(t, 84.0, filtered["sticky_only_enter_percent"])
	require.Equal(t, 75.0, filtered["sticky_only_exit_percent"])
	require.Equal(t, "admin", filtered["sticky_only_override_source"])
	require.Equal(t, 82.0, filtered["node_sticky_only_enter_percent"])
	require.Equal(t, 75.0, filtered["node_sticky_only_exit_percent"])
	require.Equal(t, true, filtered["sticky_only_active"])
	_, hasPrivate := filtered["unprojected_private_note"]
	require.False(t, hasPrivate)
}

func TestRefreshAccountStickyLatchesSetsPerGroupHysteresisWithMaxTTL(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer func() { _ = rdb.Close() }()

	now := time.Now().UTC()
	obs := now.Add(-15 * time.Second).Format(time.RFC3339Nano)
	futureReset := now.Add(2 * time.Hour).Format(time.RFC3339Nano)
	extraJSON := `{"tool_gateway_mode":true,"cell_id":"cell-sticky","node_sticky_only_enter_percent":85,"node_sticky_only_exit_percent":75,"quota_snapshot":{"windows":[{"kind":"five_hour","utilization":82,"freshness":"fresh","observed_at":"` + obs + `","resets_at":"` + futureReset + `"}]}}`

	mock.ExpectQuery("SELECT value FROM settings WHERE key = \\$1").
		WithArgs(cellgateway.SettingKeyGroupStickyPolicies).
		WillReturnRows(sqlmock.NewRows([]string{"value"}).AddRow(`{"10":{"enter_percent":80,"exit_percent":75}}`))
	mock.ExpectQuery("SELECT a\\.id, a\\.extra, g\\.id").
		WillReturnRows(sqlmock.NewRows([]string{"id", "extra", "group_id", "desc", "concurrency"}).
			AddRow(int64(55), []byte(extraJSON), int64(10), "", 2).
			AddRow(int64(55), []byte(extraJSON), int64(20), "", 2))

	refreshAccountStickyLatches(t.Context(), db, rdb, 55)
	require.NoError(t, mock.ExpectationsWereMet())

	keyTight := cellgateway.StickyLatchKey(55, 10)
	keyBase := cellgateway.StickyLatchKey(55, 20)
	require.True(t, mr.Exists(keyTight), "group 10 (80/75) must latch at 82%%")
	require.False(t, mr.Exists(keyBase), "group 20 (85/75) must stay unlatched at 82%%")
	require.Greater(t, mr.TTL(keyTight), time.Hour, "latch TTL must cover untilReset+jitter")
}

func TestApplyToolGatewaySyncFailsClosedOnAdvisoryLockRetryExhaustion(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	hashes := []string{
		strings.Repeat("1", 64),
		strings.Repeat("2", 64),
		strings.Repeat("3", 64),
		strings.Repeat("4", 64),
		strings.Repeat("5", 64),
	}
	node := "node-exhaust"
	origin := "https://node-exhaust.example"
	cellID := "cell-01"

	// Across all maxSyncAdvisoryAttempts bounded attempts, concurrent updates introduce an unlocked hash after row lock.
	// On the final attempt, ApplyToolGatewaySync MUST rollback and return an error rather than reconciling unlocked!
	known := make(map[string]struct{})
	for attempt := 0; attempt < maxSyncAdvisoryAttempts; attempt++ {
		preHash := hashes[0]
		postHash := hashes[attempt+1]

		mock.ExpectBegin()
		mock.ExpectQuery("SELECT DISTINCT LOWER\\(TRIM\\(COALESCE\\(a\\.extra->>'subject_hash',''\\)\\)\\)").
			WillReturnRows(sqlmock.NewRows([]string{"subject_hash"}).AddRow(preHash))

		toLock := map[int64]struct{}{subjectHashLockKey(preHash): {}}
		for h := range known {
			toLock[subjectHashLockKey(h)] = struct{}{}
		}
		lockKeys := make([]int64, 0, len(toLock))
		for k := range toLock {
			lockKeys = append(lockKeys, k)
		}
		slices.Sort(lockKeys)
		for _, k := range lockKeys {
			mock.ExpectExec("SELECT pg_advisory_xact_lock").
				WithArgs(k).
				WillReturnResult(sqlmock.NewResult(0, 1))
		}

		mock.ExpectQuery("SELECT platform, name, coalesce\\(description,''\\) FROM groups WHERE id=\\$1 AND deleted_at IS NULL FOR NO KEY UPDATE").
			WithArgs(int64(44)).
			WillReturnRows(sqlmock.NewRows([]string{"platform", "name", "description"}).AddRow("anthropic", "tg-prod", ""))
		mock.ExpectQuery("SELECT EXISTS\\(SELECT 1 FROM account_groups").
			WithArgs(int64(44)).
			WillReturnRows(sqlmock.NewRows([]string{"mixed"}).AddRow(false))
		mock.ExpectQuery("SELECT EXISTS\\(SELECT 1 FROM accounts").
			WithArgs(node, cellID).
			WillReturnRows(sqlmock.NewRows([]string{"reserved"}).AddRow(false))
		mock.ExpectQuery("SELECT a\\.id,a\\.name").
			WithArgs(cellID, node, origin).
			WillReturnRows(sqlmock.NewRows([]string{
				"id", "name", "node", "origin", "same_origin", "schedulable", "extra", "groups", "digest", "sealed", "has_intercept_warmup", "hash", "paused_on_expiry",
			}).AddRow(
				int64(77), "node-exhaust/cell-01", node, origin, true, true,
				[]byte(`{"tool_gateway_mode":true,"node_id":"node-exhaust","cell_id":"cell-01","auth_mode":"login","node_schedulable":true,"subject_hash":"`+postHash+`"}`),
				"{44}", "digest", true, true, "hash", false,
			))
		mock.ExpectExec("UPDATE accounts SET name=\\$2").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("INSERT INTO scheduler_outbox").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectRollback()

		known[postHash] = struct{}{}
	}

	ready := true
	repo := &accountRepository{sql: db}
	res, err := repo.ApplyToolGatewaySync(t.Context(), &service.ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         node,
		IngressBaseURL: origin,
		TargetGroupID:  44,
		SnapshotOnly:   true,
		Cells: []service.ToolGatewaySyncCellInput{{
			CellID:                   cellID,
			AccountBindingGeneration: 1,
			Revision:                 2,
			NodeSchedulable:          &ready,
		}},
	}, nil)
	require.Error(t, err)
	require.Nil(t, res)
	require.Contains(t, err.Error(), "advisory lock retry limit")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestSetCellSchedulableFailsClosedOnAdvisoryLockRetryExhaustion(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	hashes := []string{
		strings.Repeat("a", 64),
		strings.Repeat("b", 64),
		strings.Repeat("c", 64),
		strings.Repeat("d", 64),
		strings.Repeat("e", 64),
	}

	known := make(map[string]struct{})
	for attempt := 0; attempt < maxSetCellSchedulableAttempts; attempt++ {
		preHash := hashes[0]
		postHash := hashes[attempt+1]
		preExtra := `{"tool_gateway_mode":true,"node_id":"node-a","cell_id":"cell-01","auth_mode":"login","node_schedulable":true,"subject_hash":"` + preHash + `"}`
		postExtra := `{"tool_gateway_mode":true,"node_id":"node-a","cell_id":"cell-01","auth_mode":"login","node_schedulable":true,"subject_hash":"` + postHash + `"}`

		mock.ExpectBegin()
		mock.ExpectQuery("SELECT a\\.platform, a\\.type, a\\.extra FROM accounts a WHERE a\\.id = \\$1 AND a\\.deleted_at IS NULL$").
			WithArgs(int64(101)).
			WillReturnRows(sqlmock.NewRows([]string{"platform", "type", "extra"}).AddRow("anthropic", "apikey", []byte(preExtra)))

		toLock := map[int64]struct{}{subjectHashLockKey(preHash): {}}
		for h := range known {
			toLock[subjectHashLockKey(h)] = struct{}{}
		}
		lockKeys := make([]int64, 0, len(toLock))
		for k := range toLock {
			lockKeys = append(lockKeys, k)
		}
		slices.Sort(lockKeys)
		for _, k := range lockKeys {
			mock.ExpectExec("SELECT pg_advisory_xact_lock").
				WithArgs(k).
				WillReturnResult(sqlmock.NewResult(0, 1))
		}

		mock.ExpectQuery("SELECT\\s+a\\.name,.*FROM accounts a\\s+WHERE a\\.id = \\$1 AND a\\.deleted_at IS NULL\\s+FOR UPDATE").
			WithArgs(int64(101)).
			WillReturnRows(sqlmock.NewRows([]string{
				"name", "platform", "type", "status", "schedulable", "concurrency", "priority",
				"auto_pause_on_expired", "expires_at", "rate_limit_reset_at", "overload_until", "temp_unschedulable_until", "temp_unschedulable_reason",
				"credentials", "extra", "groups",
			}).AddRow(
				"slot-a", "anthropic", "apikey", "active", false, 2, 0,
				false, nil, nil, nil, nil, "",
				[]byte(`{"base_url":"https://node-a.example","api_key":"k"}`), []byte(postExtra), "{10}",
			))
		mock.ExpectRollback()

		known[postHash] = struct{}{}
	}

	repo := &accountRepository{sql: db}
	acc, handled, err := repo.SetCellSchedulable(t.Context(), 101, true)
	require.Error(t, err)
	require.True(t, handled)
	require.Nil(t, acc)
	require.Contains(t, err.Error(), "advisory lock retry limit")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPostgresRedisCellLedgerSnapshotFleetReusesMemoizedPreflightGroupMode(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	// When PreflightVerdict is already memoized on ctx, SnapshotFleet MUST NOT issue a second
	// PostgreSQL GroupMode query; the very first query must be CellIDs.
	mock.ExpectQuery("SELECT a\\.id\\s+FROM accounts a\\s+WHERE").
		WithArgs(int64(44)).
		WillReturnRows(sqlmock.NewRows([]string{"id"}))

	adapter := NewPostgresRedisCellLedgerAdapter(nil, db, rdb, nil)
	ctx := cellgateway.WithPreflightVerdict(t.Context(), cellgateway.PreflightVerdict{
		Mode:                  cellgateway.GroupModeDedicated,
		Dedicated:             true,
		SuppressWaitHeartbeat: true,
	})
	snap, err := adapter.SnapshotFleet(ctx, cellgateway.FleetSnapshotRequest{GroupID: 44})
	require.NoError(t, err)
	require.NotNil(t, snap)
	require.Equal(t, cellgateway.GroupModeDedicated, snap.Mode)
	require.NoError(t, mock.ExpectationsWereMet())
}
