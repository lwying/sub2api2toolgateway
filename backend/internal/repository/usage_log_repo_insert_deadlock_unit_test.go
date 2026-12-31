//go:build unit

package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

func TestBuildUsageLogBatchInsertQuery_CanonicalSortPreservesCallerIndexMapping(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)

	logC := &service.UsageLog{
		UserID:    30,
		APIKeyID:  300,
		AccountID: 3,
		RequestID: "req-c",
		Model:     "claude-sonnet-4",
		CreatedAt: now,
	}
	logA2 := &service.UsageLog{
		UserID:    10,
		APIKeyID:  200,
		AccountID: 2,
		RequestID: "req-a",
		Model:     "claude-sonnet-4",
		CreatedAt: now,
	}
	logA1 := &service.UsageLog{
		UserID:    20,
		APIKeyID:  100,
		AccountID: 1,
		RequestID: "req-a",
		Model:     "claude-sonnet-4",
		CreatedAt: now,
	}
	logB := &service.UsageLog{
		UserID:    15,
		APIKeyID:  150,
		AccountID: 4,
		RequestID: "req-b",
		Model:     "claude-sonnet-4",
		CreatedAt: now,
	}

	keyC := usageLogBatchKey(logC.RequestID, logC.APIKeyID)
	keyA2 := usageLogBatchKey(logA2.RequestID, logA2.APIKeyID)
	keyA1 := usageLogBatchKey(logA1.RequestID, logA1.APIKeyID)
	keyB := usageLogBatchKey(logB.RequestID, logB.APIKeyID)

	// Unsorted caller order: [C(idx=0), A2(idx=1), A1(idx=2), B(idx=3)]
	keys := []string{keyC, keyA2, keyA1, keyB}
	keysCopy := append([]string(nil), keys...)
	preparedByKey := map[string]usageLogInsertPrepared{
		keyC:  prepareUsageLogInsert(logC),
		keyA2: prepareUsageLogInsert(logA2),
		keyA1: prepareUsageLogInsert(logA1),
		keyB:  prepareUsageLogInsert(logB),
	}

	_, args := buildUsageLogBatchInsertQuery(keys, preparedByKey)

	// Caller's keys slice must not be mutated.
	require.Equal(t, keysCopy, keys)

	stride := len(usageLogInsertArgTypes) + 1 // input_idx + 64 columns
	require.Len(t, args, 4*stride)

	type rowSummary struct {
		inputIdx  int
		userID    int64
		apiKeyID  int64
		accountID int64
		requestID string
	}
	got := make([]rowSummary, 0, 4)
	for i := 0; i < 4; i++ {
		base := i * stride
		got = append(got, rowSummary{
			inputIdx:  args[base].(int),
			userID:    args[base+1].(int64),
			apiKeyID:  args[base+2].(int64),
			accountID: args[base+3].(int64),
			requestID: args[base+4].(string),
		})
	}

	// Canonical order by (request_id, api_key_id, user_id, account_id):
	// A1 (orig idx 2), A2 (orig idx 1), B (orig idx 3), C (orig idx 0)
	require.Equal(t, []rowSummary{
		{inputIdx: 2, userID: 20, apiKeyID: 100, accountID: 1, requestID: "req-a"},
		{inputIdx: 1, userID: 10, apiKeyID: 200, accountID: 2, requestID: "req-a"},
		{inputIdx: 3, userID: 15, apiKeyID: 150, accountID: 4, requestID: "req-b"},
		{inputIdx: 0, userID: 30, apiKeyID: 300, accountID: 3, requestID: "req-c"},
	}, got)
}

func TestBuildUsageLogBestEffortInsertQuery_CanonicalSortOrder(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)

	p1 := prepareUsageLogInsert(&service.UsageLog{UserID: 5, APIKeyID: 20, AccountID: 9, RequestID: "req-z", Model: "m", CreatedAt: now})
	p2 := prepareUsageLogInsert(&service.UsageLog{UserID: 4, APIKeyID: 10, AccountID: 8, RequestID: "req-a", Model: "m", CreatedAt: now})
	p3 := prepareUsageLogInsert(&service.UsageLog{UserID: 2, APIKeyID: 10, AccountID: 7, RequestID: "req-a", Model: "m", CreatedAt: now})
	p4 := prepareUsageLogInsert(&service.UsageLog{UserID: 2, APIKeyID: 10, AccountID: 3, RequestID: "req-a", Model: "m", CreatedAt: now})

	input := []usageLogInsertPrepared{p1, p2, p3, p4}
	_, args := buildUsageLogBestEffortInsertQuery(input)

	// Input slice must not be mutated.
	require.Equal(t, "req-z", input[0].requestID)

	stride := len(usageLogInsertArgTypes)
	require.Len(t, args, 4*stride)

	type rowKey struct {
		requestID string
		apiKeyID  int64
		userID    int64
		accountID int64
	}
	got := make([]rowKey, 0, 4)
	for i := 0; i < 4; i++ {
		base := i * stride
		got = append(got, rowKey{
			userID:    args[base].(int64),
			apiKeyID:  args[base+1].(int64),
			accountID: args[base+2].(int64),
			requestID: args[base+3].(string),
		})
	}

	require.Equal(t, []rowKey{
		{requestID: "req-a", apiKeyID: 10, userID: 2, accountID: 3},
		{requestID: "req-a", apiKeyID: 10, userID: 2, accountID: 7},
		{requestID: "req-a", apiKeyID: 10, userID: 4, accountID: 8},
		{requestID: "req-z", apiKeyID: 20, userID: 5, accountID: 9},
	}, got)
}

func TestFlushBestEffortBatch_Deadlock40P01RetriesAndSucceeds(t *testing.T) {
	db, mock := newSQLMock(t)
	repo := newUsageLogRepositoryWithSQL(nil, db)

	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	req1 := usageLogBestEffortRequest{
		prepared: prepareUsageLogInsert(&service.UsageLog{UserID: 1, APIKeyID: 2, AccountID: 3, RequestID: "req-dl-2", Model: "m", CreatedAt: now}),
		apiKeyID: 2,
		resultCh: make(chan error, 1),
	}
	req2 := usageLogBestEffortRequest{
		prepared: prepareUsageLogInsert(&service.UsageLog{UserID: 1, APIKeyID: 2, AccountID: 3, RequestID: "req-dl-1", Model: "m", CreatedAt: now}),
		apiKeyID: 2,
		resultCh: make(chan error, 1),
	}

	deadlockErr := &pq.Error{Code: "40P01", Message: "deadlock detected"}
	mock.ExpectExec("WITH input").WillReturnError(deadlockErr)
	mock.ExpectExec("WITH input").WillReturnResult(sqlmock.NewResult(0, 2))

	repo.flushBestEffortBatch(db, []usageLogBestEffortRequest{req1, req2})

	require.NoError(t, <-req1.resultCh)
	require.NoError(t, <-req2.resultCh)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestFlushBestEffortBatch_DeadlockFallbackSingleRowRetriesAndSucceeds(t *testing.T) {
	db, mock := newSQLMock(t)
	repo := newUsageLogRepositoryWithSQL(nil, db)

	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	req := usageLogBestEffortRequest{
		prepared: prepareUsageLogInsert(&service.UsageLog{UserID: 1, APIKeyID: 2, AccountID: 3, RequestID: "req-fb-1", Model: "m", CreatedAt: now}),
		apiKeyID: 2,
		resultCh: make(chan error, 1),
	}

	// Non-deadlock error triggers per-row fallback; first fallback attempt hits 40P01 deadlock, retry succeeds.
	mock.ExpectExec("WITH input").WillReturnError(&pq.Error{Code: "57014", Message: "canceling statement due to statement timeout"})
	mock.ExpectExec("INSERT INTO usage_logs").WillReturnError(&pq.Error{Code: "40P01", Message: "deadlock detected"})
	mock.ExpectExec("INSERT INTO usage_logs").WillReturnResult(sqlmock.NewResult(0, 1))

	repo.flushBestEffortBatch(db, []usageLogBestEffortRequest{req})

	require.NoError(t, <-req.resultCh)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestFlushCreateBatch_Deadlock40P01RetriesAndPreservesCallerResults(t *testing.T) {
	db, mock := newSQLMock(t)
	repo := newUsageLogRepositoryWithSQL(nil, db)

	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	logB := &service.UsageLog{UserID: 2, APIKeyID: 20, AccountID: 200, RequestID: "req-create-b", Model: "m", CreatedAt: now}
	logA := &service.UsageLog{UserID: 1, APIKeyID: 10, AccountID: 100, RequestID: "req-create-a", Model: "m", CreatedAt: now}

	reqB := usageLogCreateRequest{
		log:      logB,
		prepared: prepareUsageLogInsert(logB),
		shared:   &usageLogCreateShared{},
		resultCh: make(chan usageLogCreateResult, 1),
	}
	reqA := usageLogCreateRequest{
		log:      logA,
		prepared: prepareUsageLogInsert(logA),
		shared:   &usageLogCreateShared{},
		resultCh: make(chan usageLogCreateResult, 1),
	}

	payload, err := json.Marshal([]usageLogBatchRow{
		{RequestID: "req-create-b", APIKeyID: 20, ID: 2001, CreatedAt: now, Inserted: true},
		{RequestID: "req-create-a", APIKeyID: 10, ID: 1001, CreatedAt: now, Inserted: false},
	})
	require.NoError(t, err)

	mock.ExpectQuery("WITH input").WillReturnError(&pq.Error{Code: "40P01", Message: "deadlock detected"})
	mock.ExpectQuery("WITH input").WillReturnRows(sqlmock.NewRows([]string{"coalesce"}).AddRow(payload))

	repo.flushCreateBatch(db, []usageLogCreateRequest{reqB, reqA})

	resB := <-reqB.resultCh
	resA := <-reqA.resultCh
	require.NoError(t, resB.err)
	require.True(t, resB.inserted)
	require.Equal(t, int64(2001), logB.ID)

	require.NoError(t, resA.err)
	require.False(t, resA.inserted)
	require.Equal(t, int64(1001), logA.ID)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestCreateSingle_Deadlock40P01RetriesAndSucceeds(t *testing.T) {
	db, mock := newSQLMock(t)
	repo := &usageLogRepository{sql: db}

	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	log := &service.UsageLog{UserID: 1, APIKeyID: 2, AccountID: 3, RequestID: "req-single-dl", Model: "m", CreatedAt: now}

	mock.ExpectQuery("INSERT INTO usage_logs").WillReturnError(&pq.Error{Code: "40P01", Message: "deadlock detected"})
	mock.ExpectQuery("INSERT INTO usage_logs").WillReturnRows(sqlmock.NewRows([]string{"id", "created_at"}).AddRow(int64(77), now))

	inserted, err := repo.createSingle(context.Background(), db, log)
	require.NoError(t, err)
	require.True(t, inserted)
	require.Equal(t, int64(77), log.ID)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRetryOnPGDeadlock_RespectsContextCancelAndBoundsRetries(t *testing.T) {
	t.Run("bounds_retries_on_persistent_deadlock", func(t *testing.T) {
		attempts := 0
		err := retryOnPGDeadlock(context.Background(), func() error {
			attempts++
			return &pq.Error{Code: "40P01", Message: "deadlock detected"}
		})
		require.Error(t, err)
		require.True(t, isPGDeadlockError(err))
		require.Equal(t, usageLogDeadlockMaxRetries+1, attempts)
	})

	t.Run("does_not_retry_non_deadlock_error", func(t *testing.T) {
		attempts := 0
		err := retryOnPGDeadlock(context.Background(), func() error {
			attempts++
			return &pq.Error{Code: "57014", Message: "statement timeout"}
		})
		require.Error(t, err)
		require.Equal(t, 1, attempts)
	})

	t.Run("stops_immediately_when_ctx_canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		attempts := 0
		err := retryOnPGDeadlock(ctx, func() error {
			attempts++
			return &pq.Error{Code: "40P01", Message: "deadlock detected"}
		})
		require.ErrorIs(t, err, context.Canceled)
		require.True(t, isPGDeadlockError(err), "backoff cancellation must preserve 40P01 cause: %v", err)
		require.Equal(t, 1, attempts)
	})

	t.Run("retries_sqlstate_interface_carrier", func(t *testing.T) {
		attempts := 0
		err := retryOnPGDeadlock(context.Background(), func() error {
			attempts++
			if attempts == 1 {
				return sqlStateOnlyDeadlockErr{}
			}
			return nil
		})
		require.NoError(t, err)
		require.Equal(t, 2, attempts)
	})
}

type sqlStateOnlyDeadlockErr struct{}

func (sqlStateOnlyDeadlockErr) Error() string    { return "pgx backend error" }
func (sqlStateOnlyDeadlockErr) SQLState() string { return "40P01" }

// txLikeSQLExecutor mimics a non-*sql.DB transactional executor (such as *sql.Tx or *dbent.Tx).
type txLikeSQLExecutor struct {
	inner sqlExecutor
}

func (e txLikeSQLExecutor) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return e.inner.ExecContext(ctx, query, args...)
}

func (e txLikeSQLExecutor) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return e.inner.QueryContext(ctx, query, args...)
}

func TestDeadlockRetry_SkipsInsideTransaction(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	deadlockErr := &pq.Error{Code: "40P01", Message: "deadlock detected"}

	t.Run("createSingle_skips_retry_on_non_sqlDB_executor", func(t *testing.T) {
		db, mock := newSQLMock(t)
		txExec := txLikeSQLExecutor{inner: db}
		repo := &usageLogRepository{sql: txExec}
		log := &service.UsageLog{UserID: 1, APIKeyID: 2, AccountID: 3, RequestID: "req-tx-exec", Model: "m", CreatedAt: now}

		mock.ExpectQuery("INSERT INTO usage_logs").WillReturnError(deadlockErr)

		inserted, err := repo.createSingle(context.Background(), txExec, log)
		require.False(t, inserted)
		require.Error(t, err)
		require.True(t, errors.Is(err, deadlockErr))
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("createSingle_skips_retry_when_TxFromContext_present", func(t *testing.T) {
		db, mock := newSQLMock(t)
		repo := &usageLogRepository{sql: db}
		log := &service.UsageLog{UserID: 1, APIKeyID: 2, AccountID: 3, RequestID: "req-tx-ctx", Model: "m", CreatedAt: now}
		txCtx := dbent.NewTxContext(context.Background(), &dbent.Tx{})

		mock.ExpectQuery("INSERT INTO usage_logs").WillReturnError(deadlockErr)

		inserted, err := repo.createSingle(txCtx, db, log)
		require.False(t, inserted)
		require.Error(t, err)
		require.True(t, errors.Is(err, deadlockErr))
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("execUsageLogInsertNoResult_skips_retry_on_non_sqlDB_executor", func(t *testing.T) {
		db, mock := newSQLMock(t)
		txExec := txLikeSQLExecutor{inner: db}
		prepared := prepareUsageLogInsert(&service.UsageLog{UserID: 1, APIKeyID: 2, AccountID: 3, RequestID: "req-nores-tx", Model: "m", CreatedAt: now})

		mock.ExpectExec("INSERT INTO usage_logs").WillReturnError(deadlockErr)

		err := execUsageLogInsertNoResult(context.Background(), txExec, prepared)
		require.Error(t, err)
		require.True(t, errors.Is(err, deadlockErr))
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("execUsageLogInsertNoResult_skips_retry_when_TxFromContext_present", func(t *testing.T) {
		db, mock := newSQLMock(t)
		prepared := prepareUsageLogInsert(&service.UsageLog{UserID: 1, APIKeyID: 2, AccountID: 3, RequestID: "req-nores-ctx", Model: "m", CreatedAt: now})
		txCtx := dbent.NewTxContext(context.Background(), &dbent.Tx{})

		mock.ExpectExec("INSERT INTO usage_logs").WillReturnError(deadlockErr)

		err := execUsageLogInsertNoResult(txCtx, db, prepared)
		require.Error(t, err)
		require.True(t, errors.Is(err, deadlockErr))
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestCreateSingle_DeadlockBackoffCancelMarksNotPersistedAndPreservesCause(t *testing.T) {
	db, mock := newSQLMock(t)
	repo := &usageLogRepository{sql: db}

	ctx, cancel := context.WithCancel(context.Background())
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	log := &service.UsageLog{UserID: 1, APIKeyID: 2, AccountID: 3, RequestID: "req-cancel-dl", Model: "m", CreatedAt: now}

	// Cancel ctx during the first attempt's deadlock return so backoff immediately observes ctx.Done().
	mock.ExpectQuery("INSERT INTO usage_logs").WillDelayFor(0).WillReturnError(&pq.Error{Code: "40P01", Message: "deadlock detected"})
	// Trigger cancellation shortly after createSingle starts (during 10-30ms backoff window).
	go func() {
		time.Sleep(2 * time.Millisecond)
		cancel()
	}()

	inserted, err := repo.createSingle(ctx, db, log)
	require.False(t, inserted)
	require.Error(t, err)
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, isPGDeadlockError(err), "must preserve 40P01 cause: %v", err)
	require.True(t, service.IsUsageLogCreateNotPersisted(err), "must mark backoff-canceled createSingle as NotPersisted")
	require.NoError(t, mock.ExpectationsWereMet())
}
