//go:build unit

package repository

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestOpsInsertErrorLogSQLAndArgs_BindsRetryAfterSeconds(t *testing.T) {
	sqlLower := strings.ToLower(insertOpsErrorLogSQL)
	require.Contains(t, sqlLower, "retry_after_seconds")
	require.Contains(t, sqlLower, "$39")

	retryAfter := 45
	args := opsInsertErrorLogArgs(&service.OpsInsertErrorLogInput{
		RetryAfterSeconds: &retryAfter,
	})
	require.Len(t, args, 39)
	encoded, ok := args[38].(sql.NullInt64)
	require.True(t, ok)
	require.True(t, encoded.Valid)
	require.EqualValues(t, 45, encoded.Int64)

	argsNil := opsInsertErrorLogArgs(&service.OpsInsertErrorLogInput{})
	require.Len(t, argsNil, 39)
	encodedNil, ok := argsNil[38].(sql.NullInt64)
	require.True(t, ok)
	require.False(t, encodedNil.Valid)

	zero := 0
	argsZero := opsInsertErrorLogArgs(&service.OpsInsertErrorLogInput{RetryAfterSeconds: &zero})
	encodedZero, ok := argsZero[38].(sql.NullInt64)
	require.True(t, ok)
	require.False(t, encodedZero.Valid)

	neg := -10
	argsNeg := opsInsertErrorLogArgs(&service.OpsInsertErrorLogInput{RetryAfterSeconds: &neg})
	encodedNeg, ok := argsNeg[38].(sql.NullInt64)
	require.True(t, ok)
	require.False(t, encodedNeg.Valid)
}

func TestOpsRepository_GetAndListErrorLogs_ReturnsRetryAfterSeconds(t *testing.T) {
	now := time.Date(2026, 12, 31, 1, 2, 3, 0, time.UTC)

	t.Run("GetErrorLogByID_scans_retry_after_seconds", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()
		repo := NewOpsRepository(db)

		cols := []string{
			"id", "created_at", "error_phase", "error_type", "error_owner", "error_source",
			"severity", "status_code", "platform", "model", "resolved", "resolved_at",
			"resolved_by_user_id", "client_request_id", "request_id", "error_message",
			"error_body", "upstream_status_code", "upstream_error_message", "upstream_error_detail",
			"upstream_errors", "is_business_limited", "user_id", "user_email", "api_key_id",
			"account_id", "account_name", "group_id", "group_name", "client_ip", "request_path",
			"stream", "inbound_endpoint", "upstream_endpoint", "requested_model", "upstream_model",
			"request_type", "user_agent", "auth_latency_ms", "routing_latency_ms",
			"upstream_latency_ms", "response_latency_ms", "time_to_first_token_ms",
			"api_key_prefix", "api_key_name", "api_key_deleted_at", "retry_after_seconds",
		}
		rows := sqlmock.NewRows(cols).AddRow(
			int64(101), now, "routing", "rate_limit_error", "platform", "gateway",
			"P3", int64(429), "anthropic", "claude-sonnet-4-5", false, nil,
			nil, "creq-1", "req-1", "rate limited",
			`{"type":"error"}`, nil, "", "",
			"", true, int64(7), "u@example.com", int64(8),
			int64(9), "cell-1", int64(10), "grp-1", "127.0.0.1", "/v1/messages",
			false, "/v1/messages", "/v1/messages", "claude-sonnet-4-5", "",
			int64(1), "claude-cli/2.1", nil, nil,
			nil, nil, nil,
			"sk-12345", "k1", nil, int64(77),
		)
		mock.ExpectQuery("SELECT[\\s\\S]*retry_after_seconds[\\s\\S]*FROM ops_error_logs").
			WithArgs(int64(101)).
			WillReturnRows(rows)

		detail, err := repo.GetErrorLogByID(context.Background(), 101)
		require.NoError(t, err)
		require.NotNil(t, detail.RetryAfterSeconds)
		require.Equal(t, 77, *detail.RetryAfterSeconds)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("ListErrorLogs_scans_retry_after_seconds_and_null", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()
		repo := NewOpsRepository(db)

		mock.ExpectQuery("SELECT COUNT\\(\\*\\) FROM ops_error_logs").
			WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(2))

		cols := []string{
			"id", "created_at", "error_phase", "error_type", "error_owner", "error_source",
			"severity", "status_code", "platform", "model", "resolved", "resolved_at",
			"resolved_by_user_id", "resolved_by_email", "client_request_id", "request_id",
			"error_message", "user_id", "user_email", "api_key_id", "account_id", "account_name",
			"group_id", "group_name", "client_ip", "request_path", "stream", "inbound_endpoint",
			"upstream_endpoint", "requested_model", "upstream_model", "user_agent", "request_type",
			"api_key_name", "api_key_deleted_at", "retry_after_seconds",
		}
		rows := sqlmock.NewRows(cols).
			AddRow(
				int64(201), now, "routing", "rate_limit_error", "platform", "gateway",
				"P3", int64(429), "anthropic", "claude-sonnet-4-5", false, nil,
				nil, "", "creq-2", "req-2",
				"rate limited", int64(7), "u@example.com", int64(8), int64(9), "cell-1",
				int64(10), "grp-1", "127.0.0.1", "/v1/messages", false, "/v1/messages",
				"/v1/messages", "claude-sonnet-4-5", "", "claude-cli/2.1", int64(1),
				"k1", nil, int64(60),
			).
			AddRow(
				int64(202), now, "upstream", "api_error", "provider", "upstream_http",
				"P1", int64(500), "anthropic", "claude-sonnet-4-5", false, nil,
				nil, "", "creq-3", "req-3",
				"server error", int64(7), "u@example.com", int64(8), int64(9), "cell-1",
				int64(10), "grp-1", "127.0.0.1", "/v1/messages", false, "/v1/messages",
				"/v1/messages", "claude-sonnet-4-5", "", "claude-cli/2.1", int64(1),
				"k1", nil, nil,
			)
		mock.ExpectQuery("SELECT[\\s\\S]*retry_after_seconds[\\s\\S]*FROM ops_error_logs").
			WillReturnRows(rows)

		list, err := repo.ListErrorLogs(context.Background(), &service.OpsErrorLogFilter{Page: 1, PageSize: 20})
		require.NoError(t, err)
		require.Len(t, list.Errors, 2)
		require.NotNil(t, list.Errors[0].RetryAfterSeconds)
		require.Equal(t, 60, *list.Errors[0].RetryAfterSeconds)
		require.Nil(t, list.Errors[1].RetryAfterSeconds)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}
