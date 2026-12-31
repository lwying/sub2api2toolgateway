//go:build unit

package repository

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/pkg/usagestats"
	"github.com/stretchr/testify/require"
)

func requireHasNonZeroBillablePredicate(t *testing.T, query string) {
	t.Helper()
	// Must exclude (0 tokens, $0, 0 image/video) deferred hops while keeping token rows,
	// $>0 non-token rows, and image/video rows.
	for _, token := range []string{
		"input_tokens > 0",
		"output_tokens > 0",
		"cache_creation_tokens > 0",
		"cache_read_tokens > 0",
		"total_cost > 0",
		"actual_cost > 0",
		"image_count",
		"video_count",
	} {
		require.Contains(t, query, token, "expected non-zero billable usage predicate in SQL:\n%s", query)
	}
}

func TestDashboardQueries_ExcludeZeroBillableDeferredHops(t *testing.T) {
	start := time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)
	end := start.Add(24 * time.Hour)

	t.Run("GetDashboardStatsWithRange", func(t *testing.T) {
		var captured []string
		db, mock := newSQLCapturingMock(t, &captured)
		repo := &usageLogRepository{sql: db}

		// Entity stats: users, api_keys, accounts
		mock.ExpectQuery("FROM users").WillReturnRows(sqlmock.NewRows([]string{"total_users", "today_new_users"}).AddRow(int64(1), int64(1)))
		mock.ExpectQuery("FROM api_keys").WillReturnRows(sqlmock.NewRows([]string{"total_api_keys", "active_api_keys"}).AddRow(int64(1), int64(1)))
		mock.ExpectQuery("FROM accounts").WillReturnRows(sqlmock.NewRows([]string{"total_accounts", "normal_accounts", "error_accounts", "ratelimit_accounts", "overload_accounts"}).AddRow(int64(1), int64(1), int64(0), int64(0), int64(0)))
		// Combined usage stats from usage_logs
		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows([]string{
			"total_requests", "total_input_tokens", "total_output_tokens", "total_cache_creation_tokens", "total_cache_read_tokens",
			"total_cost", "total_actual_cost", "total_account_cost", "total_duration_ms",
			"today_requests", "today_input_tokens", "today_output_tokens", "today_cache_creation_tokens", "today_cache_read_tokens",
			"today_cost", "today_actual_cost", "today_account_cost",
		}).AddRow(int64(45), int64(100), int64(200), int64(0), int64(0), 1.5, 1.5, 1.5, int64(45*36269), int64(45), int64(100), int64(200), int64(0), int64(0), 1.5, 1.5, 1.5))
		// Active users
		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows([]string{"active_users", "hourly_active_users"}).AddRow(int64(1), int64(1)))
		// getPerformanceStats (RPM/TPM)
		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows([]string{"request_count", "token_count"}).AddRow(int64(10), int64(500)))

		stats, err := repo.GetDashboardStatsWithRange(context.Background(), start, end)
		require.NoError(t, err)
		require.Equal(t, int64(45), stats.TotalRequests)
		require.InDelta(t, 36269.0, stats.AverageDurationMs, 0.01)
		require.NoError(t, mock.ExpectationsWereMet())

		require.Len(t, captured, 6)
		requireHasNonZeroBillablePredicate(t, captured[3]) // combinedStatsQuery
		requireHasNonZeroBillablePredicate(t, captured[5]) // getPerformanceStats
	})

	t.Run("GetUserDashboardStats", func(t *testing.T) {
		var captured []string
		db, mock := newSQLCapturingMock(t, &captured)
		repo := &usageLogRepository{sql: db}

		mock.ExpectQuery("FROM api_keys").WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(int64(1)))
		mock.ExpectQuery("FROM api_keys").WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(int64(1)))
		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows([]string{
			"total_requests", "total_input_tokens", "total_output_tokens", "total_cache_creation_tokens", "total_cache_read_tokens",
			"total_cost", "total_actual_cost", "avg_duration_ms",
		}).AddRow(int64(10), int64(100), int64(50), int64(0), int64(0), 1.0, 1.0, 36269.0))
		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows([]string{
			"today_requests", "today_input_tokens", "today_output_tokens", "today_cache_creation_tokens", "today_cache_read_tokens",
			"today_cost", "today_actual_cost",
		}).AddRow(int64(5), int64(50), int64(25), int64(0), int64(0), 0.5, 0.5))
		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows([]string{"request_count", "token_count"}).AddRow(int64(5), int64(100)))
		mock.ExpectQuery("FROM usage_logs ul").WillReturnRows(sqlmock.NewRows([]string{
			"platform", "total_requests", "total_tokens", "total_actual_cost", "today_requests", "today_tokens", "today_actual_cost",
		}))

		_, err := repo.GetUserDashboardStats(context.Background(), 7)
		require.NoError(t, err)
		require.NoError(t, mock.ExpectationsWereMet())

		require.Len(t, captured, 6)
		requireHasNonZeroBillablePredicate(t, captured[2]) // totalStatsQuery
		requireHasNonZeroBillablePredicate(t, captured[3]) // todayStatsQuery
		requireHasNonZeroBillablePredicate(t, captured[4]) // getPerformanceStats
	})

	t.Run("GetAPIKeyDashboardStats", func(t *testing.T) {
		var captured []string
		db, mock := newSQLCapturingMock(t, &captured)
		repo := &usageLogRepository{sql: db}

		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows([]string{
			"total_requests", "total_input_tokens", "total_output_tokens", "total_cache_creation_tokens", "total_cache_read_tokens",
			"total_cost", "total_actual_cost", "avg_duration_ms",
		}).AddRow(int64(10), int64(100), int64(50), int64(0), int64(0), 1.0, 1.0, 36269.0))
		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows([]string{
			"today_requests", "today_input_tokens", "today_output_tokens", "today_cache_creation_tokens", "today_cache_read_tokens",
			"today_cost", "today_actual_cost",
		}).AddRow(int64(5), int64(50), int64(25), int64(0), int64(0), 0.5, 0.5))
		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows([]string{"request_count", "token_count"}).AddRow(int64(5), int64(100)))

		_, err := repo.GetAPIKeyDashboardStats(context.Background(), 9)
		require.NoError(t, err)
		require.NoError(t, mock.ExpectationsWereMet())

		require.Len(t, captured, 3)
		requireHasNonZeroBillablePredicate(t, captured[0]) // totalStatsQuery
		requireHasNonZeroBillablePredicate(t, captured[1]) // todayStatsQuery
		requireHasNonZeroBillablePredicate(t, captured[2]) // getPerformanceStatsByAPIKey
	})

	t.Run("GetUserStats", func(t *testing.T) {
		var captured []string
		db, mock := newSQLCapturingMock(t, &captured)
		repo := &usageLogRepository{sql: db}

		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows([]string{
			"total_requests", "total_tokens", "total_cost", "input_tokens", "output_tokens", "cache_read_tokens",
		}).AddRow(int64(3), int64(30), 0.3, int64(10), int64(20), int64(0)))

		_, err := repo.GetUserStats(context.Background(), 7, start, end)
		require.NoError(t, err)
		require.NoError(t, mock.ExpectationsWereMet())
		require.Len(t, captured, 1)
		requireHasNonZeroBillablePredicate(t, captured[0])
	})
}

func TestStatsQueries_ExcludeZeroBillableDeferredHops(t *testing.T) {
	start := time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)
	end := start.Add(24 * time.Hour)

	aggCols := []string{
		"total_requests", "total_input_tokens", "total_output_tokens",
		"total_cache_tokens", "total_cache_creation_tokens", "total_cache_read_tokens",
		"total_cost", "total_actual_cost", "avg_duration_ms",
	}

	t.Run("GetUserStatsAggregated", func(t *testing.T) {
		var captured []string
		db, mock := newSQLCapturingMock(t, &captured)
		repo := &usageLogRepository{sql: db}
		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows(aggCols).AddRow(int64(1), int64(10), int64(20), int64(0), int64(0), int64(0), 0.1, 0.1, 1000.0))

		_, err := repo.GetUserStatsAggregated(context.Background(), 1, start, end)
		require.NoError(t, err)
		require.Len(t, captured, 1)
		requireHasNonZeroBillablePredicate(t, captured[0])
	})

	t.Run("GetAPIKeyStatsAggregated", func(t *testing.T) {
		var captured []string
		db, mock := newSQLCapturingMock(t, &captured)
		repo := &usageLogRepository{sql: db}
		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows(aggCols).AddRow(int64(1), int64(10), int64(20), int64(0), int64(0), int64(0), 0.1, 0.1, 1000.0))

		_, err := repo.GetAPIKeyStatsAggregated(context.Background(), 2, start, end)
		require.NoError(t, err)
		require.Len(t, captured, 1)
		requireHasNonZeroBillablePredicate(t, captured[0])
	})

	t.Run("GetAccountStatsAggregated", func(t *testing.T) {
		var captured []string
		db, mock := newSQLCapturingMock(t, &captured)
		repo := &usageLogRepository{sql: db}
		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows(aggCols).AddRow(int64(1), int64(10), int64(20), int64(0), int64(0), int64(0), 0.1, 0.1, 1000.0))

		_, err := repo.GetAccountStatsAggregated(context.Background(), 3, start, end)
		require.NoError(t, err)
		require.Len(t, captured, 1)
		requireHasNonZeroBillablePredicate(t, captured[0])
	})

	t.Run("GetModelStatsAggregated", func(t *testing.T) {
		var captured []string
		db, mock := newSQLCapturingMock(t, &captured)
		repo := &usageLogRepository{sql: db}
		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows(aggCols).AddRow(int64(1), int64(10), int64(20), int64(0), int64(0), int64(0), 0.1, 0.1, 1000.0))

		_, err := repo.GetModelStatsAggregated(context.Background(), "claude-sonnet-4", start, end)
		require.NoError(t, err)
		require.Len(t, captured, 1)
		requireHasNonZeroBillablePredicate(t, captured[0])
	})

	t.Run("GetDailyStatsAggregated", func(t *testing.T) {
		var captured []string
		db, mock := newSQLCapturingMock(t, &captured)
		repo := &usageLogRepository{sql: db}
		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows([]string{
			"date", "total_requests", "total_input_tokens", "total_output_tokens",
			"total_cache_tokens", "total_cost", "total_actual_cost", "avg_duration_ms",
		}))

		_, err := repo.GetDailyStatsAggregated(context.Background(), 1, start, end)
		require.NoError(t, err)
		require.Len(t, captured, 1)
		requireHasNonZeroBillablePredicate(t, captured[0])
	})

	t.Run("GetGlobalStats", func(t *testing.T) {
		var captured []string
		db, mock := newSQLCapturingMock(t, &captured)
		repo := &usageLogRepository{sql: db}
		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows([]string{
			"total_requests", "total_input_tokens", "total_output_tokens",
			"total_cache_tokens", "total_cost", "total_actual_cost", "avg_duration_ms",
		}).AddRow(int64(1), int64(10), int64(20), int64(0), 0.1, 0.1, 1000.0))

		_, err := repo.GetGlobalStats(context.Background(), start, end)
		require.NoError(t, err)
		require.Len(t, captured, 1)
		requireHasNonZeroBillablePredicate(t, captured[0])
	})

	t.Run("GetAccountTodayAndWindowStats", func(t *testing.T) {
		var captured []string
		db, mock := newSQLCapturingMock(t, &captured)
		repo := &usageLogRepository{sql: db}

		acctCols := []string{"requests", "tokens", "cost", "standard_cost", "user_cost"}
		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows(acctCols).AddRow(int64(1), int64(30), 0.1, 0.1, 0.1))
		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows(acctCols).AddRow(int64(1), int64(30), 0.1, 0.1, 0.1))
		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows([]string{"account_id", "requests", "tokens", "cost", "standard_cost", "user_cost"}).AddRow(int64(3), int64(1), int64(30), 0.1, 0.1, 0.1))

		_, err := repo.GetAccountTodayStats(context.Background(), 3)
		require.NoError(t, err)
		_, err = repo.GetAccountWindowStats(context.Background(), 3, start)
		require.NoError(t, err)
		_, err = repo.GetAccountWindowStatsBatch(context.Background(), []int64{3}, start)
		require.NoError(t, err)
		require.Len(t, captured, 3)
		for _, q := range captured {
			requireHasNonZeroBillablePredicate(t, q)
		}
	})

	t.Run("GetAccountUsageStats", func(t *testing.T) {
		var captured []string
		db, mock := newSQLCapturingMock(t, &captured)
		repo := &usageLogRepository{sql: db}

		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows([]string{"date", "requests", "tokens", "cost", "actual_cost", "user_cost"}))
		mock.ExpectQuery("AVG\\(duration_ms\\)").WillReturnRows(sqlmock.NewRows([]string{"avg_duration_ms"}).AddRow(36269.0))
		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows([]string{
			"model", "requests", "input_tokens", "output_tokens", "cache_creation_tokens", "cache_read_tokens", "total_tokens", "cost", "actual_cost", "account_cost",
		}))
		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows([]string{"endpoint", "requests", "total_tokens", "cost", "actual_cost", "account_cost"}))
		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows([]string{"endpoint", "requests", "total_tokens", "cost", "actual_cost", "account_cost"}))

		_, err := repo.GetAccountUsageStats(context.Background(), 3, start, end)
		require.NoError(t, err)
		require.Len(t, captured, 5)
		requireHasNonZeroBillablePredicate(t, captured[0]) // daily history
		requireHasNonZeroBillablePredicate(t, captured[1]) // avg duration
		requireHasNonZeroBillablePredicate(t, captured[2]) // models breakdown
		requireHasNonZeroBillablePredicate(t, captured[3]) // inbound endpoints
		requireHasNonZeroBillablePredicate(t, captured[4]) // upstream endpoints
	})
}

func TestTrendAndDashboardAggregationQueries_ExcludeZeroBillableDeferredHops(t *testing.T) {
	start := time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)
	end := start.Add(24 * time.Hour)

	t.Run("GetAPIKeyUsageTrend", func(t *testing.T) {
		var captured []string
		db, mock := newSQLCapturingMock(t, &captured)
		repo := &usageLogRepository{sql: db}
		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows([]string{"date", "api_key_id", "key_name", "requests", "tokens"}))

		_, err := repo.GetAPIKeyUsageTrend(context.Background(), start, end, "day", 10)
		require.NoError(t, err)
		require.Len(t, captured, 1)
		requireHasNonZeroBillablePredicate(t, captured[0])
		require.Contains(t, captured[0], "u.input_tokens > 0")
	})

	t.Run("GetUserUsageTrend", func(t *testing.T) {
		var captured []string
		db, mock := newSQLCapturingMock(t, &captured)
		repo := &usageLogRepository{sql: db}
		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows([]string{"date", "user_id", "email", "username", "requests", "tokens", "cost", "actual_cost"}))

		_, err := repo.GetUserUsageTrend(context.Background(), start, end, "day", 10, "tokens")
		require.NoError(t, err)
		require.Len(t, captured, 1)
		requireHasNonZeroBillablePredicate(t, captured[0])
		require.Contains(t, captured[0], "u.input_tokens > 0")
	})

	t.Run("GetUserSpendingRanking", func(t *testing.T) {
		var captured []string
		db, mock := newSQLCapturingMock(t, &captured)
		repo := &usageLogRepository{sql: db}
		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows([]string{"user_id", "email", "username", "actual_cost", "requests", "tokens", "total_actual_cost", "total_requests", "total_tokens"}))

		_, err := repo.GetUserSpendingRanking(context.Background(), start, end, 10)
		require.NoError(t, err)
		require.Len(t, captured, 1)
		requireHasNonZeroBillablePredicate(t, captured[0])
		require.Contains(t, captured[0], "u.input_tokens > 0")
	})

	t.Run("GetUserUsageTrendByUserID", func(t *testing.T) {
		var captured []string
		db, mock := newSQLCapturingMock(t, &captured)
		repo := &usageLogRepository{sql: db}
		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows([]string{"date", "requests", "input_tokens", "output_tokens", "cache_creation_tokens", "cache_read_tokens", "total_tokens", "cost", "actual_cost"}))

		_, err := repo.GetUserUsageTrendByUserID(context.Background(), 7, start, end, "day")
		require.NoError(t, err)
		require.Len(t, captured, 1)
		requireHasNonZeroBillablePredicate(t, captured[0])
	})

	t.Run("GetUsageTrendWithUsageFilters_default_excludes_zero_billable", func(t *testing.T) {
		var captured []string
		db, mock := newSQLCapturingMock(t, &captured)
		repo := &usageLogRepository{sql: db}
		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows([]string{"date", "requests", "input_tokens", "output_tokens", "cache_creation_tokens", "cache_read_tokens", "total_tokens", "cost", "actual_cost"}))

		_, err := repo.GetUsageTrendWithUsageFilters(context.Background(), start, end, "day", usagestats.UsageLogFilters{UserID: 7})
		require.NoError(t, err)
		require.Len(t, captured, 1)
		requireHasNonZeroBillablePredicate(t, captured[0])
	})

	t.Run("GetModelStatsWithFilters_default_excludes_zero_billable", func(t *testing.T) {
		var captured []string
		db, mock := newSQLCapturingMock(t, &captured)
		repo := &usageLogRepository{sql: db}
		mock.ExpectQuery("FROM usage_logs").WillReturnRows(sqlmock.NewRows([]string{"model", "requests", "input_tokens", "output_tokens", "cache_creation_tokens", "cache_read_tokens", "total_tokens", "cost", "actual_cost", "account_cost"}))

		_, err := repo.GetModelStatsWithFilters(context.Background(), start, end, 7, 0, 0, 0, nil, nil, nil)
		require.NoError(t, err)
		require.Len(t, captured, 1)
		requireHasNonZeroBillablePredicate(t, captured[0])
	})

	t.Run("GetGroupStatsWithFilters_default_excludes_zero_billable", func(t *testing.T) {
		var captured []string
		db, mock := newSQLCapturingMock(t, &captured)
		repo := &usageLogRepository{sql: db}
		mock.ExpectQuery("FROM usage_logs ul").WillReturnRows(sqlmock.NewRows([]string{"group_id", "group_name", "requests", "total_tokens", "cost", "actual_cost", "account_cost"}))

		_, err := repo.GetGroupStatsWithFilters(context.Background(), start, end, 7, 0, 0, 0, nil, nil, nil)
		require.NoError(t, err)
		require.Len(t, captured, 1)
		requireHasNonZeroBillablePredicate(t, captured[0])
		require.Contains(t, captured[0], "ul.input_tokens > 0")
	})

	t.Run("GetUserBreakdownStats", func(t *testing.T) {
		var captured []string
		db, mock := newSQLCapturingMock(t, &captured)
		repo := &usageLogRepository{sql: db}
		mock.ExpectQuery("FROM usage_logs ul").WillReturnRows(sqlmock.NewRows([]string{"user_id", "email", "requests", "input_tokens", "output_tokens", "cache_tokens", "total_tokens", "cost", "actual_cost", "account_cost"}))

		_, err := repo.GetUserBreakdownStats(context.Background(), start, end, usagestats.UserBreakdownDimension{}, 10)
		require.NoError(t, err)
		require.Len(t, captured, 1)
		requireHasNonZeroBillablePredicate(t, captured[0])
		require.Contains(t, captured[0], "ul.input_tokens > 0")
	})

	t.Run("DashboardAggregation_insertHourlyActiveUsers_and_upsertHourlyAggregates", func(t *testing.T) {
		var captured []string
		db, mock := newSQLCapturingMock(t, &captured)
		aggRepo := &dashboardAggregationRepository{sql: db}

		mock.ExpectExec("INSERT INTO usage_dashboard_hourly_users").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec("INSERT INTO usage_dashboard_hourly").WillReturnResult(sqlmock.NewResult(0, 1))

		require.NoError(t, aggRepo.insertHourlyActiveUsers(context.Background(), start, end))
		require.NoError(t, aggRepo.upsertHourlyAggregates(context.Background(), start, end))
		require.NoError(t, mock.ExpectationsWereMet())

		require.Len(t, captured, 2)
		requireHasNonZeroBillablePredicate(t, captured[0])
		requireHasNonZeroBillablePredicate(t, captured[1])
	})
}

func TestNonZeroBillableUsagePredicate_AliasQualification(t *testing.T) {
	unqualified := nonZeroBillableUsagePredicate("")
	qualified := nonZeroBillableUsagePredicate("ul")

	require.True(t, strings.HasPrefix(unqualified, "(") && strings.HasSuffix(unqualified, ")"))
	require.NotContains(t, unqualified, "ul.")
	require.Contains(t, qualified, "ul.input_tokens > 0")
	require.Contains(t, qualified, "ul.total_cost > 0")
	require.Contains(t, qualified, "COALESCE(ul.image_count, 0) > 0")
	require.Contains(t, qualified, "COALESCE(ul.video_count, 0) > 0")
}
