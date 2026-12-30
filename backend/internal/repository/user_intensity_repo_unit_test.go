//go:build unit

package repository

import (
	"context"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestUserIntensityRepoSQLQueryAndUTCArgs(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	repo := NewUserIntensityRepository(db)

	loc := time.FixedZone("CST", 8*3600)
	since7d := time.Date(2026, 6, 1, 20, 0, 0, 0, loc)
	since5h := time.Date(2026, 6, 8, 15, 0, 0, 0, loc)

	rows := sqlmock.NewRows([]string{"cost_7d", "cost_5h"}).AddRow(123.45, 19.25)
	mock.ExpectQuery(`SELECT COALESCE\(SUM\(total_cost\), 0\), COALESCE\(SUM\(CASE WHEN created_at >= \$3 THEN total_cost ELSE 0 END\), 0\) FROM usage_logs WHERE user_id = \$1 AND created_at >= \$2`).
		WithArgs(int64(42), since7d.UTC(), since5h.UTC()).
		WillReturnRows(rows)

	got, err := repo.GetUserWindowCosts(context.Background(), 42, since7d, since5h)
	require.NoError(t, err)
	require.InDelta(t, 123.45, got.Cost7d, 1e-9)
	require.InDelta(t, 19.25, got.Cost5h, 1e-9)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestUserIntensityCacheRedisRoundTripAndKeyFormat(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer func() { _ = rdb.Close() }()

	cache := NewUserIntensityCache(rdb)
	ctx := context.Background()

	// Miss returns (nil, false, nil)
	entry, hit, err := cache.GetUserIntensity(ctx, 42)
	require.NoError(t, err)
	require.False(t, hit)
	require.Nil(t, entry)

	// Set writes compact JSON under tg_user_tier:<user_id> with TTL
	at := time.Date(2026, 6, 8, 12, 0, 0, 0, time.UTC)
	want := service.UserIntensityCacheEntry{
		Tier:       service.UserIntensityHeavy,
		Cost5h:     21.4,
		DailyAvg7d: 42.1,
		At:         at,
	}
	require.NoError(t, cache.SetUserIntensity(ctx, 42, want, 300*time.Second))

	require.True(t, mr.Exists("tg_user_tier:42"), "must use key tg_user_tier:<user_id>")
	require.Equal(t, 300*time.Second, mr.TTL("tg_user_tier:42"))

	// Get returns exact entry
	got, hit, err := cache.GetUserIntensity(ctx, 42)
	require.NoError(t, err)
	require.True(t, hit)
	require.NotNil(t, got)
	require.Equal(t, want.Tier, got.Tier)
	require.InDelta(t, want.Cost5h, got.Cost5h, 1e-9)
	require.InDelta(t, want.DailyAvg7d, got.DailyAvg7d, 1e-9)
	require.True(t, want.At.Equal(got.At))

	// Corrupt JSON in Redis is treated as a cache miss and purged so SQL self-heals immediately
	require.NoError(t, mr.Set("tg_user_tier:77", "{corrupt-json"))
	got, hit, err = cache.GetUserIntensity(ctx, 77)
	require.NoError(t, err)
	require.False(t, hit)
	require.Nil(t, got)
	require.False(t, mr.Exists("tg_user_tier:77"), "corrupt entry must be purged on read")

	// Invalid payload (negative cost or zero timestamp) is also treated as a cache miss and purged
	require.NoError(t, mr.Set("tg_user_tier:78", `{"tier":"heavy","cost_5h":-1,"daily_avg_7d":10,"at":"2026-06-08T12:00:00Z"}`))
	got, hit, err = cache.GetUserIntensity(ctx, 78)
	require.NoError(t, err)
	require.False(t, hit)
	require.Nil(t, got)
	require.False(t, mr.Exists("tg_user_tier:78"))

	require.NoError(t, mr.Set("tg_user_tier:79", `{"tier":"heavy","cost_5h":10,"daily_avg_7d":10}`))
	got, hit, err = cache.GetUserIntensity(ctx, 79)
	require.NoError(t, err)
	require.False(t, hit)
	require.Nil(t, got)
	require.False(t, mr.Exists("tg_user_tier:79"))

	// Disconnected Redis returns error on Get
	mr.Close()
	_, hit, err = cache.GetUserIntensity(ctx, 42)
	require.Error(t, err)
	require.False(t, hit)
}
