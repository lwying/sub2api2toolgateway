package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/redis/go-redis/v9"
)

const (
	userIntensityRedisKeyPrefix = "tg_user_tier:"

	// userIntensityWindowCostsSQL uses the existing usage_logs (user_id, created_at) composite index
	// to compute both 7-day and 5-hour standard total_cost sums in a single scan.
	userIntensityWindowCostsSQL = `SELECT COALESCE(SUM(total_cost), 0), COALESCE(SUM(CASE WHEN created_at >= $3 THEN total_cost ELSE 0 END), 0) FROM usage_logs WHERE user_id = $1 AND created_at >= $2`
)

type userIntensityRepository struct {
	sql sqlQueryer
}

// NewUserIntensityRepository creates a PostgreSQL usage_logs window cost repository.
func NewUserIntensityRepository(db *sql.DB) service.UserIntensityUsageRepository {
	return newUserIntensityRepositoryWithSQL(db)
}

func newUserIntensityRepositoryWithSQL(q sqlQueryer) *userIntensityRepository {
	return &userIntensityRepository{sql: q}
}

func (r *userIntensityRepository) GetUserWindowCosts(
	ctx context.Context,
	userID int64,
	since7d, since5h time.Time,
) (service.UserIntensityWindowCost, error) {
	if r == nil || r.sql == nil {
		return service.UserIntensityWindowCost{}, errors.New("user intensity repository sql queryer is nil")
	}
	var res service.UserIntensityWindowCost
	if err := scanSingleRow(
		ctx,
		r.sql,
		userIntensityWindowCostsSQL,
		[]any{userID, since7d.UTC(), since5h.UTC()},
		&res.Cost7d,
		&res.Cost5h,
	); err != nil {
		return service.UserIntensityWindowCost{}, fmt.Errorf("query user intensity window costs: %w", err)
	}
	return res, nil
}

type userIntensityCache struct {
	rdb *redis.Client
}

// NewUserIntensityCache creates a Redis L2 cache for user scheduling intensity records.
func NewUserIntensityCache(rdb *redis.Client) service.UserIntensityCache {
	return &userIntensityCache{rdb: rdb}
}

func userIntensityRedisKey(userID int64) string {
	return fmt.Sprintf("%s%d", userIntensityRedisKeyPrefix, userID)
}

func isValidUserIntensityCacheEntry(entry service.UserIntensityCacheEntry) bool {
	if entry.At.IsZero() {
		return false
	}
	if math.IsNaN(entry.Cost5h) || math.IsInf(entry.Cost5h, 0) || entry.Cost5h < 0 {
		return false
	}
	if math.IsNaN(entry.DailyAvg7d) || math.IsInf(entry.DailyAvg7d, 0) || entry.DailyAvg7d < 0 {
		return false
	}
	return true
}

func (c *userIntensityCache) GetUserIntensity(ctx context.Context, userID int64) (*service.UserIntensityCacheEntry, bool, error) {
	if c == nil || c.rdb == nil {
		return nil, false, nil
	}
	key := userIntensityRedisKey(userID)
	raw, err := c.rdb.Get(ctx, key).Bytes()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("get user intensity cache: %w", err)
	}
	var entry service.UserIntensityCacheEntry
	if err := json.Unmarshal(raw, &entry); err != nil || !isValidUserIntensityCacheEntry(entry) {
		// Treat corrupt/incompatible payloads as a cache miss and best-effort purge so SQL self-heals Redis.
		_ = c.rdb.Del(ctx, key).Err()
		return nil, false, nil
	}
	return &entry, true, nil
}

func (c *userIntensityCache) SetUserIntensity(ctx context.Context, userID int64, entry service.UserIntensityCacheEntry, ttl time.Duration) error {
	if c == nil || c.rdb == nil || ttl <= 0 {
		return nil
	}
	payload, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("marshal user intensity cache: %w", err)
	}
	if err := c.rdb.Set(ctx, userIntensityRedisKey(userID), payload, ttl).Err(); err != nil {
		return fmt.Errorf("set user intensity cache: %w", err)
	}
	return nil
}
