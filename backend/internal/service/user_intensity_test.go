//go:build unit

package service

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type fakeUserIntensityClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeUserIntensityClock(t time.Time) *fakeUserIntensityClock {
	return &fakeUserIntensityClock{now: t.UTC()}
}

func (c *fakeUserIntensityClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeUserIntensityClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type fakeUserIntensityUsageRepo struct {
	mu         sync.Mutex
	calls      int64
	lastUserID int64
	last7d     time.Time
	last5h     time.Time
	fn         func(ctx context.Context, userID int64, since7d, since5h time.Time) (UserIntensityWindowCost, error)
}

func (r *fakeUserIntensityUsageRepo) GetUserWindowCosts(ctx context.Context, userID int64, since7d, since5h time.Time) (UserIntensityWindowCost, error) {
	r.mu.Lock()
	r.calls++
	r.lastUserID = userID
	r.last7d = since7d
	r.last5h = since5h
	fn := r.fn
	r.mu.Unlock()
	if fn != nil {
		return fn(ctx, userID, since7d, since5h)
	}
	return UserIntensityWindowCost{}, nil
}

func (r *fakeUserIntensityUsageRepo) Calls() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

type fakeUserIntensityCacheItem struct {
	entry     UserIntensityCacheEntry
	expiresAt time.Time
}

type fakeUserIntensityCache struct {
	mu       sync.Mutex
	clock    *fakeUserIntensityClock
	items    map[int64]fakeUserIntensityCacheItem
	getCalls int64
	setCalls int64
	getErr   error
	setErr   error
}

func newFakeUserIntensityCache(clock *fakeUserIntensityClock) *fakeUserIntensityCache {
	return &fakeUserIntensityCache{
		clock: clock,
		items: make(map[int64]fakeUserIntensityCacheItem),
	}
}

func (c *fakeUserIntensityCache) GetUserIntensity(_ context.Context, userID int64) (*UserIntensityCacheEntry, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.getCalls++
	if c.getErr != nil {
		return nil, false, c.getErr
	}
	item, ok := c.items[userID]
	if !ok {
		return nil, false, nil
	}
	if !item.expiresAt.IsZero() && !c.clock.Now().Before(item.expiresAt) {
		delete(c.items, userID)
		return nil, false, nil
	}
	copied := item.entry
	return &copied, true, nil
}

func (c *fakeUserIntensityCache) SetUserIntensity(_ context.Context, userID int64, entry UserIntensityCacheEntry, ttl time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.setCalls++
	if c.setErr != nil {
		return c.setErr
	}
	c.items[userID] = fakeUserIntensityCacheItem{
		entry:     entry,
		expiresAt: c.clock.Now().Add(ttl),
	}
	return nil
}

func (c *fakeUserIntensityCache) GetCalls() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.getCalls
}

func (c *fakeUserIntensityCache) SetCalls() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.setCalls
}

type fakeUserIntensitySettingReader struct {
	mu    sync.Mutex
	val   string
	err   error
	calls int64
}

func (s *fakeUserIntensitySettingReader) GetValue(_ context.Context, key string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if key != SettingKeyToolGatewayUserIntensityPolicy {
		return "", ErrSettingNotFound
	}
	if s.err != nil {
		return "", s.err
	}
	return s.val, nil
}

func (s *fakeUserIntensitySettingReader) SetValue(val string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.val = val
	s.err = err
}

func TestUserIntensityPolicyParseAndDefaults(t *testing.T) {
	t.Run("empty string uses OQ-1 defaults", func(t *testing.T) {
		p, err := ParseUserIntensityPolicy("")
		require.NoError(t, err)
		require.True(t, p.Enabled)
		require.Equal(t, 4.0, p.Window5hMediumUSD)
		require.Equal(t, 18.0, p.Window5hHeavyUSD)
		require.Equal(t, 8.0, p.DailyAvg7dMediumUSD)
		require.Equal(t, 35.0, p.DailyAvg7dHeavyUSD)
		require.Equal(t, 300, p.CacheTTLSeconds)
		require.Equal(t, 300*time.Second, p.CacheTTL())
	})

	t.Run("partial JSON preserves enabled=true default and clamps TTL", func(t *testing.T) {
		p, err := ParseUserIntensityPolicy(`{"window_5h_medium_usd": 6.5, "cache_ttl_seconds": 5, "user_overrides": {"42": "HEAVY", "99": "invalid"}}`)
		require.NoError(t, err)
		require.True(t, p.Enabled)
		require.Equal(t, 6.5, p.Window5hMediumUSD)
		require.Equal(t, 18.0, p.Window5hHeavyUSD)
		require.Equal(t, 8.0, p.DailyAvg7dMediumUSD)
		require.Equal(t, 35.0, p.DailyAvg7dHeavyUSD)
		require.Equal(t, 30, p.CacheTTLSeconds)

		tier, ok := p.OverrideForUser(42)
		require.True(t, ok)
		require.Equal(t, UserIntensityHeavy, tier)

		_, ok = p.OverrideForUser(99)
		require.False(t, ok)
	})

	t.Run("TTL clamped at upper bound 3600s and explicit enabled=false", func(t *testing.T) {
		p, err := ParseUserIntensityPolicy(`{"enabled": false, "cache_ttl_seconds": 99999}`)
		require.NoError(t, err)
		require.False(t, p.Enabled)
		require.Equal(t, 3600, p.CacheTTLSeconds)
	})

	t.Run("invalid JSON returns defaults with error", func(t *testing.T) {
		p, err := ParseUserIntensityPolicy(`{broken`)
		require.Error(t, err)
		require.True(t, p.Enabled)
		require.Equal(t, 4.0, p.Window5hMediumUSD)
	})
}

func TestUserIntensityClassificationBoundaries(t *testing.T) {
	p := DefaultUserIntensityPolicy()

	cases := []struct {
		name       string
		cost5h     float64
		dailyAvg7d float64
		want       string
	}{
		{"zero usage new user", 0, 0, UserIntensityLight},
		{"just below 5h and 7d medium", 3.99, 7.99, UserIntensityLight},
		{"exact 5h medium", 4.0, 0.5, UserIntensityMedium},
		{"exact 7d medium", 0.0, 8.0, UserIntensityMedium},
		{"just below heavy on both", 17.99, 34.99, UserIntensityMedium},
		{"exact 5h heavy", 18.0, 2.0, UserIntensityHeavy},
		{"exact 7d heavy", 0.0, 35.0, UserIntensityHeavy},
		{"both heavy", 25.0, 50.0, UserIntensityHeavy},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, p.Classify(tc.cost5h, tc.dailyAvg7d))
		})
	}
}

func TestUserIntensityResolverDisabledAndInvalidUserAndOverrides(t *testing.T) {
	clock := newFakeUserIntensityClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	repo := &fakeUserIntensityUsageRepo{}
	cache := newFakeUserIntensityCache(clock)
	settings := &fakeUserIntensitySettingReader{val: `{"enabled": false}`}

	resolver := NewUserIntensityResolver(repo, cache, settings, WithUserIntensityNow(clock.Now))

	// Invalid user ID -> "medium" with 0 DB/Redis calls.
	require.Equal(t, UserIntensityMedium, resolver.Resolve(context.Background(), 0))
	require.Equal(t, UserIntensityMedium, resolver.Resolve(context.Background(), -7))
	require.Zero(t, repo.Calls())
	require.Zero(t, cache.GetCalls())

	// Policy disabled -> "medium" with 0 DB/Redis calls.
	snap := resolver.ResolveSnapshot(context.Background(), 101)
	require.Equal(t, UserIntensityMedium, snap.Tier)
	require.Equal(t, "disabled", snap.Source)
	require.Zero(t, repo.Calls())
	require.Zero(t, cache.GetCalls())

	// Enable policy with user_overrides -> O(1) short-circuit with 0 DB/Redis calls.
	settings.SetValue(`{"enabled": true, "user_overrides": {"42": "heavy"}}`, nil)
	clock.Advance(20 * time.Second)
	snap = resolver.ResolveSnapshot(context.Background(), 42)
	require.Equal(t, UserIntensityHeavy, snap.Tier)
	require.Equal(t, "override", snap.Source)
	require.Zero(t, repo.Calls())
	require.Zero(t, cache.GetCalls())
}

func TestUserIntensityResolverL1L2CacheAndLivePolicyReclassification(t *testing.T) {
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clock := newFakeUserIntensityClock(base)

	repo := &fakeUserIntensityUsageRepo{
		fn: func(_ context.Context, _ int64, since7d, since5h time.Time) (UserIntensityWindowCost, error) {
			require.Equal(t, base.Add(-7*24*time.Hour), since7d)
			require.Equal(t, base.Add(-5*time.Hour), since5h)
			// cost_5h = 10.0, cost_7d = 70.0 (daily_avg_7d = 10.0) -> medium under defaults (4/18, 8/35).
			return UserIntensityWindowCost{Cost7d: 70.0, Cost5h: 10.0}, nil
		},
	}
	cache := newFakeUserIntensityCache(clock)
	settings := &fakeUserIntensitySettingReader{err: ErrSettingNotFound}

	resolver := NewUserIntensityResolver(
		repo,
		cache,
		settings,
		WithUserIntensityNow(clock.Now),
		WithUserIntensityPolicyCacheTTL(15*time.Second),
	)

	// 1. Cold miss -> queries SQL, populates L1 & L2.
	snap := resolver.ResolveSnapshot(context.Background(), 7)
	require.Equal(t, UserIntensityMedium, snap.Tier)
	require.Equal(t, "db", snap.Source)
	require.Equal(t, int64(1), repo.Calls())
	require.Equal(t, int64(1), cache.SetCalls())

	// 2. At +59s -> L1 hit, no Redis GET or SQL call.
	clock.Advance(59 * time.Second)
	snap = resolver.ResolveSnapshot(context.Background(), 7)
	require.Equal(t, UserIntensityMedium, snap.Tier)
	require.Equal(t, "l1", snap.Source)
	require.Equal(t, int64(1), repo.Calls())
	require.Equal(t, int64(1), cache.GetCalls())

	// 3. Hot-update threshold so 5h heavy threshold drops to 9.0 (below cached cost_5h=10.0).
	// After policy cache TTL (15s), L1 expires at +61s total, hits L2 Redis, and reclassifies as heavy WITHOUT flushing Redis!
	settings.SetValue(`{"enabled": true, "window_5h_heavy_usd": 9.0}`, nil)
	clock.Advance(2 * time.Second)  // total +61s: L1 expired (60s), L2 still valid (300s), policy expired (last loaded at +59s? wait advance 16s for policy)
	clock.Advance(16 * time.Second) // total +77s: L1 expired, policy refreshed, L2 still valid (300s)
	snap = resolver.ResolveSnapshot(context.Background(), 7)
	require.Equal(t, UserIntensityHeavy, snap.Tier)
	require.Equal(t, "l2", snap.Source)
	require.Equal(t, int64(1), repo.Calls(), "should not hit SQL when L2 is warm")

	// 4. Hot-update threshold again while L1 is warm (+16s -> L1 still valid for 60s, policy refreshed) -> immediate reclassification from L1!
	settings.SetValue(`{"enabled": true, "window_5h_medium_usd": 50.0, "window_5h_heavy_usd": 100.0, "daily_avg_7d_medium_usd": 50.0, "daily_avg_7d_heavy_usd": 100.0}`, nil)
	clock.Advance(16 * time.Second)
	snap = resolver.ResolveSnapshot(context.Background(), 7)
	require.Equal(t, UserIntensityLight, snap.Tier)
	require.Equal(t, "l1", snap.Source)
	require.Equal(t, int64(1), repo.Calls())

	// 5. After L2 TTL (300s from initial write), cache expires and SQL is queried again.
	repo.mu.Lock()
	repo.fn = func(_ context.Context, _ int64, _, _ time.Time) (UserIntensityWindowCost, error) {
		return UserIntensityWindowCost{Cost7d: 0, Cost5h: 0}, nil
	}
	repo.mu.Unlock()
	clock.Advance(301 * time.Second)
	snap = resolver.ResolveSnapshot(context.Background(), 7)
	require.Equal(t, UserIntensityLight, snap.Tier)
	require.Equal(t, "db", snap.Source)
	require.Equal(t, int64(2), repo.Calls())
}

func TestUserIntensityResolverSingleflight50Concurrent(t *testing.T) {
	clock := newFakeUserIntensityClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	release := make(chan struct{})
	started := make(chan struct{}, 1)
	var sqlCalls atomic.Int64

	repo := &fakeUserIntensityUsageRepo{
		fn: func(ctx context.Context, _ int64, _, _ time.Time) (UserIntensityWindowCost, error) {
			sqlCalls.Add(1)
			select {
			case started <- struct{}{}:
			default:
			}
			select {
			case <-release:
				return UserIntensityWindowCost{Cost7d: 280.0, Cost5h: 22.0}, nil
			case <-ctx.Done():
				return UserIntensityWindowCost{}, ctx.Err()
			}
		},
	}
	cache := newFakeUserIntensityCache(clock)
	settings := &fakeUserIntensitySettingReader{err: ErrSettingNotFound}

	resolver := NewUserIntensityResolver(repo, cache, settings, WithUserIntensityNow(clock.Now))

	const concurrency = 50
	results := make([]string, concurrency)
	var wg sync.WaitGroup
	wg.Add(concurrency)
	for i := 0; i < concurrency; i++ {
		i := i
		go func() {
			defer wg.Done()
			results[i] = resolver.Resolve(context.Background(), 555)
		}()
	}

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		close(release)
		wg.Wait()
		t.Fatal("expected singleflight to invoke usageRepo.GetUserWindowCosts")
	}
	close(release)
	wg.Wait()

	require.Equal(t, int64(1), sqlCalls.Load(), "50 concurrent requests for same userID must trigger only 1 SQL query")
	for i, tier := range results {
		require.Equal(t, UserIntensityHeavy, tier, "goroutine %d", i)
	}
}

func TestUserIntensityResolverFailOpenOnTimeoutAndRedisError(t *testing.T) {
	t.Run("SQL hanging 500ms fails open to medium in <100ms without caching to Redis", func(t *testing.T) {
		clock := newFakeUserIntensityClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
		var warnCount atomic.Int64

		repo := &fakeUserIntensityUsageRepo{
			fn: func(ctx context.Context, _ int64, _, _ time.Time) (UserIntensityWindowCost, error) {
				timer := time.NewTimer(500 * time.Millisecond)
				defer timer.Stop()
				select {
				case <-ctx.Done():
					return UserIntensityWindowCost{}, ctx.Err()
				case <-timer.C:
					return UserIntensityWindowCost{Cost7d: 500, Cost5h: 50}, nil
				}
			},
		}
		cache := newFakeUserIntensityCache(clock)
		settings := &fakeUserIntensitySettingReader{err: ErrSettingNotFound}

		resolver := NewUserIntensityResolver(
			repo,
			cache,
			settings,
			WithUserIntensityNow(clock.Now),
			WithUserIntensityTimeout(80*time.Millisecond),
			WithUserIntensityWarnFunc(func(_ string, _ int64, _ error) {
				warnCount.Add(1)
			}),
		)

		start := time.Now()
		snap := resolver.ResolveSnapshot(context.Background(), 88)
		elapsed := time.Since(start)

		require.Equal(t, UserIntensityMedium, snap.Tier)
		require.True(t, snap.Degraded)
		require.Equal(t, "fallback", snap.Source)
		require.Less(t, elapsed, 100*time.Millisecond, "must fail open in <100ms")
		require.Zero(t, cache.SetCalls(), "must not cache timeout fallback into Redis")

		metrics := resolver.Metrics()
		require.Equal(t, int64(1), metrics.DegradedCount)
		require.Equal(t, int64(1), metrics.TimeoutCount)
		require.Equal(t, int64(1), warnCount.Load())
	})

	t.Run("Redis error fails open to medium with rate-limited warn and +1 degradation counter", func(t *testing.T) {
		clock := newFakeUserIntensityClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
		var warnCount atomic.Int64

		repo := &fakeUserIntensityUsageRepo{}
		cache := newFakeUserIntensityCache(clock)
		cache.getErr = errors.New("redis connection refused")
		settings := &fakeUserIntensitySettingReader{err: ErrSettingNotFound}

		resolver := NewUserIntensityResolver(
			repo,
			cache,
			settings,
			WithUserIntensityNow(clock.Now),
			WithUserIntensityWarnInterval(30*time.Second),
			WithUserIntensityWarnFunc(func(_ string, _ int64, _ error) {
				warnCount.Add(1)
			}),
		)

		snap1 := resolver.ResolveSnapshot(context.Background(), 99)
		require.Equal(t, UserIntensityMedium, snap1.Tier)
		require.True(t, snap1.Degraded)
		require.Equal(t, "fallback", snap1.Source)
		require.Zero(t, repo.Calls(), "Redis error must fail open without thundering-herd SQL")
		require.Zero(t, cache.SetCalls())

		// Second call within warnInterval increments degraded counter but suppresses duplicate warn log.
		clock.Advance(5 * time.Second)
		snap2 := resolver.ResolveSnapshot(context.Background(), 99)
		require.Equal(t, UserIntensityMedium, snap2.Tier)
		require.True(t, snap2.Degraded)

		metrics := resolver.Metrics()
		require.Equal(t, int64(2), metrics.DegradedCount)
		require.Equal(t, int64(2), metrics.RedisErrorCount)
		require.Equal(t, int64(1), warnCount.Load(), "warn log must be rate-limited within warnInterval")

		// After warnInterval passes, warn log fires again.
		clock.Advance(30 * time.Second)
		_ = resolver.ResolveSnapshot(context.Background(), 99)
		require.Equal(t, int64(2), warnCount.Load())
	})
}

func TestUserIntensityResolverBoundedL1CacheEviction(t *testing.T) {
	clock := newFakeUserIntensityClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	repo := &fakeUserIntensityUsageRepo{
		fn: func(_ context.Context, userID int64, _, _ time.Time) (UserIntensityWindowCost, error) {
			return UserIntensityWindowCost{Cost7d: float64(userID), Cost5h: 1.0}, nil
		},
	}
	cache := newFakeUserIntensityCache(clock)
	settings := &fakeUserIntensitySettingReader{err: ErrSettingNotFound}

	const maxEntries = 32
	resolver := NewUserIntensityResolver(
		repo,
		cache,
		settings,
		WithUserIntensityNow(clock.Now),
		WithUserIntensityL1MaxEntries(maxEntries),
	)

	for uid := int64(1); uid <= maxEntries*3; uid++ {
		tier := resolver.Resolve(context.Background(), uid)
		require.NotEmpty(t, tier, fmt.Sprintf("uid=%d", uid))
	}

	metrics := resolver.Metrics()
	require.LessOrEqual(t, metrics.L1Size, maxEntries, "L1 cache size must stay bounded at maxEntries")
}
