package service

import (
	"container/list"
	"context"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"go.uber.org/zap"
	"golang.org/x/sync/singleflight"
)

const (
	// SettingKeyToolGatewayUserIntensityPolicy is the settings table key for user intensity policy JSON.
	SettingKeyToolGatewayUserIntensityPolicy = "tool_gateway_user_intensity_policy"

	UserIntensityLight  = "light"
	UserIntensityMedium = "medium"
	UserIntensityHeavy  = "heavy"

	defaultUserIntensityWindow5hMediumUSD   = 4.0
	defaultUserIntensityWindow5hHeavyUSD    = 18.0
	defaultUserIntensityDailyAvg7dMediumUSD = 8.0
	defaultUserIntensityDailyAvg7dHeavyUSD  = 35.0
	defaultUserIntensityCacheTTLSeconds     = 300
	minUserIntensityCacheTTLSeconds         = 30
	maxUserIntensityCacheTTLSeconds         = 3600

	defaultUserIntensityL1MaxTTL         = 60 * time.Second
	defaultUserIntensityL1MaxEntries     = 10000
	defaultUserIntensityPolicyCacheTTL   = 15 * time.Second
	defaultUserIntensityPolicyErrBackoff = 5 * time.Second
	defaultUserIntensityResolveTimeout   = 80 * time.Millisecond
	defaultUserIntensityWarnInterval     = 30 * time.Second

	userIntensityStagePolicy int32 = 1
	userIntensityStageRedis  int32 = 2
	userIntensityStageDB     int32 = 3
)

// UserIntensityPolicy defines the hot-reloadable thresholds, TTL, and per-user overrides.
type UserIntensityPolicy struct {
	Enabled             bool              `json:"enabled"`
	Window5hMediumUSD   float64           `json:"window_5h_medium_usd"`
	Window5hHeavyUSD    float64           `json:"window_5h_heavy_usd"`
	DailyAvg7dMediumUSD float64           `json:"daily_avg_7d_medium_usd"`
	DailyAvg7dHeavyUSD  float64           `json:"daily_avg_7d_heavy_usd"`
	CacheTTLSeconds     int               `json:"cache_ttl_seconds"`
	UserOverrides       map[string]string `json:"user_overrides,omitempty"`
}

// UserIntensityWindowCost holds the raw aggregated usage_logs spend for 7d and 5h windows.
type UserIntensityWindowCost struct {
	Cost7d float64
	Cost5h float64
}

// UserIntensityCacheEntry is the compact JSON record stored in L2 Redis (tg_user_tier:<user_id>).
type UserIntensityCacheEntry struct {
	Tier       string    `json:"tier"`
	Cost5h     float64   `json:"cost_5h"`
	DailyAvg7d float64   `json:"daily_avg_7d"`
	At         time.Time `json:"at"`
}

// UserIntensitySnapshot is the resolved intensity profiling view for diagnostics and callers.
type UserIntensitySnapshot struct {
	UserID     int64     `json:"user_id"`
	Tier       string    `json:"tier"`
	Cost5h     float64   `json:"cost_5h"`
	DailyAvg7d float64   `json:"daily_avg_7d"`
	Source     string    `json:"source"`
	Degraded   bool      `json:"degraded"`
	ResolvedAt time.Time `json:"resolved_at"`
}

// UserIntensityMetrics exposes observable counters for cache hits, DB queries, and fail-open degradations.
type UserIntensityMetrics struct {
	DegradedCount   int64
	RedisErrorCount int64
	DBErrorCount    int64
	TimeoutCount    int64
	L1HitCount      int64
	L2HitCount      int64
	DBQueryCount    int64
	L1Size          int
}

// UserIntensityUsageRepository queries raw 7d and 5h spend from usage_logs.
type UserIntensityUsageRepository interface {
	GetUserWindowCosts(ctx context.Context, userID int64, since7d, since5h time.Time) (UserIntensityWindowCost, error)
}

// UserIntensityCache reads and writes compact user intensity records in L2 Redis.
type UserIntensityCache interface {
	GetUserIntensity(ctx context.Context, userID int64) (*UserIntensityCacheEntry, bool, error)
	SetUserIntensity(ctx context.Context, userID int64, entry UserIntensityCacheEntry, ttl time.Duration) error
}

// UserIntensitySettingReader reads raw setting values from the settings store.
type UserIntensitySettingReader interface {
	GetValue(ctx context.Context, key string) (string, error)
}

// UserIntensityOption customizes a UserIntensityResolver.
type UserIntensityOption func(*UserIntensityResolver)

// WithUserIntensityNow injects a deterministic clock for TTL and window boundary testing.
func WithUserIntensityNow(fn func() time.Time) UserIntensityOption {
	return func(r *UserIntensityResolver) {
		if fn != nil {
			r.nowFn = fn
		}
	}
}

// WithUserIntensityTimeout sets the end-to-end hard timeout for Resolve / ResolveSnapshot.
func WithUserIntensityTimeout(d time.Duration) UserIntensityOption {
	return func(r *UserIntensityResolver) {
		if d > 0 {
			r.resolveTimeout = d
		}
	}
}

// WithUserIntensityPolicyCacheTTL sets the in-memory cache TTL for the policy setting.
func WithUserIntensityPolicyCacheTTL(d time.Duration) UserIntensityOption {
	return func(r *UserIntensityResolver) {
		if d > 0 {
			r.policyCacheTTL = d
		}
	}
}

// WithUserIntensityL1MaxEntries sets the bounded capacity of the in-memory L1 cache.
func WithUserIntensityL1MaxEntries(n int) UserIntensityOption {
	return func(r *UserIntensityResolver) {
		if n > 0 {
			r.l1MaxEntries = n
		}
	}
}

// WithUserIntensityL1MaxTTL sets the maximum TTL for the in-memory L1 cache.
func WithUserIntensityL1MaxTTL(d time.Duration) UserIntensityOption {
	return func(r *UserIntensityResolver) {
		if d > 0 {
			r.l1MaxTTL = d
		}
	}
}

// WithUserIntensityWarnInterval sets the rate-limit window for degradation warning logs.
func WithUserIntensityWarnInterval(d time.Duration) UserIntensityOption {
	return func(r *UserIntensityResolver) {
		if d > 0 {
			r.warnInterval = d
		}
	}
}

// WithUserIntensityWarnFunc overrides the degradation warning sink (primarily for tests).
func WithUserIntensityWarnFunc(fn func(reason string, userID int64, err error)) UserIntensityOption {
	return func(r *UserIntensityResolver) {
		if fn != nil {
			r.warnFn = fn
		}
	}
}

// DefaultUserIntensityPolicy returns the OQ-1 recommended default policy.
func DefaultUserIntensityPolicy() UserIntensityPolicy {
	return UserIntensityPolicy{
		Enabled:             true,
		Window5hMediumUSD:   defaultUserIntensityWindow5hMediumUSD,
		Window5hHeavyUSD:    defaultUserIntensityWindow5hHeavyUSD,
		DailyAvg7dMediumUSD: defaultUserIntensityDailyAvg7dMediumUSD,
		DailyAvg7dHeavyUSD:  defaultUserIntensityDailyAvg7dHeavyUSD,
		CacheTTLSeconds:     defaultUserIntensityCacheTTLSeconds,
	}
}

// NormalizeUserIntensityTier validates and normalizes a tier string to light/medium/heavy.
func NormalizeUserIntensityTier(raw string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case UserIntensityLight:
		return UserIntensityLight, true
	case UserIntensityMedium:
		return UserIntensityMedium, true
	case UserIntensityHeavy:
		return UserIntensityHeavy, true
	default:
		return "", false
	}
}

type rawUserIntensityPolicy struct {
	Enabled             *bool             `json:"enabled"`
	Window5hMediumUSD   *float64          `json:"window_5h_medium_usd"`
	Window5hHeavyUSD    *float64          `json:"window_5h_heavy_usd"`
	DailyAvg7dMediumUSD *float64          `json:"daily_avg_7d_medium_usd"`
	DailyAvg7dHeavyUSD  *float64          `json:"daily_avg_7d_heavy_usd"`
	CacheTTLSeconds     *int              `json:"cache_ttl_seconds"`
	UserOverrides       map[string]string `json:"user_overrides"`
}

// ParseUserIntensityPolicy parses a policy JSON string, applying OQ-1 defaults for missing/invalid fields.
func ParseUserIntensityPolicy(raw string) (UserIntensityPolicy, error) {
	policy := DefaultUserIntensityPolicy()
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return policy, nil
	}

	var parsed rawUserIntensityPolicy
	if err := json.Unmarshal([]byte(trimmed), &parsed); err != nil {
		return policy, err
	}

	if parsed.Enabled != nil {
		policy.Enabled = *parsed.Enabled
	}
	if parsed.Window5hMediumUSD != nil && isValidPositiveFloat(*parsed.Window5hMediumUSD) {
		policy.Window5hMediumUSD = *parsed.Window5hMediumUSD
	}
	if parsed.Window5hHeavyUSD != nil && isValidPositiveFloat(*parsed.Window5hHeavyUSD) {
		policy.Window5hHeavyUSD = *parsed.Window5hHeavyUSD
	}
	if parsed.DailyAvg7dMediumUSD != nil && isValidPositiveFloat(*parsed.DailyAvg7dMediumUSD) {
		policy.DailyAvg7dMediumUSD = *parsed.DailyAvg7dMediumUSD
	}
	if parsed.DailyAvg7dHeavyUSD != nil && isValidPositiveFloat(*parsed.DailyAvg7dHeavyUSD) {
		policy.DailyAvg7dHeavyUSD = *parsed.DailyAvg7dHeavyUSD
	}
	if parsed.CacheTTLSeconds != nil && *parsed.CacheTTLSeconds > 0 {
		ttl := *parsed.CacheTTLSeconds
		if ttl < minUserIntensityCacheTTLSeconds {
			ttl = minUserIntensityCacheTTLSeconds
		} else if ttl > maxUserIntensityCacheTTLSeconds {
			ttl = maxUserIntensityCacheTTLSeconds
		}
		policy.CacheTTLSeconds = ttl
	}
	if len(parsed.UserOverrides) > 0 {
		overrides := make(map[string]string, len(parsed.UserOverrides))
		for k, v := range parsed.UserOverrides {
			key := strings.TrimSpace(k)
			if key == "" {
				continue
			}
			if tier, ok := NormalizeUserIntensityTier(v); ok {
				overrides[key] = tier
			}
		}
		if len(overrides) > 0 {
			policy.UserOverrides = overrides
		}
	}

	return policy, nil
}

func isValidPositiveFloat(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v > 0
}

// CacheTTL returns the clamped L2 Redis cache TTL duration.
func (p UserIntensityPolicy) CacheTTL() time.Duration {
	secs := p.CacheTTLSeconds
	if secs <= 0 {
		secs = defaultUserIntensityCacheTTLSeconds
	}
	if secs < minUserIntensityCacheTTLSeconds {
		secs = minUserIntensityCacheTTLSeconds
	} else if secs > maxUserIntensityCacheTTLSeconds {
		secs = maxUserIntensityCacheTTLSeconds
	}
	return time.Duration(secs) * time.Second
}

// Classify classifies a user's intensity tier from 5h spend and 7d daily average spend.
func (p UserIntensityPolicy) Classify(cost5h, dailyAvg7d float64) string {
	if cost5h >= p.Window5hHeavyUSD || dailyAvg7d >= p.DailyAvg7dHeavyUSD {
		return UserIntensityHeavy
	}
	if cost5h >= p.Window5hMediumUSD || dailyAvg7d >= p.DailyAvg7dMediumUSD {
		return UserIntensityMedium
	}
	return UserIntensityLight
}

// OverrideForUser returns the configured override tier for userID, if present and valid.
func (p UserIntensityPolicy) OverrideForUser(userID int64) (string, bool) {
	if userID <= 0 || len(p.UserOverrides) == 0 {
		return "", false
	}
	raw, ok := p.UserOverrides[strconv.FormatInt(userID, 10)]
	if !ok {
		return "", false
	}
	return NormalizeUserIntensityTier(raw)
}

type userIntensityL1Item struct {
	userID     int64
	cost5h     float64
	dailyAvg7d float64
	expiresAt  time.Time
}

type userIntensitySlowResult struct {
	cost5h     float64
	dailyAvg7d float64
	source     string
	degraded   bool
}

type userIntensityFlight struct {
	stage       atomic.Int32
	degradeOnce sync.Once
}

// UserIntensityResolver resolves a user's historical scheduling intensity tier
// with L1 bounded memory cache, L2 Redis cache, singleflight deduplication, and 80ms fail-open.
type UserIntensityResolver struct {
	usageRepo      UserIntensityUsageRepository
	cache          UserIntensityCache
	settingReader  UserIntensitySettingReader
	nowFn          func() time.Time
	resolveTimeout time.Duration
	policyCacheTTL time.Duration
	l1MaxTTL       time.Duration
	l1MaxEntries   int
	warnInterval   time.Duration
	warnFn         func(reason string, userID int64, err error)

	policyMu        sync.RWMutex
	cachedPolicy    UserIntensityPolicy
	policyLoaded    bool
	policyDegraded  bool
	policyExpiresAt time.Time
	policySF        singleflight.Group

	l1Mu      sync.Mutex
	l1Entries map[int64]*list.Element
	l1Order   *list.List

	flightsMu sync.Mutex
	flights   map[string]*userIntensityFlight
	sf        singleflight.Group

	degradedCount    atomic.Int64
	redisErrorCount  atomic.Int64
	dbErrorCount     atomic.Int64
	timeoutCount     atomic.Int64
	l1HitCount       atomic.Int64
	l2HitCount       atomic.Int64
	dbQueryCount     atomic.Int64
	lastWarnUnixNano atomic.Int64
}

// NewUserIntensityResolver constructs a standalone UserIntensityResolver.
func NewUserIntensityResolver(
	usageRepo UserIntensityUsageRepository,
	cache UserIntensityCache,
	settingReader UserIntensitySettingReader,
	opts ...UserIntensityOption,
) *UserIntensityResolver {
	r := &UserIntensityResolver{
		usageRepo:      usageRepo,
		cache:          cache,
		settingReader:  settingReader,
		nowFn:          func() time.Time { return time.Now().UTC() },
		resolveTimeout: defaultUserIntensityResolveTimeout,
		policyCacheTTL: defaultUserIntensityPolicyCacheTTL,
		l1MaxTTL:       defaultUserIntensityL1MaxTTL,
		l1MaxEntries:   defaultUserIntensityL1MaxEntries,
		warnInterval:   defaultUserIntensityWarnInterval,
		cachedPolicy:   DefaultUserIntensityPolicy(),
		l1Entries:      make(map[int64]*list.Element),
		l1Order:        list.New(),
		flights:        make(map[string]*userIntensityFlight),
	}
	r.warnFn = defaultUserIntensityWarn
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	return r
}

func defaultUserIntensityWarn(reason string, userID int64, err error) {
	logger.L().Warn(
		"user intensity profiler degraded to medium",
		zap.String("reason", reason),
		zap.Int64("user_id", userID),
		zap.Error(err),
	)
}

func (r *UserIntensityResolver) now() time.Time {
	if r == nil || r.nowFn == nil {
		return time.Now().UTC()
	}
	return r.nowFn().UTC()
}

// Resolve returns the user's scheduling intensity tier ("light" | "medium" | "heavy").
// It never returns an error and always fails open to "medium" within the configured timeout.
func (r *UserIntensityResolver) Resolve(ctx context.Context, userID int64) string {
	return r.ResolveSnapshot(ctx, userID).Tier
}

// ResolveSnapshot resolves the user's scheduling intensity tier along with diagnostic metadata.
func (r *UserIntensityResolver) ResolveSnapshot(ctx context.Context, userID int64) UserIntensitySnapshot {
	now := r.now()
	if r == nil || userID <= 0 {
		return UserIntensitySnapshot{
			UserID:     userID,
			Tier:       UserIntensityMedium,
			Source:     "invalid_user",
			ResolvedAt: now,
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}

	// Single end-to-end wall-clock deadline shared across policy load + Redis + SQL.
	resolveCtx, cancel := context.WithTimeout(ctx, r.resolveTimeout)
	defer cancel()

	policy, policyDegraded := r.loadPolicy(ctx, resolveCtx, userID, now)
	if policyDegraded {
		return fallbackSnapshot(userID, now)
	}

	if !policy.Enabled {
		return UserIntensitySnapshot{
			UserID:     userID,
			Tier:       UserIntensityMedium,
			Source:     "disabled",
			ResolvedAt: now,
		}
	}

	if tier, ok := policy.OverrideForUser(userID); ok {
		return UserIntensitySnapshot{
			UserID:     userID,
			Tier:       tier,
			Source:     "override",
			ResolvedAt: now,
		}
	}

	if item, hit := r.getL1(userID, now); hit {
		r.l1HitCount.Add(1)
		return UserIntensitySnapshot{
			UserID:     userID,
			Tier:       policy.Classify(item.cost5h, item.dailyAvg7d),
			Cost5h:     item.cost5h,
			DailyAvg7d: item.dailyAvg7d,
			Source:     "l1",
			ResolvedAt: now,
		}
	}

	// Do not spawn detached I/O if the caller's context is already canceled/expired.
	if ctx.Err() != nil {
		return fallbackSnapshot(userID, now)
	}

	return r.resolveSlowPath(ctx, resolveCtx, userID, policy, now)
}

func fallbackSnapshot(userID int64, now time.Time) UserIntensitySnapshot {
	return UserIntensitySnapshot{
		UserID:     userID,
		Tier:       UserIntensityMedium,
		Source:     "fallback",
		Degraded:   true,
		ResolvedAt: now,
	}
}

func (r *UserIntensityResolver) policyErrorBackoffTTL() time.Duration {
	if r.policyCacheTTL < defaultUserIntensityPolicyErrBackoff {
		return r.policyCacheTTL
	}
	return defaultUserIntensityPolicyErrBackoff
}

func (r *UserIntensityResolver) acquireFlight(key string, initialStage int32) *userIntensityFlight {
	r.flightsMu.Lock()
	defer r.flightsMu.Unlock()
	if f, ok := r.flights[key]; ok {
		return f
	}
	f := &userIntensityFlight{}
	f.stage.Store(initialStage)
	r.flights[key] = f
	return f
}

func (r *UserIntensityResolver) releaseFlight(key string, f *userIntensityFlight) {
	r.flightsMu.Lock()
	if r.flights[key] == f {
		delete(r.flights, key)
	}
	r.flightsMu.Unlock()
}

func (r *UserIntensityResolver) loadPolicy(
	parentCtx, resolveCtx context.Context,
	userID int64,
	now time.Time,
) (UserIntensityPolicy, bool) {
	if r.settingReader == nil {
		return DefaultUserIntensityPolicy(), false
	}

	r.policyMu.RLock()
	if r.policyLoaded && now.Before(r.policyExpiresAt) {
		p := r.cachedPolicy
		degraded := r.policyDegraded
		r.policyMu.RUnlock()
		return p, degraded
	}
	r.policyMu.RUnlock()

	if parentCtx.Err() != nil {
		return DefaultUserIntensityPolicy(), true
	}

	type policyResult struct {
		policy   UserIntensityPolicy
		degraded bool
	}

	const policyFlightKey = "policy:" + SettingKeyToolGatewayUserIntensityPolicy
	flight := r.acquireFlight(policyFlightKey, userIntensityStagePolicy)

	ch := r.policySF.DoChan(SettingKeyToolGatewayUserIntensityPolicy, func() (any, error) {
		// Double-check policy cache in case a preceding flight just populated it.
		r.policyMu.RLock()
		if r.policyLoaded && now.Before(r.policyExpiresAt) {
			p := r.cachedPolicy
			degraded := r.policyDegraded
			r.policyMu.RUnlock()
			r.releaseFlight(policyFlightKey, flight)
			return policyResult{policy: p, degraded: degraded}, nil
		}
		r.policyMu.RUnlock()

		// Isolate singleflight I/O from individual caller cancellation while enforcing hard resolveTimeout.
		workCtx, workCancel := context.WithTimeout(context.WithoutCancel(parentCtx), r.resolveTimeout)
		stopForget := context.AfterFunc(workCtx, func() {
			if errors.Is(workCtx.Err(), context.DeadlineExceeded) {
				r.policySF.Forget(SettingKeyToolGatewayUserIntensityPolicy)
				r.releaseFlight(policyFlightKey, flight)
			}
		})
		defer func() {
			stopForget()
			workCancel()
			r.releaseFlight(policyFlightKey, flight)
		}()

		raw, err := r.settingReader.GetValue(workCtx, SettingKeyToolGatewayUserIntensityPolicy)
		if err != nil {
			if errors.Is(err, ErrSettingNotFound) {
				def := DefaultUserIntensityPolicy()
				if workCtx.Err() == nil {
					r.storePolicy(def, false, now, r.policyCacheTTL)
				}
				return policyResult{policy: def, degraded: false}, nil
			}
			r.recordFlightDegradation(flight, "policy_read", userID, err, false, true)
			if workCtx.Err() == nil {
				r.storePolicy(DefaultUserIntensityPolicy(), true, now, r.policyErrorBackoffTTL())
			}
			return policyResult{policy: DefaultUserIntensityPolicy(), degraded: true}, nil
		}

		if workCtx.Err() != nil {
			r.recordFlightDegradation(flight, "policy_timeout", userID, workCtx.Err(), false, true)
			return policyResult{policy: DefaultUserIntensityPolicy(), degraded: true}, nil
		}

		parsed, parseErr := ParseUserIntensityPolicy(raw)
		if parseErr != nil {
			r.recordFlightDegradation(flight, "policy_parse", userID, parseErr, false, false)
			r.storePolicy(DefaultUserIntensityPolicy(), true, now, r.policyErrorBackoffTTL())
			return policyResult{policy: DefaultUserIntensityPolicy(), degraded: true}, nil
		}

		r.storePolicy(parsed, false, now, r.policyCacheTTL)
		return policyResult{policy: parsed, degraded: false}, nil
	})

	select {
	case res := <-ch:
		if pr, ok := res.Val.(policyResult); ok {
			return pr.policy, pr.degraded
		}
		return DefaultUserIntensityPolicy(), true
	case <-resolveCtx.Done():
		if parentCtx.Err() != nil && errors.Is(parentCtx.Err(), context.Canceled) {
			return DefaultUserIntensityPolicy(), true
		}
		r.policySF.Forget(SettingKeyToolGatewayUserIntensityPolicy)
		r.releaseFlight(policyFlightKey, flight)
		r.recordFlightDegradation(flight, "policy_timeout", userID, context.DeadlineExceeded, false, true)
		return DefaultUserIntensityPolicy(), true
	}
}

func (r *UserIntensityResolver) storePolicy(p UserIntensityPolicy, degraded bool, now time.Time, ttl time.Duration) {
	r.policyMu.Lock()
	r.cachedPolicy = p
	r.policyLoaded = true
	r.policyDegraded = degraded
	r.policyExpiresAt = now.Add(ttl)
	r.policyMu.Unlock()
}

// InvalidatePolicyCache forces the next Resolve call to reload the policy from settings.
func (r *UserIntensityResolver) InvalidatePolicyCache() {
	if r == nil {
		return
	}
	r.policyMu.Lock()
	r.policyLoaded = false
	r.policyDegraded = false
	r.policyExpiresAt = time.Time{}
	r.policyMu.Unlock()
}

func (r *UserIntensityResolver) resolveSlowPath(
	parentCtx, resolveCtx context.Context,
	userID int64,
	policy UserIntensityPolicy,
	now time.Time,
) UserIntensitySnapshot {
	key := strconv.FormatInt(userID, 10)
	flightKey := "user:" + key
	initialStage := userIntensityStageDB
	if r.cache != nil {
		initialStage = userIntensityStageRedis
	}
	flight := r.acquireFlight(flightKey, initialStage)

	ch := r.sf.DoChan(key, func() (any, error) {
		// Double-check L1 in case another flight just populated it.
		if item, hit := r.getL1(userID, now); hit {
			r.l1HitCount.Add(1)
			r.releaseFlight(flightKey, flight)
			return userIntensitySlowResult{
				cost5h:     item.cost5h,
				dailyAvg7d: item.dailyAvg7d,
				source:     "l1",
			}, nil
		}

		// Isolate singleflight I/O from individual caller cancellation while enforcing hard resolveTimeout.
		workCtx, workCancel := context.WithTimeout(context.WithoutCancel(parentCtx), r.resolveTimeout)
		stopForget := context.AfterFunc(workCtx, func() {
			if errors.Is(workCtx.Err(), context.DeadlineExceeded) {
				r.sf.Forget(key)
				r.releaseFlight(flightKey, flight)
			}
		})
		defer func() {
			stopForget()
			workCancel()
			r.releaseFlight(flightKey, flight)
		}()

		// 1. Check L2 Redis cache.
		if r.cache != nil {
			flight.stage.Store(userIntensityStageRedis)
			entry, hit, err := r.cache.GetUserIntensity(workCtx, userID)
			if err != nil {
				r.recordFlightDegradation(flight, "redis_get", userID, err, true, false)
				return userIntensitySlowResult{degraded: true}, nil
			}
			if workCtx.Err() != nil {
				r.recordFlightDegradation(flight, "redis_timeout", userID, workCtx.Err(), true, false)
				return userIntensitySlowResult{degraded: true}, nil
			}
			if hit && entry != nil {
				r.setL1(userID, entry.Cost5h, entry.DailyAvg7d, now, r.effectiveL1TTL(policy))
				r.l2HitCount.Add(1)
				return userIntensitySlowResult{
					cost5h:     entry.Cost5h,
					dailyAvg7d: entry.DailyAvg7d,
					source:     "l2",
				}, nil
			}
		}

		// 2. Query PostgreSQL usage_logs using (user_id, created_at) composite index.
		flight.stage.Store(userIntensityStageDB)
		if r.usageRepo == nil {
			r.recordFlightDegradation(flight, "db_unconfigured", userID, errors.New("usage repository is nil"), false, true)
			return userIntensitySlowResult{degraded: true}, nil
		}

		since7d := now.Add(-7 * 24 * time.Hour)
		since5h := now.Add(-5 * time.Hour)
		costs, err := r.usageRepo.GetUserWindowCosts(workCtx, userID, since7d, since5h)
		if err != nil {
			r.recordFlightDegradation(flight, "db_query", userID, err, false, true)
			return userIntensitySlowResult{degraded: true}, nil
		}
		if workCtx.Err() != nil {
			r.recordFlightDegradation(flight, "db_timeout", userID, workCtx.Err(), false, true)
			return userIntensitySlowResult{degraded: true}, nil
		}

		r.dbQueryCount.Add(1)
		dailyAvg7d := costs.Cost7d / 7.0
		tier := policy.Classify(costs.Cost5h, dailyAvg7d)

		r.setL1(userID, costs.Cost5h, dailyAvg7d, now, r.effectiveL1TTL(policy))

		if r.cache != nil {
			cacheEntry := UserIntensityCacheEntry{
				Tier:       tier,
				Cost5h:     costs.Cost5h,
				DailyAvg7d: dailyAvg7d,
				At:         now,
			}
			if setErr := r.cache.SetUserIntensity(workCtx, userID, cacheEntry, policy.CacheTTL()); setErr != nil {
				r.redisErrorCount.Add(1)
				r.maybeWarn("redis_set", userID, setErr)
			}
		}

		return userIntensitySlowResult{
			cost5h:     costs.Cost5h,
			dailyAvg7d: dailyAvg7d,
			source:     "db",
		}, nil
	})

	select {
	case res := <-ch:
		slow, ok := res.Val.(userIntensitySlowResult)
		if !ok || slow.degraded {
			return fallbackSnapshot(userID, now)
		}
		return UserIntensitySnapshot{
			UserID:     userID,
			Tier:       policy.Classify(slow.cost5h, slow.dailyAvg7d),
			Cost5h:     slow.cost5h,
			DailyAvg7d: slow.dailyAvg7d,
			Source:     slow.source,
			ResolvedAt: now,
		}
	case <-resolveCtx.Done():
		if parentCtx.Err() != nil && errors.Is(parentCtx.Err(), context.Canceled) {
			return fallbackSnapshot(userID, now)
		}
		r.sf.Forget(key)
		r.releaseFlight(flightKey, flight)
		stage := flight.stage.Load()
		isRedis := stage == userIntensityStageRedis
		isDB := stage == userIntensityStageDB
		reason := "wait_timeout"
		if isRedis {
			reason = "redis_timeout"
		} else if isDB {
			reason = "db_timeout"
		}
		r.recordFlightDegradation(flight, reason, userID, context.DeadlineExceeded, isRedis, isDB)
		return fallbackSnapshot(userID, now)
	}
}

func (r *UserIntensityResolver) effectiveL1TTL(policy UserIntensityPolicy) time.Duration {
	l2TTL := policy.CacheTTL()
	if l2TTL < r.l1MaxTTL {
		return l2TTL
	}
	return r.l1MaxTTL
}

func (r *UserIntensityResolver) getL1(userID int64, now time.Time) (userIntensityL1Item, bool) {
	r.l1Mu.Lock()
	defer r.l1Mu.Unlock()

	elem, ok := r.l1Entries[userID]
	if !ok {
		return userIntensityL1Item{}, false
	}
	item, ok := elem.Value.(userIntensityL1Item)
	if !ok {
		r.l1Order.Remove(elem)
		delete(r.l1Entries, userID)
		return userIntensityL1Item{}, false
	}
	if !now.Before(item.expiresAt) {
		r.l1Order.Remove(elem)
		delete(r.l1Entries, userID)
		return userIntensityL1Item{}, false
	}
	r.l1Order.MoveToFront(elem)
	return item, true
}

func (r *UserIntensityResolver) setL1(userID int64, cost5h, dailyAvg7d float64, now time.Time, ttl time.Duration) {
	if ttl <= 0 || r.l1MaxEntries <= 0 {
		return
	}
	r.l1Mu.Lock()
	defer r.l1Mu.Unlock()

	item := userIntensityL1Item{
		userID:     userID,
		cost5h:     cost5h,
		dailyAvg7d: dailyAvg7d,
		expiresAt:  now.Add(ttl),
	}
	if elem, ok := r.l1Entries[userID]; ok {
		elem.Value = item
		r.l1Order.MoveToFront(elem)
		return
	}

	elem := r.l1Order.PushFront(item)
	r.l1Entries[userID] = elem

	// Evict least-recently-used entries when exceeding bounded capacity.
	for r.l1Order.Len() > r.l1MaxEntries {
		oldest := r.l1Order.Back()
		if oldest == nil {
			break
		}
		r.l1Order.Remove(oldest)
		if oldItem, ok := oldest.Value.(userIntensityL1Item); ok {
			delete(r.l1Entries, oldItem.userID)
		}
	}
}

func (r *UserIntensityResolver) recordFlightDegradation(
	flight *userIntensityFlight,
	reason string,
	userID int64,
	err error,
	isRedis, isDB bool,
) {
	if flight == nil {
		r.recordDegradation(reason, userID, err, isRedis, isDB)
		return
	}
	flight.degradeOnce.Do(func() {
		r.recordDegradation(reason, userID, err, isRedis, isDB)
	})
}

func (r *UserIntensityResolver) recordDegradation(reason string, userID int64, err error, isRedis, isDB bool) {
	r.degradedCount.Add(1)
	if isRedis {
		r.redisErrorCount.Add(1)
	}
	if isDB {
		r.dbErrorCount.Add(1)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		r.timeoutCount.Add(1)
	}
	r.maybeWarn(reason, userID, err)
}

func (r *UserIntensityResolver) maybeWarn(reason string, userID int64, err error) {
	if r.warnFn == nil {
		return
	}
	nowNano := r.now().UnixNano()
	intervalNano := r.warnInterval.Nanoseconds()
	for {
		last := r.lastWarnUnixNano.Load()
		if last != 0 && nowNano-last < intervalNano {
			return
		}
		if r.lastWarnUnixNano.CompareAndSwap(last, nowNano) {
			r.warnFn(reason, userID, err)
			return
		}
	}
}

// Metrics returns a point-in-time snapshot of observable profiler metrics.
func (r *UserIntensityResolver) Metrics() UserIntensityMetrics {
	if r == nil {
		return UserIntensityMetrics{}
	}
	r.l1Mu.Lock()
	l1Size := len(r.l1Entries)
	r.l1Mu.Unlock()

	return UserIntensityMetrics{
		DegradedCount:   r.degradedCount.Load(),
		RedisErrorCount: r.redisErrorCount.Load(),
		DBErrorCount:    r.dbErrorCount.Load(),
		TimeoutCount:    r.timeoutCount.Load(),
		L1HitCount:      r.l1HitCount.Load(),
		L2HitCount:      r.l2HitCount.Load(),
		DBQueryCount:    r.dbQueryCount.Load(),
		L1Size:          l1Size,
	}
}
