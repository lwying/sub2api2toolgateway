//go:build unit

package service

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

type usageLimitFallbackRepo struct {
	mockAccountRepoForGemini
	account *Account
}

func (r *usageLimitFallbackRepo) GetByID(context.Context, int64) (*Account, error) {
	return r.account, nil
}

func (r *usageLimitFallbackRepo) SetRateLimited(_ context.Context, _ int64, resetAt time.Time) error {
	r.account.RateLimitResetAt = &resetAt
	return nil
}

func (r *usageLimitFallbackRepo) SetRateLimitedIfLater(ctx context.Context, id int64, resetAt time.Time) error {
	if current := r.account.RateLimitResetAt; current != nil && !current.Before(resetAt) {
		return nil
	}
	return r.SetRateLimited(ctx, id, resetAt)
}

func (r *usageLimitFallbackRepo) SetModelRateLimit(_ context.Context, _ int64, scope string, resetAt time.Time, _ ...string) error {
	r.account.Extra = map[string]any{"model_rate_limits": map[string]any{
		scope: map[string]any{"rate_limit_reset_at": resetAt.UTC().Format(time.RFC3339)},
	}}
	return nil
}

func TestRateLimit429FallbackKeepsLongerCooldown(t *testing.T) {
	const spark = "gpt-5.3-codex-spark"
	for _, tc := range []struct {
		name  string
		model string
		run   func(*RateLimitService, *Account)
	}{
		{
			name:  "account_level_429_fallback",
			model: "claude-sonnet-4-5",
			run: func(s *RateLimitService, a *Account) {
				s.apply429FallbackRateLimit(context.Background(), a, "missing_reset_header")
			},
		},
		{
			name:  "openai_codex_spark_fallback",
			model: spark,
			run: func(s *RateLimitService, a *Account) {
				s.HandleOpenAICodexSparkRateLimit(context.Background(), a, spark, http.StatusTooManyRequests, http.Header{}, []byte(`{"error":{"type":"usage_limit_reached"}}`))
			},
		},
	} {
		for _, existing := range []struct {
			name   string
			offset time.Duration
			want   time.Duration
		}{
			{"active cooldown is kept", 7 * 24 * time.Hour, 7 * 24 * time.Hour},
			{"expired cooldown is replaced", -time.Hour, defaultRateLimit429CooldownSeconds * time.Second},
		} {
			t.Run(tc.name+"/"+existing.name, func(t *testing.T) {
				start := time.Now()
				repo := &usageLimitFallbackRepo{account: &Account{ID: 940, Platform: PlatformOpenAI, Type: AccountTypeOAuth}}
				previous := start.Add(existing.offset)
				if tc.model == spark {
					require.NoError(t, repo.SetModelRateLimit(context.Background(), 940, spark, previous))
				} else {
					repo.account.RateLimitResetAt = &previous
				}
				rateLimits := NewRateLimitService(repo, nil, &config.Config{}, nil, nil)

				// Request holds a stale snapshot without the concurrent cooldown.
				tc.run(rateLimits, &Account{ID: 940, Platform: PlatformOpenAI, Type: AccountTypeOAuth})

				got := repo.account.RateLimitResetAt
				if tc.model == spark {
					got = repo.account.modelRateLimitResetAt(spark)
				}
				require.NotNil(t, got)
				require.WithinDuration(t, start.Add(existing.want), *got, 3*time.Second)
			})
		}
	}
}
