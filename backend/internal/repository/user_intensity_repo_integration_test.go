//go:build integration

package repository

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestUserIntensityRepoIntegration_WindowAggregationAndBoundaries(t *testing.T) {
	ctx := context.Background()
	tx := testEntTx(t)
	client := tx.Client()
	usageLogRepo := newUsageLogRepositoryWithSQL(client, tx)
	intensityRepo := newUserIntensityRepositoryWithSQL(tx)
	settingRepo := NewSettingRepository(client)

	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer func() { _ = rdb.Close() }()
	intensityCache := NewUserIntensityCache(rdb)

	now := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)

	insertLog := func(user *service.User, apiKey *service.APIKey, account *service.Account, totalCost float64, createdAt time.Time) {
		t.Helper()
		_, err := usageLogRepo.Create(ctx, &service.UsageLog{
			UserID:       user.ID,
			APIKeyID:     apiKey.ID,
			AccountID:    account.ID,
			RequestID:    uuid.NewString(),
			Model:        "claude-sonnet-4-5",
			InputTokens:  100,
			OutputTokens: 200,
			TotalCost:    totalCost,
			ActualCost:   totalCost,
			CreatedAt:    createdAt.UTC(),
		})
		require.NoError(t, err)
	}

	makeFixtures := func(tag string) (*service.User, *service.APIKey, *service.Account) {
		t.Helper()
		u := mustCreateUser(t, client, &service.User{Email: fmt.Sprintf("intensity-%s-%s@test.com", tag, uuid.NewString())})
		k := mustCreateApiKey(t, client, &service.APIKey{UserID: u.ID, Key: "sk-int-" + uuid.NewString(), Name: "k-" + tag})
		a := mustCreateAccount(t, client, &service.Account{Name: "acc-int-" + tag + "-" + uuid.NewString()})
		return u, k, a
	}

	t.Run("excludes records older than 7d and splits 5h window accurately at exact boundaries", func(t *testing.T) {
		u, k, a := makeFixtures("windows")
		// 8 days ago and 7d+1s ago: MUST be excluded from both 7d and 5h.
		insertLog(u, k, a, 500.0, now.Add(-8*24*time.Hour))
		insertLog(u, k, a, 100.0, now.Add(-7*24*time.Hour-time.Second))
		// Exact now-7d: MUST be included in 7d only.
		insertLog(u, k, a, 10.0, now.Add(-7*24*time.Hour))
		// 6 days ago: included in 7d only.
		insertLog(u, k, a, 30.0, now.Add(-6*24*time.Hour))
		// 5h+1s ago: slid out of 5h window, included in 7d only.
		insertLog(u, k, a, 20.0, now.Add(-5*time.Hour-time.Second))
		// Exact now-5h: included in BOTH 7d and 5h.
		insertLog(u, k, a, 2.0, now.Add(-5*time.Hour))
		// 4h59m59s ago: included in BOTH 7d and 5h.
		insertLog(u, k, a, 3.5, now.Add(-5*time.Hour+time.Second))
		// 10m ago: included in BOTH 7d and 5h.
		insertLog(u, k, a, 1.5, now.Add(-10*time.Minute))

		got, err := intensityRepo.GetUserWindowCosts(ctx, u.ID, now.Add(-7*24*time.Hour), now.Add(-5*time.Hour))
		require.NoError(t, err)
		require.InDelta(t, 67.0, got.Cost7d, 1e-6, "records older than 7d must be excluded while exact now-7d is included")
		require.InDelta(t, 7.0, got.Cost5h, 1e-6, "5h+1s must slide out while exact now-5h is included")
	})

	t.Run("end-to-end light/medium/heavy boundaries and live policy reclassification", func(t *testing.T) {
		resolver := service.NewUserIntensityResolver(
			intensityRepo,
			intensityCache,
			settingRepo,
			service.WithUserIntensityNow(func() time.Time { return now }),
		)

		// Brand-new user (0 rows) -> light
		uNew, _, _ := makeFixtures("new")
		require.Equal(t, service.UserIntensityLight, resolver.Resolve(ctx, uNew.ID))

		// Light just below boundaries: 5h=$3.99, 7d=$55.93 (daily_avg=$7.99) -> light
		uLight, kLight, aLight := makeFixtures("light")
		insertLog(uLight, kLight, aLight, 3.99, now.Add(-1*time.Hour))
		insertLog(uLight, kLight, aLight, 51.94, now.Add(-2*24*time.Hour))
		require.Equal(t, service.UserIntensityLight, resolver.Resolve(ctx, uLight.ID))

		// Medium by 5h boundary ($4.00) -> medium
		uMed5h, kMed5h, aMed5h := makeFixtures("med5h")
		insertLog(uMed5h, kMed5h, aMed5h, 4.00, now.Add(-1*time.Hour))
		require.Equal(t, service.UserIntensityMedium, resolver.Resolve(ctx, uMed5h.ID))

		// Medium by 7d daily avg boundary ($56.00 / 7 = $8.00) -> medium
		uMed7d, kMed7d, aMed7d := makeFixtures("med7d")
		insertLog(uMed7d, kMed7d, aMed7d, 56.00, now.Add(-3*24*time.Hour))
		require.Equal(t, service.UserIntensityMedium, resolver.Resolve(ctx, uMed7d.ID))

		// Heavy by 5h boundary ($18.00) -> heavy
		uHeavy5h, kHeavy5h, aHeavy5h := makeFixtures("heavy5h")
		insertLog(uHeavy5h, kHeavy5h, aHeavy5h, 18.00, now.Add(-30*time.Minute))
		require.Equal(t, service.UserIntensityHeavy, resolver.Resolve(ctx, uHeavy5h.ID))

		// Heavy by 7d daily avg boundary ($245.00 / 7 = $35.00) -> heavy
		uHeavy7d, kHeavy7d, aHeavy7d := makeFixtures("heavy7d")
		insertLog(uHeavy7d, kHeavy7d, aHeavy7d, 245.00, now.Add(-4*24*time.Hour))
		require.Equal(t, service.UserIntensityHeavy, resolver.Resolve(ctx, uHeavy7d.ID))

		// Live policy threshold change: lower 5h heavy threshold to $3.50 so uLight ($3.99) becomes heavy
		// WITHOUT flushing Redis tg_user_tier:<uLight.ID>.
		require.True(t, mr.Exists(fmt.Sprintf("tg_user_tier:%d", uLight.ID)))
		require.NoError(t, settingRepo.Set(ctx, service.SettingKeyToolGatewayUserIntensityPolicy, `{"enabled": true, "window_5h_heavy_usd": 3.50}`))
		resolver.InvalidatePolicyCache()
		require.Equal(t, service.UserIntensityHeavy, resolver.Resolve(ctx, uLight.ID))
	})
}
