package cellgateway

import (
	"strings"
	"testing"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/stretchr/testify/require"
)

func TestNormalizeCellSubscriptionTier(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"pro", SubscriptionTierPro},
		{" PRO ", SubscriptionTierPro},
		{"max_5x", SubscriptionTierMax5x},
		{"Max_5x", SubscriptionTierMax5x},
		{"max_20x", SubscriptionTierMax20x},
		{" MAX_20X ", SubscriptionTierMax20x},
		{"", ""},
		{"env", ""},
		{"max", ""},
		{"ultra", ""},
		{"max_20x\n", SubscriptionTierMax20x},
		{"<script>", ""},
	}
	for _, tc := range cases {
		require.Equal(t, tc.want, NormalizeCellSubscriptionTier(tc.in), "input=%q", tc.in)
	}
}

func TestSanitizeCellNote(t *testing.T) {
	require.Equal(t, "", SanitizeCellNote(""))
	require.Equal(t, "", SanitizeCellNote("  \r\n\t\x00  "))
	require.Equal(t, "美区主力20x-01 批次A", SanitizeCellNote("  美区主力20x-01\r\n批次A\x00  "))
	require.Equal(t, "line1 line2 line3", SanitizeCellNote("line1\n\nline2\r\r\nline3"))
	require.Equal(t, "a b", SanitizeCellNote("a\u2028b"))
	require.Equal(t, "<script>alert(1)</script>", SanitizeCellNote("<script>alert(1)</script>"))

	longChinese := strings.Repeat("号", 250)
	got := SanitizeCellNote(longChinese)
	require.Equal(t, 200, len([]rune(got)))
	require.Equal(t, strings.Repeat("号", 200), got)
}

func TestResolveCellSubscriptionTierPrecedenceAndFallbacks(t *testing.T) {
	t.Run("priority 1: env overrides everything including admin override", func(t *testing.T) {
		extra := map[string]any{
			"auth_mode":               "env",
			"admin_subscription_tier": "max_20x",
			"subscription_tier":       "max_5x",
			"subscription_type":       "max",
		}
		require.Equal(t, SubscriptionTierEnv, ResolveCellSubscriptionTier(extra, 4))
	})

	t.Run("priority 2: valid admin_subscription_tier overrides detected tier", func(t *testing.T) {
		extra := map[string]any{
			"auth_mode":               "login",
			"admin_subscription_tier": "max_5x",
			"subscription_tier":       "max_20x",
			"subscription_type":       "max",
		}
		require.Equal(t, SubscriptionTierMax5x, ResolveCellSubscriptionTier(extra, 4))
	})

	t.Run("priority 2 ignores invalid admin_subscription_tier and falls through to detected", func(t *testing.T) {
		extra := map[string]any{
			"auth_mode":               "login",
			"admin_subscription_tier": "bogus",
			"subscription_tier":       "max_20x",
		}
		require.Equal(t, SubscriptionTierMax20x, ResolveCellSubscriptionTier(extra, 2))
	})

	t.Run("priority 3: extra subscription_tier or quota_snapshot.subscription_tier", func(t *testing.T) {
		require.Equal(t, SubscriptionTierMax20x, ResolveCellSubscriptionTier(map[string]any{
			"auth_mode":         "login",
			"subscription_tier": "max_20x",
		}, 1))
		require.Equal(t, SubscriptionTierMax5x, ResolveCellSubscriptionTier(map[string]any{
			"auth_mode": "login",
			"quota_snapshot": map[string]any{
				"subscription_tier": "max_5x",
			},
		}, 4))
	})

	t.Run("priority 4: legacy subscription_type=max infers max_20x when maxMainSessions>=4 else max_5x", func(t *testing.T) {
		require.Equal(t, SubscriptionTierMax20x, ResolveCellSubscriptionTier(map[string]any{
			"auth_mode":         "login",
			"subscription_type": "max",
		}, 4))
		require.Equal(t, SubscriptionTierMax20x, ResolveCellSubscriptionTier(map[string]any{
			"auth_mode":         "login",
			"subscription_type": "claude_max",
			"max_main_sessions": 4,
		}, 0))
		require.Equal(t, SubscriptionTierMax5x, ResolveCellSubscriptionTier(map[string]any{
			"auth_mode":         "login",
			"subscription_type": "max",
		}, 3))
		require.Equal(t, SubscriptionTierMax5x, ResolveCellSubscriptionTier(map[string]any{
			"auth_mode": "login",
			"quota_snapshot": map[string]any{
				"subscription_type": "max",
			},
		}, 2))
	})

	t.Run("priority 5: remaining login states default to pro", func(t *testing.T) {
		require.Equal(t, SubscriptionTierPro, ResolveCellSubscriptionTier(map[string]any{
			"auth_mode":         "login",
			"subscription_type": "pro",
		}, 4))
		require.Equal(t, SubscriptionTierPro, ResolveCellSubscriptionTier(map[string]any{}, 0))
		require.Equal(t, SubscriptionTierPro, ResolveCellSubscriptionTier(nil, 0))
	})
}

func TestValidateAndNormalizeAdminSubscriptionTier(t *testing.T) {
	t.Run("full mode valid normalizes and empty/nil deletes", func(t *testing.T) {
		extra := map[string]any{"admin_subscription_tier": " MAX_5X "}
		require.NoError(t, ValidateAndNormalizeAdminSubscriptionTierFull(extra))
		require.Equal(t, "max_5x", extra["admin_subscription_tier"])

		extra["admin_subscription_tier"] = ""
		require.NoError(t, ValidateAndNormalizeAdminSubscriptionTierFull(extra))
		_, exists := extra["admin_subscription_tier"]
		require.False(t, exists)

		extra["admin_subscription_tier"] = nil
		require.NoError(t, ValidateAndNormalizeAdminSubscriptionTierFull(extra))
		_, exists = extra["admin_subscription_tier"]
		require.False(t, exists)
	})

	t.Run("patch mode empty normalizes to nil for JSONB clear", func(t *testing.T) {
		updates := map[string]any{"admin_subscription_tier": "   "}
		require.NoError(t, ValidateAndNormalizeAdminSubscriptionTierPatch(updates))
		val, exists := updates["admin_subscription_tier"]
		require.True(t, exists)
		require.Nil(t, val)
	})

	t.Run("invalid values return 400 INVALID_CELL_SUBSCRIPTION_TIER", func(t *testing.T) {
		for _, bad := range []any{"env", "max", "ultra", 42, true} {
			extra := map[string]any{"admin_subscription_tier": bad}
			err := ValidateAndNormalizeAdminSubscriptionTierFull(extra)
			require.Error(t, err)
			require.Equal(t, "INVALID_CELL_SUBSCRIPTION_TIER", infraerrors.Reason(err))
		}
	})
}

func TestPublicSnapshotAllowsValidSubscriptionTierAndDropsInvalid(t *testing.T) {
	valid := PublicSnapshot("quota_snapshot", map[string]any{
		"subscription_type": "max",
		"subscription_tier": "MAX_20X",
		"secret_token":      "must-not-leak",
	})
	require.Equal(t, "max", valid["subscription_type"])
	require.Equal(t, "max_20x", valid["subscription_tier"])
	require.NotContains(t, valid, "secret_token")

	invalid := PublicSnapshot("quota_snapshot", map[string]any{
		"subscription_tier": "bogus_tier",
	})
	require.NotContains(t, invalid, "subscription_tier")
}
