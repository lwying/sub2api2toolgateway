//go:build unit

package cellgateway

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestStickyDualQueryPriorityClampingMigrationAndJitter(t *testing.T) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	obs := now.Add(-time.Minute).Format(time.RFC3339Nano)
	futureReset := now.Add(2 * time.Hour).Format(time.RFC3339Nano)

	t.Run("legacy unstamped sticky_only_* migrates to node_sticky_only_* while admin override stays intact", func(t *testing.T) {
		legacy := map[string]any{
			"sticky_only_enter_percent": 83.0,
			"sticky_only_exit_percent":  74.0,
		}
		require.True(t, MigrateLegacyStickyExtra(legacy))
		require.Equal(t, 83.0, legacy[NodeStickyEnterExtraKey])
		require.Equal(t, 74.0, legacy[NodeStickyExitExtraKey])
		_, hasOldEnter := legacy[AdminStickyEnterExtraKey]
		_, hasOldExit := legacy[AdminStickyExitExtraKey]
		require.False(t, hasOldEnter)
		require.False(t, hasOldExit)

		admin := map[string]any{
			"sticky_only_override_source":    "admin",
			"sticky_only_enter_percent":      81.0,
			"sticky_only_exit_percent":       72.0,
			"node_sticky_only_enter_percent": 85.0,
		}
		require.False(t, MigrateLegacyStickyExtra(admin))
		require.Equal(t, 81.0, admin[AdminStickyEnterExtraKey])
		require.Equal(t, 85.0, admin[NodeStickyEnterExtraKey])
	})

	t.Run("group 80/75 overrides node 85/75, and group 90/80 clamps to physical node 85/75 as (85, 80)", func(t *testing.T) {
		extra := map[string]any{
			"auth_mode":                      "login",
			"node_sticky_only_enter_percent": 85.0,
			"node_sticky_only_exit_percent":  75.0,
		}
		tightGroup := &StickyPolicy{EnterPercent: 80.0, ExitPercent: 75.0}
		gotTight := ResolveTrafficGroupStickyPolicy(extra, tightGroup)
		require.Equal(t, StickyPolicy{EnterPercent: 80.0, ExitPercent: 75.0}, gotTight)

		looseGroup := ParseStickyPolicyFromGroupDescription("Loose [sticky_only:90/80]")
		require.NotNil(t, looseGroup)
		gotClamped := ResolveTrafficGroupStickyPolicy(extra, looseGroup)
		require.Equal(t, StickyPolicy{EnterPercent: 85.0, ExitPercent: 80.0}, gotClamped)

		tooHighExitGroup := ParseStickyPolicyFromGroupDescription("High exit [sticky_only:90/86]")
		require.NotNil(t, tooHighExitGroup)
		gotExitClamped := ResolveTrafficGroupStickyPolicy(extra, tooHighExitGroup)
		require.Equal(t, StickyPolicy{EnterPercent: 85.0, ExitPercent: 84.0}, gotExitClamped)

		// Admin override 84/75 beats group 80/75, still subject to physical node floor.
		adminExtra := map[string]any{
			"auth_mode":                      "login",
			"sticky_only_override_source":    "admin",
			"sticky_only_enter_percent":      84.0,
			"sticky_only_exit_percent":       75.0,
			"node_sticky_only_enter_percent": 82.0,
		}
		gotAdminClamped := ResolveTrafficGroupStickyPolicy(adminExtra, tightGroup)
		require.Equal(t, StickyPolicy{EnterPercent: 82.0, ExitPercent: 75.0}, gotAdminClamped)
	})

	t.Run("fresh same-generation upstream_health.sticky_only == true unconditionally vetoes new-session admission", func(t *testing.T) {
		extra := map[string]any{
			"auth_mode":                  "login",
			"account_binding_generation": int64(2),
			"upstream_health": map[string]any{
				"state":       "available",
				"sticky_only": true,
				"updated_at":  now.Format(time.RFC3339Nano),
			},
			"quota_snapshot": map[string]any{
				"account_binding_generation": int64(2),
				"observed_at":                obs,
				"windows": []any{
					map[string]any{
						"kind":        "five_hour",
						"utilization": 78.0,
						"freshness":   "fresh",
						"observed_at": obs,
						"resets_at":   futureReset,
					},
				},
			},
		}
		// Even if group has 85/80 (where 78% < 80% would clear group latch) and wasGroupSticky=false,
		// physical Cell still holds sticky_only=true (78% >= 75%) so Query 2 MUST veto!
		require.True(t, EvaluateTrafficGroupStickyOnly(1, extra, now, &StickyPolicy{EnterPercent: 85, ExitPercent: 80}, false))
	})

	t.Run("[resets_at, resets_at+jitter) never locks non-sticky account lacking utilization", func(t *testing.T) {
		resetAt := now
		inJitter := resetAt.Add(30 * time.Second)
		extra := map[string]any{
			"cell_id": "cell-reset-no-util",
			"quota_snapshot": map[string]any{
				"windows": []any{
					map[string]any{
						"kind":        "five_hour",
						"freshness":   "stale",
						"observed_at": resetAt.Add(-5 * time.Minute).Format(time.RFC3339Nano),
						"resets_at":   resetAt.Format(time.RFC3339Nano),
					},
				},
			},
		}
		require.False(t, EvaluateStickyWindows(extra, "cell-reset-no-util", inJitter, DefaultStickyPolicy(), false))
		require.True(t, EvaluateStickyWindows(extra, "cell-reset-no-util", inJitter, DefaultStickyPolicy(), true))
	})

	t.Run("StickyLatchTTL enforces max(untilReset+jitter, 5m)", func(t *testing.T) {
		seed := "cell-ttl"
		jitter := StickyResetJitter(seed)
		longExtra := map[string]any{
			"quota_snapshot": map[string]any{
				"windows": []any{
					map[string]any{"kind": "five_hour", "resets_at": futureReset},
				},
			},
		}
		require.Equal(t, 2*time.Hour+jitter, StickyLatchTTL(longExtra, seed, now))
		require.Equal(t, StickyLatchMinTTL, StickyLatchTTL(map[string]any{}, seed, now))
	})
}
