//go:build unit

package cellgateway

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestParseQuotaWindowReading_FreshnessAndExpiryParity(t *testing.T) {
	now := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)

	t.Run("stale_future_window_is_not_authoritative", func(t *testing.T) {
		r := parseQuotaWindowReading(map[string]any{
			"utilization": 82.0,
			"freshness":   "stale",
			"observed_at": now.Add(-20 * time.Minute).Format(time.RFC3339Nano),
			"resets_at":   now.Add(2 * time.Hour).Format(time.RFC3339Nano),
		}, now)
		require.False(t, r.Found, "stale future window must not be treated as authoritative")
	})

	t.Run("stale_blank_resets_at_window_is_not_authoritative", func(t *testing.T) {
		r := parseQuotaWindowReading(map[string]any{
			"utilization": 76.0,
			"freshness":   "stale",
			"observed_at": now.Add(-20 * time.Minute).Format(time.RFC3339Nano),
			"resets_at":   "",
		}, now)
		require.False(t, r.Found, "stale cli_usage window with blank resets_at must not be treated as authoritative")
	})

	t.Run("stale_expired_window_still_zeros_when_observed_before_reset", func(t *testing.T) {
		r := parseQuotaWindowReading(map[string]any{
			"utilization": 91.0,
			"freshness":   "stale",
			"observed_at": now.Add(-2 * time.Hour).Format(time.RFC3339Nano),
			"resets_at":   now.Add(-5 * time.Minute).Format(time.RFC3339Nano),
		}, now)
		require.True(t, r.Found, "expired window observed before resets_at must still zero")
		require.Equal(t, 0.0, r.Utilization)
	})

	t.Run("stale_post_reset_observation_is_not_authoritative", func(t *testing.T) {
		r := parseQuotaWindowReading(map[string]any{
			"utilization": 64.0,
			"freshness":   "stale",
			"observed_at": now.Add(-1 * time.Minute).Format(time.RFC3339Nano),
			"resets_at":   now.Add(-5 * time.Minute).Format(time.RFC3339Nano),
		}, now)
		require.False(t, r.Found, "stale post-reset observation must not be treated as authoritative")
	})

	t.Run("fresh_and_empty_freshness_windows_remain_honored", func(t *testing.T) {
		freshFuture := parseQuotaWindowReading(map[string]any{
			"utilization": 44.0,
			"freshness":   "fresh",
			"observed_at": now.Add(-1 * time.Minute).Format(time.RFC3339Nano),
			"resets_at":   now.Add(1 * time.Hour).Format(time.RFC3339Nano),
		}, now)
		require.True(t, freshFuture.Found)
		require.Equal(t, 44.0, freshFuture.Utilization)

		freshCase := parseQuotaWindowReading(map[string]any{
			"utilization": 52.0,
			"freshness":   "FRESH",
			"observed_at": now.Add(-1 * time.Minute).Format(time.RFC3339Nano),
			"resets_at":   "",
		}, now)
		require.True(t, freshCase.Found)
		require.Equal(t, 52.0, freshCase.Utilization)

		legacyEmpty := parseQuotaWindowReading(map[string]any{
			"utilization": 33.0,
			"resets_at":   now.Add(1 * time.Hour).Format(time.RFC3339Nano),
		}, now)
		require.True(t, legacyEmpty.Found)
		require.Equal(t, 33.0, legacyEmpty.Utilization)
	})

	t.Run("order_candidates_ignores_stale_high_util_window", func(t *testing.T) {
		staleHigh := CellAccount{
			ID:          5001,
			Platform:    "anthropic",
			Type:        AccountTypeAPIKey,
			Status:      StatusActive,
			Schedulable: true,
			Priority:    10,
			Extra: map[string]any{
				"tool_gateway_mode": true,
				"auth_mode":         "login",
				"subscription_tier": "max_5x",
				"max_scopes":        4,
				"max_main_sessions": 4,
				"quota_snapshot": map[string]any{
					"windows": []any{
						map[string]any{
							"kind":        "five_hour",
							"utilization": 85.0,
							"freshness":   "stale",
							"observed_at": now.Add(-25 * time.Minute).Format(time.RFC3339Nano),
							"resets_at":   "",
						},
					},
				},
			},
		}
		freshMid := CellAccount{
			ID:          5002,
			Platform:    "anthropic",
			Type:        AccountTypeAPIKey,
			Status:      StatusActive,
			Schedulable: true,
			Priority:    10,
			Extra: map[string]any{
				"tool_gateway_mode": true,
				"auth_mode":         "login",
				"subscription_tier": "max_5x",
				"max_scopes":        4,
				"max_main_sessions": 4,
				"quota_snapshot": map[string]any{
					"windows": []any{
						map[string]any{
							"kind":        "five_hour",
							"utilization": 50.0,
							"freshness":   "fresh",
							"observed_at": now.Add(-1 * time.Minute).Format(time.RFC3339Nano),
							"resets_at":   now.Add(2 * time.Hour).Format(time.RFC3339Nano),
						},
					},
				},
			},
		}

		require.Equal(t, 0.0, staleHigh.FiveHourUtilization(now))
		require.Equal(t, 50.0, freshMid.FiveHourUtilization(now))

		ordered, meta := OrderCandidatesWithOptions([]CellAccount{freshMid, staleHigh}, CandidateOrderOptions{
			UserID:         700,
			RequestedModel: "claude-sonnet-4-5",
			Now:            now,
		})
		require.Len(t, ordered, 2)
		require.Equal(t, staleHigh.ID, ordered[0].ID, "stale 85% reading must not inflate pressure bucket above fresh 50%")
		require.Equal(t, 0, meta[staleHigh.ID].PressureBucket)
		require.Greater(t, meta[freshMid.ID].PressureBucket, meta[staleHigh.ID].PressureBucket)
	})
}

func TestOrderCandidatesWithOptions_FreeSlotsCountsTotalHolds(t *testing.T) {
	now := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)

	makeLoginAcc := func(id int64) CellAccount {
		return CellAccount{
			ID:          id,
			Platform:    "anthropic",
			Type:        AccountTypeAPIKey,
			Status:      StatusActive,
			Schedulable: true,
			Priority:    10,
			Extra: map[string]any{
				"tool_gateway_mode": true,
				"auth_mode":         "login",
				"subscription_tier": "max_5x",
				"max_scopes":        4,
				"max_main_sessions": 4,
				"quota_snapshot": map[string]any{
					"windows": []any{
						map[string]any{
							"kind":        "five_hour",
							"utilization": 10.0,
							"freshness":   "fresh",
							"observed_at": now.Add(-1 * time.Minute).Format(time.RFC3339Nano),
							"resets_at":   now.Add(2 * time.Hour).Format(time.RFC3339Nano),
						},
					},
				},
			},
		}
	}

	accMoreTotalHolds := makeLoginAcc(6101)
	accFewerTotalHolds := makeLoginAcc(6102)

	// Across many user IDs (varying SHA-256 tie-break hash), equal ActiveHolds=0
	// must consistently prefer the account with fewer TotalHolds (more free slots).
	for userID := int64(1); userID <= 12; userID++ {
		ordered, meta := OrderCandidatesWithOptions([]CellAccount{accMoreTotalHolds, accFewerTotalHolds}, CandidateOrderOptions{
			UserID:         userID,
			RequestedModel: "claude-sonnet-4-5",
			Now:            now,
			Activity: map[int64]ActivitySnapshot{
				accMoreTotalHolds.ID:  {ActiveHolds: 0, TotalHolds: 2},
				accFewerTotalHolds.ID: {ActiveHolds: 0, TotalHolds: 0},
			},
		})
		require.Len(t, ordered, 2)
		require.False(t, meta[accMoreTotalHolds.ID].PhysicallyFull)
		require.False(t, meta[accFewerTotalHolds.ID].PhysicallyFull)
		require.Equal(t, accFewerTotalHolds.ID, ordered[0].ID,
			"userID=%d: account with fewer TotalHolds (more freeSlots) must rank first when ActiveHolds are equal", userID)
	}

	// Verify equal ActiveHolds=1 also prefers fewer TotalHolds when neither is physically full.
	for userID := int64(1); userID <= 6; userID++ {
		ordered, meta := OrderCandidatesWithOptions([]CellAccount{accMoreTotalHolds, accFewerTotalHolds}, CandidateOrderOptions{
			UserID:         userID,
			RequestedModel: "claude-sonnet-4-5",
			Now:            now,
			Activity: map[int64]ActivitySnapshot{
				accMoreTotalHolds.ID:  {ActiveHolds: 1, TotalHolds: 3},
				accFewerTotalHolds.ID: {ActiveHolds: 1, TotalHolds: 1},
			},
		})
		require.Len(t, ordered, 2)
		require.False(t, meta[accMoreTotalHolds.ID].PhysicallyFull)
		require.False(t, meta[accFewerTotalHolds.ID].PhysicallyFull)
		require.Equal(t, accFewerTotalHolds.ID, ordered[0].ID,
			"userID=%d: equal ActiveHolds=1 must prefer TotalHolds=1 over TotalHolds=3", userID)
	}
}
