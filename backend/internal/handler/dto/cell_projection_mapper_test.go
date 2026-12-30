//go:build unit

package dto

import (
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestCellAccountProjectionEffectiveStickyDuplicateAndRedaction(t *testing.T) {
	futureReset := time.Now().Add(2 * time.Hour).Format(time.RFC3339Nano)
	obs := time.Now().Add(-time.Minute).Format(time.RFC3339Nano)
	a := &service.Account{
		ID:       501,
		Platform: service.PlatformAnthropic,
		Type:     service.AccountTypeAPIKey,
		Status:   service.StatusActive,
		Extra: map[string]any{
			"tool_gateway_mode":          true,
			"cell_id":                    "cell-01",
			"auth_mode":                  "login",
			"subject_hash":               strings.Repeat("a", 64),
			"email":                      "never-expose@example.com",
			"sticky_only_enter_percent":  80.0,
			"duplicate_subject_conflict": true,
			"upstream_health":            map[string]any{"state": "available", "sticky_only": false},
			"quota_snapshot": map[string]any{
				"windows": []any{
					map[string]any{"kind": "five_hour", "utilization": 82.0, "freshness": "fresh", "observed_at": obs, "resets_at": futureReset},
				},
			},
		},
	}

	proj := cellAccountProjection(a)
	require.NotNil(t, proj)
	require.Equal(t, "duplicate_subject", proj.IdentityState)
	require.Equal(t, true, proj.CellUpstreamHealth["sticky_only"])

	redacted := redactCellAccountExtra(a.Extra)
	require.NotContains(t, redacted, "subject_hash")
	require.NotContains(t, redacted, "email")
}

func TestCellAccountProjectionTierAndNoteForLiteAndDetail(t *testing.T) {
	a := &service.Account{
		ID:          502,
		Name:        "us-node-01/cell-02",
		Platform:    service.PlatformAnthropic,
		Type:        service.AccountTypeAPIKey,
		Status:      service.StatusActive,
		Concurrency: 4,
		Extra: map[string]any{
			"tool_gateway_mode":       true,
			"cell_id":                 "cell-02",
			"auth_mode":               "login",
			"subscription_type":       "max",
			"subscription_tier":       "max_20x",
			"admin_subscription_tier": "max_5x",
			"cell_note":               "  美区主力20x-01\n批次A  ",
		},
	}

	full := AccountFromService(a)
	list := AccountListItemFromAccount(full)

	for _, proj := range []*CellAccountProjection{full.CellAccountProjection, list.CellAccountProjection} {
		require.NotNil(t, proj)
		require.Equal(t, "max_20x", proj.SubscriptionTier)
		require.Equal(t, "max_5x", proj.AdminSubscriptionTier)
		require.Equal(t, "max_5x", proj.EffectiveSubscriptionTier)
		require.Equal(t, "美区主力20x-01 批次A", proj.CellNote)
	}

	// Read-only node fields are stripped from extra, while admin_subscription_tier stays intact for edit forms.
	require.NotContains(t, full.Extra, "subscription_tier")
	require.NotContains(t, full.Extra, "cell_note")
	require.Equal(t, "max_5x", full.Extra["admin_subscription_tier"])
	require.Equal(t, "max_5x", list.Extra["admin_subscription_tier"])

	// Legacy max account without explicit subscription_tier infers max_20x from Concurrency>=4.
	legacy := &service.Account{
		ID:          503,
		Platform:    service.PlatformAnthropic,
		Type:        service.AccountTypeAPIKey,
		Status:      service.StatusActive,
		Concurrency: 4,
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"auth_mode":         "login",
			"subscription_type": "max",
		},
	}
	legacyProj := cellAccountProjection(legacy)
	require.NotNil(t, legacyProj)
	require.Empty(t, legacyProj.SubscriptionTier)
	require.Equal(t, "max_20x", legacyProj.EffectiveSubscriptionTier)
}
