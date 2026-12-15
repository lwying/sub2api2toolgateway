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
