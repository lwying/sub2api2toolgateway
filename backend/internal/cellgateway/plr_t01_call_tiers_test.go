//go:build unit

package cellgateway

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPLRT01_CallTiersWireParsingAndCacheTTLOverride(t *testing.T) {
	t.Run("ParseBillableUsage_preserves_call_tiers_call_count_and_max_call_input", func(t *testing.T) {
		raw := `{
			"input_tokens": 1800,
			"output_tokens": 5300,
			"cache_read_input_tokens": 328000,
			"cache_creation_input_tokens": 33900,
			"cache_creation": {"ephemeral_5m_input_tokens": 28000, "ephemeral_1h_input_tokens": 5900},
			"call_count": 5,
			"max_call_input_tokens": 124500,
			"call_tiers": [
				{
					"max_total_input": 84200,
					"input_tokens": 1200,
					"output_tokens": 3400,
					"cache_read_input_tokens": 210000,
					"cache_creation_input_tokens": 28000,
					"cache_creation_5m_tokens": 28000,
					"cache_creation_1h_tokens": 0
				},
				{
					"max_total_input": 124500,
					"input_tokens": 600,
					"output_tokens": 1900,
					"cache_read_input_tokens": 118000,
					"cache_creation_input_tokens": 5900,
					"cache_creation_5m_tokens": 0,
					"cache_creation_1h_tokens": 5900
				}
			]
		}`
		u := ParseBillableUsage(raw)
		require.NotNil(t, u)
		require.Equal(t, 5, u.CallCount)
		require.Equal(t, int64(124500), u.MaxCallInputTokens)
		require.Len(t, u.CallTiers, 2)
		require.Equal(t, int64(84200), u.CallTiers[0].MaxTotalInput)
		require.Equal(t, int64(28000), u.CallTiers[0].CacheCreation5mTokens)
		require.Equal(t, int64(124500), u.CallTiers[1].MaxTotalInput)
		require.Equal(t, int64(5900), u.CallTiers[1].CacheCreation1hTokens)
	})

	t.Run("ApplyCacheTTLOverride_rewrites_every_call_tiers_bucket_in_lockstep", func(t *testing.T) {
		u := &BillingUsage{
			InputTokens:              1800,
			OutputTokens:             5300,
			CacheReadInputTokens:     328000,
			CacheCreationInputTokens: 33900,
			CacheCreation5mTokens:    28000,
			CacheCreation1hTokens:    5900,
			CallCount:                5,
			MaxCallInputTokens:       124500,
			CallTiers: []CallTierUsage{
				{
					MaxTotalInput:            84200,
					InputTokens:              1200,
					OutputTokens:             3400,
					CacheReadInputTokens:     210000,
					CacheCreationInputTokens: 28000,
					CacheCreation5mTokens:    28000,
					CacheCreation1hTokens:    0,
				},
				{
					MaxTotalInput:            124500,
					InputTokens:              600,
					OutputTokens:             1900,
					CacheReadInputTokens:     118000,
					CacheCreationInputTokens: 5900,
					CacheCreation5mTokens:    0,
					CacheCreation1hTokens:    5900,
				},
			},
		}

		changed := ApplyCacheTTLOverride(u, "5m")
		require.True(t, changed)
		require.Equal(t, 33900, u.CacheCreation5mTokens)
		require.Equal(t, 0, u.CacheCreation1hTokens)
		require.Equal(t, int64(28000), u.CallTiers[0].CacheCreation5mTokens)
		require.Equal(t, int64(0), u.CallTiers[0].CacheCreation1hTokens)
		require.Equal(t, int64(5900), u.CallTiers[1].CacheCreation5mTokens)
		require.Equal(t, int64(0), u.CallTiers[1].CacheCreation1hTokens)

		changed1h := ApplyCacheTTLOverride(u, "1h")
		require.True(t, changed1h)
		require.Equal(t, 0, u.CacheCreation5mTokens)
		require.Equal(t, 33900, u.CacheCreation1hTokens)
		require.Equal(t, int64(0), u.CallTiers[0].CacheCreation5mTokens)
		require.Equal(t, int64(28000), u.CallTiers[0].CacheCreation1hTokens)
		require.Equal(t, int64(0), u.CallTiers[1].CacheCreation5mTokens)
		require.Equal(t, int64(5900), u.CallTiers[1].CacheCreation1hTokens)
	})

	t.Run("ValidateAndNormalizeSyncBatch_preserves_carryover_call_tiers", func(t *testing.T) {
		batch := &NodeSyncBatch{
			SchemaVersion:  SyncSchemaVersion,
			NodeID:         "us-node-01",
			IngressBaseURL: "https://node.example:8443",
			TargetGroupID:  7,
			SnapshotOnly:   true,
			Cells: []NodeSyncCellInput{{
				CellID: "cell-01",
				CarryoverReceipts: []CarryoverSettlementReceipt{{
					CarryoverID:              "agw-carry:cell-01:tiers:1",
					SessionID:                "sess-tier-1",
					Model:                    "claude-haiku-5-5",
					InputTokens:              5000,
					OutputTokens:             1000,
					CacheReadInputTokens:     145000,
					CacheCreationInputTokens: 0,
					CallCount:                5,
					MaxCallInputTokens:       30000,
					CallTiers: []CallTierUsage{{
						MaxTotalInput:        30000,
						InputTokens:          5000,
						OutputTokens:         1000,
						CacheReadInputTokens: 145000,
					}},
				}},
			}},
		}
		norm, _, err := ValidateAndNormalizeSyncBatch(batch, nil)
		require.NoError(t, err)
		got := norm.Cells[0].CarryoverReceipts[0]
		require.Equal(t, 5, got.CallCount)
		require.Equal(t, int64(30000), got.MaxCallInputTokens)
		require.Len(t, got.CallTiers, 1)
		require.Equal(t, int64(30000), got.CallTiers[0].MaxTotalInput)
	})
}
