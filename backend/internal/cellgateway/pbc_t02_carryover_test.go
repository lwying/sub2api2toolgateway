package cellgateway

import (
	"fmt"
	"strings"
	"testing"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/stretchr/testify/require"
)

func TestPBCT02_ValidateCarryoverReceipts(t *testing.T) {
	baseBatch := func(receipts []CarryoverSettlementReceipt) *NodeSyncBatch {
		return &NodeSyncBatch{
			SchemaVersion:  SyncSchemaVersion,
			NodeID:         "us-node-01",
			IngressBaseURL: "https://node.example:8443",
			TargetGroupID:  7,
			SnapshotOnly:   true,
			Cells: []NodeSyncCellInput{
				{
					CellID:            "cell-01",
					CarryoverReceipts: receipts,
				},
			},
		}
	}

	t.Run("valid_receipt_normalizes_and_derives_creation_total", func(t *testing.T) {
		norm, _, err := ValidateAndNormalizeSyncBatch(baseBatch([]CarryoverSettlementReceipt{
			{
				CarryoverID:           " agw-carry:cell-01:abc123:5 ",
				SessionID:             " sess-1 ",
				Model:                 " claude-sonnet-5 ",
				OutputTokens:          40770,
				CacheReadInputTokens:  286268,
				CacheCreation5mTokens: 37899,
				ObservedAt:            "2026-12-28T10:00:00Z",
			},
		}), nil)
		require.NoError(t, err)
		got := norm.Cells[0].CarryoverReceipts[0]
		require.Equal(t, "agw-carry:cell-01:abc123:5", got.CarryoverID)
		require.Equal(t, "sess-1", got.SessionID)
		require.Equal(t, "claude-sonnet-5", got.Model)
		require.Equal(t, int64(37899), got.CacheCreationInputTokens)
	})

	t.Run("omitted_receipts_backward_compatible", func(t *testing.T) {
		norm, _, err := ValidateAndNormalizeSyncBatch(baseBatch(nil), nil)
		require.NoError(t, err)
		require.Empty(t, norm.Cells[0].CarryoverReceipts)
	})

	for _, tc := range []struct {
		name     string
		receipts []CarryoverSettlementReceipt
	}{
		{
			name:     "bad_prefix",
			receipts: []CarryoverSettlementReceipt{{CarryoverID: "bad:1", SessionID: "s", Model: "claude-sonnet-5", OutputTokens: 1}},
		},
		{
			name:     "too_long_id",
			receipts: []CarryoverSettlementReceipt{{CarryoverID: "agw-carry:" + strings.Repeat("a", 250), SessionID: "s", Model: "claude-sonnet-5", OutputTokens: 1}},
		},
		{
			name:     "control_char_in_id",
			receipts: []CarryoverSettlementReceipt{{CarryoverID: "agw-carry:cell\n1", SessionID: "s", Model: "claude-sonnet-5", OutputTokens: 1}},
		},
		{
			name: "duplicate_id",
			receipts: []CarryoverSettlementReceipt{
				{CarryoverID: "agw-carry:cell-01:dup:1", SessionID: "s", Model: "claude-sonnet-5", OutputTokens: 1},
				{CarryoverID: "agw-carry:cell-01:dup:1", SessionID: "s", Model: "claude-sonnet-5", OutputTokens: 2},
			},
		},
		{
			name:     "negative_tokens",
			receipts: []CarryoverSettlementReceipt{{CarryoverID: "agw-carry:cell-01:neg:1", SessionID: "s", Model: "claude-sonnet-5", OutputTokens: -1}},
		},
		{
			name:     "zero_tokens",
			receipts: []CarryoverSettlementReceipt{{CarryoverID: "agw-carry:cell-01:zero:1", SessionID: "s", Model: "claude-sonnet-5"}},
		},
		{
			name:     "inconsistent_cache_split",
			receipts: []CarryoverSettlementReceipt{{CarryoverID: "agw-carry:cell-01:split:1", SessionID: "s", Model: "claude-sonnet-5", CacheCreationInputTokens: 10, CacheCreation5mTokens: 8, CacheCreation1hTokens: 5}},
		},
		{
			name:     "invalid_observed_at",
			receipts: []CarryoverSettlementReceipt{{CarryoverID: "agw-carry:cell-01:ts:1", SessionID: "s", Model: "claude-sonnet-5", OutputTokens: 1, ObservedAt: "not-a-time"}},
		},
		{
			name: "exceeds_per_cell_limit",
			receipts: func() []CarryoverSettlementReceipt {
				out := make([]CarryoverSettlementReceipt, MaxCarryoverReceiptsPerCell+1)
				for i := range out {
					out[i] = CarryoverSettlementReceipt{
						CarryoverID:  fmt.Sprintf("agw-carry:cell-01:s:%d", i),
						SessionID:    "s",
						Model:        "claude-sonnet-5",
						OutputTokens: 1,
					}
				}
				return out
			}(),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := ValidateAndNormalizeSyncBatch(baseBatch(tc.receipts), nil)
			require.Error(t, err)
			require.Equal(t, "INVALID_TOOL_GATEWAY_SYNC", infraerrors.Reason(err))
		})
	}
}
