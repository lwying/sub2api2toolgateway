package cellgateway

import (
	"math"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

func validateCarryoverReceipts(raw []CarryoverSettlementReceipt) ([]CarryoverSettlementReceipt, error) {
	if len(raw) > MaxCarryoverReceiptsPerCell {
		return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "carryover_receipts exceeds per-cell limit")
	}
	out := make([]CarryoverSettlementReceipt, len(raw))
	seen := make(map[string]struct{}, len(raw))
	for i, r := range raw {
		id := strings.TrimSpace(r.CarryoverID)
		if id == "" || !strings.HasPrefix(id, CarryoverIDPrefix) || len(id) <= len(CarryoverIDPrefix) || len(id) > MaxCarryoverIDLen {
			return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "invalid carryover_id")
		}
		if strings.ContainsFunc(id, func(ch rune) bool { return unicode.IsSpace(ch) || unicode.IsControl(ch) }) {
			return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "invalid carryover_id")
		}
		if _, dup := seen[id]; dup {
			return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "duplicate carryover_id in cell batch")
		}
		seen[id] = struct{}{}

		sess := strings.TrimSpace(r.SessionID)
		if sess == "" || utf8.RuneCountInString(sess) > 256 || strings.ContainsFunc(sess, unicode.IsControl) {
			return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "invalid carryover session_id")
		}

		model := strings.TrimSpace(r.Model)
		if model == "" || utf8.RuneCountInString(model) > MaxIdentRunes || strings.ContainsFunc(model, unicode.IsControl) {
			return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "invalid carryover model")
		}

		fields := []int64{
			r.InputTokens,
			r.OutputTokens,
			r.CacheReadInputTokens,
			r.CacheCreationInputTokens,
			r.CacheCreation5mTokens,
			r.CacheCreation1hTokens,
		}
		var total int64
		for _, v := range fields {
			if v < 0 || v > math.MaxInt32 {
				return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "invalid carryover token count")
			}
			total += v
		}
		if total <= 0 {
			return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "carryover receipt must carry positive tokens")
		}
		splitSum := r.CacheCreation5mTokens + r.CacheCreation1hTokens
		if splitSum > 0 {
			if r.CacheCreationInputTokens == 0 {
				r.CacheCreationInputTokens = splitSum
			} else if r.CacheCreationInputTokens < splitSum {
				return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "invalid carryover cache_creation split")
			}
		}

		obs := strings.TrimSpace(r.ObservedAt)
		if obs != "" {
			if _, err := time.Parse(time.RFC3339Nano, obs); err != nil {
				return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "invalid carryover observed_at")
			}
		}

		var copiedTiers []CallTierUsage
		if len(r.CallTiers) > maxCallTierBuckets {
			// Sentinel negative bucket forces downstream billing to log WARN
			// and fall back to top-level totals without rejecting the sync batch.
			copiedTiers = []CallTierUsage{{MaxTotalInput: -1}}
		} else if len(r.CallTiers) > 0 {
			copiedTiers = append([]CallTierUsage(nil), r.CallTiers...)
		}

		out[i] = CarryoverSettlementReceipt{
			CarryoverID:              id,
			SessionID:                sess,
			Model:                    model,
			InputTokens:              r.InputTokens,
			OutputTokens:             r.OutputTokens,
			CacheReadInputTokens:     r.CacheReadInputTokens,
			CacheCreationInputTokens: r.CacheCreationInputTokens,
			CacheCreation5mTokens:    r.CacheCreation5mTokens,
			CacheCreation1hTokens:    r.CacheCreation1hTokens,
			CallCount:                r.CallCount,
			MaxCallInputTokens:       r.MaxCallInputTokens,
			CallTiers:                copiedTiers,
			ObservedAt:               obs,
		}
	}
	return out, nil
}
