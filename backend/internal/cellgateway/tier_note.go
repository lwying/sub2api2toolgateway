package cellgateway

import (
	"strings"
	"unicode"
	"unicode/utf8"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

const (
	SubscriptionTierPro    = "pro"
	SubscriptionTierMax5x  = "max_5x"
	SubscriptionTierMax20x = "max_20x"
	SubscriptionTierEnv    = "env"

	SubscriptionTierExtraKey      = "subscription_tier"
	AdminSubscriptionTierExtraKey = "admin_subscription_tier"
	CellNoteExtraKey              = "cell_note"

	MaxCellNoteRunes = 200
)

// NormalizeCellSubscriptionTier validates and canonicalizes a subscription tier
// against the strict allowlist ("pro" | "max_5x" | "max_20x"). Invalid values return "".
func NormalizeCellSubscriptionTier(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case SubscriptionTierPro:
		return SubscriptionTierPro
	case SubscriptionTierMax5x:
		return SubscriptionTierMax5x
	case SubscriptionTierMax20x:
		return SubscriptionTierMax20x
	default:
		return ""
	}
}

// SanitizeCellNote converts newlines / line separators into a single space,
// strips all other control characters, trims surrounding whitespace, and caps
// the result at MaxCellNoteRunes (200 runes).
func SanitizeCellNote(raw string) string {
	if raw == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(raw))
	pendingLineBreak := false
	for _, r := range raw {
		if r == '\r' || r == '\n' || unicode.Is(unicode.Zl, r) || unicode.Is(unicode.Zp, r) {
			pendingLineBreak = true
			continue
		}
		if unicode.IsControl(r) {
			continue
		}
		if pendingLineBreak {
			if b.Len() > 0 {
				_ = b.WriteByte(' ')
			}
			pendingLineBreak = false
		}
		_, _ = b.WriteRune(r)
	}
	cleaned := strings.TrimSpace(b.String())
	if utf8.RuneCountInString(cleaned) > MaxCellNoteRunes {
		cleaned = strings.TrimSpace(string([]rune(cleaned)[:MaxCellNoteRunes]))
	}
	return cleaned
}

// DetectedCellSubscriptionTier returns the validated node-detected subscription tier
// from extra["subscription_tier"] or extra["quota_snapshot"]["subscription_tier"].
func DetectedCellSubscriptionTier(extra map[string]any) string {
	if len(extra) == 0 {
		return ""
	}
	if raw, ok := extra[SubscriptionTierExtraKey].(string); ok {
		if tier := NormalizeCellSubscriptionTier(raw); tier != "" {
			return tier
		}
	}
	if snap, ok := extra["quota_snapshot"].(map[string]any); ok && snap != nil {
		if raw, ok := snap[SubscriptionTierExtraKey].(string); ok {
			if tier := NormalizeCellSubscriptionTier(raw); tier != "" {
				return tier
			}
		}
	}
	return ""
}

// AdminOverrideCellSubscriptionTier returns the validated admin override tier
// from extra["admin_subscription_tier"], or "" when unset/invalid.
func AdminOverrideCellSubscriptionTier(extra map[string]any) string {
	if len(extra) == 0 {
		return ""
	}
	if raw, ok := extra[AdminSubscriptionTierExtraKey].(string); ok {
		return NormalizeCellSubscriptionTier(raw)
	}
	return ""
}

// ResolveCellSubscriptionTier computes the authoritative effective subscription tier:
//  1. auth_mode == "env" -> "env"
//  2. valid non-empty extra["admin_subscription_tier"]
//  3. valid non-empty extra["subscription_tier"] (or quota_snapshot.subscription_tier)
//  4. legacy subscription_type == "max" -> "max_20x" if effective max_main_sessions >= 4 else "max_5x"
//  5. "pro"
func ResolveCellSubscriptionTier(extra map[string]any, maxMainSessions int) string {
	if len(extra) > 0 {
		if mode, ok := extra["auth_mode"].(string); ok && strings.EqualFold(strings.TrimSpace(mode), SubscriptionTierEnv) {
			return SubscriptionTierEnv
		}
	}
	if override := AdminOverrideCellSubscriptionTier(extra); override != "" {
		return override
	}
	if detected := DetectedCellSubscriptionTier(extra); detected != "" {
		return detected
	}
	subType := ""
	if len(extra) > 0 {
		if raw, ok := extra["subscription_type"].(string); ok {
			subType = strings.TrimSpace(raw)
		}
		if subType == "" {
			if snap, ok := extra["quota_snapshot"].(map[string]any); ok && snap != nil {
				if raw, ok := snap["subscription_type"].(string); ok {
					subType = strings.TrimSpace(raw)
				}
			}
		}
	}
	if normalizeLegacySubscriptionType(subType) == "max" {
		effMaxMain := 0
		if len(extra) > 0 {
			effMaxMain = int(ExtraInt64(extra, "max_main_sessions"))
		}
		if effMaxMain <= 0 {
			effMaxMain = maxMainSessions
		}
		if effMaxMain >= 4 {
			return SubscriptionTierMax20x
		}
		return SubscriptionTierMax5x
	}
	return SubscriptionTierPro
}

func normalizeLegacySubscriptionType(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	s = strings.TrimPrefix(s, "claude_")
	s = strings.TrimPrefix(s, "claude-")
	s = strings.TrimPrefix(s, "claude ")
	return strings.TrimSpace(s)
}

// ValidateAndNormalizeAdminSubscriptionTierFull validates and normalizes
// extra["admin_subscription_tier"] for full extra payloads (CreateAccount / UpdateAccount).
// Empty string or nil deletes the key to restore automatic node-following behavior.
func ValidateAndNormalizeAdminSubscriptionTierFull(extra map[string]any) error {
	return validateAndNormalizeAdminSubscriptionTier(extra, false)
}

// ValidateAndNormalizeAdminSubscriptionTierPatch validates and normalizes
// updates["admin_subscription_tier"] for JSONB merge patch payloads (UpdateAccountExtra / BulkUpdateAccounts).
// Empty string or nil is normalized to nil so the override is cleared on merge.
func ValidateAndNormalizeAdminSubscriptionTierPatch(updates map[string]any) error {
	return validateAndNormalizeAdminSubscriptionTier(updates, true)
}

func validateAndNormalizeAdminSubscriptionTier(extra map[string]any, patchMode bool) error {
	if len(extra) == 0 {
		return nil
	}
	raw, exists := extra[AdminSubscriptionTierExtraKey]
	if !exists {
		return nil
	}
	if raw == nil {
		if !patchMode {
			delete(extra, AdminSubscriptionTierExtraKey)
		}
		return nil
	}
	strVal, ok := raw.(string)
	if !ok {
		return infraerrors.BadRequest(
			"INVALID_CELL_SUBSCRIPTION_TIER",
			"admin_subscription_tier must be empty or one of pro, max_5x, max_20x",
		)
	}
	trimmed := strings.TrimSpace(strVal)
	if trimmed == "" {
		if patchMode {
			extra[AdminSubscriptionTierExtraKey] = nil
		} else {
			delete(extra, AdminSubscriptionTierExtraKey)
		}
		return nil
	}
	normalized := NormalizeCellSubscriptionTier(trimmed)
	if normalized == "" {
		return infraerrors.BadRequest(
			"INVALID_CELL_SUBSCRIPTION_TIER",
			"admin_subscription_tier must be empty or one of pro, max_5x, max_20x",
		)
	}
	extra[AdminSubscriptionTierExtraKey] = normalized
	return nil
}
