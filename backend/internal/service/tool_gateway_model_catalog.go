package service

import (
	"sort"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/pkg/claude"
)

var toolGatewayProBaseModelSet = map[string]struct{}{
	"claude-opus-4-6":   {},
	"claude-opus-4-7":   {},
	"claude-opus-4-8":   {},
	"claude-opus-5-5":   {},
	"claude-opus-5":     {},
	"claude-sonnet-5-5": {},
	"claude-sonnet-5":   {},
	"claude-haiku-5-5":  {},
}

var toolGatewayFableModelSet = map[string]struct{}{
	"claude-fable-5-2": {},
	"claude-fable-5-1": {},
	"claude-fable-5":   {},
}

var toolGatewayImplicitBackgroundModelSet = map[string]struct{}{
	"claude-haiku-4-5-20251001": {},
	"claude-haiku-4-5":          {},
}

// IsRetiredToolGatewayModel reports whether requestedModel targets a retired
// model family declared in tool_gateway_capability_spec.json on ToolGateway
// accounts across all auth modes (e.g. claude-sonnet-4-6, claude-sonnet-4.6,
// [1m] variants, and dated snapshots).
func IsRetiredToolGatewayModel(requestedModel string) bool {
	base := normalizeClaudeCodeLongContextModel(strings.TrimSpace(requestedModel))
	id := stripToolGatewayExternalPrefixes(base)
	if id == "" {
		return false
	}
	for _, prefix := range toolGatewayCapSpec.RetiredPrefixes {
		if id == prefix || strings.HasPrefix(id, prefix+"-") || strings.HasPrefix(id, prefix+".") {
			return true
		}
	}
	return false
}

// normalizeToolGatewayDottedModelAlias maps Claude CLI 2.1.352 known dotted
// model aliases from tool_gateway_capability_spec.json to canonical hyphenated
// IDs for read-only catalog/capability checks without mutating forwarded bytes.
func normalizeToolGatewayDottedModelAlias(id string) string {
	if canonical, ok := toolGatewayCapSpec.DottedAliases[id]; ok {
		return canonical
	}
	return id
}

func (a *Account) usesToolGatewaySubscriptionCatalog() bool {
	return a != nil && a.IsToolGateway() && len(a.GetModelMapping()) == 0
}

func (a *Account) toolGatewayAuthMode() string {
	if a == nil {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(a.GetExtraString("auth_mode")))
}

func (a *Account) toolGatewaySubscriptionType() string {
	if a == nil {
		return ""
	}
	if sub := strings.ToLower(strings.TrimSpace(a.GetExtraString("subscription_type"))); sub != "" {
		return sub
	}
	if snapshot, ok := a.Extra["quota_snapshot"].(map[string]any); ok {
		if sub, ok := snapshot["subscription_type"].(string); ok {
			return strings.ToLower(strings.TrimSpace(sub))
		}
	}
	return ""
}

func normalizeToolGatewaySubscriptionTier(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	s = strings.TrimPrefix(s, "claude_")
	s = strings.TrimPrefix(s, "claude-")
	s = strings.TrimPrefix(s, "claude ")
	return strings.TrimSpace(s)
}

func (a *Account) toolGatewaySupportsFable() bool {
	if a == nil {
		return false
	}
	if extraBoolValue(a.Extra, "extra_usage_enabled") {
		return true
	}
	switch normalizeToolGatewaySubscriptionTier(a.toolGatewaySubscriptionType()) {
	case "max", "team", "enterprise":
		return true
	default:
		return false
	}
}

// toolGatewayListingModelIDs returns the authoritative public /v1/models
// catalog for an unmapped ToolGateway account in claude.DefaultModels order.
// Retired claude-sonnet-4-6 is omitted across all auth modes (login and env).
func (a *Account) toolGatewayListingModelIDs() []string {
	if a == nil {
		return nil
	}
	if a.toolGatewayAuthMode() == "env" {
		models := make([]string, 0, len(claude.DefaultModels))
		for _, m := range claude.DefaultModels {
			if IsRetiredToolGatewayModel(m.ID) {
				continue
			}
			models = append(models, m.ID)
		}
		return models
	}
	includeFable := a.toolGatewaySupportsFable()

	models := make([]string, 0, len(claude.DefaultModels))
	for _, m := range claude.DefaultModels {
		if IsRetiredToolGatewayModel(m.ID) {
			continue
		}
		if _, ok := toolGatewayProBaseModelSet[m.ID]; ok {
			models = append(models, m.ID)
			continue
		}
		if includeFable {
			if _, ok := toolGatewayFableModelSet[m.ID]; ok {
				models = append(models, m.ID)
			}
		}
	}
	return models
}

// isToolGatewaySubscriptionModelSupported reports whether an unmapped
// ToolGateway account can schedule requestedModel on POST /v1/messages,
// /v1/messages/*, or /v1/messages/count_tokens. Retired claude-sonnet-4-6
// variants are rejected across all auth modes (login and env).
func (a *Account) isToolGatewaySubscriptionModelSupported(requestedModel string) bool {
	if a == nil {
		return false
	}
	trimmed := strings.TrimSpace(requestedModel)
	if trimmed == "" {
		return true
	}
	if IsRetiredToolGatewayModel(trimmed) {
		return false
	}
	if a.toolGatewayAuthMode() == "env" {
		return true
	}

	base := normalizeClaudeCodeLongContextModel(trimmed)
	lowerBase := strings.ToLower(strings.TrimSpace(base))
	if lowerBase == "" {
		return false
	}

	includeFable := a.toolGatewaySupportsFable()
	if toolGatewayShortAliasSet[lowerBase] {
		if lowerBase == "fable" {
			return includeFable
		}
		return true
	}

	dottedNormalized := normalizeToolGatewayDottedModelAlias(lowerBase)
	dateStripped := normalizeToolGatewayDottedModelAlias(stripToolGatewayDateSuffix(dottedNormalized))
	candidates := [5]string{
		lowerBase,
		dottedNormalized,
		dateStripped,
		strings.ToLower(claude.NormalizeModelID(dottedNormalized)),
		strings.ToLower(claude.DenormalizeModelID(dottedNormalized)),
	}

	for _, candidate := range candidates {
		if candidate == "" || IsRetiredToolGatewayModel(candidate) {
			continue
		}
		if _, ok := toolGatewayImplicitBackgroundModelSet[candidate]; ok {
			return true
		}
		if _, ok := toolGatewayProBaseModelSet[candidate]; ok {
			return true
		}
		if includeFable {
			if _, ok := toolGatewayFableModelSet[candidate]; ok {
				return true
			}
		}
	}
	return false
}

func orderAnthropicCatalogModels(modelSet map[string]struct{}) []string {
	if len(modelSet) == 0 {
		return []string{}
	}
	ordered := make([]string, 0, len(modelSet))
	used := make(map[string]struct{}, len(modelSet))
	for _, m := range claude.DefaultModels {
		if _, ok := modelSet[m.ID]; ok {
			ordered = append(ordered, m.ID)
			used[m.ID] = struct{}{}
		}
	}
	if len(used) < len(modelSet) {
		extras := make([]string, 0, len(modelSet)-len(used))
		for id := range modelSet {
			if _, ok := used[id]; !ok {
				extras = append(extras, id)
			}
		}
		sort.Strings(extras)
		ordered = append(ordered, extras...)
	}
	return ordered
}
