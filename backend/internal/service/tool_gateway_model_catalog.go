package service

import (
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/claude"
)

// toolGatewaySonnet46Cutoff is the UTC retirement timestamp after which
// claude-sonnet-4-6 is omitted from the ToolGateway subscription model catalog.
var toolGatewaySonnet46Cutoff = time.Date(2026, time.December, 18, 0, 0, 0, 0, time.UTC)

var toolGatewayCatalogNowPtr atomic.Pointer[func() time.Time]

func toolGatewayCatalogNow() time.Time {
	if fn := toolGatewayCatalogNowPtr.Load(); fn != nil && *fn != nil {
		return (*fn)()
	}
	return time.Now()
}

// SetToolGatewayCatalogNowForTest overrides the clock used for time-gated
// ToolGateway subscription catalog entries (such as the Sonnet 4.6 retirement
// cutoff) and returns a restore function.
func SetToolGatewayCatalogNowForTest(fn func() time.Time) func() {
	var prev *func() time.Time
	if fn == nil {
		prev = toolGatewayCatalogNowPtr.Swap(nil)
	} else {
		f := fn
		prev = toolGatewayCatalogNowPtr.Swap(&f)
	}
	return func() {
		toolGatewayCatalogNowPtr.Store(prev)
	}
}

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

// IsRetiredToolGatewayModel reports whether requestedModel targets the
// retired Sonnet 4.6 family on ToolGateway accounts across all auth modes
// (claude-sonnet-4-6, claude-sonnet-4.6, [1m] variants, and *-4-6-* / *-4.6-*).
func IsRetiredToolGatewayModel(requestedModel string) bool {
	base := normalizeClaudeCodeLongContextModel(strings.TrimSpace(requestedModel))
	id := strings.ToLower(strings.TrimSpace(base))
	if id == "" {
		return false
	}
	id = strings.TrimPrefix(id, "models/")
	if slash := strings.IndexByte(id, '/'); slash >= 0 {
		id = strings.TrimPrefix(strings.TrimSpace(id[slash+1:]), "models/")
	}
	for _, prefix := range []string{"us.", "eu.", "apac.", "jp.", "au.", "us-gov.", "global."} {
		id = strings.TrimPrefix(id, prefix)
	}
	id = strings.TrimPrefix(id, "anthropic.")
	return id == "claude-sonnet-4-6" ||
		id == "claude-sonnet-4.6" ||
		strings.HasPrefix(id, "claude-sonnet-4-6-") ||
		strings.HasPrefix(id, "claude-sonnet-4.6-")
}

// normalizeToolGatewayDottedModelAlias maps Claude CLI 2.1.352 known dotted
// model aliases to canonical hyphenated IDs for read-only catalog/capability
// checks without mutating forwarded request bytes.
func normalizeToolGatewayDottedModelAlias(id string) string {
	switch id {
	case "claude-opus-4.8":
		return "claude-opus-4-8"
	case "claude-opus-5.5":
		return "claude-opus-5-5"
	case "claude-sonnet-5.5":
		return "claude-sonnet-5-5"
	case "claude-haiku-5.5":
		return "claude-haiku-5-5"
	case "claude-fable-5.2":
		return "claude-fable-5-2"
	case "claude-fable-5.1":
		return "claude-fable-5-1"
	default:
		return id
	}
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
func (a *Account) toolGatewayListingModelIDs(_ time.Time) []string {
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
func (a *Account) isToolGatewaySubscriptionModelSupported(requestedModel string, _ time.Time) bool {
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
	dottedNormalized := normalizeToolGatewayDottedModelAlias(lowerBase)
	candidates := [4]string{
		lowerBase,
		dottedNormalized,
		strings.ToLower(claude.NormalizeModelID(dottedNormalized)),
		strings.ToLower(claude.DenormalizeModelID(dottedNormalized)),
	}

	includeFable := a.toolGatewaySupportsFable()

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
