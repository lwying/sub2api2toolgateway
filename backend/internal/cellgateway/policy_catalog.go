package cellgateway

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"net/http"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Wei-Shaw/sub2api/internal/pkg/claude"
)

const (
	ClaudeCodeSessionHeader             = "X-Claude-Code-Session-Id"
	modelNotFoundCooldownTTL            = 5 * time.Minute
	recentEcosystemTTL                  = 2 * time.Hour
	recentEcosystemMaxEntries           = 4096
	maxAutoClassifierMessageRows        = 8
	officialCompactionDirectivePrefix   = "CRITICAL: Respond with TEXT ONLY. Do NOT call any tools."
	officialCompactionTaskMarker        = "Your task is to create a detailed summary of the conversation so far"
	officialCompactionPartialTaskMarker = "Your task is to create a detailed summary of this conversation."
	preservedCompactionSummaryMarker    = "This session is being continued from a previous conversation that ran out of context."
)

var proBaseModelSet = map[string]struct{}{
	"claude-opus-4-6":   {},
	"claude-opus-4-7":   {},
	"claude-opus-4-8":   {},
	"claude-opus-5-6":   {},
	"claude-opus-5-5":   {},
	"claude-opus-5":     {},
	"claude-sonnet-5-6": {},
	"claude-sonnet-5-5": {},
	"claude-sonnet-5":   {},
	"claude-haiku-5-5":  {},
}

var fableModelSet = map[string]struct{}{
	"claude-fable-5-2": {},
	"claude-fable-5-1": {},
	"claude-fable-5":   {},
}

var implicitBackgroundModelSet = map[string]struct{}{
	"claude-haiku-4-5-20251001": {},
	"claude-haiku-4-5":          {},
}

// AuthMode returns the normalized auth_mode ("env" or "login" / "").
func (a *CellAccount) AuthMode() string {
	if a == nil {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(a.ExtraString("auth_mode")))
}

// SubscriptionType returns the normalized subscription tier string from Extra or quota_snapshot.
func (a *CellAccount) SubscriptionType() string {
	if a == nil {
		return ""
	}
	if sub := strings.ToLower(strings.TrimSpace(a.ExtraString("subscription_type"))); sub != "" {
		return sub
	}
	if snapshot, ok := a.Extra["quota_snapshot"].(map[string]any); ok {
		if sub, ok := snapshot["subscription_type"].(string); ok {
			return strings.ToLower(strings.TrimSpace(sub))
		}
	}
	return ""
}

func normalizeSubscriptionTier(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	s = strings.TrimPrefix(s, "claude_")
	s = strings.TrimPrefix(s, "claude-")
	s = strings.TrimPrefix(s, "claude ")
	return strings.TrimSpace(s)
}

// SupportsFable reports whether the Cell account's subscription tier or extra usage permits Fable models.
func (a *CellAccount) SupportsFable() bool {
	if a == nil {
		return false
	}
	if ExtraBool(a.Extra, "extra_usage_enabled") {
		return true
	}
	switch normalizeSubscriptionTier(a.SubscriptionType()) {
	case "max", "team", "enterprise":
		return true
	default:
		return false
	}
}

// ListingModelIDs returns the authoritative public /v1/models catalog for an unmapped Cell account.
func (a *CellAccount) ListingModelIDs() []string {
	if a == nil {
		return nil
	}
	if a.AuthMode() == "env" {
		models := make([]string, 0, len(claude.DefaultModels))
		for _, m := range claude.DefaultModels {
			if IsRetiredModel(m.ID) {
				continue
			}
			models = append(models, m.ID)
		}
		return models
	}
	includeFable := a.SupportsFable()
	models := make([]string, 0, len(claude.DefaultModels))
	for _, m := range claude.DefaultModels {
		if IsRetiredModel(m.ID) {
			continue
		}
		if _, ok := proBaseModelSet[m.ID]; ok {
			models = append(models, m.ID)
			continue
		}
		if includeFable {
			if _, ok := fableModelSet[m.ID]; ok {
				models = append(models, m.ID)
			}
		}
	}
	return models
}

// IsSubscriptionModelSupported reports whether an unmapped Cell account can serve requestedModel.
func (a *CellAccount) IsSubscriptionModelSupported(requestedModel string) bool {
	if a == nil {
		return false
	}
	trimmed := strings.TrimSpace(requestedModel)
	if trimmed == "" {
		return true
	}
	if IsRetiredModel(trimmed) {
		return false
	}
	if a.AuthMode() == "env" {
		return true
	}
	base := stripLongContextSuffixes(trimmed)
	lowerBase := strings.ToLower(strings.TrimSpace(base))
	if lowerBase == "" {
		return false
	}
	includeFable := a.SupportsFable()
	if IsShortAlias(lowerBase) {
		if lowerBase == "fable" {
			return includeFable
		}
		return true
	}
	dottedNormalized := NormalizeDottedModelAlias(lowerBase)
	dateStripped := NormalizeDottedModelAlias(StripDateSuffix(dottedNormalized))
	candidates := [5]string{
		lowerBase,
		dottedNormalized,
		dateStripped,
		strings.ToLower(claude.NormalizeModelID(dottedNormalized)),
		strings.ToLower(claude.DenormalizeModelID(dottedNormalized)),
	}
	for _, candidate := range candidates {
		if candidate == "" || IsRetiredModel(candidate) {
			continue
		}
		if _, ok := implicitBackgroundModelSet[candidate]; ok {
			return true
		}
		if _, ok := proBaseModelSet[candidate]; ok {
			return true
		}
		if includeFable {
			if _, ok := fableModelSet[candidate]; ok {
				return true
			}
		}
	}
	return false
}

func normalizedModelCandidates(raw string) []string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	base := stripLongContextSuffixes(trimmed)
	lowerBase := strings.ToLower(strings.TrimSpace(base))
	dottedNormalized := NormalizeDottedModelAlias(lowerBase)
	dateStripped := NormalizeDottedModelAlias(StripDateSuffix(dottedNormalized))
	rawList := []string{
		trimmed,
		base,
		lowerBase,
		dottedNormalized,
		dateStripped,
		strings.ToLower(claude.NormalizeModelID(dottedNormalized)),
		strings.ToLower(claude.DenormalizeModelID(dottedNormalized)),
		strings.ToLower(claude.NormalizeModelID(dateStripped)),
		strings.ToLower(claude.DenormalizeModelID(dateStripped)),
	}
	seen := make(map[string]struct{}, len(rawList))
	out := make([]string, 0, len(rawList))
	for _, c := range rawList {
		if c == "" {
			continue
		}
		if _, dup := seen[c]; dup {
			continue
		}
		seen[c] = struct{}{}
		out = append(out, c)
	}
	return out
}

// ResolveMappedModelNormalized matches requestedModel against static
// model_mapping using normalized candidates (stripping [1m]/[1M], converting
// dotted aliases like 5.6 -> 5-6, and stripping -YYYYMMDD snapshots).
func (a *CellAccount) ResolveMappedModelNormalized(requestedModel string) (string, bool) {
	return a.resolveMappedModelNormalized(requestedModel)
}

func (a *CellAccount) resolveMappedModelNormalized(requestedModel string) (string, bool) {
	if a == nil {
		return "", false
	}
	for _, candidate := range normalizedModelCandidates(requestedModel) {
		if mapped, ok := a.ResolveMappedModel(candidate); ok {
			return mapped, true
		}
	}
	return "", false
}

func mappingContainsFamily(mapping map[string]string, alias string) bool {
	prefix := "claude-" + alias + "-"
	exact := "claude-" + alias
	for k, v := range mapping {
		target := strings.TrimSpace(v)
		if target == "" || IsRetiredModel(target) {
			continue
		}
		for _, raw := range []string{k, target} {
			for _, cand := range normalizedModelCandidates(raw) {
				if IsRetiredModel(cand) {
					continue
				}
				if cand == alias || cand == exact || strings.HasPrefix(cand, prefix) {
					return true
				}
			}
		}
	}
	return false
}

// IsModelSupported reports whether a supports requestedModel (via model_mapping or subscription catalog).
func (a *CellAccount) IsModelSupported(requestedModel string) bool {
	if a == nil || IsRetiredModel(requestedModel) {
		return false
	}
	mapping := a.ModelMapping()
	if len(mapping) == 0 {
		return a.IsSubscriptionModelSupported(requestedModel)
	}
	// 1. Direct or normalized candidate match against static model_mapping
	// (strips [1m]/[1M], converts dotted aliases e.g. 5.6 -> 5-6, strips -YYYYMMDD).
	if mapped, ok := a.resolveMappedModelNormalized(requestedModel); ok {
		return strings.TrimSpace(mapped) != "" && !IsRetiredModel(mapped)
	}
	trimmed := strings.TrimSpace(requestedModel)
	lowerBase := strings.ToLower(strings.TrimSpace(stripLongContextSuffixes(trimmed)))
	// 2. Short alias compatibility (opus/sonnet/haiku/fable): admit when static
	// mapping contains at least one supported primary model of that family
	// (and fable still honors subscription tier SupportsFable).
	if IsShortAlias(lowerBase) {
		if lowerBase == "fable" && a.AuthMode() != "env" && !a.SupportsFable() {
			return false
		}
		return mappingContainsFamily(mapping, lowerBase)
	}
	// 3. Implicit background safety classifier models (e.g. claude-haiku-4-5*)
	// stay admitted under a static whitelist unless explicitly mapped to retired.
	for _, candidate := range normalizedModelCandidates(requestedModel) {
		if _, ok := implicitBackgroundModelSet[candidate]; ok {
			return true
		}
	}
	return false
}

// ValidateAccountRequest performs read-only capability and retirement validation on both
// requestedModel and any account-level mapped target.
func ValidateAccountRequest(account *CellAccount, body []byte, model string) error {
	if err := ValidateRequest(body, model); err != nil {
		return err
	}
	if account == nil || !account.IsToolGateway() {
		return nil
	}
	trimmed := strings.TrimSpace(model)
	if trimmed == "" {
		return nil
	}
	mapped, matched := account.resolveMappedModelNormalized(trimmed)
	mapped = strings.TrimSpace(mapped)
	if !matched || mapped == "" {
		return nil
	}
	if IsRetiredModel(mapped) {
		return fmt.Errorf("model %q maps to retired %q which is no longer supported on ToolGateway", trimmed, mapped)
	}
	if !strings.EqualFold(mapped, trimmed) {
		return ValidateRequest(body, mapped)
	}
	return nil
}

// ValidateCandidateAccountsRequest performs read-only capability and mapped-retirement
// preflight across a group's candidate Cell accounts before slot or hold allocation.
func ValidateCandidateAccountsRequest(candidates []CellAccount, body []byte, model string) error {
	if err := ValidateRequest(body, model); err != nil {
		return err
	}
	return ValidateCandidatesMappedRetirement(candidates, body, model)
}

// ValidateCandidatesMappedRetirement checks whether all supporting candidate Cell accounts
// map model to a retired target, and validates body against any non-retired mapped target.
func ValidateCandidatesMappedRetirement(candidates []CellAccount, body []byte, model string) error {
	trimmed := strings.TrimSpace(model)
	if trimmed == "" || len(candidates) == 0 {
		return nil
	}
	sawMappedRetired := false
	sawNonRetiredSupport := false
	for i := range candidates {
		acc := &candidates[i]
		if !acc.IsToolGateway() {
			continue
		}
		mapped, matched := acc.resolveMappedModelNormalized(trimmed)
		if matched && IsRetiredModel(mapped) {
			sawMappedRetired = true
			continue
		}
		if acc.IsModelSupported(trimmed) {
			sawNonRetiredSupport = true
			if matched && strings.TrimSpace(mapped) != "" && !strings.EqualFold(strings.TrimSpace(mapped), trimmed) {
				if err := ValidateRequest(body, mapped); err != nil {
					return err
				}
			}
		}
	}
	if sawMappedRetired && !sawNonRetiredSupport {
		return fmt.Errorf("model %q maps to retired claude-sonnet-4-6 and is no longer supported on ToolGateway", trimmed)
	}
	return nil
}

// ModelSupportsFastMode reports whether model supports Anthropic speed="fast" billing.
func ModelSupportsFastMode(model string) bool {
	if claude.IsFable52(model) || claude.IsMythos52(model) {
		return true
	}
	modelLower := strings.ToLower(strings.TrimSpace(model))
	if !strings.Contains(modelLower, "opus") {
		return false
	}
	if strings.Contains(modelLower, "opus-5") || strings.Contains(modelLower, "opus5") {
		return true
	}
	return strings.Contains(modelLower, "4.8") || strings.Contains(modelLower, "4-8")
}

// ResolveRequestedServiceTier returns "fast" when body requests speed="fast" on a fast-capable model.
func ResolveRequestedServiceTier(body []byte, model string) string {
	if len(body) == 0 {
		return ""
	}
	if strings.TrimSpace(jGetBytes(body, "speed").String()) != "fast" {
		return ""
	}
	if !ModelSupportsFastMode(model) {
		return ""
	}
	return "fast"
}

type modelCooldownKey struct {
	accountID int64
	model     string
}

type modelNotFoundTracker struct {
	entries sync.Map
}

func normalizeCooldownModel(model string) string {
	base := stripLongContextSuffixes(strings.TrimSpace(model))
	if base == "" {
		return ""
	}
	return strings.ToLower(claude.NormalizeModelID(strings.ToLower(base)))
}

func (t *modelNotFoundTracker) Mark(accountID int64, model string, now time.Time) {
	if t == nil || accountID <= 0 {
		return
	}
	norm := normalizeCooldownModel(model)
	if norm == "" {
		return
	}
	t.entries.Store(modelCooldownKey{accountID: accountID, model: norm}, now.Add(modelNotFoundCooldownTTL))
}

func (t *modelNotFoundTracker) IsCooledDown(accountID int64, model string, now time.Time) bool {
	if t == nil || accountID <= 0 {
		return false
	}
	norm := normalizeCooldownModel(model)
	if norm == "" {
		return false
	}
	k := modelCooldownKey{accountID: accountID, model: norm}
	v, ok := t.entries.Load(k)
	if !ok {
		return false
	}
	until, ok := v.(time.Time)
	if !ok || !until.After(now) {
		t.entries.Delete(k)
		return false
	}
	return true
}

// SessionRequest carries read-only routing facts parsed from an inbound Messages request.
type SessionRequest struct {
	ToolResult      bool
	ID              string
	Continuation    bool
	SideRequest     bool
	HistoryForkSeed bool
}

// ParseSessionRequest parses X-Claude-Code-Session-Id and read-only turn facts from body.
func ParseSessionRequest(header http.Header, body []byte) (SessionRequest, error) {
	var ids []string
	if header != nil {
		ids = header.Values(ClaudeCodeSessionHeader)
	}
	if len(ids) != 1 {
		return SessionRequest{}, errors.New("exactly one conversation identifier is required")
	}
	id := ids[0]
	if id == "" || !utf8.ValidString(id) || len(id) > 256 || strings.TrimSpace(id) != id || strings.IndexFunc(id, unicode.IsControl) >= 0 {
		return SessionRequest{}, errors.New("invalid conversation identifier")
	}
	isEphemeralSide := IsEphemeralSideQuery(header, body)
	r := SessionRequest{ID: id, SideRequest: isSideRequest(body, false) || isEphemeralSide}
	isCompaction := IsOfficialCompactionRequest(body)
	isPreservedContinuation := !isCompaction && IsPreservedCompactionContinuationRequest(body)
	turns := trimTrailingSystemTurns(jGetBytes(body, "messages").Array())
	if !isCompaction && !isPreservedContinuation && !isEphemeralSide && len(turns) > 0 && turns[len(turns)-1].Get("role").String() == "user" {
		for _, block := range turns[len(turns)-1].Get("content").Array() {
			if block.Get("type").String() == "tool_result" {
				r.ToolResult = true
				break
			}
		}
	}
	jGetBytes(body, "messages").ForEach(func(_, m jNode) bool {
		if m.Get("role").String() == "assistant" {
			r.Continuation = true
			return false
		}
		if blocks := m.Get("content"); blocks.IsArray() {
			blocks.ForEach(func(_, block jNode) bool {
				switch block.Get("type").String() {
				case "tool_use", "tool_result":
					r.Continuation = true
				}
				return !r.Continuation
			})
		}
		return !r.Continuation
	})
	isExplicitSubOrAux := IsExplicitSubScopeHeader(header) || (header != nil && strings.TrimSpace(header.Get("X-Claude-Code-Request-Class")) == "auxiliary")
	r.HistoryForkSeed = r.Continuation && !r.SideRequest && !r.ToolResult && !isExplicitSubOrAux && IsValidClosedHistoryForkStart(body)
	return r, nil
}

// IsValidClosedHistoryForkStart reports whether body carries a valid closed
// multi-turn history eligible to seed a brand-new unbound session_id (/fork):
//   - Valid JSON with at least one assistant turn, starting on a user turn;
//   - After stripping trailing role:"system" rows, the final turn is a plain
//     user message with zero tool_result/tool_use blocks;
//   - Not an official compaction request;
//   - Every historical assistant tool_use id is paired 1:1 with a tool_result
//     in the immediately following non-system user message, with zero dangling
//     tool_use calls and zero orphaned/mismatched tool_result blocks.
func IsValidClosedHistoryForkStart(body []byte) bool {
	if !jValidBytes(body) || IsOfficialCompactionRequest(body) {
		return false
	}
	root := jParseBytes(body)
	if !root.IsObject() || hasAmbiguousJSONFields(root, "messages", "tools") {
		return false
	}
	msgs := root.Get("messages")
	if !msgs.IsArray() {
		return false
	}
	turns := trimTrailingSystemTurns(msgs.Array())
	if len(turns) < 2 {
		return false
	}
	firstRole := ""
	hasAssistant := false
	pendingToolUses := make(map[string]struct{})

	for idx, turn := range turns {
		if !turn.IsObject() || hasAmbiguousJSONFields(turn, "role", "content") {
			return false
		}
		role := turn.Get("role").String()
		content := turn.Get("content")
		if content.Type != jString && !content.IsArray() {
			return false
		}
		switch role {
		case "system":
			continue
		case "assistant":
			if firstRole == "" || len(pendingToolUses) > 0 {
				return false
			}
			hasAssistant = true
			if content.IsArray() {
				for _, block := range content.Array() {
					if !block.IsObject() || block.Get("type").Type != jString || hasAmbiguousJSONFields(block, "type", "id", "tool_use_id") {
						return false
					}
					switch block.Get("type").String() {
					case "tool_result":
						return false
					case "tool_use":
						id := strings.TrimSpace(block.Get("id").String())
						if id == "" {
							return false
						}
						if _, dup := pendingToolUses[id]; dup {
							return false
						}
						pendingToolUses[id] = struct{}{}
					}
				}
			}
		case "user":
			if firstRole == "" {
				firstRole = "user"
			}
			seenResults := make(map[string]struct{})
			if content.IsArray() {
				for _, block := range content.Array() {
					if !block.IsObject() || block.Get("type").Type != jString || hasAmbiguousJSONFields(block, "type", "id", "tool_use_id") {
						return false
					}
					switch block.Get("type").String() {
					case "tool_use":
						return false
					case "tool_result":
						if idx == len(turns)-1 {
							return false
						}
						id := strings.TrimSpace(block.Get("tool_use_id").String())
						if id == "" {
							return false
						}
						if _, dup := seenResults[id]; dup {
							return false
						}
						seenResults[id] = struct{}{}
					}
				}
			}
			if len(pendingToolUses) > 0 {
				if len(seenResults) != len(pendingToolUses) {
					return false
				}
				for id := range pendingToolUses {
					if _, ok := seenResults[id]; !ok {
						return false
					}
				}
				clear(pendingToolUses)
			} else if len(seenResults) > 0 {
				return false
			}
		default:
			return false
		}
	}
	if firstRole != "user" || !hasAssistant || len(pendingToolUses) > 0 {
		return false
	}
	return turns[len(turns)-1].Get("role").String() == "user"
}

// IsStatelessSideRequest reports whether body is a well-formed tool-less side request eligible for synthetic session routing.
func IsStatelessSideRequest(body []byte) bool {
	return isSideRequest(body, true)
}

// IsToollessSideRequest reports whether body declares no tools and contains no tool_use/tool_result blocks.
func IsToollessSideRequest(body []byte) bool {
	tools := jGetBytes(body, "tools")
	if tools.Exists() && tools.Type != jNull && (!tools.IsArray() || len(tools.Array()) > 0) {
		return false
	}
	hasToolBlock := false
	jGetBytes(body, "messages").ForEach(func(_, m jNode) bool {
		if blocks := m.Get("content"); blocks.IsArray() {
			blocks.ForEach(func(_, block jNode) bool {
				t := block.Get("type").String()
				if t == "tool_result" || t == "tool_use" {
					hasToolBlock = true
					return false
				}
				return true
			})
		}
		return !hasToolBlock
	})
	return !hasToolBlock
}

func isSideRequest(body []byte, validateMessages bool) bool {
	if validateMessages && !jValidBytes(body) {
		return false
	}
	root := jParseBytes(body)
	messages := root.Get("messages")
	if !messages.IsArray() {
		return false
	}
	turns := messages.Array()
	if len(turns) == 0 || turns[len(turns)-1].Get("role").String() != "user" || !IsToollessSideRequest(body) {
		return false
	}
	if hasAmbiguousJSONFields(root, "messages", "tools") {
		return false
	}
	if tools := root.Get("tools"); tools.Exists() && tools.Type == jNull {
		return false
	}
	firstRole := ""
	for _, turn := range turns {
		if hasAmbiguousJSONFields(turn, "role", "content") {
			return false
		}
		role := turn.Get("role").String()
		content := turn.Get("content")
		if validateMessages {
			switch role {
			case "user", "assistant", "system":
			default:
				return false
			}
			if content.Type != jString && !content.IsArray() {
				return false
			}
		}
		if firstRole == "" && role != "system" {
			if role != "user" {
				return false
			}
			firstRole = role
		}
		if content.IsArray() {
			for _, block := range content.Array() {
				if validateMessages && block.Get("type").Type != jString {
					return false
				}
				if hasAmbiguousJSONFields(block, "type") {
					return false
				}
			}
		}
	}
	return firstRole == "user"
}

func hasAmbiguousJSONFields(object jNode, fields ...string) bool {
	ambiguous := false
	seen := make(map[string]bool, len(fields))
	object.ForEach(func(key, _ jNode) bool {
		for _, field := range fields {
			if strings.EqualFold(key.Str, field) {
				if key.Str != field || seen[field] {
					ambiguous = true
					return false
				}
				seen[field] = true
			}
		}
		return true
	})
	return ambiguous
}

func headerHasValue(header http.Header, key string) bool {
	if header == nil {
		return false
	}
	for _, v := range header.Values(key) {
		if strings.TrimSpace(v) != "" {
			return true
		}
	}
	return false
}

// IsExplicitSubScopeHeader reports whether header explicitly carries subagent or fork scope metadata.
func IsExplicitSubScopeHeader(header http.Header) bool {
	return headerHasValue(header, "X-Claude-Code-Agent-Id") ||
		headerHasValue(header, "X-AGW-Branch")
}

const (
	sideQueryBetaToken          = "claude-code-side-query-2026-09-29"
	officialSideQuestionPrefix  = "<system-reminder>This is a side question from the user. You must answer this question directly in a single response."
	officialSideQuestionContext = "You are a separate, lightweight agent spawned to answer this one question"
	officialSideQuestionNoTools = "You have NO tools available"
)

func isOfficialSideQuestionPrompt(text string) bool {
	trimmed := strings.TrimSpace(text)
	return strings.HasPrefix(trimmed, officialSideQuestionPrefix) &&
		strings.Contains(trimmed, officialSideQuestionContext) &&
		strings.Contains(trimmed, officialSideQuestionNoTools)
}

func precedingAssistantToolUseIDs(turns []jNode) map[string]struct{} {
	if len(turns) < 2 {
		return nil
	}
	prev := turns[len(turns)-2]
	if !prev.IsObject() || hasAmbiguousJSONFields(prev, "role", "content") || prev.Get("role").String() != "assistant" || !prev.Get("content").IsArray() {
		return nil
	}
	ids := make(map[string]struct{})
	for _, pb := range prev.Get("content").Array() {
		if !pb.IsObject() || hasDuplicateObjectKeys(pb) || hasAmbiguousJSONFields(pb, "type", "id") {
			continue
		}
		if pb.Get("type").Type != jString || pb.Get("type").String() != "tool_use" {
			continue
		}
		if idNode := pb.Get("id"); idNode.Type == jString && strings.TrimSpace(idNode.String()) != "" {
			ids[idNode.String()] = struct{}{}
		}
	}
	return ids
}

func isOfficialSideQuestionTurns(turns []jNode) bool {
	if len(turns) == 0 {
		return false
	}
	last := turns[len(turns)-1]
	if !last.IsObject() || hasAmbiguousJSONFields(last, "role", "content") || last.Get("role").String() != "user" {
		return false
	}
	content := last.Get("content")
	if content.Type == jString {
		return isOfficialSideQuestionPrompt(content.String())
	}
	if !content.IsArray() {
		return false
	}
	blocks := content.Array()
	if len(blocks) == 0 {
		return false
	}
	if blocks[0].Get("type").Type != jString {
		return false
	}
	if blocks[0].Get("type").String() != "tool_result" {
		var firstText string
		for i, block := range blocks {
			text, ok := isValidCompactionTextBlock(block)
			if !ok {
				return false
			}
			if i == 0 {
				firstText = text
			}
		}
		return isOfficialSideQuestionPrompt(firstText)
	}

	if len(blocks) < 2 {
		return false
	}
	assistantToolIDs := precedingAssistantToolUseIDs(turns)
	if len(assistantToolIDs) == 0 {
		return false
	}

	seenResultIDs := make(map[string]struct{})
	inTextTail := false
	var firstText string
	for _, block := range blocks {
		if !inTextTail && block.Get("type").Type == jString && block.Get("type").String() == "tool_result" {
			id, ok := isValidCompactionToolResultBlock(block)
			if !ok {
				return false
			}
			if _, dup := seenResultIDs[id]; dup {
				return false
			}
			if _, paired := assistantToolIDs[id]; !paired {
				return false
			}
			seenResultIDs[id] = struct{}{}
			continue
		}
		text, ok := isValidCompactionTextBlock(block)
		if !ok {
			return false
		}
		if !inTextTail {
			firstText = text
			inTextTail = true
		}
	}
	return len(seenResultIDs) > 0 && inTextTail && isOfficialSideQuestionPrompt(firstText)
}

func hasSideQueryBeta(header http.Header) bool {
	if header == nil {
		return false
	}
	for _, raw := range header.Values("Anthropic-Beta") {
		for _, tok := range strings.Split(raw, ",") {
			if strings.EqualFold(strings.TrimSpace(tok), sideQueryBetaToken) {
				return true
			}
		}
	}
	return false
}

// IsEphemeralSideQuery reports whether (header, body) is an ephemeral side query
// (/btw, official mid-turn <aside_instructions> side question, or multi-turn
// toolless /recap) that must bypass main-turn locking and preserve any active
// parent tool_wait run_hold:
//  1. Official Claude Code / Claude Desktop single-response no-tool side question
//     (even when tools[] is non-empty for prompt-cache prefix sharing and/or
//     leading synthetic tool_result blocks are paired to the preceding assistant
//     turn's tool_use IDs); OR
//  2. Anthropic-Beta includes claude-code-side-query-2026-09-29 with missing/empty tools
//     and a final non-system user message carrying no tool_result/tool_use blocks; OR
//  3. Multi-turn request with missing/empty tools whose final message (after stripping
//     trailing role:"system" rows) is a plain user message with no tool_result/tool_use,
//     even when earlier turns contain paired historical tool_use/tool_result blocks.
//
// Official compaction requests remain excluded so they follow their dedicated settlement path.
func IsEphemeralSideQuery(header http.Header, body []byte) bool {
	if !jValidBytes(body) || IsOfficialCompactionRequest(body) {
		return false
	}
	root := jParseBytes(body)
	if !root.IsObject() || hasDuplicateObjectKeys(root) || hasAmbiguousJSONFields(root, "messages", "tools") {
		return false
	}
	hasDeclaredTools := false
	if tools := root.Get("tools"); tools.Exists() {
		if !tools.IsArray() {
			return false
		}
		hasDeclaredTools = len(tools.Array()) > 0
	}
	msgs := root.Get("messages")
	if !msgs.IsArray() {
		return false
	}
	allTurns := msgs.Array()
	if len(allTurns) == 0 {
		return false
	}
	firstRole := ""
	hasAssistant := false
	for _, turn := range allTurns {
		if !turn.IsObject() || hasDuplicateObjectKeys(turn) || hasAmbiguousJSONFields(turn, "role", "content") {
			return false
		}
		roleNode := turn.Get("role")
		if roleNode.Type != jString {
			return false
		}
		role := roleNode.String()
		content := turn.Get("content")
		switch role {
		case "user", "assistant", "system":
		default:
			return false
		}
		if content.Type != jString && !content.IsArray() {
			return false
		}
		if firstRole == "" && role != "system" {
			if role != "user" {
				return false
			}
			firstRole = role
		}
		if role == "assistant" {
			hasAssistant = true
		}
		if content.IsArray() {
			for _, block := range content.Array() {
				if !block.IsObject() || hasDuplicateObjectKeys(block) || block.Get("type").Type != jString || hasAmbiguousJSONFields(block, "type") {
					return false
				}
			}
		}
	}
	if firstRole != "user" {
		return false
	}
	turns := trimTrailingSystemTurns(allTurns)
	if len(turns) == 0 {
		return false
	}
	last := turns[len(turns)-1]
	if last.Get("role").String() != "user" {
		return false
	}
	// Exclude official compaction requests on trimmed turns as well (isomorphic
	// with agent-cli's compReq.OfficialCompaction check even when system rows or
	// top-level output_config would otherwise fail IsOfficialCompactionRequest).
	if isOfficialCompactionTurns(turns) {
		return false
	}
	if isOfficialSideQuestionTurns(turns) {
		return true
	}
	if hasDeclaredTools {
		return false
	}
	if content := last.Get("content"); content.IsArray() {
		for _, block := range content.Array() {
			switch block.Get("type").String() {
			case "tool_result", "tool_use":
				return false
			}
		}
	}
	if hasSideQueryBeta(header) {
		return true
	}
	return len(turns) >= 2 && hasAssistant
}

// IsSubScopePayload reports whether header/body represents a sub-scope or auxiliary side payload.
func IsSubScopePayload(header http.Header, body []byte) bool {
	reqClass := ""
	if header != nil {
		reqClass = strings.TrimSpace(header.Get("X-Claude-Code-Request-Class"))
	}
	return IsExplicitSubScopeHeader(header) ||
		reqClass == "auxiliary" ||
		IsOfficialCompactionRequest(body) ||
		IsEphemeralSideQuery(header, body) ||
		IsToollessSideRequest(body) ||
		isNativeWebSearchRequest(body) ||
		isAutoClassifierRequest(body)
}

// ShouldInferAuxiliaryClass reports whether X-Claude-Code-Request-Class: auxiliary should be added
// on a bound non-synthetic segment lacking explicit subagent/branch/class headers.
func ShouldInferAuxiliaryClass(header http.Header, body []byte, isNew, countOnly, syntheticSession bool) bool {
	if isNew || countOnly || syntheticSession {
		return false
	}
	if header != nil && len(header.Values("X-Claude-Code-Request-Class")) != 0 {
		return false
	}
	if IsExplicitSubScopeHeader(header) {
		return false
	}
	if IsOfficialCompactionRequest(body) || IsEphemeralSideQuery(header, body) {
		return false
	}
	return isNativeWebSearchRequest(body) || isSingleTurnAuxiliaryRequest(body) || isAutoClassifierRequest(body)
}

func isOfficialCompactionPrompt(text string) bool {
	trimmed := strings.TrimSpace(text)
	return strings.HasPrefix(trimmed, officialCompactionDirectivePrefix) &&
		(strings.Contains(trimmed, officialCompactionTaskMarker) ||
			strings.Contains(trimmed, officialCompactionPartialTaskMarker))
}

func firstUserContainsPreservedCompactionMarker(first jNode) bool {
	if !first.IsObject() || hasAmbiguousJSONFields(first, "role", "content") || first.Get("role").String() != "user" {
		return false
	}
	content := first.Get("content")
	if content.Type == jString {
		return strings.Contains(content.String(), preservedCompactionSummaryMarker)
	}
	if !content.IsArray() {
		return false
	}
	for _, block := range content.Array() {
		if !block.IsObject() || hasAmbiguousJSONFields(block, "type", "text") {
			continue
		}
		if block.Get("type").String() == "text" && block.Get("text").Type == jString &&
			strings.Contains(block.Get("text").String(), preservedCompactionSummaryMarker) {
			return true
		}
	}
	return false
}

// IsPreservedCompactionContinuationRequest recognizes the common byte structure
// shared isomorphically with agent-cli (DPR-T04 / PMC-01) for the first
// post-compaction preservedSegment continuation request:
//   - after projecting legal-position non-system turns (mirroring Cell's
//     DecodeClientContext), len(turns) >= 3;
//   - turns[0] is a user message (plain string or multi-block array with optional
//     leading <system-reminder> blocks) containing the official continuation marker;
//   - turns[len-1] is a user message of structurally valid, unique tool_result
//     blocks paired with the immediately preceding assistant message's tool_use IDs.
func IsPreservedCompactionContinuationRequest(body []byte) bool {
	if !jValidBytes(body) {
		return false
	}
	root := jParseBytes(body)
	if !root.IsObject() || hasAmbiguousJSONFields(root, "messages", "output_config") {
		return false
	}
	messages := root.Get("messages")
	if !messages.IsArray() {
		return false
	}
	turns, ok := projectConversationTurnsIsomorphic(root, messages.Array())
	if !ok || len(turns) < 3 {
		return false
	}
	if !firstUserContainsPreservedCompactionMarker(turns[0]) {
		return false
	}
	assistantToolIDs := precedingAssistantToolUseIDs(turns)
	if len(assistantToolIDs) == 0 {
		return false
	}
	last := turns[len(turns)-1]
	if !last.IsObject() || hasAmbiguousJSONFields(last, "role", "content") || last.Get("role").String() != "user" || !last.Get("content").IsArray() {
		return false
	}
	blocks := last.Get("content").Array()
	if len(blocks) == 0 {
		return false
	}
	seenResultIDs := make(map[string]struct{}, len(blocks))
	for _, block := range blocks {
		id, ok := isValidCompactionToolResultBlock(block)
		if !ok {
			return false
		}
		if _, dup := seenResultIDs[id]; dup {
			return false
		}
		if _, paired := assistantToolIDs[id]; !paired {
			return false
		}
		seenResultIDs[id] = struct{}{}
	}
	return len(seenResultIDs) > 0
}

func hasDuplicateObjectKeys(obj jNode) bool {
	if !obj.IsObject() {
		return false
	}
	seen := make(map[string]struct{})
	dup := false
	obj.ForEach(func(k, _ jNode) bool {
		if _, exists := seen[k.Str]; exists {
			dup = true
			return false
		}
		seen[k.Str] = struct{}{}
		return true
	})
	return dup
}

func hasDuplicateNestedObjectKeys(node jNode) bool {
	if node.IsObject() {
		seen := make(map[string]struct{})
		dup := false
		node.ForEach(func(k, v jNode) bool {
			if _, exists := seen[k.Str]; exists {
				dup = true
				return false
			}
			seen[k.Str] = struct{}{}
			if hasDuplicateNestedObjectKeys(v) {
				dup = true
				return false
			}
			return true
		})
		return dup
	}
	if node.IsArray() {
		dup := false
		node.ForEach(func(_, v jNode) bool {
			if hasDuplicateNestedObjectKeys(v) {
				dup = true
				return false
			}
			return true
		})
		return dup
	}
	return false
}

func isValidCompactionTextBlock(block jNode) (string, bool) {
	if !block.IsObject() || hasDuplicateNestedObjectKeys(block) || hasAmbiguousJSONFields(block, "type", "text", "cache_control") {
		return "", false
	}
	validFields := true
	block.ForEach(func(k, v jNode) bool {
		switch k.Str {
		case "type", "text":
		case "cache_control":
			if !v.IsObject() {
				validFields = false
				return false
			}
		default:
			validFields = false
			return false
		}
		return true
	})
	if !validFields || block.Get("type").Type != jString || block.Get("type").String() != "text" || block.Get("text").Type != jString {
		return "", false
	}
	return block.Get("text").String(), true
}

func isValidCompactionToolResultBlock(block jNode) (string, bool) {
	if !block.IsObject() || hasDuplicateNestedObjectKeys(block) || hasAmbiguousJSONFields(block, "type", "tool_use_id", "content", "is_error", "cache_control") {
		return "", false
	}
	validFields := true
	hasContent := false
	block.ForEach(func(k, v jNode) bool {
		switch k.Str {
		case "type", "tool_use_id":
		case "content":
			if !v.Exists() {
				validFields = false
				return false
			}
			hasContent = true
		case "is_error":
			if v.Type != jTrue && v.Type != jFalse {
				validFields = false
				return false
			}
		case "cache_control":
			if !v.IsObject() {
				validFields = false
				return false
			}
		default:
			validFields = false
			return false
		}
		return true
	})
	if !validFields || !hasContent || block.Get("type").Type != jString || block.Get("type").String() != "tool_result" {
		return "", false
	}
	idNode := block.Get("tool_use_id")
	if idNode.Type != jString || strings.TrimSpace(idNode.String()) == "" {
		return "", false
	}
	return idNode.String(), true
}

func trimTrailingSystemTurns(turns []jNode) []jNode {
	end := len(turns)
	for end > 0 && turns[end-1].IsObject() && !hasAmbiguousJSONFields(turns[end-1], "role") && turns[end-1].Get("role").String() == "system" {
		end--
	}
	return turns[:end]
}

func parseClientContextEffort(node jNode) (string, bool) {
	if !node.IsObject() || hasDuplicateObjectKeys(node) || hasAmbiguousJSONFields(node, "effort") {
		return "", false
	}
	count := 0
	valid := true
	node.ForEach(func(k, v jNode) bool {
		count++
		if k.Str != "effort" || v.Type != jString {
			valid = false
			return false
		}
		return true
	})
	if !valid || count != 1 {
		return "", false
	}
	effort := node.Get("effort").String()
	switch effort {
	case "low", "medium", "high", "xhigh", "max":
		return effort, true
	default:
		return "", false
	}
}

func isValidClientContextSystemContent(content jNode) (isEmpty bool, ok bool) {
	if !content.Exists() || content.Type == jNull {
		return false, false
	}
	if content.Type == jString {
		return false, true
	}
	if !content.IsArray() {
		return false, false
	}
	blocks := content.Array()
	if len(blocks) == 0 {
		return true, true
	}
	for _, blk := range blocks {
		if _, valid := isValidCompactionTextBlock(blk); !valid {
			return false, false
		}
	}
	return false, true
}

// projectConversationTurnsIsomorphic validates message-level role:"system" rows
// against the exact placement and structural invariants enforced by Cell's
// DecodeClientContext (agent-cli internal/messages/client_context.go) and returns
// the ordered user/assistant conversation projection with legal system rows stripped:
//   - Every message row must be a JSON object with unique keys and valid role.
//   - When any role:"system" row is present, user/assistant rows allow only
//     {role, content}, system rows allow only {role, content, output_config},
//     system.content must be a string or strict text-block array, system.output_config
//     (if present) must carry a valid closed-set effort, and trailing system rows
//     with output_config must match top-level output_config.effort.
//   - Content-bearing system rows (content != []) are permitted ONLY after a user
//     message and either before an assistant message or at the end of messages.
//   - Effort-only system rows (content == [] with valid output_config) are permitted
//     at index 0, after user, or after a non-tool_use assistant message, and NEVER
//     between an assistant(tool_use) message and its user(tool_result).
func projectConversationTurnsIsomorphic(root jNode, raw []jNode) ([]jNode, bool) {
	if len(raw) == 0 {
		return nil, false
	}
	type rowMeta struct {
		role         string
		isEmpty      bool
		effort       string
		hasExtraKeys bool
	}
	metas := make([]rowMeta, len(raw))
	projected := make([]jNode, 0, len(raw))
	latestUserIdx := -1
	hasAnySystem := false

	for idx, row := range raw {
		if !row.IsObject() || hasDuplicateObjectKeys(row) || hasAmbiguousJSONFields(row, "role", "content", "output_config") {
			return nil, false
		}
		roleNode := row.Get("role")
		if roleNode.Type != jString {
			return nil, false
		}
		role := roleNode.String()
		switch role {
		case "system":
			hasAnySystem = true
			validFields := true
			row.ForEach(func(k, _ jNode) bool {
				if k.Str != "role" && k.Str != "content" && k.Str != "output_config" {
					validFields = false
					return false
				}
				return true
			})
			if !validFields {
				return nil, false
			}
			isEmpty, ok := isValidClientContextSystemContent(row.Get("content"))
			if !ok {
				return nil, false
			}
			effort := ""
			if outCfg := row.Get("output_config"); outCfg.Exists() {
				var effortOK bool
				effort, effortOK = parseClientContextEffort(outCfg)
				if !effortOK {
					return nil, false
				}
			}
			if isEmpty && effort == "" {
				return nil, false
			}
			metas[idx] = rowMeta{role: role, isEmpty: isEmpty, effort: effort}
		case "user", "assistant":
			extra := false
			row.ForEach(func(k, _ jNode) bool {
				if k.Str != "role" && k.Str != "content" {
					extra = true
					return false
				}
				return true
			})
			metas[idx] = rowMeta{role: role, hasExtraKeys: extra}
			if role == "user" {
				latestUserIdx = idx
			}
			projected = append(projected, row)
		default:
			return nil, false
		}
	}
	if !hasAnySystem {
		return projected, len(projected) > 0
	}
	if latestUserIdx < 0 {
		return nil, false
	}
	topEffort := ""
	topEffortParsed := false
	for idx, m := range metas {
		if m.role != "system" {
			if m.hasExtraKeys {
				return nil, false
			}
			continue
		}
		if m.effort != "" && idx > latestUserIdx {
			if !topEffortParsed {
				var ok bool
				topEffort, ok = parseClientContextEffort(root.Get("output_config"))
				if !ok {
					return nil, false
				}
				topEffortParsed = true
			}
			if m.effort != topEffort {
				return nil, false
			}
		}
	}
	for i := 0; i < len(metas); {
		if metas[i].role != "system" {
			i++
			continue
		}
		start := i
		hasContent := false
		for i < len(metas) && metas[i].role == "system" {
			hasContent = hasContent || !metas[i].isEmpty
			i++
		}
		if hasContent {
			if start == 0 || metas[start-1].role != "user" || (i < len(metas) && metas[i].role != "assistant") {
				return nil, false
			}
		} else if start > 0 && metas[start-1].role == "assistant" {
			if prevContent := raw[start-1].Get("content"); prevContent.IsArray() {
				for _, blk := range prevContent.Array() {
					if !blk.IsObject() || hasDuplicateObjectKeys(blk) || hasAmbiguousJSONFields(blk, "type") {
						return nil, false
					}
					if blk.Get("type").String() == "tool_use" {
						return nil, false
					}
				}
			}
		}
	}
	return projected, len(projected) > 0
}

// IsOfficialCompactionRequest implements the exact structural isomorphic recognizer
// shared with agent-cli (CEA-01 Decision 1) for official Claude Code forked-compaction
// requests (both pure-text and post-tool-use [tool_result..., text..., prompt] forms,
// including requests carrying legal leading/mid-conversation/trailing role: "system" rows).
func IsOfficialCompactionRequest(body []byte) bool {
	if !jValidBytes(body) {
		return false
	}
	root := jParseBytes(body)
	if !root.IsObject() || hasAmbiguousJSONFields(root, "messages", "output_config") {
		return false
	}
	messages := root.Get("messages")
	if !messages.IsArray() {
		return false
	}
	turns, ok := projectConversationTurnsIsomorphic(root, messages.Array())
	if !ok || len(turns) == 0 {
		return false
	}
	return isOfficialCompactionTurns(turns)
}

func isOfficialCompactionTurns(turns []jNode) bool {
	if len(turns) == 0 {
		return false
	}
	last := turns[len(turns)-1]
	if !last.IsObject() || hasAmbiguousJSONFields(last, "role", "content") || last.Get("role").String() != "user" {
		return false
	}
	content := last.Get("content")
	if content.Type == jString {
		return isOfficialCompactionPrompt(content.String())
	}
	if !content.IsArray() {
		return false
	}
	blocks := content.Array()
	if len(blocks) == 0 {
		return false
	}
	// Check if leading blocks contain tool_result vs text-only.
	if blocks[0].Get("type").String() != "tool_result" {
		lastNonEmpty := ""
		for _, block := range blocks {
			text, ok := isValidCompactionTextBlock(block)
			if !ok {
				return false
			}
			if strings.TrimSpace(text) != "" {
				lastNonEmpty = text
			}
		}
		return isOfficialCompactionPrompt(lastNonEmpty)
	}

	// Structured post-tool compaction: 1..N leading well-formed tool_result blocks paired
	// with immediately preceding assistant tool_use blocks, 0..M intermediate valid text blocks,
	// and a final text block matching the official compaction contract. Zero non-text after first text.
	if len(blocks) < 2 {
		return false
	}
	assistantToolIDs := precedingAssistantToolUseIDs(turns)
	if len(assistantToolIDs) == 0 {
		return false
	}

	seenResultIDs := make(map[string]struct{})
	inTextTail := false
	resultCount := 0
	var lastText string
	for _, block := range blocks {
		if !inTextTail && block.Get("type").String() == "tool_result" {
			id, ok := isValidCompactionToolResultBlock(block)
			if !ok {
				return false
			}
			if _, dup := seenResultIDs[id]; dup {
				return false
			}
			if _, paired := assistantToolIDs[id]; !paired {
				return false
			}
			seenResultIDs[id] = struct{}{}
			resultCount++
			continue
		}
		inTextTail = true
		text, ok := isValidCompactionTextBlock(block)
		if !ok {
			return false
		}
		lastText = text
	}
	if resultCount == 0 || !inTextTail {
		return false
	}
	return isOfficialCompactionPrompt(lastText)
}

func isAuxiliaryTextBlock(block jNode, requireText bool) bool {
	if !block.IsObject() || hasAmbiguousJSONFields(block, "type", "text", "cache_control") {
		return false
	}
	validFields := true
	block.ForEach(func(k, v jNode) bool {
		switch k.String() {
		case "type", "text":
		case "cache_control":
			if !v.IsObject() {
				validFields = false
				return false
			}
		default:
			validFields = false
			return false
		}
		return true
	})
	if !validFields {
		return false
	}
	if block.Get("type").String() != "text" || block.Get("text").Type != jString {
		return false
	}
	return !requireText || strings.TrimSpace(block.Get("text").String()) != ""
}

func isAuxiliaryMessage(msg jNode) bool {
	if !msg.IsObject() || hasAmbiguousJSONFields(msg, "role", "content") {
		return false
	}
	validFields := true
	msg.ForEach(func(k, _ jNode) bool {
		if key := k.String(); key != "role" && key != "content" {
			validFields = false
			return false
		}
		return true
	})
	if !validFields || msg.Get("role").String() != "user" {
		return false
	}
	content := msg.Get("content")
	if content.Type == jString {
		return strings.TrimSpace(content.String()) != ""
	}
	if !content.IsArray() {
		return false
	}
	blocks := content.Array()
	if len(blocks) == 0 {
		return false
	}
	hasNonEmpty := false
	for _, block := range blocks {
		if !isAuxiliaryTextBlock(block, false) {
			return false
		}
		if strings.TrimSpace(block.Get("text").String()) != "" {
			hasNonEmpty = true
		}
	}
	return hasNonEmpty
}

func isAuxiliarySystem(sys jNode) bool {
	if !sys.Exists() || sys.Type == jNull || sys.Type == jString {
		return true
	}
	if !sys.IsArray() {
		return false
	}
	for _, block := range sys.Array() {
		if !isAuxiliaryTextBlock(block, false) {
			return false
		}
	}
	return true
}

func isWebSearchToolChoice(choice jNode) bool {
	if !choice.IsObject() || hasAmbiguousJSONFields(choice, "type", "name") {
		return false
	}
	fieldCount := 0
	validKeys := true
	choice.ForEach(func(k, _ jNode) bool {
		fieldCount++
		switch k.String() {
		case "type", "name":
		default:
			validKeys = false
			return false
		}
		return true
	})
	if !validKeys {
		return false
	}
	switch choice.Get("type").String() {
	case "auto":
		return fieldCount == 1
	case "tool":
		return fieldCount == 2 && choice.Get("name").Type == jString && choice.Get("name").String() == "web_search"
	default:
		return false
	}
}

func isNativeWebSearchRequest(body []byte) bool {
	if !jValidBytes(body) {
		return false
	}
	root := jParseBytes(body)
	if !root.IsObject() || hasAmbiguousJSONFields(root, "tools", "tool_choice", "messages", "system") {
		return false
	}
	tools := root.Get("tools")
	if !tools.IsArray() {
		return false
	}
	toolItems := tools.Array()
	if len(toolItems) != 1 || !toolItems[0].IsObject() {
		return false
	}
	tool := toolItems[0]
	if hasAmbiguousJSONFields(tool, "type", "name", "input_schema") {
		return false
	}
	if tool.Get("type").String() != "web_search_20250305" || tool.Get("name").String() != "web_search" || tool.Get("input_schema").Exists() {
		return false
	}
	if !isWebSearchToolChoice(root.Get("tool_choice")) {
		return false
	}
	messages := root.Get("messages")
	if !messages.IsArray() {
		return false
	}
	turns := messages.Array()
	if len(turns) != 1 || !isAuxiliaryMessage(turns[0]) {
		return false
	}
	return isAuxiliarySystem(root.Get("system"))
}

func isSingleTurnAuxiliaryRequest(body []byte) bool {
	if !isSideRequest(body, true) {
		return false
	}
	root := jParseBytes(body)
	if hasAmbiguousJSONFields(root, "system") {
		return false
	}
	turns := root.Get("messages").Array()
	if len(turns) != 1 || !isAuxiliaryMessage(turns[0]) {
		return false
	}
	return isAuxiliarySystem(root.Get("system"))
}

func auxiliarySystemText(sys jNode) string {
	if sys.Type == jString {
		return sys.String()
	}
	if !sys.IsArray() {
		return ""
	}
	var sb strings.Builder
	for _, block := range sys.Array() {
		if block.Get("type").String() == "text" && block.Get("text").Type == jString {
			_, _ = sb.WriteString(block.Get("text").String())
			_ = sb.WriteByte('\n')
		}
	}
	return sb.String()
}

func isClassifierPrefillMessage(msg jNode) bool {
	if !msg.IsObject() || hasAmbiguousJSONFields(msg, "role", "content") {
		return false
	}
	validFields := true
	msg.ForEach(func(k, _ jNode) bool {
		if key := k.String(); key != "role" && key != "content" {
			validFields = false
			return false
		}
		return true
	})
	if !validFields || msg.Get("role").Type != jString || msg.Get("role").String() != "assistant" {
		return false
	}
	content := msg.Get("content")
	var text string
	switch {
	case content.Type == jString:
		text = content.String()
	case content.IsArray():
		blocks := content.Array()
		if len(blocks) != 1 || !isAuxiliaryTextBlock(blocks[0], true) {
			return false
		}
		text = blocks[0].Get("text").String()
	default:
		return false
	}
	switch strings.TrimSpace(text) {
	case "<block>", "<thinking>", "<severity>":
		return true
	default:
		return false
	}
}

func hasAutoClassifierAnchor(root jNode) bool {
	stops := root.Get("stop_sequences")
	if stops.IsArray() {
		items := stops.Array()
		if len(items) == 1 {
			if items[0].Type != jString {
				return false
			}
			switch items[0].String() {
			case "</block>", "</severity>":
				return true
			default:
				return false
			}
		}
		if len(items) > 1 {
			return false
		}
	} else if stops.Exists() && stops.Type != jNull {
		return false
	}
	sysText := auxiliarySystemText(root.Get("system"))
	return strings.Contains(sysText, "You are a security monitor for autonomous AI coding agents.") &&
		(strings.Contains(sysText, "<severity>") || strings.Contains(sysText, "<block>"))
}

func isAutoClassifierRequest(body []byte) bool {
	if !jValidBytes(body) {
		return false
	}
	root := jParseBytes(body)
	if !root.IsObject() || hasAmbiguousJSONFields(root, "model", "messages", "system", "tools", "stream", "stop_sequences", "max_tokens", "thinking") {
		return false
	}
	if stream := root.Get("stream"); stream.Exists() && stream.Type != jFalse {
		return false
	}
	tools := root.Get("tools")
	if tools.Exists() && tools.Type != jNull && (!tools.IsArray() || len(tools.Array()) > 0) {
		return false
	}
	if !isAuxiliarySystem(root.Get("system")) || !hasAutoClassifierAnchor(root) {
		return false
	}
	messages := root.Get("messages")
	if !messages.IsArray() {
		return false
	}
	turns := messages.Array()
	if len(turns) < 1 || len(turns) > maxAutoClassifierMessageRows {
		return false
	}
	userCount := len(turns)
	if turns[len(turns)-1].Get("role").String() == "assistant" {
		if len(turns) < 2 || !isClassifierPrefillMessage(turns[len(turns)-1]) {
			return false
		}
		userCount = len(turns) - 1
	}
	for i := 0; i < userCount; i++ {
		if !isAuxiliaryMessage(turns[i]) {
			return false
		}
	}
	return true
}

// StripInboundSpoofedAGWHeaders strips spoofed client X-AGW-* headers while preserving X-AGW-Branch.
func StripInboundSpoofedAGWHeaders(h http.Header) {
	if h == nil {
		return
	}
	for k := range h {
		trimmed := strings.TrimSpace(k)
		if strings.HasPrefix(strings.ToLower(trimmed), "x-agw-") && !strings.EqualFold(trimmed, "X-AGW-Branch") {
			delete(h, k)
		}
	}
}

// StripOutboundAGWHeaders removes all internal X-AGW-* headers from external client responses.
func StripOutboundAGWHeaders(h http.Header) {
	if h == nil {
		return
	}
	for k := range h {
		if strings.HasPrefix(strings.ToLower(strings.TrimSpace(k)), "x-agw-") {
			delete(h, k)
		}
	}
}

// RecentEcosystem records the most recent client ecosystem observed on a Cell.
type RecentEcosystem struct {
	LastClientOS      ClientOS
	LastClientSurface ClientSurface
	LastActiveAt      time.Time
}

type ecosystemTracker struct {
	mu      sync.RWMutex
	entries map[int64]RecentEcosystem
}

func (t *ecosystemTracker) Get(accountID int64, now time.Time) (RecentEcosystem, bool) {
	if t == nil || accountID <= 0 {
		return RecentEcosystem{}, false
	}
	t.mu.RLock()
	entry, ok := t.entries[accountID]
	t.mu.RUnlock()
	if !ok {
		return RecentEcosystem{}, false
	}
	if !entry.LastActiveAt.IsZero() && now.Sub(entry.LastActiveAt) > recentEcosystemTTL {
		return RecentEcosystem{}, false
	}
	return entry, true
}

func (t *ecosystemTracker) Record(accountID int64, eco ClientEcosystem, now time.Time) {
	if t == nil || accountID <= 0 {
		return
	}
	eco.OS = normalizeClientOS(string(eco.OS))
	eco.Surface = normalizeClientSurface(string(eco.Surface))
	if eco.OS == ClientOSUnknown && eco.Surface == ClientSurfaceAPI {
		return
	}
	if now.IsZero() {
		now = time.Now()
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.entries == nil {
		t.entries = make(map[int64]RecentEcosystem)
	}
	next := RecentEcosystem{
		LastClientOS:      eco.OS,
		LastClientSurface: eco.Surface,
		LastActiveAt:      now,
	}
	if existing, ok := t.entries[accountID]; ok && now.Sub(existing.LastActiveAt) <= recentEcosystemTTL {
		if next.LastClientOS == ClientOSUnknown && existing.LastClientOS != ClientOSUnknown {
			next.LastClientOS = existing.LastClientOS
		}
	} else if len(t.entries) >= recentEcosystemMaxEntries {
		t.evictLocked(now)
	}
	t.entries[accountID] = next
}

func (t *ecosystemTracker) evictLocked(now time.Time) {
	for id, entry := range t.entries {
		if now.Sub(entry.LastActiveAt) > recentEcosystemTTL {
			delete(t.entries, id)
		}
	}
	if len(t.entries) < recentEcosystemMaxEntries {
		return
	}
	var oldestID int64
	var oldestAt time.Time
	first := true
	for id, entry := range t.entries {
		if first || entry.LastActiveAt.Before(oldestAt) {
			oldestID = id
			oldestAt = entry.LastActiveAt
			first = false
		}
	}
	if !first {
		delete(t.entries, oldestID)
	}
}

func normalizeClientOS(raw string) ClientOS {
	s := strings.ToLower(strings.TrimSpace(raw))
	switch {
	case s == "win32" || s == "windows" || strings.HasPrefix(s, "windows ") || strings.HasPrefix(s, "win32"):
		return ClientOSWindows
	case s == "darwin" || s == "macos" || s == "mac" || s == "osx" || s == "mac os x" || strings.HasPrefix(s, "darwin ") || strings.HasPrefix(s, "macos"):
		return ClientOSMacOS
	case s == "linux" || strings.HasPrefix(s, "linux "):
		return ClientOSLinux
	default:
		return ClientOSUnknown
	}
}

func normalizeClientSurface(raw string) ClientSurface {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "desktop":
		return ClientSurfaceDesktop
	case "cli":
		return ClientSurfaceCLI
	default:
		return ClientSurfaceAPI
	}
}

var (
	windowsDrivePathRe = regexp.MustCompile(`(?i)(?:^|[\s"'(\[:=])([A-Z]:\\[^\s"'<>|]{1,256}|[A-Z]:/[^\s"'<>|]{1,256})`)
	macUsersPathRe     = regexp.MustCompile(`(?:^|[\s"'(\[:=])/Users/[^\s"'<>|/\\]+`)
	linuxHomePathRe    = regexp.MustCompile(`(?:^|[\s"'(\[:=])/(?:home|root)/[^\s"'<>|/\\]+`)
	systemReminderRe   = regexp.MustCompile(`(?is)<system-reminder>(.*?)</system-reminder>`)
)

func inferOSFromPath(path string) ClientOS {
	p := strings.TrimSpace(path)
	if len(p) >= 3 && ((p[0] >= 'A' && p[0] <= 'Z') || (p[0] >= 'a' && p[0] <= 'z')) && p[1] == ':' && (p[2] == '\\' || p[2] == '/') {
		return ClientOSWindows
	}
	if strings.HasPrefix(p, "/Users/") {
		return ClientOSMacOS
	}
	if strings.HasPrefix(p, "/home/") || strings.HasPrefix(p, "/root/") {
		return ClientOSLinux
	}
	return ClientOSUnknown
}

func inferOSFromPathMentions(text string) ClientOS {
	if windowsDrivePathRe.MatchString(text) {
		return ClientOSWindows
	}
	if macUsersPathRe.MatchString(text) {
		return ClientOSMacOS
	}
	if linuxHomePathRe.MatchString(text) {
		return ClientOSLinux
	}
	return ClientOSUnknown
}

func inferOSFromStructuredText(text string) ClientOS {
	normalized := strings.ReplaceAll(text, "\r\n", "\n")
	var pathOS ClientOS
	for _, rawLine := range strings.Split(normalized, "\n") {
		line := strings.TrimLeft(strings.TrimSpace(rawLine), "-* ")
		lower := strings.ToLower(line)
		for _, prefix := range []string{"platform:", "os:", "operating system:", "os version:", "client_workspace.os:"} {
			if strings.HasPrefix(lower, prefix) {
				val := strings.TrimSpace(line[len(prefix):])
				if osVal := normalizeClientOS(val); osVal != ClientOSUnknown {
					return osVal
				}
			}
		}
		for _, prefix := range []string{"primary working directory:", "working directory:", "cwd:", "client_workspace.cwd:"} {
			if strings.HasPrefix(lower, prefix) {
				val := strings.Trim(strings.TrimSpace(line[len(prefix):]), "\"'`")
				if osVal := inferOSFromPath(val); osVal != ClientOSUnknown {
					pathOS = osVal
				}
			}
		}
	}
	if pathOS != ClientOSUnknown {
		return pathOS
	}
	return ClientOSUnknown
}

func inferOSFromSystemReminder(text string) ClientOS {
	matches := systemReminderRe.FindAllStringSubmatch(text, -1)
	for _, m := range matches {
		if len(m) < 2 {
			continue
		}
		inner := m[1]
		if osVal := inferOSFromStructuredText(inner); osVal != ClientOSUnknown {
			return osVal
		}
		if osVal := inferOSFromPathMentions(inner); osVal != ClientOSUnknown {
			return osVal
		}
	}
	return ClientOSUnknown
}

func collectTextBlocks(field jNode, fn func(string) bool) {
	if !field.Exists() || field.Type == jNull {
		return
	}
	if field.Type == jString {
		fn(field.String())
		return
	}
	if !field.IsArray() {
		return
	}
	field.ForEach(func(_, block jNode) bool {
		if block.Get("type").String() == "text" {
			if t := block.Get("text"); t.Type == jString {
				return fn(t.String())
			}
		}
		return true
	})
}

// ExtractClientEcosystem extracts ClientOS and ClientSurface read-only from header and body.
func ExtractClientEcosystem(header http.Header, body []byte) ClientEcosystem {
	eco := ClientEcosystem{
		OS:      ClientOSUnknown,
		Surface: ClientSurfaceAPI,
	}
	var root jNode
	validBody := len(body) > 0 && jValidBytes(body)
	if validBody {
		root = jParseBytes(body)
	}
	if validBody {
		if tools := root.Get("tools"); tools.IsArray() {
			tools.ForEach(func(_, item jNode) bool {
				if strings.HasPrefix(item.Get("name").String(), "mcp__ccd_turn__") {
					eco.Surface = ClientSurfaceDesktop
					return false
				}
				return true
			})
		}
	}
	if eco.Surface == ClientSurfaceAPI && header != nil {
		ua := strings.ToLower(strings.TrimSpace(header.Get("User-Agent")))
		xApp := strings.ToLower(strings.TrimSpace(header.Get("X-App")))
		switch {
		case strings.Contains(ua, "desktop") || strings.Contains(xApp, "desktop"):
			eco.Surface = ClientSurfaceDesktop
		case strings.Contains(ua, "claude-cli") || strings.Contains(ua, "claude-code") || xApp == "cli":
			eco.Surface = ClientSurfaceCLI
		}
	}
	if validBody {
		if cw := root.Get("client_workspace"); cw.IsObject() {
			if osVal := normalizeClientOS(cw.Get("os").String()); osVal != ClientOSUnknown {
				eco.OS = osVal
			} else if osVal := inferOSFromPath(cw.Get("cwd").String()); osVal != ClientOSUnknown {
				eco.OS = osVal
			}
		}
		if eco.OS == ClientOSUnknown {
			var fallbackPathOS ClientOS
			collectTextBlocks(root.Get("system"), func(text string) bool {
				if osVal := inferOSFromStructuredText(text); osVal != ClientOSUnknown {
					eco.OS = osVal
					return false
				}
				if osVal := inferOSFromSystemReminder(text); osVal != ClientOSUnknown {
					eco.OS = osVal
					return false
				}
				if fallbackPathOS == ClientOSUnknown {
					fallbackPathOS = inferOSFromPathMentions(text)
				}
				return true
			})
			if eco.OS == ClientOSUnknown && fallbackPathOS != ClientOSUnknown {
				eco.OS = fallbackPathOS
			}
		}
		if eco.OS == ClientOSUnknown {
			if msgs := root.Get("messages"); msgs.IsArray() {
				msgs.ForEach(func(_, msg jNode) bool {
					role := msg.Get("role").String()
					collectTextBlocks(msg.Get("content"), func(text string) bool {
						if role == "system" {
							if osVal := inferOSFromStructuredText(text); osVal != ClientOSUnknown {
								eco.OS = osVal
								return false
							}
						}
						if osVal := inferOSFromSystemReminder(text); osVal != ClientOSUnknown {
							eco.OS = osVal
							return false
						}
						if role == "system" {
							if osVal := inferOSFromPathMentions(text); osVal != ClientOSUnknown {
								eco.OS = osVal
								return false
							}
						}
						return true
					})
					return eco.OS == ClientOSUnknown
				})
			}
		}
	}
	if eco.OS == ClientOSUnknown && header != nil {
		if osVal := normalizeClientOS(header.Get("X-Stainless-Os")); osVal != ClientOSUnknown {
			eco.OS = osVal
		}
	}
	return eco
}

const (
	UserIntensityLight  = "light"
	UserIntensityMedium = "medium"
	UserIntensityHeavy  = "heavy"

	warmAffinityMaxAge   = 6 * time.Hour
	recentUserSelfMaxAge = 2 * time.Hour
	weeklyWindowDuration = 168 * time.Hour
)

// NormalizeUserIntensity validates and canonicalizes a user intensity string
// ("light" | "medium" | "heavy"), defaulting to "medium" for empty/unknown values.
func NormalizeUserIntensity(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case UserIntensityLight:
		return UserIntensityLight
	case UserIntensityHeavy:
		return UserIntensityHeavy
	default:
		return UserIntensityMedium
	}
}

// EffectiveMaxMainSessions returns the effective main-session capacity enforced by Begin
// (min(clamp(max_scopes, 1, 64), clamp(max_main_sessions, 1, 64)) when max_main_sessions > 0).
func EffectiveMaxMainSessions(extra map[string]any) int {
	maxScopes := int(ExtraInt64(extra, "max_scopes"))
	if maxScopes < 1 {
		maxScopes = 1
	}
	if maxScopes > 64 {
		maxScopes = 64
	}
	maxMain := int(ExtraInt64(extra, "max_main_sessions"))
	if maxMain <= 0 {
		return maxScopes
	}
	if maxMain > 64 {
		maxMain = 64
	}
	return min(maxScopes, maxMain)
}

// EffectiveMaxMainSessions returns the effective main-session capacity for a CellAccount.
func (a *CellAccount) EffectiveMaxMainSessions() int {
	if a == nil {
		return 1
	}
	return EffectiveMaxMainSessions(a.Extra)
}

// EffectiveSubscriptionTier returns the authoritative subscription tier for a CellAccount
// ("env" | "pro" | "max_5x" | "max_20x").
func (a *CellAccount) EffectiveSubscriptionTier() string {
	if a == nil {
		return SubscriptionTierPro
	}
	maxMain := int(ExtraInt64(a.Extra, "max_main_sessions"))
	if maxMain <= 0 {
		maxMain = a.Concurrency
	}
	return ResolveCellSubscriptionTier(a.Extra, maxMain)
}

type quotaWindowReading struct {
	Utilization float64
	ResetsAt    time.Time
	Found       bool
}

func clampQuotaUtil(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		return 0.0
	}
	if v > 100.0 {
		return 100.0
	}
	return v
}

func parseQuotaWindowReading(w map[string]any, now time.Time) quotaWindowReading {
	if w == nil {
		return quotaWindowReading{}
	}
	util, hasUtil := ToFloat64(w["utilization"])
	status := strings.ToLower(strings.TrimSpace(stringFromAny(w["status"])))
	if status == "rejected" && (!hasUtil || util < 100.0) {
		util = 100.0
		hasUtil = true
	}
	if !hasUtil {
		return quotaWindowReading{}
	}
	util = clampQuotaUtil(util)
	freshness := strings.TrimSpace(stringFromAny(w["freshness"]))
	isNonFresh := freshness != "" && !strings.EqualFold(freshness, "fresh")
	resetsAt := parseRFC3339Time(w["resets_at"])
	if !resetsAt.IsZero() && !resetsAt.After(now) {
		observedAt := parseRFC3339Time(w["observed_at"])
		if observedAt.IsZero() || observedAt.Before(resetsAt) {
			return quotaWindowReading{Utilization: 0.0, Found: true}
		}
		if isNonFresh {
			return quotaWindowReading{}
		}
		// Post-reset observation with past resets_at has no unexpired reset timestamp.
		return quotaWindowReading{Utilization: util, Found: true}
	}
	if isNonFresh {
		return quotaWindowReading{}
	}
	return quotaWindowReading{
		Utilization: util,
		ResetsAt:    resetsAt,
		Found:       true,
	}
}

func iterQuotaWindows(quota map[string]any, fn func(map[string]any)) {
	if quota == nil {
		return
	}
	switch windows := quota["windows"].(type) {
	case []any:
		for _, item := range windows {
			if w, ok := item.(map[string]any); ok && w != nil {
				fn(w)
			}
		}
	case []map[string]any:
		for _, w := range windows {
			if w != nil {
				fn(w)
			}
		}
	}
}

func extractModelWeeklyWindow(quota map[string]any, families []string, now time.Time) quotaWindowReading {
	if len(families) == 0 {
		return quotaWindowReading{}
	}
	var best quotaWindowReading
	iterQuotaWindows(quota, func(w map[string]any) {
		kind := strings.ToLower(strings.TrimSpace(stringFromAny(w["kind"])))
		if kind != "model_weekly" {
			return
		}
		scope := strings.ToLower(strings.TrimSpace(stringFromAny(w["scope"])))
		fam := modelWeeklyScopeFamily(scope)
		if fam == "" || !slices.Contains(families, fam) {
			return
		}
		r := parseQuotaWindowReading(w, now)
		if !r.Found {
			return
		}
		if !best.Found || r.Utilization > best.Utilization ||
			(r.Utilization == best.Utilization && !r.ResetsAt.IsZero() && (best.ResetsAt.IsZero() || r.ResetsAt.Before(best.ResetsAt))) {
			best = r
		}
	})
	return best
}

func extractQuotaWindow(quota map[string]any, targetKind string, now time.Time) quotaWindowReading {
	var best quotaWindowReading
	iterQuotaWindows(quota, func(w map[string]any) {
		kind := strings.ToLower(strings.TrimSpace(stringFromAny(w["kind"])))
		if kind != targetKind {
			return
		}
		scope := strings.ToLower(strings.TrimSpace(stringFromAny(w["scope"])))
		if scope != "" {
			return
		}
		r := parseQuotaWindowReading(w, now)
		if !r.Found {
			return
		}
		if !best.Found || r.Utilization > best.Utilization ||
			(r.Utilization == best.Utilization && !r.ResetsAt.IsZero() && (best.ResetsAt.IsZero() || r.ResetsAt.Before(best.ResetsAt))) {
			best = r
		}
	})
	if best.Found {
		return best
	}
	if targetKind == "five_hour" || targetKind == "seven_day" {
		if direct, ok := quota[targetKind].(map[string]any); ok && direct != nil {
			if r := parseQuotaWindowReading(direct, now); r.Found {
				return r
			}
		}
	}
	return quotaWindowReading{}
}

// FiveHourUtilization returns the synced five_hour window utilization percentage in [0.0, 100.0].
func (a *CellAccount) FiveHourUtilization(now time.Time) float64 {
	if a == nil || a.Extra == nil {
		return 0.0
	}
	quota, ok := a.Extra["quota_snapshot"].(map[string]any)
	if !ok || quota == nil {
		return 0.0
	}
	if r := extractQuotaWindow(quota, "five_hour", now); r.Found {
		return r.Utilization
	}
	return 0.0
}

// SevenDayUtilization returns the synced seven_day window utilization percentage in [0.0, 100.0].
func (a *CellAccount) SevenDayUtilization(now time.Time) float64 {
	if a == nil || a.Extra == nil {
		return 0.0
	}
	quota, ok := a.Extra["quota_snapshot"].(map[string]any)
	if !ok || quota == nil {
		return 0.0
	}
	if r := extractQuotaWindow(quota, "seven_day", now); r.Found {
		return r.Utilization
	}
	return 0.0
}

// ModelWeeklyUtilization returns the governing model_weekly utilization percentage in [0.0, 100.0]
// across both raw requestedModel and ResolveMappedModelNormalized target model families.
func (a *CellAccount) ModelWeeklyUtilization(requestedModel string, now time.Time) float64 {
	if a == nil || a.Extra == nil {
		return 0.0
	}
	families := a.requestedModelFamilies(requestedModel)
	if len(families) == 0 {
		return 0.0
	}
	quota, ok := a.Extra["quota_snapshot"].(map[string]any)
	if !ok || quota == nil {
		return 0.0
	}
	if r := extractModelWeeklyWindow(quota, families, now); r.Found {
		return r.Utilization
	}
	return 0.0
}

func (a *CellAccount) computeBaseUtilization(requestedModel string, now time.Time) float64 {
	if a == nil || a.Extra == nil {
		return 0.0
	}
	quota, ok := a.Extra["quota_snapshot"].(map[string]any)
	if !ok || quota == nil {
		return 0.0
	}
	u5h := 0.0
	if r5h := extractQuotaWindow(quota, "five_hour", now); r5h.Found {
		u5h = r5h.Utilization
	}
	governing := extractQuotaWindow(quota, "seven_day", now)
	if families := a.requestedModelFamilies(requestedModel); len(families) > 0 {
		if rMW := extractModelWeeklyWindow(quota, families, now); rMW.Found {
			if !governing.Found || rMW.Utilization > governing.Utilization ||
				(rMW.Utilization == governing.Utilization && !rMW.ResetsAt.IsZero() && (governing.ResetsAt.IsZero() || rMW.ResetsAt.Before(governing.ResetsAt))) {
				governing = rMW
			}
		}
	}
	u7d := 0.0
	if governing.Found {
		u7d = governing.Utilization
	}
	if u7d >= 75.0 {
		return math.Max(u5h, u7d)
	}
	u7dAdj := u7d
	if !governing.ResetsAt.IsZero() {
		deltaT := governing.ResetsAt.Sub(now)
		if deltaT > 0 && deltaT <= weeklyWindowDuration {
			e7d := 1.0 - float64(deltaT)/float64(weeklyWindowDuration)
			if e7d < 0 {
				e7d = 0
			} else if e7d > 1 {
				e7d = 1
			}
			relief := 15.0 * e7d * (1.0 - u7d/75.0)
			u7dAdj = math.Max(0.0, u7d-relief)
		}
	}
	return math.Max(u5h, 0.85*u7dAdj)
}

func holdDeltaForTier(tier string) float64 {
	switch tier {
	case SubscriptionTierMax20x:
		return 3.0
	case SubscriptionTierMax5x:
		return 6.0
	default:
		return 15.0
	}
}

func tierMatchBias(userIntensity, tier string) float64 {
	switch userIntensity {
	case UserIntensityHeavy:
		switch tier {
		case SubscriptionTierMax20x:
			return -15.0
		case SubscriptionTierMax5x:
			return -8.0
		default:
			return 0.0
		}
	case UserIntensityLight:
		switch tier {
		case SubscriptionTierPro:
			return -8.0
		case SubscriptionTierMax5x:
			return -3.0
		default:
			return 0.0
		}
	default: // medium
		switch tier {
		case SubscriptionTierMax5x:
			return -5.0
		case SubscriptionTierMax20x:
			return -3.0
		default:
			return 0.0
		}
	}
}

func tierPreferenceRank(userIntensity, tier string) int {
	switch userIntensity {
	case UserIntensityHeavy:
		switch tier {
		case SubscriptionTierMax20x:
			return 0
		case SubscriptionTierMax5x:
			return 1
		default:
			return 2
		}
	case UserIntensityLight:
		switch tier {
		case SubscriptionTierPro:
			return 0
		case SubscriptionTierMax5x:
			return 1
		default:
			return 2
		}
	default: // medium
		switch tier {
		case SubscriptionTierMax5x:
			return 0
		case SubscriptionTierMax20x:
			return 1
		default:
			return 2
		}
	}
}

func shouldHonorWarmAffinity(
	tier string,
	userIntensity string,
	physicallyFull bool,
	activeHolds int,
	baseUtil float64,
	poolHasIdleLowUtilSibling bool,
	hasOtherNonFullAdmissible bool,
) bool {
	if physicallyFull {
		return false
	}
	switch tier {
	case SubscriptionTierMax20x:
		switch userIntensity {
		case UserIntensityLight:
			return baseUtil < 80.0
		default:
			return baseUtil < 75.0
		}
	case SubscriptionTierMax5x:
		switch userIntensity {
		case UserIntensityHeavy:
			return baseUtil < 60.0
		case UserIntensityLight:
			return baseUtil < 75.0
		default:
			return baseUtil < 65.0
		}
	default: // pro
		switch userIntensity {
		case UserIntensityHeavy:
			if !hasOtherNonFullAdmissible {
				return true
			}
			return baseUtil < 25.0 && activeHolds == 0
		case UserIntensityLight:
			return baseUtil < 70.0
		default: // medium
			return baseUtil < 50.0 && (activeHolds == 0 || !poolHasIdleLowUtilSibling)
		}
	}
}

// CandidateOrderOptions carries the full 3D smart-scheduling context for OrderCandidatesWithOptions.
type CandidateOrderOptions struct {
	UserID         int64
	UserIntensity  string
	RequestedModel string
	PreferredIDs   []int64
	WarmAffinity   []WarmAffinityEntry
	Activity       map[int64]ActivitySnapshot
	EcoLookup      func(int64) (RecentEcosystem, bool)
	ReqEco         ClientEcosystem
	IsAdmissible   func(*CellAccount) bool
	Now            time.Time
}

// CandidateOrderMeta captures safe scheduling telemetry for debug logging.
type CandidateOrderMeta struct {
	SubscriptionTier    string
	PressureBucket      int
	WarmAffinityHonored bool
	PhysicallyFull      bool
}

func isLoginCandidate(a *CellAccount) bool {
	return a != nil && a.IsToolGateway() && a.AuthMode() != "env"
}

func hasLoginCandidate(rows []CellAccount) bool {
	for i := range rows {
		if isLoginCandidate(&rows[i]) {
			return true
		}
	}
	return false
}

func ecosystemMatchRank(reqEco ClientEcosystem, cellEco RecentEcosystem, hasCellEco bool) int {
	if reqEco.OS == ClientOSUnknown && reqEco.Surface == ClientSurfaceAPI {
		return 0
	}
	if !hasCellEco {
		return 0
	}
	if reqEco.OS != ClientOSUnknown {
		if cellEco.LastClientOS == reqEco.OS && cellEco.LastClientSurface == reqEco.Surface {
			return 0
		}
		if cellEco.LastClientOS == reqEco.OS {
			return 1
		}
		if cellEco.LastClientOS == ClientOSUnknown {
			return 2
		}
		return 3
	}
	if cellEco.LastClientSurface == reqEco.Surface {
		return 0
	}
	if cellEco.LastClientSurface == ClientSurfaceAPI {
		return 1
	}
	return 2
}

func orderCandidatesWithAffinity(rows []CellAccount, preferredIDs []int64) []CellAccount {
	if len(preferredIDs) == 0 || len(rows) <= 1 {
		return rows
	}
	rank := make(map[int64]int, len(preferredIDs))
	for i, id := range preferredIDs {
		if id <= 0 {
			continue
		}
		if _, exists := rank[id]; !exists {
			rank[id] = i
		}
	}
	if len(rank) == 0 {
		return rows
	}
	preferred := make([]CellAccount, 0, len(rank))
	others := make([]CellAccount, 0, len(rows))
	for _, row := range rows {
		if _, ok := rank[row.ID]; ok {
			preferred = append(preferred, row)
		} else {
			others = append(others, row)
		}
	}
	if len(preferred) == 0 {
		return rows
	}
	sort.SliceStable(preferred, func(i, j int) bool {
		return rank[preferred[i].ID] < rank[preferred[j].ID]
	})
	ordered := make([]CellAccount, 0, len(rows))
	ordered = append(ordered, preferred...)
	ordered = append(ordered, others...)
	return ordered
}

// OrderCandidates deterministically orders Cell candidates by Priority, warm affinity,
// 3D pressure bucket, ecosystem match, and tie-breakers. Retained as a backward-compatible wrapper
// around OrderCandidatesWithOptions.
func OrderCandidates(
	rows []CellAccount,
	preferredIDs []int64,
	activity map[int64]ActivitySnapshot,
	ecoLookup func(int64) (RecentEcosystem, bool),
	reqEco ClientEcosystem,
	now time.Time,
) []CellAccount {
	ordered, _ := OrderCandidatesWithOptions(rows, CandidateOrderOptions{
		UserIntensity: UserIntensityMedium,
		PreferredIDs:  preferredIDs,
		Activity:      activity,
		EcoLookup:     ecoLookup,
		ReqEco:        reqEco,
		Now:           now,
	})
	return ordered
}

// OrderCandidatesWithOptions implements TIS-01 §6.2(3) same-Priority 3D smart scheduling
// while preserving strict cross-Priority ordering and env-mode candidate ordering.
func OrderCandidatesWithOptions(
	rows []CellAccount,
	opts CandidateOrderOptions,
) ([]CellAccount, map[int64]CandidateOrderMeta) {
	if len(rows) == 0 {
		return rows, nil
	}
	now := opts.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	intensity := NormalizeUserIntensity(opts.UserIntensity)
	ordered := make([]CellAccount, len(rows))
	copy(ordered, rows)
	meta := make(map[int64]CandidateOrderMeta, len(ordered))

	// Strict outer bucketing by Account.Priority ascending (stable within tier).
	sort.SliceStable(ordered, func(i, j int) bool {
		return ordered[i].Priority < ordered[j].Priority
	})

	// Build warm affinity and 2h self-activity lookup maps.
	warmByID := make(map[int64]WarmAffinityEntry)
	recentSelf2h := make(map[int64]bool)
	warmCutoff := now.Add(-warmAffinityMaxAge)
	recent2hCutoff := now.Add(-recentUserSelfMaxAge)
	if len(opts.WarmAffinity) > 0 {
		for idx, e := range opts.WarmAffinity {
			if e.AccountID <= 0 {
				continue
			}
			if e.HasActiveUserHold || (!e.LastSeenAt.IsZero() && !e.LastSeenAt.Before(recent2hCutoff)) {
				recentSelf2h[e.AccountID] = true
			}
			if e.HasActiveUserHold || (!e.LastSeenAt.IsZero() && !e.LastSeenAt.Before(warmCutoff)) {
				if _, exists := warmByID[e.AccountID]; !exists {
					entry := e
					if entry.Rank == 0 && idx > 0 {
						entry.Rank = idx
					}
					warmByID[e.AccountID] = entry
				}
			}
		}
	} else if len(opts.PreferredIDs) > 0 {
		for idx, id := range opts.PreferredIDs {
			if id <= 0 {
				continue
			}
			if _, exists := warmByID[id]; !exists {
				warmByID[id] = WarmAffinityEntry{
					AccountID:  id,
					LastSeenAt: now,
					Rank:       idx,
				}
				recentSelf2h[id] = true
			}
		}
	}

	// Derive effectivePreferredIDs for env affinity ordering (falling back to warm entries of WarmAffinity when PreferredIDs is empty).
	effectivePreferredIDs := opts.PreferredIDs
	if len(effectivePreferredIDs) == 0 && len(opts.WarmAffinity) > 0 {
		effectivePreferredIDs = make([]int64, 0, len(opts.WarmAffinity))
		for _, e := range opts.WarmAffinity {
			if e.AccountID > 0 && (e.HasActiveUserHold || (!e.LastSeenAt.IsZero() && !e.LastSeenAt.Before(warmCutoff))) {
				effectivePreferredIDs = append(effectivePreferredIDs, e.AccountID)
			}
		}
	}

	timeBucket := now.UTC().Unix() / 300

	type loginSortKey struct {
		physicallyFull      bool
		warmAffinityHonored bool
		affinityRank        int
		pressureBucket      int
		otherUsersIdleRank  int
		ecoRank             int
		otherDistinctUsers  int
		tierPrefRank        int
		freeSlots           int
		maxMain             int
		slotHash            [32]byte
		accountID           int64
	}

	compareLoginKeys := func(ka, kb loginSortKey) bool {
		// 1. physicallyFull (false < true)
		if ka.physicallyFull != kb.physicallyFull {
			return !ka.physicallyFull
		}
		// 2. warmAffinityHonored (true < false, tiebreak by affinity Rank ASC)
		if ka.warmAffinityHonored != kb.warmAffinityHonored {
			return ka.warmAffinityHonored
		}
		if ka.warmAffinityHonored && ka.affinityRank != kb.affinityRank {
			return ka.affinityRank < kb.affinityRank
		}
		// 3. pressureBucket ASC
		if ka.pressureBucket != kb.pressureBucket {
			return ka.pressureBucket < kb.pressureBucket
		}
		// 4. otherDistinctUsers == 0 soft exclusivity + ecosystemMatchRank (+ fewer other users)
		if ka.otherUsersIdleRank != kb.otherUsersIdleRank {
			return ka.otherUsersIdleRank < kb.otherUsersIdleRank
		}
		if ka.ecoRank != kb.ecoRank {
			return ka.ecoRank < kb.ecoRank
		}
		if ka.otherDistinctUsers != kb.otherDistinctUsers {
			return ka.otherDistinctUsers < kb.otherDistinctUsers
		}
		// 5. Tier preference rank
		if ka.tierPrefRank != kb.tierPrefRank {
			return ka.tierPrefRank < kb.tierPrefRank
		}
		// 6. Free main-session slot ratio (freeSlots / maxMain) DESC via exact cross-product
		lhs := ka.freeSlots * kb.maxMain
		rhs := kb.freeSlots * ka.maxMain
		if lhs != rhs {
			return lhs > rhs
		}
		// 7. Deterministic 5-minute time-bucket SHA-256 hash lexicographic ASC
		if cmp := bytes.Compare(ka.slotHash[:], kb.slotHash[:]); cmp != 0 {
			return cmp < 0
		}
		return ka.accountID < kb.accountID
	}

	for start := 0; start < len(ordered); {
		prio := ordered[start].Priority
		end := start + 1
		for end < len(ordered) && ordered[end].Priority == prio {
			end++
		}
		tierSlice := ordered[start:end]

		type tierCandidate struct {
			acc            CellAccount
			isLogin        bool
			tier           string
			act            ActivitySnapshot
			maxMain        int
			totalHolds     int
			physicallyFull bool
			baseUtil       float64
			admissible     bool
			loginKey       loginSortKey
		}

		cands := make([]tierCandidate, len(tierSlice))
		nonFullAdmissibleLoginCount := 0
		idleLowUtilLoginCount := 0

		for idx := range tierSlice {
			a := &tierSlice[idx]
			var act ActivitySnapshot
			if opts.Activity != nil {
				act = opts.Activity[a.ID]
			}
			maxMain := a.EffectiveMaxMainSessions()
			if maxMain < 1 {
				maxMain = 1
			}
			totalHolds := act.TotalHolds
			if act.ActiveHolds > totalHolds {
				totalHolds = act.ActiveHolds
			}
			physFull := totalHolds >= maxMain
			login := isLoginCandidate(a)
			tier := a.EffectiveSubscriptionTier()

			cand := tierCandidate{
				acc:            *a,
				isLogin:        login,
				tier:           tier,
				act:            act,
				maxMain:        maxMain,
				totalHolds:     totalHolds,
				physicallyFull: physFull,
			}
			if login {
				admissible := true
				if opts.IsAdmissible != nil {
					admissible = opts.IsAdmissible(a)
				}
				cand.admissible = admissible
				cand.baseUtil = a.computeBaseUtilization(opts.RequestedModel, now)
				if admissible && !physFull {
					nonFullAdmissibleLoginCount++
					if act.ActiveHolds == 0 && cand.baseUtil < 25.0 {
						idleLowUtilLoginCount++
					}
				}
			} else {
				meta[a.ID] = CandidateOrderMeta{
					SubscriptionTier: tier,
					PhysicallyFull:   physFull,
				}
			}
			cands[idx] = cand
		}

		// Build 3D sort keys and metadata for all login candidates in this Priority tier.
		for i := range cands {
			c := &cands[i]
			if !c.isLogin {
				continue
			}
			selfNonFull := c.admissible && !c.physicallyFull
			selfIdleLow := selfNonFull && c.act.ActiveHolds == 0 && c.baseUtil < 25.0
			hasOtherNonFull := nonFullAdmissibleLoginCount > 1 || (nonFullAdmissibleLoginCount == 1 && !selfNonFull)
			poolHasIdleLowSibling := idleLowUtilLoginCount > 1 || (idleLowUtilLoginCount == 1 && !selfIdleLow)

			warmHonored := false
			affRank := 0
			if entry, isWarm := warmByID[c.acc.ID]; isWarm {
				if shouldHonorWarmAffinity(
					c.tier,
					intensity,
					c.physicallyFull,
					c.act.ActiveHolds,
					c.baseUtil,
					poolHasIdleLowSibling,
					hasOtherNonFull,
				) {
					warmHonored = true
					affRank = entry.Rank
				}
			}

			inFlightPenalty := float64(c.act.ActiveHolds) * holdDeltaForTier(c.tier)
			bias := tierMatchBias(intensity, c.tier)
			effectivePressure := math.Max(0.0, c.baseUtil+inFlightPenalty+bias)
			pressureBucket := int(math.Floor(effectivePressure / 5.0))

			otherUsers := c.act.Recent2hDistinctUsers
			if recentSelf2h[c.acc.ID] {
				otherUsers--
			}
			if otherUsers < 0 {
				otherUsers = 0
			}
			otherUsersIdleRank := 1
			if otherUsers == 0 {
				otherUsersIdleRank = 0
			}

			var cellEco RecentEcosystem
			var hasEco bool
			if opts.EcoLookup != nil {
				cellEco, hasEco = opts.EcoLookup(c.acc.ID)
			}

			freeSlots := c.maxMain - c.totalHolds
			if freeSlots < 0 {
				freeSlots = 0
			}

			slotHash := sha256.Sum256([]byte(fmt.Sprintf("%d:%d:%d", opts.UserID, timeBucket, c.acc.ID)))

			c.loginKey = loginSortKey{
				physicallyFull:      c.physicallyFull,
				warmAffinityHonored: warmHonored,
				affinityRank:        affRank,
				pressureBucket:      pressureBucket,
				otherUsersIdleRank:  otherUsersIdleRank,
				ecoRank:             ecosystemMatchRank(opts.ReqEco, cellEco, hasEco),
				otherDistinctUsers:  otherUsers,
				tierPrefRank:        tierPreferenceRank(intensity, c.tier),
				freeSlots:           freeSlots,
				maxMain:             c.maxMain,
				slotHash:            slotHash,
				accountID:           c.acc.ID,
			}
			meta[c.acc.ID] = CandidateOrderMeta{
				SubscriptionTier:    c.tier,
				PressureBucket:      pressureBucket,
				WarmAffinityHonored: warmHonored,
				PhysicallyFull:      c.physicallyFull,
			}
		}

		// Partition strictly by physicallyFull (open < full) across ALL candidates (env + login),
		// then within each partition apply env affinity ordering to env slots and 3D ordering to login slots.
		orderPartition := func(part []tierCandidate) []CellAccount {
			if len(part) == 0 {
				return nil
			}
			out := make([]CellAccount, len(part))
			envSlots := make([]int, 0, len(part))
			envAccs := make([]CellAccount, 0, len(part))
			loginSlots := make([]int, 0, len(part))
			loginIdx := make([]int, 0, len(part))
			for i := range part {
				out[i] = part[i].acc
				if part[i].isLogin {
					loginSlots = append(loginSlots, i)
					loginIdx = append(loginIdx, i)
				} else {
					envSlots = append(envSlots, i)
					envAccs = append(envAccs, part[i].acc)
				}
			}
			if len(envAccs) > 1 {
				reorderedEnv := orderCandidatesWithAffinity(envAccs, effectivePreferredIDs)
				for pos, slot := range envSlots {
					out[slot] = reorderedEnv[pos]
				}
			}
			if len(loginIdx) > 1 {
				sort.SliceStable(loginIdx, func(i, j int) bool {
					return compareLoginKeys(part[loginIdx[i]].loginKey, part[loginIdx[j]].loginKey)
				})
				for pos, slot := range loginSlots {
					out[slot] = part[loginIdx[pos]].acc
				}
			}
			return out
		}

		openPart := make([]tierCandidate, 0, len(cands))
		fullPart := make([]tierCandidate, 0, len(cands))
		for i := range cands {
			if cands[i].physicallyFull {
				fullPart = append(fullPart, cands[i])
			} else {
				openPart = append(openPart, cands[i])
			}
		}
		openOrdered := orderPartition(openPart)
		fullOrdered := orderPartition(fullPart)
		copy(tierSlice[:len(openOrdered)], openOrdered)
		copy(tierSlice[len(openOrdered):], fullOrdered)

		start = end
	}
	return ordered, meta
}
