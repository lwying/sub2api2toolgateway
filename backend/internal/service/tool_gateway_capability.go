package service

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/tidwall/gjson"
)

// toolGatewayCapabilitySpecSHA256 pins the exact SHA-256 digest of
// tool_gateway_capability_spec.json, which is byte-identical to
// agent-cli/internal/modelprofile/capability_spec.json.
const toolGatewayCapabilitySpecSHA256 = "e36759a4f6cafdbe31bd221e2683590e1a7449f60a617d794b101f1588d967c9"

//go:embed tool_gateway_capability_spec.json
var toolGatewayCapabilitySpecJSON []byte

type toolGatewayModelProfile struct {
	AllowedEfforts               []string `json:"allowed_efforts"`
	AllowedThinkingTypes         []string `json:"allowed_thinking_types"`
	BetweenToolsForbiddenEfforts []string `json:"between_tools_forbidden_efforts,omitempty"`
	ForbidThinkingDisplayTypes   []string `json:"forbid_thinking_display_types,omitempty"`
	ForbidAdaptiveBudget         bool     `json:"forbid_adaptive_budget"`
	AllowEnabledBudget           bool     `json:"allow_enabled_budget"`
	Classifier                   bool     `json:"classifier,omitempty"`
}

type toolGatewayCapabilitySpec struct {
	SchemaVersion            int                                `json:"schema_version"`
	CaseFold                 bool                               `json:"case_fold"`
	StripDateSuffix          bool                               `json:"strip_date_suffix"`
	StripLongContextSuffixes []string                           `json:"strip_long_context_suffixes"`
	RetiredPrefixes          []string                           `json:"retired_prefixes"`
	DisabledForbiddenEfforts []string                           `json:"disabled_forbidden_efforts"`
	ShortAliases             []string                           `json:"short_aliases"`
	ShortAliasProfile        toolGatewayModelProfile            `json:"short_alias_profile"`
	DottedAliases            map[string]string                  `json:"dotted_aliases"`
	Models                   map[string]toolGatewayModelProfile `json:"models"`
}

var (
	toolGatewayCapSpec       toolGatewayCapabilitySpec
	toolGatewayShortAliasSet map[string]bool
	toolGatewayCapSpecDigest string
)

func init() {
	sum := sha256.Sum256(toolGatewayCapabilitySpecJSON)
	toolGatewayCapSpecDigest = hex.EncodeToString(sum[:])
	if toolGatewayCapSpecDigest != toolGatewayCapabilitySpecSHA256 {
		panic(fmt.Sprintf("tool_gateway_capability_spec.json SHA-256 mismatch: got %s, want %s", toolGatewayCapSpecDigest, toolGatewayCapabilitySpecSHA256))
	}
	if err := json.Unmarshal(toolGatewayCapabilitySpecJSON, &toolGatewayCapSpec); err != nil {
		panic(fmt.Sprintf("invalid tool_gateway_capability_spec.json: %v", err))
	}
	if toolGatewayCapSpec.SchemaVersion != 1 {
		panic(fmt.Sprintf("unsupported tool_gateway_capability_spec.json schema_version %d", toolGatewayCapSpec.SchemaVersion))
	}
	toolGatewayShortAliasSet = make(map[string]bool, len(toolGatewayCapSpec.ShortAliases))
	for _, alias := range toolGatewayCapSpec.ShortAliases {
		toolGatewayShortAliasSet[strings.ToLower(strings.TrimSpace(alias))] = true
	}
}

// ValidateToolGatewayRequest performs a strictly read-only capability and model
// retirement preflight on raw ToolGateway request JSON bytes (aligned 1:1 with
// the cross-repo SHA-256-pinned model capability specification).
//
// Invariant (ADR-0008): this function NEVER mutates body or returns modified
// bytes; all normalizations operate on local string copies only.
func ValidateToolGatewayRequest(body []byte, model string) error {
	rawBodyModel := ""
	if len(body) > 0 {
		m := gjson.GetBytes(body, "model")
		if m.Exists() && m.Type != gjson.Null {
			if m.Type != gjson.String {
				return fmt.Errorf("model must be a string")
			}
			rawBodyModel = strings.TrimSpace(m.String())
		}
	}
	effectiveRawModel := strings.TrimSpace(model)
	if effectiveRawModel == "" {
		effectiveRawModel = rawBodyModel
	}
	if IsRetiredToolGatewayModel(effectiveRawModel) || IsRetiredToolGatewayModel(rawBodyModel) {
		retired := rawBodyModel
		if retired == "" {
			retired = effectiveRawModel
		}
		return fmt.Errorf("model %q is retired and no longer supported on ToolGateway; please upgrade to claude-sonnet-5-5", retired)
	}
	if effectiveRawModel == "" || len(body) == 0 {
		return nil
	}

	normModel := normalizeToolGatewayCapabilityModel(effectiveRawModel)

	effort := ""
	effortRes := gjson.GetBytes(body, "output_config.effort")
	if effortRes.Exists() && effortRes.Type != gjson.Null {
		if effortRes.Type != gjson.String {
			return fmt.Errorf("output_config.effort must be a string")
		}
		effort = strings.ToLower(strings.TrimSpace(effortRes.String()))
		if effort != "" {
			switch effort {
			case "low", "medium", "high", "xhigh", "max":
			default:
				return fmt.Errorf("unsupported output_config.effort %q", effortRes.String())
			}
		}
	}

	thinking := gjson.GetBytes(body, "thinking")
	if thinking.Exists() && thinking.Type != gjson.Null {
		if !thinking.IsObject() {
			return fmt.Errorf("thinking must be an object")
		}
		typeRes := thinking.Get("type")
		if !typeRes.Exists() || typeRes.Type != gjson.String {
			return fmt.Errorf("thinking.type must be a string")
		}
		thinkingType := strings.ToLower(strings.TrimSpace(typeRes.String()))
		if err := validateToolGatewayThinkingForModel(normModel, effectiveRawModel, body, thinking, thinkingType, effort); err != nil {
			return err
		}
	}

	if effort != "" {
		if err := validateToolGatewayEffortForModel(normModel, effectiveRawModel, effort); err != nil {
			return err
		}
	}

	return nil
}

// ValidateToolGatewayAccountRequest runs read-only capability and retirement
// checks for both the public requested model and any account-level mapped target.
func ValidateToolGatewayAccountRequest(account *Account, body []byte, model string) error {
	if err := ValidateToolGatewayRequest(body, model); err != nil {
		return err
	}
	if account == nil || !account.IsToolGateway() {
		return nil
	}
	trimmed := strings.TrimSpace(model)
	if trimmed == "" {
		return nil
	}
	mapped, matched := account.ResolveMappedModel(trimmed)
	mapped = strings.TrimSpace(mapped)
	if !matched || mapped == "" {
		return nil
	}
	if IsRetiredToolGatewayModel(mapped) {
		return fmt.Errorf("model %q maps to retired %q which is no longer supported on ToolGateway", trimmed, mapped)
	}
	if !strings.EqualFold(mapped, trimmed) {
		return ValidateToolGatewayRequest(body, mapped)
	}
	return nil
}

// IsToolGatewayTargetGroup reports whether key's group can route /v1/messages/*
// subpaths to at least one ToolGateway Cell (either a dedicated Cell group or
// a group containing schedulable ToolGateway accounts).
func (s *GatewayService) IsToolGatewayTargetGroup(ctx context.Context, key *APIKey, sessionID, reqModel string) bool {
	if s == nil || key == nil {
		return false
	}
	if s.cellPins != nil && key.GroupID != nil {
		if dedicated, err := s.HasCellGroup(ctx, key.GroupID, sessionID); err == nil && dedicated {
			return true
		}
	}
	accounts := s.listToolGatewayCandidateAccountsForPrecheck(ctx, key, reqModel)
	for i := range accounts {
		if accounts[i].IsToolGateway() {
			return true
		}
	}
	return false
}

// ValidateToolGatewayPreSelection runs read-only C1/C4 validation after client
// auth and before acquiring any user/account concurrency slot or CellRoute hold
// whenever the target group exclusively routes to ToolGateway accounts.
func (s *GatewayService) ValidateToolGatewayPreSelection(ctx context.Context, key *APIKey, sessionID string, cellBody []byte, reqModel string) error {
	if s == nil || key == nil {
		return nil
	}
	isDedicatedCellGroup := false
	if s.cellPins != nil && key.GroupID != nil {
		dedicated, err := s.HasCellGroup(ctx, key.GroupID, sessionID)
		if err == nil && dedicated {
			isDedicatedCellGroup = true
		}
	}

	accounts := s.listToolGatewayCandidateAccountsForPrecheck(ctx, key, reqModel)
	isPureToolGatewayGroup := isDedicatedCellGroup
	if !isPureToolGatewayGroup && len(accounts) > 0 {
		allTG := true
		for i := range accounts {
			if !accounts[i].IsToolGateway() {
				allTG = false
				break
			}
		}
		isPureToolGatewayGroup = allTG
	}
	if !isPureToolGatewayGroup {
		return nil
	}

	if err := ValidateToolGatewayRequest(cellBody, reqModel); err != nil {
		return err
	}

	trimmedModel := strings.TrimSpace(reqModel)
	if trimmedModel == "" || len(accounts) == 0 {
		return nil
	}

	sawMappedRetired := false
	sawNonRetiredSupport := false
	for i := range accounts {
		acc := &accounts[i]
		if !acc.IsToolGateway() {
			continue
		}
		mapped, matched := acc.ResolveMappedModel(trimmedModel)
		if matched && IsRetiredToolGatewayModel(mapped) {
			sawMappedRetired = true
			continue
		}
		if acc.IsModelSupported(trimmedModel) {
			sawNonRetiredSupport = true
			if matched && strings.TrimSpace(mapped) != "" && !strings.EqualFold(strings.TrimSpace(mapped), trimmedModel) {
				if err := ValidateToolGatewayRequest(cellBody, mapped); err != nil {
					return err
				}
			}
		}
	}
	if sawMappedRetired && !sawNonRetiredSupport {
		return fmt.Errorf("model %q maps to retired claude-sonnet-4-6 and is no longer supported on ToolGateway", trimmedModel)
	}
	return nil
}

func (s *GatewayService) listToolGatewayCandidateAccountsForPrecheck(ctx context.Context, key *APIKey, reqModel string) []Account {
	if s == nil || key == nil {
		return nil
	}
	if s.accountRepo != nil {
		if accounts, err := s.listModelCatalogAccounts(ctx, key.GroupID); err == nil && len(accounts) > 0 {
			out := make([]Account, 0, len(accounts))
			for i := range accounts {
				if accounts[i].Platform == PlatformAnthropic {
					out = append(out, accounts[i])
				}
			}
			if len(out) > 0 {
				return out
			}
		}
	}
	if s.schedulerSnapshot == nil && s.accountRepo == nil {
		return nil
	}
	resolvedCtx, platform, forced, err := s.resolvePlatform(ctx, key.GroupID, key.Group, reqModel)
	if err != nil || platform != PlatformAnthropic {
		return nil
	}
	accounts, _, err := s.listSchedulableAccounts(resolvedCtx, key.GroupID, platform, forced)
	if err != nil {
		return nil
	}
	return accounts
}

// stripToolGatewayExternalPrefixes removes provider-channel prefixes (us.,
// anthropic., models/, provider/) before consulting the cross-repo JSON spec.
func stripToolGatewayExternalPrefixes(raw string) string {
	id := strings.TrimSpace(raw)
	if toolGatewayCapSpec.CaseFold {
		id = strings.ToLower(id)
	}
	id = stripToolGatewayLongContext(id)
	id = strings.TrimPrefix(id, "models/")
	if slash := strings.IndexByte(id, '/'); slash >= 0 {
		id = strings.TrimPrefix(strings.TrimSpace(id[slash+1:]), "models/")
	}
	for _, prefix := range []string{"us.", "eu.", "apac.", "jp.", "au.", "us-gov.", "global."} {
		id = strings.TrimPrefix(id, prefix)
	}
	id = strings.TrimPrefix(id, "anthropic.")
	return strings.TrimSpace(id)
}

func stripToolGatewayLongContext(id string) string {
	for {
		changed := false
		for _, suffix := range toolGatewayCapSpec.StripLongContextSuffixes {
			if suffix == "" {
				continue
			}
			if strings.HasSuffix(id, suffix) {
				id = strings.TrimSpace(strings.TrimSuffix(id, suffix))
				changed = true
			}
		}
		if !changed {
			return id
		}
	}
}

func stripToolGatewayDateSuffix(id string) string {
	if !toolGatewayCapSpec.StripDateSuffix || len(id) <= 9 || id[len(id)-9] != '-' {
		return id
	}
	suffix := id[len(id)-8:]
	for i := 0; i < len(suffix); i++ {
		if suffix[i] < '0' || suffix[i] > '9' {
			return id
		}
	}
	return id[:len(id)-9]
}

func normalizeToolGatewayCapabilityModel(model string) string {
	id := stripToolGatewayExternalPrefixes(normalizeClaudeCodeLongContextModel(strings.TrimSpace(model)))
	id = normalizeToolGatewayDottedModelAlias(id)
	id = stripToolGatewayDateSuffix(id)
	id = normalizeToolGatewayDottedModelAlias(id)
	return id
}

func resolveToolGatewayModelProfile(normModel string) (toolGatewayModelProfile, bool) {
	if profile, ok := toolGatewayCapSpec.Models[normModel]; ok {
		return profile, true
	}
	if toolGatewayShortAliasSet[normModel] || normModel == "" || !strings.HasPrefix(normModel, "claude-") {
		return toolGatewayCapSpec.ShortAliasProfile, true
	}
	// Unlisted claude-* models fail closed for both effort and thinking.
	return toolGatewayModelProfile{}, false
}

const (
	toolGatewayMinThinkingBudgetTokens = 1024
	toolGatewayMaxThinkingBudgetTokens = 128000
	toolGatewayMaxOutputTokensCap      = 128000
)

func validateToolGatewayThinkingForModel(normModel, rawModel string, body []byte, thinking gjson.Result, thinkingType, effort string) error {
	switch thinkingType {
	case "adaptive", "between_tools", "disabled", "enabled":
	default:
		return fmt.Errorf("unsupported thinking.type %q", thinkingType)
	}

	var badField string
	thinking.ForEach(func(key, _ gjson.Result) bool {
		switch key.String() {
		case "type", "display":
			return true
		case "budget_tokens":
			if thinkingType != "enabled" {
				badField = key.String()
				return false
			}
			return true
		default:
			badField = key.String()
			return false
		}
	})
	if badField != "" {
		return fmt.Errorf("unsupported thinking field %q", badField)
	}

	hasDisplay := false
	if displayRes := thinking.Get("display"); displayRes.Exists() && displayRes.Type != gjson.Null {
		if displayRes.Type != gjson.String {
			return fmt.Errorf("thinking.display must be a string")
		}
		switch displayRes.String() {
		case "summarized", "omitted", "updates":
			hasDisplay = true
		default:
			return fmt.Errorf("unsupported thinking.display %q", displayRes.String())
		}
	}

	profile, ok := resolveToolGatewayModelProfile(normModel)
	if !ok {
		return fmt.Errorf("thinking.type=%q is not supported on unlisted model %q", thinkingType, rawModel)
	}
	if !slices.Contains(profile.AllowedThinkingTypes, thinkingType) {
		return fmt.Errorf("thinking.type=%q is not supported on model %q", thinkingType, rawModel)
	}

	switch thinkingType {
	case "adaptive":
		if profile.ForbidAdaptiveBudget {
			if budgetRes := thinking.Get("budget_tokens"); budgetRes.Exists() && budgetRes.Type != gjson.Null {
				return fmt.Errorf("thinking.budget_tokens is not supported with thinking.type=\"adaptive\" on model %q", rawModel)
			}
		}
	case "between_tools":
		if effort != "" && slices.Contains(profile.BetweenToolsForbiddenEfforts, effort) {
			return fmt.Errorf("thinking.type=\"between_tools\" cannot be combined with output_config.effort=%q on model %q", effort, rawModel)
		}
	case "disabled":
		if effort != "" && slices.Contains(toolGatewayCapSpec.DisabledForbiddenEfforts, effort) {
			return fmt.Errorf("thinking.type=\"disabled\" cannot be combined with output_config.effort=%q on model %q", effort, rawModel)
		}
	case "enabled":
		if !profile.AllowEnabledBudget {
			return fmt.Errorf("thinking.type=\"enabled\" is not supported on model %q", rawModel)
		}
		budgetRes := thinking.Get("budget_tokens")
		if !budgetRes.Exists() || budgetRes.Type == gjson.Null {
			return fmt.Errorf("thinking.budget_tokens is required when thinking.type=\"enabled\"")
		}
		var budget int
		if err := json.Unmarshal([]byte(budgetRes.Raw), &budget); err != nil {
			return fmt.Errorf("thinking.budget_tokens must be an integer")
		}
		if budget < toolGatewayMinThinkingBudgetTokens || budget > toolGatewayMaxThinkingBudgetTokens {
			return fmt.Errorf("thinking.budget_tokens=%d is outside the supported range %d..%d", budget, toolGatewayMinThinkingBudgetTokens, toolGatewayMaxThinkingBudgetTokens)
		}
		maxTokRes := gjson.GetBytes(body, "max_tokens")
		if !maxTokRes.Exists() || maxTokRes.Type == gjson.Null {
			return fmt.Errorf("max_tokens is required when thinking.type=\"enabled\"")
		}
		var maxTokens int
		if err := json.Unmarshal([]byte(maxTokRes.Raw), &maxTokens); err != nil {
			return fmt.Errorf("max_tokens must be an integer")
		}
		if maxTokens < 1 || maxTokens > toolGatewayMaxOutputTokensCap {
			return fmt.Errorf("max_tokens=%d is outside the supported range 1..%d", maxTokens, toolGatewayMaxOutputTokensCap)
		}
		if budget >= maxTokens {
			return fmt.Errorf("thinking.budget_tokens=%d must be less than max_tokens=%d", budget, maxTokens)
		}
	}

	if hasDisplay && slices.Contains(profile.ForbidThinkingDisplayTypes, thinkingType) {
		return fmt.Errorf("thinking.type=%q does not accept display on model %q", thinkingType, rawModel)
	}
	return nil
}

func validateToolGatewayEffortForModel(normModel, rawModel, effort string) error {
	profile, ok := resolveToolGatewayModelProfile(normModel)
	if !ok {
		return fmt.Errorf("output_config.effort is not supported on unlisted model %q", rawModel)
	}
	if !slices.Contains(profile.AllowedEfforts, effort) {
		return fmt.Errorf("output_config.effort=%q is not supported on model %q", effort, rawModel)
	}
	return nil
}
