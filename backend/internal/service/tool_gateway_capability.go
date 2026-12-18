package service

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"unicode"

	"github.com/Wei-Shaw/sub2api/internal/pkg/claude"
	"github.com/tidwall/gjson"
)

// ValidateToolGatewayRequest performs a strictly read-only capability and model
// retirement preflight on raw ToolGateway request JSON bytes (aligned 1:1 with
// Claude Code CLI 2.1.352 E-02 capability matrix and RSH-T09 C1/C4).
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
		if err := validateToolGatewayThinkingForModel(normModel, effectiveRawModel, thinking, thinkingType, effort); err != nil {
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

func normalizeToolGatewayCapabilityModel(model string) string {
	base := normalizeClaudeCodeLongContextModel(strings.TrimSpace(model))
	id := strings.ToLower(strings.TrimSpace(base))
	id = strings.TrimPrefix(id, "models/")
	if slash := strings.IndexByte(id, '/'); slash >= 0 {
		id = strings.TrimPrefix(strings.TrimSpace(id[slash+1:]), "models/")
	}
	for _, prefix := range []string{"us.", "eu.", "apac.", "jp.", "au.", "us-gov.", "global."} {
		id = strings.TrimPrefix(id, prefix)
	}
	id = strings.TrimPrefix(id, "anthropic.")
	id = strings.TrimSuffix(id, "-thinking")
	id = normalizeToolGatewayDottedModelAlias(id)
	switch id {
	case "claude-opus-4.7":
		id = "claude-opus-4-7"
	case "claude-opus-4.6":
		id = "claude-opus-4-6"
	case "claude-opus-4.5":
		id = "claude-opus-4-5"
	case "claude-sonnet-4.5":
		id = "claude-sonnet-4-5"
	case "claude-haiku-4.5":
		id = "claude-haiku-4-5"
	case "claude-mythos-5.2":
		id = "claude-mythos-5-2"
	}
	if mapped, ok := claude.ModelIDReverseOverrides[id]; ok {
		id = mapped
	}
	if len(id) >= 9 && id[len(id)-9] == '-' {
		digits := true
		for _, r := range id[len(id)-8:] {
			if !unicode.IsDigit(r) {
				digits = false
				break
			}
		}
		if digits {
			id = id[:len(id)-9]
		}
	}
	return id
}

func matchesModelFamily(id, family string) bool {
	return id == family || strings.HasPrefix(id, family+"-")
}

func hasNonNullSubfield(obj gjson.Result, field string) bool {
	v := obj.Get(field)
	return v.Exists() && v.Type != gjson.Null
}

func validateToolGatewayThinkingForModel(normModel, rawModel string, thinking gjson.Result, thinkingType, effort string) error {
	switch thinkingType {
	case "adaptive", "between_tools", "disabled", "enabled":
	default:
		return fmt.Errorf("unsupported thinking.type %q", thinkingType)
	}

	// 1. Always-on adaptive-only 5.5 / Fable 5.x / Mythos 5.x families (E-02):
	// thinking cannot be disabled, budget-enabled, or set to between_tools.
	if matchesModelFamily(normModel, "claude-opus-5-5") ||
		matchesModelFamily(normModel, "claude-haiku-5-5") ||
		matchesModelFamily(normModel, "claude-fable-5") ||
		matchesModelFamily(normModel, "claude-mythos-5") {
		if thinkingType != "adaptive" {
			return fmt.Errorf("thinking.type=%q is not supported on model %q; only thinking.type=\"adaptive\" is supported", thinkingType, rawModel)
		}
		if hasNonNullSubfield(thinking, "budget_tokens") {
			return fmt.Errorf("thinking.budget_tokens is not supported with thinking.type=\"adaptive\" on model %q", rawModel)
		}
		return nil
	}

	// 2. claude-sonnet-5-5 (E-02): supports "adaptive" and "between_tools" (effort <= high only);
	// rejects "disabled" and "enabled".
	if matchesModelFamily(normModel, "claude-sonnet-5-5") {
		switch thinkingType {
		case "adaptive":
			if hasNonNullSubfield(thinking, "budget_tokens") {
				return fmt.Errorf("thinking.budget_tokens is not supported with thinking.type=\"adaptive\" on model %q", rawModel)
			}
			return nil
		case "between_tools":
			if effort == "xhigh" || effort == "max" {
				return fmt.Errorf("thinking.type=\"between_tools\" cannot be combined with output_config.effort=%q on model %q", effort, rawModel)
			}
			if hasNonNullSubfield(thinking, "display") || hasNonNullSubfield(thinking, "budget_tokens") || hasNonNullSubfield(thinking, "block_binding") {
				return fmt.Errorf("thinking.type=\"between_tools\" does not accept display, budget_tokens, or block_binding")
			}
			return nil
		default:
			return fmt.Errorf("thinking.type=%q is not supported on model %q", thinkingType, rawModel)
		}
	}

	// 3. Adaptive + disabled (at effort <= high) families without legacy budget_tokens "enabled":
	// claude-opus-5, claude-opus-4-8, claude-opus-4-7, claude-sonnet-5.
	if matchesModelFamily(normModel, "claude-opus-5") ||
		matchesModelFamily(normModel, "claude-opus-4-8") ||
		matchesModelFamily(normModel, "claude-opus-4-7") ||
		matchesModelFamily(normModel, "claude-sonnet-5") {
		switch thinkingType {
		case "adaptive":
			if hasNonNullSubfield(thinking, "budget_tokens") {
				return fmt.Errorf("thinking.budget_tokens is not supported with thinking.type=\"adaptive\" on model %q", rawModel)
			}
			return nil
		case "disabled":
			if effort == "xhigh" || effort == "max" {
				return fmt.Errorf("thinking.type=\"disabled\" cannot be combined with output_config.effort=%q on model %q", effort, rawModel)
			}
			return nil
		default:
			return fmt.Errorf("thinking.type=%q is not supported on model %q", thinkingType, rawModel)
		}
	}

	// 4. claude-opus-4-6 / claude-mythos-preview: adaptive, enabled, or disabled (not with effort=max/xhigh).
	if matchesModelFamily(normModel, "claude-opus-4-6") || matchesModelFamily(normModel, "claude-mythos-preview") {
		if thinkingType == "between_tools" {
			return fmt.Errorf("thinking.type=\"between_tools\" is only supported on claude-sonnet-5-5")
		}
		if thinkingType == "disabled" && (effort == "max" || effort == "xhigh") {
			return fmt.Errorf("thinking.type=\"disabled\" cannot be combined with output_config.effort=%q on model %q", effort, rawModel)
		}
		return nil
	}

	// 5. 4.5 and older Claude families: no adaptive or between_tools.
	if strings.HasPrefix(normModel, "claude-") {
		if thinkingType == "adaptive" || thinkingType == "between_tools" {
			return fmt.Errorf("thinking.type=%q is not supported on model %q", thinkingType, rawModel)
		}
		return nil
	}

	// 6. Custom non-Claude aliases in env mode: between_tools remains Sonnet 5.5 exclusive.
	if thinkingType == "between_tools" {
		return fmt.Errorf("thinking.type=\"between_tools\" is only supported on claude-sonnet-5-5")
	}
	return nil
}

func validateToolGatewayEffortForModel(normModel, rawModel, effort string) error {
	allowed := claude.EffortLevelsForModel(normModel)
	if len(allowed) > 0 {
		if !slices.Contains(allowed, effort) {
			return fmt.Errorf("output_config.effort=%q is not supported on model %q", effort, rawModel)
		}
		return nil
	}
	if strings.HasPrefix(normModel, "claude-") {
		return fmt.Errorf("output_config.effort is not supported on model %q", rawModel)
	}
	return nil
}
