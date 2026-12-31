package cellgateway

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
)

// CapabilitySpecSHA256 pins the exact SHA-256 digest of capability_spec.json,
// byte-identical to agent-cli/internal/modelprofile/capability_spec.json.
const CapabilitySpecSHA256 = "072d97b52f850d204791f763815aea560fb920273a5ea2329e3a05dffe36f9f1"

//go:embed capability_spec.json
var capabilitySpecJSON []byte

type modelProfile struct {
	AllowedEfforts               []string `json:"allowed_efforts"`
	AllowedThinkingTypes         []string `json:"allowed_thinking_types"`
	BetweenToolsForbiddenEfforts []string `json:"between_tools_forbidden_efforts,omitempty"`
	ForbidThinkingDisplayTypes   []string `json:"forbid_thinking_display_types,omitempty"`
	ForbidAdaptiveBudget         bool     `json:"forbid_adaptive_budget"`
	AllowEnabledBudget           bool     `json:"allow_enabled_budget"`
	ForbidTemperature            bool     `json:"forbid_temperature,omitempty"`
	Classifier                   bool     `json:"classifier,omitempty"`
	MaxInputTokens               int      `json:"max_input_tokens,omitempty"`
	MaxTokens                    int      `json:"max_tokens,omitempty"`
}

type catalogLimits struct {
	MaxInputTokens int `json:"max_input_tokens,omitempty"`
	MaxTokens      int `json:"max_tokens,omitempty"`
}

type capabilitySpec struct {
	SchemaVersion            int                      `json:"schema_version"`
	CaseFold                 bool                     `json:"case_fold"`
	StripDateSuffix          bool                     `json:"strip_date_suffix"`
	StripLongContextSuffixes []string                 `json:"strip_long_context_suffixes"`
	RetiredPrefixes          []string                 `json:"retired_prefixes"`
	DisabledForbiddenEfforts []string                 `json:"disabled_forbidden_efforts"`
	ShortAliases             []string                 `json:"short_aliases"`
	ShortAliasProfile        modelProfile             `json:"short_alias_profile"`
	ShortAliasProfiles       map[string]modelProfile  `json:"short_alias_profiles,omitempty"`
	DottedAliases            map[string]string        `json:"dotted_aliases"`
	CatalogLimits            map[string]catalogLimits `json:"catalog_limits,omitempty"`
	Models                   map[string]modelProfile  `json:"models"`
}

var (
	capSpec       capabilitySpec
	shortAliasSet map[string]bool
	capSpecDigest string
)

func init() {
	sum := sha256.Sum256(capabilitySpecJSON)
	capSpecDigest = hex.EncodeToString(sum[:])
	if capSpecDigest != CapabilitySpecSHA256 {
		panic(fmt.Sprintf("capability_spec.json SHA-256 mismatch: got %s, want %s", capSpecDigest, CapabilitySpecSHA256))
	}
	if err := json.Unmarshal(capabilitySpecJSON, &capSpec); err != nil {
		panic(fmt.Sprintf("invalid capability_spec.json: %v", err))
	}
	if capSpec.SchemaVersion != 1 {
		panic(fmt.Sprintf("unsupported capability_spec.json schema_version %d", capSpec.SchemaVersion))
	}
	shortAliasSet = make(map[string]bool, len(capSpec.ShortAliases))
	for _, alias := range capSpec.ShortAliases {
		shortAliasSet[strings.ToLower(strings.TrimSpace(alias))] = true
	}
}

// CapabilitySpecDigest returns the hex SHA-256 digest of the embedded capability spec.
func CapabilitySpecDigest() string {
	return capSpecDigest
}

// CapabilitySpecBytes returns a copy of the embedded capability_spec.json bytes.
func CapabilitySpecBytes() []byte {
	return append([]byte(nil), capabilitySpecJSON...)
}

const (
	minThinkingBudgetTokens    = 1024
	maxThinkingBudgetTokens    = 128000
	maxOutputTokensCap         = 128000
	maxOutputFormatSchemaBytes = 64 << 10
)

// IsRetiredModel reports whether requestedModel targets a retired model family
// declared in capability_spec.json on ToolGateway Cell accounts.
func IsRetiredModel(requestedModel string) bool {
	base := stripLongContextSuffixes(strings.TrimSpace(requestedModel))
	id := stripExternalPrefixes(base)
	if id == "" {
		return false
	}
	for _, prefix := range capSpec.RetiredPrefixes {
		if id == prefix || strings.HasPrefix(id, prefix+"-") || strings.HasPrefix(id, prefix+".") {
			return true
		}
	}
	return false
}

// NormalizeDottedModelAlias maps known dotted model aliases from capability_spec.json
// to canonical hyphenated IDs for read-only catalog/capability checks.
func NormalizeDottedModelAlias(id string) string {
	if canonical, ok := capSpec.DottedAliases[id]; ok {
		return canonical
	}
	return id
}

// IsShortAlias reports whether id is a short alias (opus, sonnet, fable, haiku) in capability_spec.json.
func IsShortAlias(id string) bool {
	return shortAliasSet[strings.ToLower(strings.TrimSpace(id))]
}

// StripExternalPrefixes removes provider-channel prefixes (us., anthropic., models/, provider/)
// and long-context suffixes on a local copy without mutating request payloads.
func StripExternalPrefixes(raw string) string {
	return stripExternalPrefixes(raw)
}

// StripDateSuffix removes a trailing -YYYYMMDD snapshot suffix when enabled by capability_spec.json.
func StripDateSuffix(id string) string {
	return stripDateSuffix(id)
}

// NormalizeCapabilityModel normalizes a raw model identifier for read-only
// capability profile lookup without mutating forwarded request bytes.
func NormalizeCapabilityModel(model string) string {
	id := stripExternalPrefixes(stripLongContextSuffixes(strings.TrimSpace(model)))
	id = NormalizeDottedModelAlias(id)
	id = stripDateSuffix(id)
	id = NormalizeDottedModelAlias(id)
	return id
}

// CatalogTokenLimits returns the read-only context window (max_input_tokens)
// and max output token (max_tokens) metadata for model from the shared
// capability spec. Display-only legacy models (such as claude-opus-4-1) live in
// catalog_limits so executable Cell model admission stays unchanged.
func CatalogTokenLimits(model string) (maxInputTokens, maxTokens int, ok bool) {
	if IsRetiredModel(model) {
		return 0, 0, false
	}
	norm := NormalizeCapabilityModel(model)
	if norm == "" {
		return 0, 0, false
	}
	if profile, exists := capSpec.Models[norm]; exists && (profile.MaxInputTokens > 0 || profile.MaxTokens > 0) {
		return profile.MaxInputTokens, profile.MaxTokens, true
	}
	if limits, exists := capSpec.CatalogLimits[norm]; exists && (limits.MaxInputTokens > 0 || limits.MaxTokens > 0) {
		return limits.MaxInputTokens, limits.MaxTokens, true
	}
	return 0, 0, false
}

// ValidateRequest performs a strictly read-only capability and model retirement
// preflight on raw ToolGateway request JSON bytes (aligned 1:1 with the
// cross-repo SHA-256-pinned model capability specification).
//
// Invariant (ADR-0008): this function NEVER mutates body or returns modified bytes.
func ValidateRequest(body []byte, model string) error {
	var top map[string]json.RawMessage
	if len(bytes.TrimSpace(body)) > 0 {
		if err := json.Unmarshal(body, &top); err != nil || top == nil {
			return fmt.Errorf("invalid request object")
		}
	}

	rawBodyModel := ""
	if rawModelField, exists := top["model"]; exists && !isJSONNull(rawModelField) {
		var s string
		if err := json.Unmarshal(rawModelField, &s); err != nil {
			return fmt.Errorf("model must be a string")
		}
		rawBodyModel = strings.TrimSpace(s)
	}

	effectiveRawModel := strings.TrimSpace(model)
	if effectiveRawModel == "" {
		effectiveRawModel = rawBodyModel
	}
	if IsRetiredModel(effectiveRawModel) || IsRetiredModel(rawBodyModel) {
		retired := rawBodyModel
		if retired == "" {
			retired = effectiveRawModel
		}
		return fmt.Errorf("model %q is retired and no longer supported on ToolGateway; please upgrade to claude-sonnet-5-5", retired)
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return nil
	}

	normModel := NormalizeCapabilityModel(effectiveRawModel)

	effort := ""
	hasFormat := false
	if rawOutCfg, exists := top["output_config"]; exists && !isJSONNull(rawOutCfg) {
		parsedEffort, parsedHasFormat, err := parseOutputConfig(rawOutCfg)
		if err != nil {
			return err
		}
		effort = parsedEffort
		hasFormat = parsedHasFormat
	}
	if hasFormat {
		if rawTools, exists := top["tools"]; exists && requestHasWebSearchTool(rawTools) {
			return fmt.Errorf("output_config.format is not supported with web_search tools")
		}
	}

	if rawThinking, exists := top["thinking"]; exists && !isJSONNull(rawThinking) {
		var thinkingObj map[string]json.RawMessage
		if err := json.Unmarshal(rawThinking, &thinkingObj); err != nil || thinkingObj == nil {
			return fmt.Errorf("thinking must be an object")
		}
		rawType, hasType := thinkingObj["type"]
		if !hasType || isJSONNull(rawType) {
			return fmt.Errorf("thinking.type is required")
		}
		var thinkingType string
		if err := json.Unmarshal(rawType, &thinkingType); err != nil {
			return fmt.Errorf("thinking.type must be a string")
		}
		if thinkingType == "" {
			return fmt.Errorf("thinking.type is required")
		}
		if err := validateThinkingForModel(normModel, effectiveRawModel, top, thinkingObj, thinkingType, effort); err != nil {
			return err
		}
	}

	if effort != "" {
		if err := validateEffortForModel(normModel, effectiveRawModel, effort); err != nil {
			return err
		}
	}

	if rawTemp, exists := top["temperature"]; exists && !isJSONNull(rawTemp) {
		if err := validateTemperatureForModel(normModel, effectiveRawModel, rawTemp); err != nil {
			return err
		}
	}

	return nil
}

func parseOutputConfig(raw json.RawMessage) (string, bool, error) {
	var outMap map[string]json.RawMessage
	if err := json.Unmarshal(raw, &outMap); err != nil || outMap == nil {
		return "", false, fmt.Errorf("output_config must be an object")
	}
	for key := range outMap {
		switch key {
		case "effort", "format":
		default:
			return "", false, fmt.Errorf("unsupported output_config field %q", key)
		}
	}
	effortStr := ""
	if rawEffort, hasEffort := outMap["effort"]; hasEffort && !isJSONNull(rawEffort) {
		if err := json.Unmarshal(rawEffort, &effortStr); err != nil {
			return "", false, fmt.Errorf("output_config.effort must be a string")
		}
		switch effortStr {
		case "low", "medium", "high", "xhigh", "max":
		default:
			return "", false, fmt.Errorf("unsupported output_config.effort %q", effortStr)
		}
	}
	hasFormat := false
	if rawFormat, ok := outMap["format"]; ok && !isJSONNull(rawFormat) {
		if err := validateOutputFormat(rawFormat); err != nil {
			return "", false, err
		}
		hasFormat = true
	}
	return effortStr, hasFormat, nil
}

func requestHasWebSearchTool(rawTools json.RawMessage) bool {
	if isJSONNull(rawTools) {
		return false
	}
	var rawElems []json.RawMessage
	if err := json.Unmarshal(rawTools, &rawElems); err != nil {
		return false
	}
	for _, elem := range rawElems {
		var tool map[string]json.RawMessage
		if err := json.Unmarshal(elem, &tool); err != nil || tool == nil {
			continue
		}
		rawType, exists := tool["type"]
		if !exists || isJSONNull(rawType) {
			continue
		}
		var toolType string
		if err := json.Unmarshal(rawType, &toolType); err != nil {
			continue
		}
		normalized := strings.ToLower(strings.TrimSpace(toolType))
		if normalized == "web_search" || strings.HasPrefix(normalized, "web_search_") {
			return true
		}
	}
	return false
}

func validateOutputFormat(raw json.RawMessage) error {
	var formatMap map[string]json.RawMessage
	if err := json.Unmarshal(raw, &formatMap); err != nil || formatMap == nil {
		return fmt.Errorf("output_config.format must be an object")
	}
	for key := range formatMap {
		switch key {
		case "type", "schema":
		default:
			return fmt.Errorf("unsupported output_config.format field %q", key)
		}
	}
	rawType, hasType := formatMap["type"]
	if !hasType || isJSONNull(rawType) {
		return fmt.Errorf("output_config.format.type is required")
	}
	var formatType string
	if err := json.Unmarshal(rawType, &formatType); err != nil {
		return fmt.Errorf("output_config.format.type must be a string")
	}
	if formatType == "" {
		return fmt.Errorf("output_config.format.type is required")
	}
	if formatType != "json_schema" {
		return fmt.Errorf("unsupported output_config.format.type %q", formatType)
	}
	rawSchema, hasSchema := formatMap["schema"]
	if !hasSchema || isJSONNull(rawSchema) {
		return fmt.Errorf("output_config.format.schema is required")
	}
	if bytes.IndexByte(rawSchema, 0) >= 0 {
		return fmt.Errorf("output_config.format.schema contains invalid NUL byte")
	}
	dec := json.NewDecoder(bytes.NewReader(rawSchema))
	dec.UseNumber()
	var parsed any
	if err := dec.Decode(&parsed); err != nil {
		return fmt.Errorf("output_config.format.schema must be an object")
	}
	if _, ok := parsed.(map[string]any); !ok {
		return fmt.Errorf("output_config.format.schema must be an object")
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return fmt.Errorf("output_config.format.schema must be a single JSON object")
	}
	compact, err := json.Marshal(parsed)
	if err != nil {
		return fmt.Errorf("output_config.format.schema must be an object")
	}
	if len(compact) > maxOutputFormatSchemaBytes {
		return fmt.Errorf("output_config.format.schema exceeds maximum size of %d bytes", maxOutputFormatSchemaBytes)
	}
	if bytes.IndexByte(compact, 0) >= 0 {
		return fmt.Errorf("output_config.format.schema contains invalid NUL byte")
	}
	return nil
}

func isJSONNull(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null"))
}

func stripExternalPrefixes(raw string) string {
	id := strings.TrimSpace(raw)
	if capSpec.CaseFold {
		id = strings.ToLower(id)
	}
	id = stripConfiguredLongContext(id)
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

func stripLongContextSuffixes(model string) string {
	const suffix = "[1m]"
	for len(model) > len(suffix) && strings.EqualFold(model[len(model)-len(suffix):], suffix) {
		model = model[:len(model)-len(suffix)]
	}
	return model
}

func stripConfiguredLongContext(id string) string {
	for {
		changed := false
		for _, suffix := range capSpec.StripLongContextSuffixes {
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

func stripDateSuffix(id string) string {
	if !capSpec.StripDateSuffix || len(id) <= 9 || id[len(id)-9] != '-' {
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

func resolveModelProfile(normModel string) (modelProfile, bool) {
	if profile, ok := capSpec.Models[normModel]; ok {
		return profile, true
	}
	if profile, ok := capSpec.ShortAliasProfiles[normModel]; ok {
		return profile, true
	}
	if shortAliasSet[normModel] || normModel == "" || !strings.HasPrefix(normModel, "claude-") {
		return capSpec.ShortAliasProfile, true
	}
	return modelProfile{}, false
}

func validateThinkingForModel(normModel, rawModel string, top, thinking map[string]json.RawMessage, thinkingType, effort string) error {
	switch thinkingType {
	case "adaptive", "between_tools", "disabled", "enabled":
	default:
		return fmt.Errorf("unsupported thinking.type %q", thinkingType)
	}

	for key := range thinking {
		switch key {
		case "type", "display":
		case "budget_tokens":
			if thinkingType != "enabled" {
				return fmt.Errorf("unsupported thinking field %q", key)
			}
		default:
			return fmt.Errorf("unsupported thinking field %q", key)
		}
	}

	hasDisplay := false
	if rawDisplay, exists := thinking["display"]; exists && !isJSONNull(rawDisplay) {
		var disp string
		if err := json.Unmarshal(rawDisplay, &disp); err != nil {
			return fmt.Errorf("thinking.display must be a string")
		}
		switch disp {
		case "summarized", "omitted", "updates":
			hasDisplay = true
		default:
			return fmt.Errorf("unsupported thinking.display %q", disp)
		}
	}

	profile, ok := resolveModelProfile(normModel)
	if !ok {
		return fmt.Errorf("thinking.type=%q is not supported on unlisted model %q", thinkingType, rawModel)
	}
	if !slices.Contains(profile.AllowedThinkingTypes, thinkingType) {
		return fmt.Errorf("thinking.type=%q is not supported on model %q", thinkingType, rawModel)
	}

	switch thinkingType {
	case "adaptive":
		if profile.ForbidAdaptiveBudget {
			if rawBudget, exists := thinking["budget_tokens"]; exists && !isJSONNull(rawBudget) {
				return fmt.Errorf("thinking.budget_tokens is not supported with thinking.type=\"adaptive\" on model %q", rawModel)
			}
		}
	case "between_tools":
		if effort != "" && slices.Contains(profile.BetweenToolsForbiddenEfforts, effort) {
			return fmt.Errorf("thinking.type=\"between_tools\" cannot be combined with output_config.effort=%q on model %q", effort, rawModel)
		}
	case "disabled":
		if effort != "" && slices.Contains(capSpec.DisabledForbiddenEfforts, effort) {
			return fmt.Errorf("thinking.type=\"disabled\" cannot be combined with output_config.effort=%q on model %q", effort, rawModel)
		}
	case "enabled":
		if !profile.AllowEnabledBudget {
			return fmt.Errorf("thinking.type=\"enabled\" is not supported on model %q", rawModel)
		}
		rawBudget, hasBudget := thinking["budget_tokens"]
		if !hasBudget || isJSONNull(rawBudget) {
			return fmt.Errorf("thinking.budget_tokens is required when thinking.type=\"enabled\"")
		}
		var budget int
		if err := json.Unmarshal(rawBudget, &budget); err != nil {
			return fmt.Errorf("thinking.budget_tokens must be an integer")
		}
		if budget < minThinkingBudgetTokens || budget > maxThinkingBudgetTokens {
			return fmt.Errorf("thinking.budget_tokens=%d is outside the supported range %d..%d", budget, minThinkingBudgetTokens, maxThinkingBudgetTokens)
		}
		rawMaxTok, hasMaxTok := top["max_tokens"]
		if !hasMaxTok || isJSONNull(rawMaxTok) {
			return fmt.Errorf("max_tokens is required when thinking.type=\"enabled\"")
		}
		var maxTokens int
		if err := json.Unmarshal(rawMaxTok, &maxTokens); err != nil {
			return fmt.Errorf("max_tokens must be an integer")
		}
		if maxTokens < 1 || maxTokens > maxOutputTokensCap {
			return fmt.Errorf("max_tokens=%d is outside the supported range 1..%d", maxTokens, maxOutputTokensCap)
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

func validateEffortForModel(normModel, rawModel, effort string) error {
	profile, ok := resolveModelProfile(normModel)
	if !ok {
		return fmt.Errorf("output_config.effort is not supported on unlisted model %q", rawModel)
	}
	if !slices.Contains(profile.AllowedEfforts, effort) {
		return fmt.Errorf("output_config.effort=%q is not supported on model %q", effort, rawModel)
	}
	return nil
}

func validateTemperatureForModel(normModel, rawModel string, rawTemp json.RawMessage) error {
	var temp float64
	if err := json.Unmarshal(rawTemp, &temp); err != nil {
		return fmt.Errorf("temperature must be a number")
	}
	profile, ok := resolveModelProfile(normModel)
	if !ok {
		return fmt.Errorf("temperature is not supported on unlisted model %q", rawModel)
	}
	if profile.ForbidTemperature {
		return fmt.Errorf("temperature is not supported on model %q", rawModel)
	}
	return nil
}
