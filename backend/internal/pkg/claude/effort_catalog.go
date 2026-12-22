package claude

import (
	"strings"
	"unicode"
)

var (
	effortLowMediumHigh         = []string{"low", "medium", "high"}
	effortLowMediumHighMax      = []string{"low", "medium", "high", "max"}
	effortLowMediumHighXHighMax = []string{"low", "medium", "high", "xhigh", "max"}
)

var effortFamilies = []struct {
	family string
	levels []string
}{
	{family: "claude-mythos-preview", levels: effortLowMediumHighMax},
	{family: "claude-mythos-5", levels: effortLowMediumHighXHighMax},
	{family: "claude-fable-5", levels: effortLowMediumHighXHighMax},
	{family: "claude-sonnet-4-6", levels: effortLowMediumHighMax},
	{family: "claude-sonnet-5-6", levels: effortLowMediumHighXHighMax},
	{family: "claude-sonnet-5-5", levels: effortLowMediumHighXHighMax},
	{family: "claude-sonnet-5", levels: effortLowMediumHighXHighMax},
	{family: "claude-opus-4-8", levels: effortLowMediumHighXHighMax},
	{family: "claude-opus-4-7", levels: effortLowMediumHighXHighMax},
	{family: "claude-opus-4-6", levels: effortLowMediumHighMax},
	{family: "claude-opus-4-5", levels: effortLowMediumHigh},
	{family: "claude-opus-5-6", levels: effortLowMediumHighXHighMax},
	{family: "claude-opus-5-5", levels: effortLowMediumHighXHighMax},
	{family: "claude-opus-5", levels: effortLowMediumHighXHighMax},
	{family: "claude-haiku-5-5", levels: effortLowMediumHighXHighMax},
}

// EffortLevelsForModel returns the output_config.effort values accepted by a
// Claude model, ordered from the lightest to the deepest reasoning level.
func EffortLevelsForModel(model string) []string {
	id := normalizeEffortModelID(model)
	for _, entry := range effortFamilies {
		if id == entry.family || strings.HasPrefix(id, entry.family+"-") {
			return append([]string(nil), entry.levels...)
		}
	}
	return nil
}

// Claude56ModelID returns the exact 5.6 catalog ID, or an empty string for other models.
func Claude56ModelID(model string) string {
	id := normalizeEffortModelID(model)
	switch id {
	case "claude-opus-5-6", "claude-sonnet-5-6":
		return id
	}
	return ""
}

// PreservesThinkingSignatures identifies models whose signed thinking history
// must survive request filtering and protocol conversion.
func PreservesThinkingSignatures(model string) bool {
	switch normalizeEffortModelID(model) {
	case "claude-opus-5-6", "claude-sonnet-5-6", "claude-opus-5-5", "claude-sonnet-5-5",
		"claude-haiku-5-5", "claude-fable-5-2", "claude-mythos-5-2":
		return true
	}
	return false
}

// IsOpus55 identifies the fixed Opus 5.5 ID after provider/local suffix normalization.
func IsOpus55(model string) bool {
	return normalizeEffortModelID(model) == "claude-opus-5-5"
}

// IsSonnet55 identifies the fixed Sonnet 5.5 ID after provider/local suffix normalization.
func IsSonnet55(model string) bool {
	return normalizeEffortModelID(model) == "claude-sonnet-5-5"
}

// IsSonnet5 identifies the fixed Sonnet 5 ID after provider/local suffix normalization,
// excluding Sonnet 5.5 (5-5/5.5) and future multi-digit major versions such as 50.
func IsSonnet5(model string) bool {
	return normalizeEffortModelID(model) == "claude-sonnet-5"
}

// IsHaiku55 identifies the fixed Haiku 5.5 ID after provider/local suffix normalization.
func IsHaiku55(model string) bool {
	return normalizeEffortModelID(model) == "claude-haiku-5-5"
}

// IsFable52 identifies Fable 5.2 after provider/local suffix normalization.
func IsFable52(model string) bool {
	return normalizeEffortModelID(model) == "claude-fable-5-2"
}

// IsMythos52 identifies Mythos 5.2 after provider/local suffix normalization.
func IsMythos52(model string) bool {
	return normalizeEffortModelID(model) == "claude-mythos-5-2"
}

// IsNamespaceModel reports whether model's leaf segment (after the final '/')
// targets a Claude model ID:
//   - "claude-*" (e.g. claude-sonnet-5, models/claude-sonnet-5, anthropic/claude-sonnet-5)
//   - "anthropic.claude-*" (Bedrock direct model ID)
//   - "<region>.anthropic.claude-*" (Bedrock cross-region inference profile)
//
// Non-Claude leaf models wrapped in forged or router prefixes (e.g.
// "anthropic/kimi-k3[1m]", "claude-forged/gpt-5.4[1m]", "anthropic.kimi-k3[1m]",
// "evil-claude-sonnet-5[1m]") strictly return false.
func IsNamespaceModel(model string) bool {
	leaf := strings.ToLower(strings.TrimSpace(model))
	if leaf == "" {
		return false
	}
	if slash := strings.LastIndexByte(leaf, '/'); slash >= 0 {
		leaf = strings.TrimSpace(leaf[slash+1:])
	}
	if strings.HasPrefix(leaf, "claude-") || strings.HasPrefix(leaf, "anthropic.claude-") {
		return true
	}
	if idx := strings.Index(leaf, ".anthropic.claude-"); idx > 0 {
		return isBedrockRegionPrefix(leaf[:idx])
	}
	return false
}

func isBedrockRegionPrefix(prefix string) bool {
	switch prefix {
	case "us", "eu", "apac", "jp", "au", "us-gov", "global":
		return true
	default:
		return false
	}
}

// StripLongContextSuffix removes trailing case-insensitive "[1m]" context
// selector suffixes (including repeated forms like "[1m][1m]") when model's
// leaf segment belongs to the Claude/Anthropic namespace. Non-Claude models
// are returned unchanged.
func StripLongContextSuffix(model string) string {
	trimmed := strings.TrimSpace(model)
	if !IsNamespaceModel(trimmed) {
		return model
	}
	const suffix = "[1m]"
	stripped := trimmed
	for len(stripped) > len(suffix) && strings.EqualFold(stripped[len(stripped)-len(suffix):], suffix) {
		stripped = stripped[:len(stripped)-len(suffix)]
	}
	if stripped == trimmed {
		return model
	}
	return stripped
}

// CanonicalModelID normalizes a Claude-namespace model ID into its canonical
// base model ID (stripping multi-segment prefixes, Bedrock region/provider/version
// segments, trailing [1m]/[1M], -thinking, -YYYYMMDD / @YYYYMMDD snapshots, and
// known dotted minor aliases). It performs zero family/substring guessing and
// returns "" for non-Claude models.
func CanonicalModelID(model string) string {
	if !IsNamespaceModel(model) {
		return ""
	}
	id := strings.ToLower(strings.TrimSpace(model))
	id = StripLongContextSuffix(id)
	if slash := strings.LastIndexByte(id, '/'); slash >= 0 {
		id = strings.TrimSpace(id[slash+1:])
	}
	for _, prefix := range []string{"us.", "eu.", "apac.", "jp.", "au.", "us-gov.", "global."} {
		id = strings.TrimPrefix(id, prefix)
	}
	id = strings.TrimPrefix(id, "anthropic.")
	id = stripBedrockVersionSuffix(id)
	id = strings.TrimSuffix(id, "-thinking")
	id = stripDateSnapshotSuffix(id)
	id = strings.TrimSuffix(id, "-thinking")
	// OpenRouter and Claude CLI accept dotted minor aliases for known
	// families. Normalize them after date stripping so dated dotted snapshots
	// (e.g. anthropic/claude-sonnet-5.5-20260928[1m]) resolve cleanly.
	switch id {
	case "claude-opus-4.5":
		id = "claude-opus-4-5"
	case "claude-opus-4.6":
		id = "claude-opus-4-6"
	case "claude-opus-4.7":
		id = "claude-opus-4-7"
	case "claude-opus-4.8":
		id = "claude-opus-4-8"
	case "claude-sonnet-4.5":
		id = "claude-sonnet-4-5"
	case "claude-sonnet-4.6":
		id = "claude-sonnet-4-6"
	case "claude-haiku-4.5":
		id = "claude-haiku-4-5"
	case "claude-opus-5.6":
		id = "claude-opus-5-6"
	case "claude-opus-5.5":
		id = "claude-opus-5-5"
	case "claude-sonnet-5.6":
		id = "claude-sonnet-5-6"
	case "claude-sonnet-5.5":
		id = "claude-sonnet-5-5"
	case "claude-haiku-5.5":
		id = "claude-haiku-5-5"
	case "claude-fable-5.2":
		id = "claude-fable-5-2"
	case "claude-mythos-5.2":
		id = "claude-mythos-5-2"
	case "claude-fable-5.1":
		id = "claude-fable-5-1"
	}
	if mapped, ok := ModelIDReverseOverrides[id]; ok {
		id = mapped
	}
	id = stripDateSnapshotSuffix(id)
	return id
}

func stripDateSnapshotSuffix(id string) string {
	if len(id) <= 9 {
		return id
	}
	sep := id[len(id)-9]
	if sep != '-' && sep != '@' {
		return id
	}
	for _, r := range id[len(id)-8:] {
		if !unicode.IsDigit(r) {
			return id
		}
	}
	return id[:len(id)-9]
}

func stripBedrockVersionSuffix(id string) string {
	dash := strings.LastIndexByte(id, '-')
	if dash <= 0 || dash+2 >= len(id) || id[dash+1] != 'v' {
		return id
	}
	ver := id[dash+2:]
	if colon := strings.IndexByte(ver, ':'); colon >= 0 {
		if colon == 0 || colon == len(ver)-1 || !allASCIIDigits(ver[:colon]) || !allASCIIDigits(ver[colon+1:]) {
			return id
		}
		return id[:dash]
	}
	if !allASCIIDigits(ver) {
		return id
	}
	return id[:dash]
}

func allASCIIDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func normalizeEffortModelID(model string) string {
	return CanonicalModelID(model)
}
