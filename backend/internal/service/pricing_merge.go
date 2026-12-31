package service

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/pkg/claude"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	modelpricing "github.com/Wei-Shaw/sub2api/resources/model-pricing"
)

// firstPartyLockedClaudeModels enumerates the canonical first-party Claude 5.x
// core models whose compile-time embedded rates must not be silently overwritten
// or stripped by remote pricing catalog refreshes (explicit pricing.override_file
// still takes highest precedence).
var firstPartyLockedClaudeModels = map[string]struct{}{
	"claude-sonnet-5":   {},
	"claude-sonnet-5-5": {},
	"claude-sonnet-5-6": {},
	"claude-opus-5":     {},
	"claude-opus-5-5":   {},
	"claude-opus-5-6":   {},
	"claude-haiku-5-5":  {},
	"claude-fable-5":    {},
	"claude-fable-5-1":  {},
	"claude-fable-5-2":  {},
	"claude-mythos-5-2": {},
}

// pricingDrift records a discrepancy between the compile-time embedded baseline
// and an incoming remote catalog entry.
type pricingDrift struct {
	Model         string
	Field         string
	EmbeddedValue any
	RemoteValue   any
}

// nonDestructivePositiveFields are numeric pricing/window fields that must be
// preserved from the embedded baseline when a remote entry omits them or gives
// a non-positive value.
var nonDestructivePositiveFields = []string{
	"input_cost_per_token",
	"output_cost_per_token",
	"cache_creation_input_token_cost",
	"cache_creation_input_token_cost_above_1hr",
	"cache_read_input_token_cost",
	"input_cost_per_token_priority",
	"output_cost_per_token_priority",
	"cache_creation_input_token_cost_priority",
	"cache_read_input_token_cost_priority",
	"output_cost_per_image",
	"output_cost_per_image_token",
	"input_cost_per_image_token",
	"cache_read_input_image_token_cost",
	"cache_storage_cost_per_token_per_hour",
	"max_input_tokens",
	"max_output_tokens",
}

func canonicalProtectedFirstPartyClaudeModel(key string) (string, bool) {
	lower := strings.ToLower(strings.TrimSpace(key))
	if lower == "" {
		return "", false
	}
	// Strip wrapper prefixes / [1m] / thinking-tier / Bedrock prefixes via the
	// same canonicalizer used by pricing lookup, while rejecting lookalikes
	// such as claude-sonnet-50, claude-fable-5-20, claude-fable-5-2-preview, or
	// evil-claude-sonnet-5.
	normalized := normalizeModelNameForPricing(lower)
	candidates := []string{
		normalized,
		claude.CanonicalModelID(lower),
		claude.CanonicalModelID(normalized),
	}
	for _, c := range candidates {
		if _, ok := firstPartyLockedClaudeModels[c]; ok {
			return c, true
		}
	}
	return "", false
}

func decodeRawPricingCatalog(body []byte) (map[string]json.RawMessage, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, err
	}
	return raw, nil
}

func decodeJSONObject(raw json.RawMessage) (map[string]any, bool) {
	if len(raw) == 0 {
		return nil, false
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return nil, false
	}
	return obj, true
}

func positiveFloat(obj map[string]any, key string) (float64, bool) {
	v, ok := obj[key]
	if !ok || v == nil {
		return 0, false
	}
	f, ok := v.(float64)
	if !ok || math.IsNaN(f) || math.IsInf(f, 0) || f <= 0 {
		return 0, false
	}
	return f, true
}

func floatVal(obj map[string]any, key string) (float64, bool) {
	v, ok := obj[key]
	if !ok || v == nil {
		return 0, false
	}
	f, ok := v.(float64)
	if !ok || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	return f, true
}

func numbersEqual(a, b float64) bool {
	diff := math.Abs(a - b)
	scale := math.Max(1.0, math.Max(math.Abs(a), math.Abs(b)))
	return diff <= 1e-15*scale
}

func hasExplicitLongContextFields(obj map[string]any) bool {
	for _, k := range []string{
		"long_context_input_token_threshold",
		"long_context_input_cost_multiplier",
		"long_context_output_cost_multiplier",
	} {
		if _, ok := obj[k]; ok {
			return true
		}
	}
	return false
}

func hasAnyAboveTierPrice(obj map[string]any) bool {
	for k := range obj {
		if aboveTierPricePattern.MatchString(k) {
			if _, ok := positiveFloat(obj, k); ok {
				return true
			}
		}
	}
	return false
}

func extractEmbeddedLongContextTuple(embObj map[string]any, embRaw json.RawMessage) (threshold int, inMult, outMult float64, ok bool) {
	if hasExplicitLongContextFields(embObj) {
		th, hasTh := floatVal(embObj, "long_context_input_token_threshold")
		if !hasTh || th <= 0 {
			return 0, 0, 0, false
		}
		inM, hasIn := positiveFloat(embObj, "long_context_input_cost_multiplier")
		outM, hasOut := positiveFloat(embObj, "long_context_output_cost_multiplier")
		if !hasIn {
			inM = 1.0
		}
		if !hasOut {
			outM = 1.0
		}
		if inM <= 1 && outM <= 1 {
			return 0, 0, 0, false
		}
		return int(th), inM, outM, true
	}
	inBase, _ := positiveFloat(embObj, "input_cost_per_token")
	outBase, _ := positiveFloat(embObj, "output_cost_per_token")
	tmp := &LiteLLMModelPricing{
		InputCostPerToken:  inBase,
		OutputCostPerToken: outBase,
	}
	deriveLongContextFromAboveTierFields(embRaw, tmp)
	if tmp.LongContextInputTokenThreshold <= 0 {
		return 0, 0, 0, false
	}
	return tmp.LongContextInputTokenThreshold, tmp.LongContextInputCostMultiplier, tmp.LongContextOutputCostMultiplier, true
}

func isLockedNumericField(field string) bool {
	for _, f := range nonDestructivePositiveFields {
		if field == f {
			return true
		}
	}
	if strings.HasPrefix(field, "long_context_") {
		return true
	}
	return aboveTierPricePattern.MatchString(field) || cacheTierPricePattern.MatchString(field)
}

func mergeLockedFirstPartyEntry(modelKey string, embObj map[string]any, embRaw json.RawMessage, remObj map[string]any) (json.RawMessage, []pricingDrift) {
	var drifts []pricingDrift
	keys := make([]string, 0, len(embObj))
	for k := range embObj {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if !isLockedNumericField(k) {
			continue
		}
		embVal, hasEmb := floatVal(embObj, k)
		if !hasEmb {
			continue
		}
		remRawVal, existsInRem := remObj[k]
		if !existsInRem || remRawVal == nil {
			if embVal > 0 {
				drifts = append(drifts, pricingDrift{
					Model:         modelKey,
					Field:         k,
					EmbeddedValue: embVal,
					RemoteValue:   "missing",
				})
			}
			continue
		}
		remVal, isNum := remRawVal.(float64)
		if !isNum || math.IsNaN(remVal) || math.IsInf(remVal, 0) || !numbersEqual(embVal, remVal) {
			drifts = append(drifts, pricingDrift{
				Model:         modelKey,
				Field:         k,
				EmbeddedValue: embVal,
				RemoteValue:   remRawVal,
			})
		}
	}
	return embRaw, drifts
}

func mergeNonCoreEntry(modelKey string, embObj map[string]any, embRaw json.RawMessage, remObj map[string]any) (json.RawMessage, []pricingDrift) {
	var drifts []pricingDrift
	merged := make(map[string]any, len(remObj)+len(embObj))
	for k, v := range remObj {
		merged[k] = v
	}

	// Preserve non-destructive positive fields when remote omits or zeroes them.
	for _, f := range nonDestructivePositiveFields {
		embVal, hasEmb := positiveFloat(embObj, f)
		if !hasEmb {
			continue
		}
		remVal, hasRem := positiveFloat(remObj, f)
		if hasRem {
			if !numbersEqual(embVal, remVal) && (strings.HasSuffix(f, "_priority") || strings.HasSuffix(f, "_above_1hr")) {
				drifts = append(drifts, pricingDrift{
					Model:         modelKey,
					Field:         f,
					EmbeddedValue: embVal,
					RemoteValue:   remVal,
				})
			}
			continue
		}
		merged[f] = embVal
		var rawRem any = "missing"
		if v, ok := remObj[f]; ok && v != nil {
			rawRem = v
		}
		drifts = append(drifts, pricingDrift{
			Model:         modelKey,
			Field:         f,
			EmbeddedValue: embVal,
			RemoteValue:   rawRem,
		})
	}

	// Preserve non-empty string/bool metadata missing in remote.
	for _, f := range []string{"litellm_provider", "mode", "supports_prompt_caching", "supports_service_tier"} {
		if _, exists := merged[f]; !exists {
			if v, ok := embObj[f]; ok {
				merged[f] = v
			}
		}
	}

	// Anti-lopsided-ladder guard: when remote omits both explicit long_context_*
	// and *_above_*k_tokens while embedded had a ladder:
	//   - If remote base input/output prices are unchanged, keep embedded above-tier
	//     fields verbatim.
	//   - If remote updated base input or output price, DO NOT mix old embedded
	//     absolute above-tier prices with new remote base prices; preserve the
	//     embedded multiplier tuple atomically instead.
	remHasLadder := hasExplicitLongContextFields(remObj) || hasAnyAboveTierPrice(remObj)
	embHasLadder := hasExplicitLongContextFields(embObj) || hasAnyAboveTierPrice(embObj)
	if !remHasLadder && embHasLadder {
		embIn, hasEmbIn := positiveFloat(embObj, "input_cost_per_token")
		embOut, hasEmbOut := positiveFloat(embObj, "output_cost_per_token")
		remIn, hasRemIn := positiveFloat(merged, "input_cost_per_token")
		remOut, hasRemOut := positiveFloat(merged, "output_cost_per_token")
		baseUnchanged := hasEmbIn == hasRemIn && hasEmbOut == hasRemOut &&
			(!hasEmbIn || numbersEqual(embIn, remIn)) &&
			(!hasEmbOut || numbersEqual(embOut, remOut))
		if baseUnchanged {
			for k, v := range embObj {
				if strings.HasPrefix(k, "long_context_") || aboveTierPricePattern.MatchString(k) || cacheTierPricePattern.MatchString(k) {
					if _, exists := merged[k]; !exists {
						merged[k] = v
					}
				}
			}
			drifts = append(drifts, pricingDrift{
				Model:         modelKey,
				Field:         "long_context_ladder",
				EmbeddedValue: "preserved_above_tier",
				RemoteValue:   "missing",
			})
		} else if th, inM, outM, ok := extractEmbeddedLongContextTuple(embObj, embRaw); ok {
			merged["long_context_input_token_threshold"] = th
			merged["long_context_input_cost_multiplier"] = inM
			merged["long_context_output_cost_multiplier"] = outM
			drifts = append(drifts, pricingDrift{
				Model:         modelKey,
				Field:         "long_context_ladder",
				EmbeddedValue: strconv.Itoa(th) + ":in=" + strconv.FormatFloat(inM, 'f', -1, 64) + ",out=" + strconv.FormatFloat(outM, 'f', -1, 64),
				RemoteValue:   "missing_with_changed_base",
			})
		}
	}

	out, err := json.Marshal(merged)
	if err != nil {
		return embRaw, drifts
	}
	return out, drifts
}

// mergePricingCatalogRaw merges an incoming remote catalog onto the authoritative
// embedded baseline according to PBC-T01 rules:
//   - Protected first-party Claude 5.x models (and aliases resolving to them)
//     stay locked to the embedded canonical baseline with drift records.
//   - Non-core overlapping models merge non-destructively at field level while
//     avoiding cross-version absolute long-context ladder mixing.
//   - Remote-only and embedded-only models are both retained.
func mergePricingCatalogRaw(embeddedRaw, remoteRaw map[string]json.RawMessage) (map[string]json.RawMessage, []pricingDrift) {
	merged := make(map[string]json.RawMessage, len(embeddedRaw)+len(remoteRaw))
	for k, v := range embeddedRaw {
		merged[k] = v
	}
	var drifts []pricingDrift

	remoteKeys := make([]string, 0, len(remoteRaw))
	for k := range remoteRaw {
		remoteKeys = append(remoteKeys, k)
	}
	sort.Strings(remoteKeys)

	for _, key := range remoteKeys {
		if key == "sample_spec" {
			continue
		}
		remRaw := remoteRaw[key]
		remObj, remOK := decodeJSONObject(remRaw)
		if !remOK {
			continue
		}

		if canonical, locked := canonicalProtectedFirstPartyClaudeModel(key); locked {
			if embRaw, hasEmb := embeddedRaw[canonical]; hasEmb {
				if embObj, embOK := decodeJSONObject(embRaw); embOK {
					lockedRaw, entryDrifts := mergeLockedFirstPartyEntry(key, embObj, embRaw, remObj)
					merged[key] = lockedRaw
					drifts = append(drifts, entryDrifts...)
					continue
				}
			}
		}

		if embRaw, hasEmb := embeddedRaw[key]; hasEmb {
			if embObj, embOK := decodeJSONObject(embRaw); embOK {
				mergedRaw, entryDrifts := mergeNonCoreEntry(key, embObj, embRaw, remObj)
				merged[key] = mergedRaw
				drifts = append(drifts, entryDrifts...)
				continue
			}
		}

		merged[key] = remRaw
	}

	return merged, drifts
}

func loadEmbeddedBaselineRaw() map[string]json.RawMessage {
	raw, err := decodeRawPricingCatalog(modelpricing.DefaultCatalogJSON)
	if err != nil {
		logger.LegacyPrintf("service.pricing", "[Pricing] Warning: embedded catalog decode skipped: %v", err)
		return map[string]json.RawMessage{}
	}
	return raw
}

const maxPricingDriftLogSamples = 5

func logPricingDrifts(drifts []pricingDrift) {
	if len(drifts) == 0 {
		return
	}
	distinctModels := make(map[string]struct{}, len(drifts))
	for _, d := range drifts {
		distinctModels[d.Model] = struct{}{}
	}
	sampleCount := len(drifts)
	if sampleCount > maxPricingDriftLogSamples {
		sampleCount = maxPricingDriftLogSamples
	}
	samples := make([]string, 0, sampleCount)
	for i := 0; i < sampleCount; i++ {
		d := drifts[i]
		samples = append(samples, fmt.Sprintf("%s.%s(%v->%v)", d.Model, d.Field, d.EmbeddedValue, d.RemoteValue))
	}
	sampleSummary := strings.Join(samples, ", ")
	if remaining := len(drifts) - sampleCount; remaining > 0 {
		sampleSummary += fmt.Sprintf(", ... +%d more", remaining)
	}
	logger.LegacyPrintf(
		"service.pricing",
		"[Pricing] Warning: remote catalog drift kept embedded baseline drifts=%d models=%d sample=[%s]",
		len(drifts),
		len(distinctModels),
		sampleSummary,
	)
}
