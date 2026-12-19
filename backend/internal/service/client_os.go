package service

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
)

const (
	ClientOSWindows = "windows"
	ClientOSMacOS   = "macos"
	ClientOSLinux   = "linux"
)

// ErrClientOSNotAllowed is returned when a request's detected operating system
// is not permitted by the target group's AllowedClientOS allowlist.
var ErrClientOSNotAllowed = errors.New("Your operating system is not permitted for this group") //nolint:staticcheck // user-facing Anthropic permission_error message

const (
	maxClientOSBodyHeadInspectBytes = 64 * 1024
	maxClientOSBodyTailInspectBytes = 16 * 1024
)

// NormalizeAllowedClientOS validates, normalizes (trim + lowercase), deduplicates,
// and sorts a group's client OS allowlist. Empty or nil input returns an empty
// non-nil slice meaning unrestricted.
func NormalizeAllowedClientOS(values []string) ([]string, error) {
	if len(values) == 0 {
		return []string{}, nil
	}
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, raw := range values {
		v := strings.ToLower(strings.TrimSpace(raw))
		switch v {
		case ClientOSWindows, ClientOSMacOS, ClientOSLinux:
			if _, exists := seen[v]; !exists {
				seen[v] = struct{}{}
				out = append(out, v)
			}
		default:
			return nil, fmt.Errorf("invalid client OS %q: allowed values are linux, macos, windows", raw)
		}
	}
	slices.Sort(out)
	return out, nil
}

// HasClientOSRestriction reports whether the group restricts client operating systems.
func (g *Group) HasClientOSRestriction() bool {
	return g != nil && len(g.AllowedClientOS) > 0
}

// AllowsClientOS reports whether the given canonical client OS is permitted by this group.
// When AllowedClientOS is empty, all clients (including unknown OS) are permitted.
// When AllowedClientOS is non-empty, unknown/empty OS is rejected fail-closed.
func (g *Group) AllowsClientOS(clientOS string) bool {
	if g == nil || len(g.AllowedClientOS) == 0 {
		return true
	}
	normalized := strings.ToLower(strings.TrimSpace(clientOS))
	if normalized == "" {
		return false
	}
	for _, allowed := range g.AllowedClientOS {
		if strings.EqualFold(allowed, normalized) {
			return true
		}
	}
	return false
}

// WithClientOS attaches the detected canonical client OS to ctx.
func WithClientOS(ctx context.Context, clientOS string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, ctxkey.ClientOS, clientOS)
}

// ClientOSFromContext retrieves the detected canonical client OS from ctx.
func ClientOSFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	v, ok := ctx.Value(ctxkey.ClientOS).(string)
	return v, ok
}

// DetectClientOS detects the canonical client operating system using the
// locked precedence:
//  1. X-Stainless-OS header (fail-closed if present with an unrecognized or conflicting value)
//  2. User-Agent header (excluding mobile iOS/iPadOS/Android and non-desktop OSes)
//  3. Bounded non-mutating request body environment hint (Platform: win32|darwin|linux)
func DetectClientOS(headers http.Header, body []byte) string {
	if detected, definitive := DetectClientOSFromHeaders(headers); definitive {
		return detected
	}
	return DetectClientOSFromBody(body)
}

// DetectClientOSFromHeaders inspects HTTP request headers for the client OS.
// When definitive is true, callers MUST NOT consult fallback sources (such as
// the request body), even if osName is empty (fail-closed on unrecognized
// X-Stainless-OS or explicit mobile/unsupported User-Agent).
func DetectClientOSFromHeaders(headers http.Header) (osName string, definitive bool) {
	if headers == nil {
		return "", false
	}

	// 1. Primary: X-Stainless-OS header.
	rawValues := headers.Values("X-Stainless-OS")
	var matchedStainless string
	sawNonEmptyStainless := false
	for _, rawVal := range rawValues {
		for _, part := range strings.Split(rawVal, ",") {
			trimmed := strings.TrimSpace(part)
			if trimmed == "" {
				continue
			}
			sawNonEmptyStainless = true
			normalized := normalizeStainlessOSValue(trimmed)
			if normalized == "" {
				// Unrecognized X-Stainless-OS value: fail-closed, do not trust fallbacks.
				return "", true
			}
			if matchedStainless != "" && matchedStainless != normalized {
				// Conflicting X-Stainless-OS headers: fail-closed.
				return "", true
			}
			matchedStainless = normalized
		}
	}
	if sawNonEmptyStainless {
		return matchedStainless, true
	}

	// 2. Fallback 1: User-Agent header.
	ua := strings.ToLower(strings.TrimSpace(headers.Get("User-Agent")))
	if ua == "" {
		return "", false
	}

	// Reject explicit mobile / non-desktop OS UAs definitively so they never
	// falsely match macOS ("like Mac OS X") or Linux ("Linux; Android") or fall back to body.
	if isExcludedClientOSUserAgent(ua) {
		return "", true
	}

	if containsOSToken(ua, "windows") || containsOSToken(ua, "win64") || containsOSToken(ua, "win32") || containsOSToken(ua, "wow64") {
		return ClientOSWindows, true
	}
	if containsOSToken(ua, "macintosh") || containsOSToken(ua, "mac os x") || containsOSToken(ua, "mac os") || containsOSToken(ua, "macos") || containsOSToken(ua, "darwin") {
		return ClientOSMacOS, true
	}
	if containsOSToken(ua, "linux") {
		return ClientOSLinux, true
	}

	return "", false
}

func normalizeStainlessOSValue(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "windows", "win32", "win", "win64":
		return ClientOSWindows
	case "macos", "darwin", "mac", "osx", "os x", "mac os", "mac os x":
		return ClientOSMacOS
	case "linux":
		return ClientOSLinux
	default:
		return ""
	}
}

func isExcludedClientOSUserAgent(lowerUA string) bool {
	if strings.Contains(lowerUA, "like mac os x") ||
		strings.Contains(lowerUA, "windows phone") ||
		strings.Contains(lowerUA, "cpu os") {
		return true
	}
	for _, tok := range []string{
		"iphone", "ipad", "ipod", "ios",
		"android",
		"cros",
		"freebsd", "openbsd", "netbsd", "sunos", "solaris",
	} {
		if containsOSToken(lowerUA, tok) {
			return true
		}
	}
	return false
}

// containsOSToken reports whether token appears in lower bounded on both sides
// by non-ASCII-letter characters (start/end of string, space, punctuation, digits).
func containsOSToken(lower, token string) bool {
	if len(token) == 0 || len(lower) < len(token) {
		return false
	}
	offset := 0
	for offset <= len(lower)-len(token) {
		idx := strings.Index(lower[offset:], token)
		if idx < 0 {
			return false
		}
		start := offset + idx
		end := start + len(token)
		leftOK := start == 0 || !isClientOSASCIILetter(lower[start-1])
		rightOK := end == len(lower) || !isClientOSASCIILetter(lower[end])
		if leftOK && rightOK {
			return true
		}
		offset = start + 1
	}
	return false
}

func isClientOSASCIILetter(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}

func isClientOSASCIIWordChar(b byte) bool {
	return isClientOSASCIILetter(b) || (b >= '0' && b <= '9') || b == '_'
}

// DetectClientOSFromBody performs a bounded, zero-mutation scan of a request
// body for environment hints like "Platform: win32", "Platform: darwin", or
// "Platform: linux" (e.g. inside <system-reminder> or <env> blocks).
func DetectClientOSFromBody(body []byte) string {
	if len(body) == 0 {
		return ""
	}
	headLen := len(body)
	if headLen > maxClientOSBodyHeadInspectBytes {
		headLen = maxClientOSBodyHeadInspectBytes
	}
	if osName := scanPlatformHintBytes(body[:headLen]); osName != "" {
		return osName
	}
	if len(body) > maxClientOSBodyHeadInspectBytes {
		tailStart := len(body) - maxClientOSBodyTailInspectBytes
		if tailStart < maxClientOSBodyHeadInspectBytes {
			tailStart = maxClientOSBodyHeadInspectBytes
		}
		return scanPlatformHintBytes(body[tailStart:])
	}
	return ""
}

const platformHintPrefix = "platform:"

func scanPlatformHintBytes(buf []byte) string {
	n := len(buf)
	pLen := len(platformHintPrefix)
	for i := 0; i <= n-pLen; i++ {
		// Quick first-byte check ('p' or 'P').
		if buf[i] != 'p' && buf[i] != 'P' {
			continue
		}
		if i > 0 && isClientOSASCIILetter(buf[i-1]) {
			// Allow JSON-escaped whitespace immediately before "Platform:" (e.g. \nPlatform:, \r\nPlatform:, \tPlatform:).
			if i < 2 || buf[i-2] != '\\' || (buf[i-1] != 'n' && buf[i-1] != 'r' && buf[i-1] != 't') {
				continue
			}
		}
		if !matchASCIICaseInsensitive(buf[i:i+pLen], platformHintPrefix) {
			continue
		}
		j := i + pLen
		for j < n && (buf[j] == ' ' || buf[j] == '\t') {
			j++
		}
		if j >= n {
			break
		}
		if matchHintWord(buf[j:], "win32") || matchHintWord(buf[j:], "windows") {
			return ClientOSWindows
		}
		if matchHintWord(buf[j:], "darwin") || matchHintWord(buf[j:], "macos") {
			return ClientOSMacOS
		}
		if matchHintWord(buf[j:], "linux") {
			return ClientOSLinux
		}
	}
	return ""
}

func matchASCIICaseInsensitive(buf []byte, lowerTarget string) bool {
	if len(buf) < len(lowerTarget) {
		return false
	}
	for k := 0; k < len(lowerTarget); k++ {
		c := buf[k]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != lowerTarget[k] {
			return false
		}
	}
	return true
}

func matchHintWord(buf []byte, lowerWord string) bool {
	if !matchASCIICaseInsensitive(buf, lowerWord) {
		return false
	}
	if len(buf) > len(lowerWord) && isClientOSASCIIWordChar(buf[len(lowerWord)]) {
		return false
	}
	return true
}
