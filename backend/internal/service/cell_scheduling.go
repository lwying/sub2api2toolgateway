package service

import (
	"math"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/tidwall/gjson"
)

// CellClientOS is the normalized client workspace OS extracted read-only from
// inbound /v1/messages metadata for anti-correlation Cell scheduling.
type CellClientOS = cellgateway.ClientOS

const (
	CellClientOSUnknown = cellgateway.ClientOSUnknown
	CellClientOSWindows = cellgateway.ClientOSWindows
	CellClientOSMacOS   = cellgateway.ClientOSMacOS
	CellClientOSLinux   = cellgateway.ClientOSLinux
)

// CellClientSurface is the normalized client surface extracted read-only from
// inbound /v1/messages tools and headers for anti-correlation Cell scheduling.
type CellClientSurface = cellgateway.ClientSurface

const (
	CellClientSurfaceAPI     = cellgateway.ClientSurfaceAPI
	CellClientSurfaceCLI     = cellgateway.ClientSurfaceCLI
	CellClientSurfaceDesktop = cellgateway.ClientSurfaceDesktop
)

// CellClientEcosystem captures the read-only client OS and surface signature
// of an inbound request without altering a single byte of the request body.
type CellClientEcosystem = cellgateway.ClientEcosystem

// CellRecentEcosystem records the most recent client ecosystem observed on a Cell.
type CellRecentEcosystem struct {
	LastClientOS      CellClientOS
	LastClientSurface CellClientSurface
	LastActiveAt      time.Time
}

func normalizeCellClientOS(raw string) CellClientOS {
	s := strings.ToLower(strings.TrimSpace(raw))
	switch {
	case s == "win32" || s == "windows" || strings.HasPrefix(s, "windows ") || strings.HasPrefix(s, "win32"):
		return CellClientOSWindows
	case s == "darwin" || s == "macos" || s == "mac" || s == "osx" || s == "mac os x" || strings.HasPrefix(s, "darwin ") || strings.HasPrefix(s, "macos"):
		return CellClientOSMacOS
	case s == "linux" || strings.HasPrefix(s, "linux "):
		return CellClientOSLinux
	default:
		return CellClientOSUnknown
	}
}

var (
	cellWindowsDrivePathPattern = regexp.MustCompile(`(?i)(?:^|[\s"'(\[:=])([A-Z]:\\[^\s"'<>|]{1,256}|[A-Z]:/[^\s"'<>|]{1,256})`)
	cellMacUsersPathPattern     = regexp.MustCompile(`(?:^|[\s"'(\[:=])/Users/[^\s"'<>|/\\]+`)
	cellLinuxHomePathPattern    = regexp.MustCompile(`(?:^|[\s"'(\[:=])/(?:home|root)/[^\s"'<>|/\\]+`)
	cellSystemReminderPattern   = regexp.MustCompile(`(?is)<system-reminder>(.*?)</system-reminder>`)
)

func inferCellOSFromPath(path string) CellClientOS {
	p := strings.TrimSpace(path)
	if len(p) >= 3 && ((p[0] >= 'A' && p[0] <= 'Z') || (p[0] >= 'a' && p[0] <= 'z')) && p[1] == ':' && (p[2] == '\\' || p[2] == '/') {
		return CellClientOSWindows
	}
	if strings.HasPrefix(p, "/Users/") {
		return CellClientOSMacOS
	}
	if strings.HasPrefix(p, "/home/") || strings.HasPrefix(p, "/root/") {
		return CellClientOSLinux
	}
	return CellClientOSUnknown
}

func inferCellOSFromPathMentions(text string) CellClientOS {
	if cellWindowsDrivePathPattern.MatchString(text) {
		return CellClientOSWindows
	}
	if cellMacUsersPathPattern.MatchString(text) {
		return CellClientOSMacOS
	}
	if cellLinuxHomePathPattern.MatchString(text) {
		return CellClientOSLinux
	}
	return CellClientOSUnknown
}

func inferCellOSFromStructuredText(text string) CellClientOS {
	normalized := strings.ReplaceAll(text, "\r\n", "\n")
	var pathOS CellClientOS
	for _, rawLine := range strings.Split(normalized, "\n") {
		line := strings.TrimSpace(rawLine)
		line = strings.TrimLeft(line, "-* ")
		lower := strings.ToLower(line)
		for _, prefix := range []string{"platform:", "os:", "operating system:", "os version:", "client_workspace.os:"} {
			if strings.HasPrefix(lower, prefix) {
				val := strings.TrimSpace(line[len(prefix):])
				if osVal := normalizeCellClientOS(val); osVal != CellClientOSUnknown {
					return osVal
				}
			}
		}
		for _, prefix := range []string{"primary working directory:", "working directory:", "cwd:", "client_workspace.cwd:"} {
			if strings.HasPrefix(lower, prefix) {
				val := strings.Trim(strings.TrimSpace(line[len(prefix):]), "\"'`")
				if osVal := inferCellOSFromPath(val); osVal != CellClientOSUnknown {
					pathOS = osVal
				}
			}
		}
	}
	if pathOS != CellClientOSUnknown {
		return pathOS
	}
	return CellClientOSUnknown
}

func inferCellOSFromSystemReminder(text string) CellClientOS {
	matches := cellSystemReminderPattern.FindAllStringSubmatch(text, -1)
	for _, m := range matches {
		if len(m) < 2 {
			continue
		}
		inner := m[1]
		if osVal := inferCellOSFromStructuredText(inner); osVal != CellClientOSUnknown {
			return osVal
		}
		if osVal := inferCellOSFromPathMentions(inner); osVal != CellClientOSUnknown {
			return osVal
		}
	}
	return CellClientOSUnknown
}

func collectCellTextBlocks(field gjson.Result, fn func(string) bool) {
	if !field.Exists() || field.Type == gjson.Null {
		return
	}
	if field.Type == gjson.String {
		fn(field.String())
		return
	}
	if !field.IsArray() {
		return
	}
	field.ForEach(func(_, block gjson.Result) bool {
		if block.Get("type").String() == "text" {
			if t := block.Get("text"); t.Type == gjson.String {
				return fn(t.String())
			}
		}
		return true
	})
}

// ExtractCellClientEcosystem performs strictly read-only extraction of ClientOS
// and ClientSurface from inbound HTTP headers and /v1/messages JSON bytes.
// It never mutates body or header.
func ExtractCellClientEcosystem(header http.Header, body []byte) CellClientEcosystem {
	eco := CellClientEcosystem{
		OS:      CellClientOSUnknown,
		Surface: CellClientSurfaceAPI,
	}

	var root gjson.Result
	validBody := len(body) > 0 && gjson.ValidBytes(body)
	if validBody {
		root = gjson.ParseBytes(body)
	}

	// 1. Extract ClientSurface: mcp__ccd_turn__* tools take highest precedence,
	// followed by User-Agent / X-App headers.
	if validBody {
		if tools := root.Get("tools"); tools.IsArray() {
			tools.ForEach(func(_, item gjson.Result) bool {
				if strings.HasPrefix(item.Get("name").String(), "mcp__ccd_turn__") {
					eco.Surface = CellClientSurfaceDesktop
					return false
				}
				return true
			})
		}
	}
	if eco.Surface == CellClientSurfaceAPI && header != nil {
		ua := strings.ToLower(strings.TrimSpace(header.Get("User-Agent")))
		xApp := strings.ToLower(strings.TrimSpace(header.Get("X-App")))
		switch {
		case strings.Contains(ua, "desktop") || strings.Contains(xApp, "desktop"):
			eco.Surface = CellClientSurfaceDesktop
		case strings.Contains(ua, "claude-cli") || strings.Contains(ua, "claude-code") || xApp == "cli":
			eco.Surface = CellClientSurfaceCLI
		}
	}

	// 2. Extract ClientOS: explicit client_workspace -> structured # Environment /
	// <system-reminder> in system & messages -> workspace path conventions in
	// system text -> X-Stainless-Os header fallback.
	if validBody {
		// 2a. Explicit client_workspace JSON object (if present).
		if cw := root.Get("client_workspace"); cw.IsObject() {
			if osVal := normalizeCellClientOS(cw.Get("os").String()); osVal != CellClientOSUnknown {
				eco.OS = osVal
			} else if osVal := inferCellOSFromPath(cw.Get("cwd").String()); osVal != CellClientOSUnknown {
				eco.OS = osVal
			}
		}

		// 2b. Structured environment blocks & <system-reminder> tags in system field.
		if eco.OS == CellClientOSUnknown {
			var fallbackPathOS CellClientOS
			collectCellTextBlocks(root.Get("system"), func(text string) bool {
				if osVal := inferCellOSFromStructuredText(text); osVal != CellClientOSUnknown {
					eco.OS = osVal
					return false
				}
				if osVal := inferCellOSFromSystemReminder(text); osVal != CellClientOSUnknown {
					eco.OS = osVal
					return false
				}
				if fallbackPathOS == CellClientOSUnknown {
					fallbackPathOS = inferCellOSFromPathMentions(text)
				}
				return true
			})
			if eco.OS == CellClientOSUnknown && fallbackPathOS != CellClientOSUnknown {
				eco.OS = fallbackPathOS
			}
		}

		// 2c. role="system" rows and <system-reminder> blocks in messages[].
		if eco.OS == CellClientOSUnknown {
			if msgs := root.Get("messages"); msgs.IsArray() {
				msgs.ForEach(func(_, msg gjson.Result) bool {
					role := msg.Get("role").String()
					collectCellTextBlocks(msg.Get("content"), func(text string) bool {
						if role == "system" {
							if osVal := inferCellOSFromStructuredText(text); osVal != CellClientOSUnknown {
								eco.OS = osVal
								return false
							}
						}
						if osVal := inferCellOSFromSystemReminder(text); osVal != CellClientOSUnknown {
							eco.OS = osVal
							return false
						}
						if role == "system" {
							if osVal := inferCellOSFromPathMentions(text); osVal != CellClientOSUnknown {
								eco.OS = osVal
								return false
							}
						}
						return true
					})
					return eco.OS == CellClientOSUnknown
				})
			}
		}
	}

	// 2d. Header fallback (X-Stainless-Os).
	if eco.OS == CellClientOSUnknown && header != nil {
		if osVal := normalizeCellClientOS(header.Get("X-Stainless-Os")); osVal != CellClientOSUnknown {
			eco.OS = osVal
		}
	}

	return eco
}

// CellFiveHourUtilization returns the Cell's synced five_hour window utilization
// percentage in [0.0, 100.0]. Missing or expired pre-reset values return 0.0.
func (a *Account) CellFiveHourUtilization(now time.Time) float64 {
	if a == nil || a.Extra == nil {
		return 0.0
	}
	quota, ok := a.Extra["quota_snapshot"].(map[string]any)
	if !ok || quota == nil {
		return 0.0
	}
	if util, found := extractFiveHourWindowUtilization(quota, now); found {
		return clampUtilization(util)
	}
	return 0.0
}

func extractFiveHourWindowUtilization(quota map[string]any, now time.Time) (float64, bool) {
	checkWindow := func(w map[string]any) (float64, bool) {
		if w == nil {
			return 0, false
		}
		kind, _ := w["kind"].(string)
		if kind != "five_hour" {
			return 0, false
		}
		util, ok := toFloat64Value(w["utilization"])
		if !ok {
			return 0, false
		}
		if rawReset, ok := w["resets_at"].(string); ok && strings.TrimSpace(rawReset) != "" {
			if resetsAt, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(rawReset)); err == nil && !resetsAt.After(now) {
				var observedAt time.Time
				if rawObs, ok := w["observed_at"].(string); ok && strings.TrimSpace(rawObs) != "" {
					if parsed, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(rawObs)); err == nil {
						observedAt = parsed
					}
				}
				if observedAt.IsZero() || observedAt.Before(resetsAt) {
					return 0.0, true
				}
			}
		}
		return util, true
	}

	switch windows := quota["windows"].(type) {
	case []any:
		for _, item := range windows {
			if w, ok := item.(map[string]any); ok {
				if util, found := checkWindow(w); found {
					return util, true
				}
			}
		}
	case []map[string]any:
		for _, w := range windows {
			if util, found := checkWindow(w); found {
				return util, true
			}
		}
	}

	if direct, ok := quota["five_hour"].(map[string]any); ok && direct != nil {
		if util, ok := toFloat64Value(direct["utilization"]); ok {
			return util, true
		}
	}
	return 0, false
}

func clampUtilization(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		return 0.0
	}
	if v > 100.0 {
		return 100.0
	}
	return v
}
