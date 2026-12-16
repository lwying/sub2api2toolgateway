package service

import (
	"math"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/tidwall/gjson"
)

// CellClientOS is the normalized client workspace OS extracted read-only from
// inbound /v1/messages metadata for anti-correlation Cell scheduling.
type CellClientOS string

const (
	CellClientOSUnknown CellClientOS = "unknown"
	CellClientOSWindows CellClientOS = "windows"
	CellClientOSMacOS   CellClientOS = "macos"
	CellClientOSLinux   CellClientOS = "linux"
)

// CellClientSurface is the normalized client surface extracted read-only from
// inbound /v1/messages tools and headers for anti-correlation Cell scheduling.
type CellClientSurface string

const (
	CellClientSurfaceAPI     CellClientSurface = "api"
	CellClientSurfaceCLI     CellClientSurface = "cli"
	CellClientSurfaceDesktop CellClientSurface = "desktop"
)

// CellClientEcosystem captures the read-only client OS and surface signature
// of an inbound request without altering a single byte of the request body.
type CellClientEcosystem struct {
	OS      CellClientOS
	Surface CellClientSurface
}

// CellRecentEcosystem records the most recent client ecosystem observed on a Cell.
type CellRecentEcosystem struct {
	LastClientOS      CellClientOS
	LastClientSurface CellClientSurface
	LastActiveAt      time.Time
}

const (
	cellRecentEcosystemTTL        = 2 * time.Hour
	cellRecentEcosystemMaxEntries = 4096
)

// cellEcosystemTracker is a concurrency-safe bounded in-memory tracker storing
// the most recent (LastClientOS, LastClientSurface, LastActiveAt) per Cell.
// Its zero value is ready for use.
type cellEcosystemTracker struct {
	mu      sync.RWMutex
	entries map[int64]CellRecentEcosystem
}

func (t *cellEcosystemTracker) Get(accountID int64, now time.Time) (CellRecentEcosystem, bool) {
	if t == nil || accountID <= 0 {
		return CellRecentEcosystem{}, false
	}
	t.mu.RLock()
	entry, ok := t.entries[accountID]
	t.mu.RUnlock()
	if !ok {
		return CellRecentEcosystem{}, false
	}
	if !entry.LastActiveAt.IsZero() && now.Sub(entry.LastActiveAt) > cellRecentEcosystemTTL {
		return CellRecentEcosystem{}, false
	}
	return entry, true
}

func (t *cellEcosystemTracker) Record(accountID int64, eco CellClientEcosystem, now time.Time) {
	if t == nil || accountID <= 0 {
		return
	}
	eco.OS = normalizeCellClientOS(string(eco.OS))
	eco.Surface = normalizeCellClientSurface(string(eco.Surface))
	if eco.OS == CellClientOSUnknown && eco.Surface == CellClientSurfaceAPI {
		// Purely generic/untyped requests (e.g. stateless title side requests)
		// must not pollute an idle Cell or erase a known concrete OS profile.
		return
	}
	if now.IsZero() {
		now = time.Now()
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.entries == nil {
		t.entries = make(map[int64]CellRecentEcosystem)
	}

	next := CellRecentEcosystem{
		LastClientOS:      eco.OS,
		LastClientSurface: eco.Surface,
		LastActiveAt:      now,
	}
	if existing, ok := t.entries[accountID]; ok && now.Sub(existing.LastActiveAt) <= cellRecentEcosystemTTL {
		if next.LastClientOS == CellClientOSUnknown && existing.LastClientOS != CellClientOSUnknown {
			next.LastClientOS = existing.LastClientOS
		}
	} else if len(t.entries) >= cellRecentEcosystemMaxEntries {
		t.evictLocked(now)
	}
	t.entries[accountID] = next
}

func (t *cellEcosystemTracker) evictLocked(now time.Time) {
	for id, entry := range t.entries {
		if now.Sub(entry.LastActiveAt) > cellRecentEcosystemTTL {
			delete(t.entries, id)
		}
	}
	if len(t.entries) < cellRecentEcosystemMaxEntries {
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

func normalizeCellClientSurface(raw string) CellClientSurface {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "desktop":
		return CellClientSurfaceDesktop
	case "cli":
		return CellClientSurfaceCLI
	default:
		return CellClientSurfaceAPI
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

func isCellLoginCandidate(a *Account) bool {
	return a != nil && a.IsToolGateway() && a.toolGatewayAuthMode() != "env"
}

func hasLoginCellCandidate(rows []Account) bool {
	for i := range rows {
		if isCellLoginCandidate(&rows[i]) {
			return true
		}
	}
	return false
}

func cellIdleTier(act CellActivitySnapshot) int {
	if act.ActiveHolds == 0 && act.Recent2hDistinctUsers == 0 {
		return 0
	}
	if act.ActiveHolds == 0 {
		return 1
	}
	return 2
}

func cellEcosystemMatchRank(reqEco CellClientEcosystem, cellEco CellRecentEcosystem, hasCellEco bool) int {
	if reqEco.OS == CellClientOSUnknown && reqEco.Surface == CellClientSurfaceAPI {
		return 0
	}
	if !hasCellEco {
		return 0
	}
	if reqEco.OS != CellClientOSUnknown {
		if cellEco.LastClientOS == reqEco.OS && cellEco.LastClientSurface == reqEco.Surface {
			return 0
		}
		if cellEco.LastClientOS == reqEco.OS {
			return 1
		}
		if cellEco.LastClientOS == CellClientOSUnknown {
			return 2
		}
		return 3
	}
	// reqEco.OS == unknown && reqEco.Surface != api
	if cellEco.LastClientSurface == reqEco.Surface {
		return 0
	}
	if cellEco.LastClientSurface == CellClientSurfaceAPI {
		return 1
	}
	return 2
}

// orderLoginCellCandidates applies the deterministic intra-Priority newCell
// anti-correlation and low-utilization ordering contract for login ToolGateway
// Cells while strictly preserving:
//   - Key 1: Account.Priority ascending (cross-tier primary/standby ordering)
//   - Key 2: (group_id, user_id) tenant history soft affinity within Priority tier
//   - Key 3: unoccupied idle tier (ActiveHolds==0 && Recent2h==0 -> ActiveHolds==0 -> ActiveHolds>0)
//   - Key 4: client ecosystem match (no history / exact OS+Surface -> same OS -> unknown -> cross-OS)
//   - Key 5: five_hour utilization ascending (missing = 0.0)
//   - Key 6: Recent2hDistinctUsers asc -> ActiveHolds asc -> Account.ID asc
//
// Groups with no login Cells (e.g. pure env mode) keep exact existing affinity ordering.
func orderLoginCellCandidates(
	rows []Account,
	preferredIDs []int64,
	activity map[int64]CellActivitySnapshot,
	ecoLookup func(int64) (CellRecentEcosystem, bool),
	reqEco CellClientEcosystem,
	now time.Time,
) []Account {
	if len(rows) <= 1 {
		return rows
	}
	if !hasLoginCellCandidate(rows) {
		return orderCellCandidatesWithAffinity(rows, preferredIDs)
	}

	affinityRank := make(map[int64]int, len(preferredIDs))
	for i, id := range preferredIDs {
		if id <= 0 {
			continue
		}
		if _, exists := affinityRank[id]; !exists {
			affinityRank[id] = i
		}
	}

	ordered := make([]Account, len(rows))
	copy(ordered, rows)

	// Key 1: strictly bucket by Account.Priority ascending (stable within tier).
	sort.SliceStable(ordered, func(i, j int) bool {
		return ordered[i].Priority < ordered[j].Priority
	})

	type loginSortKey struct {
		idleTier    int
		ecoRank     int
		fiveHrUtil  float64
		recentUsers int
		activeHolds int
		accountID   int64
	}
	buildKey := func(a *Account) loginSortKey {
		act := activity[a.ID]
		var cellEco CellRecentEcosystem
		var hasEco bool
		if ecoLookup != nil {
			cellEco, hasEco = ecoLookup(a.ID)
		}
		return loginSortKey{
			idleTier:    cellIdleTier(act),
			ecoRank:     cellEcosystemMatchRank(reqEco, cellEco, hasEco),
			fiveHrUtil:  a.CellFiveHourUtilization(now),
			recentUsers: act.Recent2hDistinctUsers,
			activeHolds: act.ActiveHolds,
			accountID:   a.ID,
		}
	}

	for start := 0; start < len(ordered); {
		prio := ordered[start].Priority
		end := start + 1
		for end < len(ordered) && ordered[end].Priority == prio {
			end++
		}
		tier := ordered[start:end]
		if len(tier) > 1 {
			// Key 2: tenant history soft affinity stays first within Priority tier.
			preferred := make([]Account, 0, len(tier))
			others := make([]Account, 0, len(tier))
			for i := range tier {
				if _, ok := affinityRank[tier[i].ID]; ok {
					preferred = append(preferred, tier[i])
				} else {
					others = append(others, tier[i])
				}
			}
			if len(preferred) > 1 {
				sort.SliceStable(preferred, func(i, j int) bool {
					return affinityRank[preferred[i].ID] < affinityRank[preferred[j].ID]
				})
			}

			// Sort login candidates among non-preferred accounts in this Priority tier
			// by Keys 3..6, leaving any env-mode accounts in their original relative slots.
			loginSlots := make([]int, 0, len(others))
			loginAccounts := make([]Account, 0, len(others))
			loginKeys := make([]loginSortKey, 0, len(others))
			for idx := range others {
				if isCellLoginCandidate(&others[idx]) {
					loginSlots = append(loginSlots, idx)
					loginAccounts = append(loginAccounts, others[idx])
					loginKeys = append(loginKeys, buildKey(&others[idx]))
				}
			}
			if len(loginAccounts) > 1 {
				orderIdx := make([]int, len(loginAccounts))
				for i := range orderIdx {
					orderIdx[i] = i
				}
				sort.SliceStable(orderIdx, func(i, j int) bool {
					ka, kb := loginKeys[orderIdx[i]], loginKeys[orderIdx[j]]
					if ka.idleTier != kb.idleTier {
						return ka.idleTier < kb.idleTier
					}
					if ka.ecoRank != kb.ecoRank {
						return ka.ecoRank < kb.ecoRank
					}
					if ka.fiveHrUtil != kb.fiveHrUtil {
						return ka.fiveHrUtil < kb.fiveHrUtil
					}
					if ka.recentUsers != kb.recentUsers {
						return ka.recentUsers < kb.recentUsers
					}
					if ka.activeHolds != kb.activeHolds {
						return ka.activeHolds < kb.activeHolds
					}
					return ka.accountID < kb.accountID
				})
				for pos, slot := range loginSlots {
					others[slot] = loginAccounts[orderIdx[pos]]
				}
			}

			copy(tier[:len(preferred)], preferred)
			copy(tier[len(preferred):], others)
		}
		start = end
	}

	return ordered
}
