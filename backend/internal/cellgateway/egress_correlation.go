package cellgateway

import (
	"slices"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	EgressFingerprintExtraKey = "egress_fingerprint"
	EgressCorrelationExtraKey = "egress_correlation"

	EgressCorrelationSeverityOK       = "ok"
	EgressCorrelationSeverityWarning  = "warning"
	EgressCorrelationSeverityCritical = "critical"

	// Critical anti-association reasons (Decision 3.1 frozen wire enum).
	EgressReasonSameEgressIP     = "same_egress_ip"
	EgressReasonSameIPv4Slash24  = "same_ipv4_slash24"
	EgressReasonTimezoneMismatch = "timezone_mismatch"

	// Warning anti-association reasons (Decision 3.1 frozen wire enum).
	EgressReasonSameASNCluster         = "same_asn_cluster"
	EgressReasonSameIPv4Slash16Cluster = "same_ipv4_slash16_cluster"
	EgressReasonBatchOnboardingCluster = "batch_onboarding_cluster"

	// Advisory configuration risk warning for login Cells bound to claude_code_only=false groups.
	CellConfigWarningNonCCGroupMix = "non_cc_group_mix"

	egressClusterMinCells         = 3 // > 2 active login Cells
	egressBatchOnboardingMinCells = 3
	egressBatchOnboardingWindow   = 30 * time.Minute
	maxEgressPeerCellIDs          = 64
)

var canonicalEgressReasonOrder = []string{
	EgressReasonSameEgressIP,
	EgressReasonSameIPv4Slash24,
	EgressReasonTimezoneMismatch,
	EgressReasonSameASNCluster,
	EgressReasonSameIPv4Slash16Cluster,
	EgressReasonBatchOnboardingCluster,
}

// CellEgressFingerprint is the frozen Decision 3.1 redacted egress fingerprint DTO.
type CellEgressFingerprint struct {
	EgressIPHash       string `json:"egress_ip_hash,omitempty"`
	IPv4Slash24Hash    string `json:"ipv4_slash24_hash,omitempty"`
	IPv4Slash16Hash    string `json:"ipv4_slash16_hash,omitempty"`
	ASN                string `json:"asn,omitempty"`
	GeoTimezone        string `json:"geo_timezone,omitempty"`
	ConfiguredTimezone string `json:"configured_timezone,omitempty"`
	FirstStartTime     string `json:"first_start_time,omitempty"`
}

// CellEgressCorrelation is the frozen Decision 3.1 advisory anti-association DTO.
type CellEgressCorrelation struct {
	Severity    string   `json:"severity"`
	Reasons     []string `json:"reasons,omitempty"`
	PeerCellIDs []string `json:"peer_cell_ids,omitempty"`
}

// FleetEgressEntry is a single active Cell snapshot fed into fleet-wide correlation.
type FleetEgressEntry struct {
	AccountID       int64
	CellID          string
	NodeID          string
	GroupIDs        []int64
	AuthMode        string
	Active          bool
	Fingerprint     *CellEgressFingerprint
	NodeCorrelation *CellEgressCorrelation
}

// SanitizeEgressFingerprint enforces strict redaction and allowlisted token formats
// so proxy credentials, raw emails, or URLs can never enter stored extra or DTOs.
func SanitizeEgressFingerprint(in *CellEgressFingerprint) *CellEgressFingerprint {
	if in == nil {
		return nil
	}
	out := &CellEgressFingerprint{
		EgressIPHash:       sanitizeEgressHashToken(in.EgressIPHash),
		IPv4Slash24Hash:    sanitizeEgressHashToken(in.IPv4Slash24Hash),
		IPv4Slash16Hash:    sanitizeEgressHashToken(in.IPv4Slash16Hash),
		ASN:                sanitizeEgressASN(in.ASN),
		GeoTimezone:        sanitizeEgressTimezone(in.GeoTimezone),
		ConfiguredTimezone: sanitizeEgressTimezone(in.ConfiguredTimezone),
		FirstStartTime:     sanitizeEgressTimestamp(in.FirstStartTime),
	}
	if out.IsEmpty() {
		return nil
	}
	return out
}

// IsEmpty reports whether all fingerprint fields are blank.
func (f *CellEgressFingerprint) IsEmpty() bool {
	if f == nil {
		return true
	}
	return f.EgressIPHash == "" &&
		f.IPv4Slash24Hash == "" &&
		f.IPv4Slash16Hash == "" &&
		f.ASN == "" &&
		f.GeoTimezone == "" &&
		f.ConfiguredTimezone == "" &&
		f.FirstStartTime == ""
}

// ToMap converts a sanitized fingerprint into a JSON-friendly map for accounts.extra.
func (f *CellEgressFingerprint) ToMap() map[string]any {
	sanitized := SanitizeEgressFingerprint(f)
	if sanitized == nil {
		return nil
	}
	out := make(map[string]any, 7)
	if sanitized.EgressIPHash != "" {
		out["egress_ip_hash"] = sanitized.EgressIPHash
	}
	if sanitized.IPv4Slash24Hash != "" {
		out["ipv4_slash24_hash"] = sanitized.IPv4Slash24Hash
	}
	if sanitized.IPv4Slash16Hash != "" {
		out["ipv4_slash16_hash"] = sanitized.IPv4Slash16Hash
	}
	if sanitized.ASN != "" {
		out["asn"] = sanitized.ASN
	}
	if sanitized.GeoTimezone != "" {
		out["geo_timezone"] = sanitized.GeoTimezone
	}
	if sanitized.ConfiguredTimezone != "" {
		out["configured_timezone"] = sanitized.ConfiguredTimezone
	}
	if sanitized.FirstStartTime != "" {
		out["first_start_time"] = sanitized.FirstStartTime
	}
	return out
}

// SanitizeEgressCorrelation validates and normalizes severity, frozen reason enums,
// and redacted peer_cell_ids.
func SanitizeEgressCorrelation(in *CellEgressCorrelation) *CellEgressCorrelation {
	if in == nil {
		return nil
	}
	reasons := normalizeEgressReasons(in.Reasons)
	peers := sanitizePeerCellIDs(in.PeerCellIDs, "")
	sev := maxEgressSeverity(normalizeEgressSeverity(in.Severity), severityFromReasons(reasons))
	if sev == "" {
		sev = EgressCorrelationSeverityOK
	}
	return &CellEgressCorrelation{
		Severity:    sev,
		Reasons:     reasons,
		PeerCellIDs: peers,
	}
}

// ToMap converts a sanitized correlation into a JSON-friendly map for accounts.extra.
func (c *CellEgressCorrelation) ToMap() map[string]any {
	sanitized := SanitizeEgressCorrelation(c)
	if sanitized == nil {
		return nil
	}
	out := map[string]any{
		"severity": sanitized.Severity,
	}
	if len(sanitized.Reasons) > 0 {
		out["reasons"] = sanitized.Reasons
	}
	if len(sanitized.PeerCellIDs) > 0 {
		out["peer_cell_ids"] = sanitized.PeerCellIDs
	}
	return out
}

// EgressFingerprintFromExtra decodes and sanitizes extra["egress_fingerprint"].
func EgressFingerprintFromExtra(extra map[string]any) *CellEgressFingerprint {
	if len(extra) == 0 {
		return nil
	}
	raw, ok := extra[EgressFingerprintExtraKey].(map[string]any)
	if !ok || len(raw) == 0 {
		return nil
	}
	str := func(k string) string {
		v, _ := raw[k].(string)
		return v
	}
	return SanitizeEgressFingerprint(&CellEgressFingerprint{
		EgressIPHash:       str("egress_ip_hash"),
		IPv4Slash24Hash:    str("ipv4_slash24_hash"),
		IPv4Slash16Hash:    str("ipv4_slash16_hash"),
		ASN:                str("asn"),
		GeoTimezone:        str("geo_timezone"),
		ConfiguredTimezone: str("configured_timezone"),
		FirstStartTime:     str("first_start_time"),
	})
}

// EgressCorrelationFromExtra decodes and sanitizes extra["egress_correlation"].
func EgressCorrelationFromExtra(extra map[string]any) *CellEgressCorrelation {
	if len(extra) == 0 {
		return nil
	}
	raw, ok := extra[EgressCorrelationExtraKey].(map[string]any)
	if !ok || len(raw) == 0 {
		return nil
	}
	sev, _ := raw["severity"].(string)
	return SanitizeEgressCorrelation(&CellEgressCorrelation{
		Severity:    sev,
		Reasons:     stringSliceFromAny(raw["reasons"]),
		PeerCellIDs: stringSliceFromAny(raw["peer_cell_ids"]),
	})
}

// IsCellInactiveLifecycleReason reports whether a Cell's node_reason/sync_reason
// marks it as disabled, stopped, retired, or decommissioned (excluded from active
// fleet anti-association clustering).
func IsCellInactiveLifecycleReason(reason string) bool {
	switch strings.ToLower(strings.TrimSpace(reason)) {
	case "disabled", "stopped", "retired", "decommissioned":
		return true
	default:
		return false
	}
}

// ComputeFleetEgressCorrelation evaluates real-time advisory anti-association risk across
// all active non-deleted login Cells within the same node AND across nodes sharing any
// traffic group, merging gateway-computed findings with node-reported egress_correlation.
func ComputeFleetEgressCorrelation(entries []FleetEgressEntry) map[int64]*CellEgressCorrelation {
	out := make(map[int64]*CellEgressCorrelation, len(entries))
	if len(entries) == 0 {
		return out
	}

	type activeCell struct {
		accountID int64
		cellID    string
		nodeID    string
		groupIDs  []int64
		fp        *CellEgressFingerprint
		nodeCorr  *CellEgressCorrelation
		startAt   time.Time
		hasStart  bool
	}
	type accum struct {
		severity string
		reasons  map[string]struct{}
		peers    map[string]struct{}
	}

	active := make([]*activeCell, 0, len(entries))
	accMap := make(map[int64]*accum, len(entries))

	for i := range entries {
		e := entries[i]
		if !e.Active || !strings.EqualFold(strings.TrimSpace(e.AuthMode), "login") {
			continue
		}
		fp := SanitizeEgressFingerprint(e.Fingerprint)
		nodeCorr := SanitizeEgressCorrelation(e.NodeCorrelation)
		if fp == nil && nodeCorr == nil {
			continue
		}
		cell := &activeCell{
			accountID: e.AccountID,
			cellID:    sanitizePeerCellID(e.CellID),
			nodeID:    strings.TrimSpace(e.NodeID),
			groupIDs:  e.GroupIDs,
			fp:        fp,
			nodeCorr:  nodeCorr,
		}
		if fp != nil && fp.FirstStartTime != "" {
			if ts, err := time.Parse(time.RFC3339Nano, fp.FirstStartTime); err == nil {
				cell.startAt = ts.UTC()
				cell.hasStart = true
			}
		}
		active = append(active, cell)

		a := &accum{
			severity: EgressCorrelationSeverityOK,
			reasons:  make(map[string]struct{}),
			peers:    make(map[string]struct{}),
		}
		if nodeCorr != nil {
			a.severity = maxEgressSeverity(a.severity, nodeCorr.Severity)
			for _, r := range nodeCorr.Reasons {
				a.reasons[r] = struct{}{}
			}
			for _, p := range nodeCorr.PeerCellIDs {
				if p != "" && p != cell.cellID {
					a.peers[p] = struct{}{}
				}
			}
		}
		if fp != nil && fp.GeoTimezone != "" && fp.ConfiguredTimezone != "" &&
			!strings.EqualFold(fp.GeoTimezone, fp.ConfiguredTimezone) {
			a.reasons[EgressReasonTimezoneMismatch] = struct{}{}
		}
		accMap[cell.accountID] = a
	}

	if len(active) == 0 {
		return out
	}

	addCluster := func(members []*activeCell, reason string) {
		for _, m := range members {
			a := accMap[m.accountID]
			a.reasons[reason] = struct{}{}
			for _, other := range members {
				if other == m || (m.accountID > 0 && other.accountID == m.accountID) {
					continue
				}
				if other.cellID != "" {
					a.peers[other.cellID] = struct{}{}
				}
			}
		}
	}

	evaluateCohort := func(cohort []*activeCell) {
		if len(cohort) < 2 {
			return
		}
		byIP := make(map[string][]*activeCell)
		by24 := make(map[string][]*activeCell)
		by16 := make(map[string][]*activeCell)
		byASN := make(map[string][]*activeCell)
		for _, c := range cohort {
			if c.fp == nil {
				continue
			}
			if c.fp.EgressIPHash != "" {
				byIP[c.fp.EgressIPHash] = append(byIP[c.fp.EgressIPHash], c)
			}
			if c.fp.IPv4Slash24Hash != "" {
				by24[c.fp.IPv4Slash24Hash] = append(by24[c.fp.IPv4Slash24Hash], c)
			}
			if c.fp.IPv4Slash16Hash != "" {
				by16[c.fp.IPv4Slash16Hash] = append(by16[c.fp.IPv4Slash16Hash], c)
			}
			if c.fp.ASN != "" {
				byASN[c.fp.ASN] = append(byASN[c.fp.ASN], c)
			}
		}
		for _, members := range byIP {
			if len(members) >= 2 {
				addCluster(members, EgressReasonSameEgressIP)
			}
		}
		for _, members := range by24 {
			if len(members) >= 2 {
				addCluster(members, EgressReasonSameIPv4Slash24)
			}
		}
		for _, members := range by16 {
			if len(members) >= egressClusterMinCells {
				addCluster(members, EgressReasonSameIPv4Slash16Cluster)
			}
		}
		for _, members := range byASN {
			if len(members) >= egressClusterMinCells {
				addCluster(members, EgressReasonSameASNCluster)
			}
			if len(members) >= egressBatchOnboardingMinCells {
				timed := make([]*activeCell, 0, len(members))
				for _, m := range members {
					if m.hasStart {
						timed = append(timed, m)
					}
				}
				if len(timed) < egressBatchOnboardingMinCells {
					continue
				}
				sort.Slice(timed, func(i, j int) bool {
					if timed[i].startAt.Equal(timed[j].startAt) {
						return timed[i].accountID < timed[j].accountID
					}
					return timed[i].startAt.Before(timed[j].startAt)
				})
				right := 0
				for left := 0; left < len(timed); left++ {
					for right < len(timed) && timed[right].startAt.Sub(timed[left].startAt) <= egressBatchOnboardingWindow {
						right++
					}
					if right-left >= egressBatchOnboardingMinCells {
						addCluster(timed[left:right], EgressReasonBatchOnboardingCluster)
					}
				}
			}
		}
	}

	nodeCohorts := make(map[string][]*activeCell)
	groupCohorts := make(map[int64][]*activeCell)
	for _, c := range active {
		if c.nodeID != "" {
			nodeCohorts[c.nodeID] = append(nodeCohorts[c.nodeID], c)
		}
		seenGroups := make(map[int64]struct{}, len(c.groupIDs))
		for _, gid := range c.groupIDs {
			if gid <= 0 {
				continue
			}
			if _, dup := seenGroups[gid]; dup {
				continue
			}
			seenGroups[gid] = struct{}{}
			groupCohorts[gid] = append(groupCohorts[gid], c)
		}
	}
	for _, cohort := range nodeCohorts {
		evaluateCohort(cohort)
	}
	for _, cohort := range groupCohorts {
		evaluateCohort(cohort)
	}

	for _, c := range active {
		a := accMap[c.accountID]
		reasons := make([]string, 0, len(a.reasons))
		for _, r := range canonicalEgressReasonOrder {
			if _, ok := a.reasons[r]; ok {
				reasons = append(reasons, r)
			}
		}
		peers := make([]string, 0, len(a.peers))
		for p := range a.peers {
			peers = append(peers, p)
		}
		sort.Strings(peers)
		if len(peers) > maxEgressPeerCellIDs {
			peers = peers[:maxEgressPeerCellIDs]
		}
		sev := maxEgressSeverity(a.severity, severityFromReasons(reasons))
		if sev == "" {
			sev = EgressCorrelationSeverityOK
		}
		out[c.accountID] = &CellEgressCorrelation{
			Severity:    sev,
			Reasons:     reasons,
			PeerCellIDs: peers,
		}
	}
	return out
}

func isAllowedEgressReason(r string) bool {
	return slices.Contains(canonicalEgressReasonOrder, r)
}

func normalizeEgressReasons(raw []string) []string {
	if len(raw) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(raw))
	for _, r := range raw {
		code := strings.TrimSpace(r)
		if isAllowedEgressReason(code) {
			seen[code] = struct{}{}
		}
	}
	if len(seen) == 0 {
		return nil
	}
	out := make([]string, 0, len(seen))
	for _, r := range canonicalEgressReasonOrder {
		if _, ok := seen[r]; ok {
			out = append(out, r)
		}
	}
	return out
}

func normalizeEgressSeverity(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case EgressCorrelationSeverityCritical:
		return EgressCorrelationSeverityCritical
	case EgressCorrelationSeverityWarning:
		return EgressCorrelationSeverityWarning
	case EgressCorrelationSeverityOK:
		return EgressCorrelationSeverityOK
	default:
		return ""
	}
}

func severityFromReasons(reasons []string) string {
	sev := EgressCorrelationSeverityOK
	for _, r := range reasons {
		switch r {
		case EgressReasonSameEgressIP, EgressReasonSameIPv4Slash24, EgressReasonTimezoneMismatch:
			return EgressCorrelationSeverityCritical
		case EgressReasonSameASNCluster, EgressReasonSameIPv4Slash16Cluster, EgressReasonBatchOnboardingCluster:
			sev = EgressCorrelationSeverityWarning
		}
	}
	return sev
}

func severityRank(sev string) int {
	switch sev {
	case EgressCorrelationSeverityCritical:
		return 3
	case EgressCorrelationSeverityWarning:
		return 2
	case EgressCorrelationSeverityOK:
		return 1
	default:
		return 0
	}
}

func maxEgressSeverity(a, b string) string {
	if severityRank(b) > severityRank(a) {
		return b
	}
	return a
}

func sanitizeEgressHashToken(raw string) string {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	if trimmed == "" || len(trimmed) > 64 {
		return ""
	}
	for _, r := range trimmed {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			continue
		}
		return ""
	}
	return trimmed
}

func sanitizeEgressASN(raw string) string {
	trimmed := strings.ToUpper(strings.TrimSpace(raw))
	if trimmed == "" || len(trimmed) > 32 {
		return ""
	}
	for _, r := range trimmed {
		if (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			continue
		}
		return ""
	}
	return trimmed
}

func sanitizeEgressTimezone(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || utf8.RuneCountInString(trimmed) > 64 {
		return ""
	}
	for _, r := range trimmed {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') ||
			r == '/' || r == '_' || r == '-' || r == '+' || r == '.' {
			continue
		}
		return ""
	}
	return trimmed
}

func sanitizeEgressTimestamp(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	if ts, err := time.Parse(time.RFC3339Nano, trimmed); err == nil {
		return ts.UTC().Format(time.RFC3339)
	}
	return ""
}

func sanitizePeerCellID(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || utf8.RuneCountInString(trimmed) > MaxIdentRunes {
		return ""
	}
	if strings.ContainsAny(trimmed, "@:/\\<> \t\r\n") {
		return ""
	}
	for _, r := range trimmed {
		if unicode.IsControl(r) || unicode.IsSpace(r) {
			return ""
		}
	}
	return trimmed
}

func sanitizePeerCellIDs(raw []string, selfCellID string) []string {
	if len(raw) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		id := sanitizePeerCellID(item)
		if id == "" || (selfCellID != "" && id == selfCellID) {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	if len(out) == 0 {
		return nil
	}
	sort.Strings(out)
	if len(out) > maxEgressPeerCellIDs {
		out = out[:maxEgressPeerCellIDs]
	}
	return out
}

func stringSliceFromAny(raw any) []string {
	switch v := raw.(type) {
	case []string:
		return append([]string(nil), v...)
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}
