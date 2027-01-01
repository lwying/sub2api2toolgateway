package cellgateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Wei-Shaw/sub2api/internal/domain"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

const (
	AccountTypeAPIKey = "apikey"
	StatusActive      = "active"

	SyncSchemaVersion           = 1
	MaxSyncBatchSize            = 200
	MaxIdentRunes               = 128
	MaxAccountNameLen           = 100
	MaxCarryoverReceiptsPerCell = 64
	MaxCarryoverIDLen           = 255
	CarryoverIDPrefix           = "agw-carry:"
)

// CallTierUsage carries per-call context-window tier aggregated token counters
// in frozen snake_case wire format across (0, 100000], (100000, 200000],
// (200000, 272000], and (272000, +inf) buckets.
type CallTierUsage struct {
	MaxTotalInput            int64 `json:"max_total_input"`
	InputTokens              int64 `json:"input_tokens"`
	OutputTokens             int64 `json:"output_tokens"`
	CacheReadInputTokens     int64 `json:"cache_read_input_tokens"`
	CacheCreationInputTokens int64 `json:"cache_creation_input_tokens"`
	CacheCreation5mTokens    int64 `json:"cache_creation_5m_tokens"`
	CacheCreation1hTokens    int64 `json:"cache_creation_1h_tokens"`
}

// CarryoverSettlementReceipt carries an out-of-band settled token summary for
// a bound ToolGateway session whose deferred tool_use usage could not be
// claimed on the next online HTTP hop (e.g., 95% strict 429 or abandoned run).
type CarryoverSettlementReceipt struct {
	CarryoverID              string          `json:"carryover_id"`
	SessionID                string          `json:"session_id"`
	Model                    string          `json:"model"`
	InputTokens              int64           `json:"input_tokens"`
	OutputTokens             int64           `json:"output_tokens"`
	CacheReadInputTokens     int64           `json:"cache_read_input_tokens"`
	CacheCreationInputTokens int64           `json:"cache_creation_input_tokens"`
	CacheCreation5mTokens    int64           `json:"cache_creation_5m_tokens"`
	CacheCreation1hTokens    int64           `json:"cache_creation_1h_tokens"`
	CallCount                int             `json:"call_count,omitempty"`
	MaxCallInputTokens       int64           `json:"max_call_input_tokens,omitempty"`
	CallTiers                []CallTierUsage `json:"call_tiers,omitempty"`
	ObservedAt               string          `json:"observed_at,omitempty"`
}

const (
	ClientRateLimitMessage          = "Current account has reached its rate limit. Please try starting a new conversation."
	ClientOverloadedMessage         = "Upstream service is temporarily overloaded. Please retry later."
	ClientServiceUnavailableMessage = "Service temporarily unavailable. Please retry later or start a new conversation."
	ClientServiceBusyMessage        = "Service is temporarily busy. Please retry later."
	ClientSessionBusyMessage        = "Another request is currently in progress for this conversation. Please wait a moment and retry."
)

var (
	ErrCellUnavailable        = errors.New(ClientServiceUnavailableMessage) //nolint:staticcheck // user-facing client sentence intentionally ends with a period
	ErrCellBusy               = errors.New(ClientServiceBusyMessage)        //nolint:staticcheck // user-facing client sentence intentionally ends with a period
	ErrCellSessionOwner       = errors.New("conversation not resumable")
	ErrInvalidCellSession     = errors.New("invalid conversation identifier")
	ErrClientOSNotAllowed     = errors.New("client operating system is not permitted for this group")
	ErrCellDialRefused        = errors.New("node_ingress_transport_error")
	ErrCellPreSendRejected    = errors.New("cell_pre_send_rejected")
	ErrIdempotencyKeyRequired = infraerrors.BadRequest("IDEMPOTENCY_KEY_REQUIRED", "idempotency key is required")
)

const defaultRetryAfterMaxSeconds = 300

// CooldownError describes an active bound-Cell rate-limit or overload cooldown.
type CooldownError struct {
	State  string
	Until  time.Time
	Reason string
}

func (e *CooldownError) Error() string {
	if e != nil && e.State == "overloaded" {
		return ClientOverloadedMessage
	}
	return ClientRateLimitMessage
}

func (e *CooldownError) Unwrap() error { return ErrCellUnavailable }

// RetryAfterSeconds converts time.Until(e.Until) into whole positive seconds capped by maxSeconds.
func (e *CooldownError) RetryAfterSeconds(maxSeconds int) int {
	return e.RetryAfterSecondsAt(time.Now(), maxSeconds)
}

// RetryAfterSecondsAt converts e.Until.Sub(now) into whole positive seconds capped by maxSeconds.
func (e *CooldownError) RetryAfterSecondsAt(now time.Time, maxSeconds int) int {
	if e == nil || e.Until.IsZero() {
		return 0
	}
	delay := e.Until.Sub(now)
	if delay <= 0 {
		return 0
	}
	if maxSeconds <= 0 {
		maxSeconds = defaultRetryAfterMaxSeconds
	}
	seconds := int(math.Ceil(delay.Seconds()))
	if seconds < 1 {
		seconds = 1
	}
	if seconds > maxSeconds {
		seconds = maxSeconds
	}
	return seconds
}

// ContinuationSyncReasons lists transient/draining node sync states that suspend
// fresh scheduling while still allowing an already admitted Cell to finish the
// exact owner's confirmed non-provisional run hold.
var ContinuationSyncReasons = [...]string{"draining_inflight", "gateway_unready", "role_unhealthy"}

// IsContinuationSyncReasonAllowed reports whether reason permits a confirmed bound continuation.
func IsContinuationSyncReasonAllowed(reason string) bool {
	for _, allowed := range ContinuationSyncReasons {
		if reason == allowed {
			return true
		}
	}
	return false
}

// IdempotencyKey is a validated non-empty operator idempotency token without control chars.
type IdempotencyKey string

// NewIdempotencyKey validates and constructs an IdempotencyKey.
func NewIdempotencyKey(raw string) (IdempotencyKey, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.ContainsFunc(trimmed, unicode.IsControl) {
		return "", ErrIdempotencyKeyRequired
	}
	return IdempotencyKey(trimmed), nil
}

// Validate checks that k was not bypassed with a zero or control-char cast.
func (k IdempotencyKey) Validate() (string, error) {
	parsed, err := NewIdempotencyKey(string(k))
	if err != nil {
		return "", err
	}
	return string(parsed), nil
}

// GroupMode classifies a traffic group's ToolGateway Cell composition.
type GroupMode int

const (
	GroupModeOrdinary GroupMode = iota
	GroupModeDedicated
	GroupModeMixed
)

// SessionKey identifies a conversation route and authenticated owner.
type SessionKey struct {
	Group int64
	User  int64
	ID    string
}

// ClientOS is the normalized read-only client workspace OS.
type ClientOS string

const (
	ClientOSUnknown ClientOS = "unknown"
	ClientOSWindows ClientOS = "windows"
	ClientOSMacOS   ClientOS = "macos"
	ClientOSLinux   ClientOS = "linux"
)

// ClientSurface is the normalized read-only client surface.
type ClientSurface string

const (
	ClientSurfaceAPI     ClientSurface = "api"
	ClientSurfaceCLI     ClientSurface = "cli"
	ClientSurfaceDesktop ClientSurface = "desktop"
)

// ClientEcosystem captures the read-only client OS and surface signature.
type ClientEcosystem struct {
	OS      ClientOS
	Surface ClientSurface
}

// CellPost describes an admitted HTTP segment reservation in the Cell ledger.
type CellPost struct {
	Model                          string
	ToolResult                     bool
	ToolWait                       bool
	PenetratesHardCooldown         bool
	Continuation                   bool
	HistoryForkSeed                bool
	Key                            SessionKey
	Account                        int64
	Target                         [32]byte
	Fence                          string
	CountOnly                      bool
	New                            bool
	SideRequest                    bool
	SubScope                       bool
	CreatedHold                    bool
	StickyPolicy                   *StickyPolicy
	PlatformSchedulingThreshold    int
	PlatformSchedulingThresholdSet bool
	ClientEcosystem                ClientEcosystem
}

// CanCheckCooldownException reports whether p is a bound tool_result continuation
// eligible to penetrate a transient cooldown when an active Run hold exists.
func (p CellPost) CanCheckCooldownException() bool {
	return !p.New && !p.CountOnly && p.ToolResult
}

// CellAccount is the Gin-free, service-free domain representation of a Cell account.
type CellAccount struct {
	ID                      int64
	Name                    string
	Notes                   *string
	Platform                string
	Type                    string
	Status                  string
	Schedulable             bool
	Concurrency             int
	Priority                int
	AutoPauseOnExpired      bool
	ExpiresAt               *time.Time
	RateLimitResetAt        *time.Time
	OverloadUntil           *time.Time
	TempUnschedulableUntil  *time.Time
	TempUnschedulableReason string
	QuotaExceeded           bool
	ProxyURL                string
	GroupIDs                []int64
	Credentials             map[string]any
	Extra                   map[string]any
}

// IsToolGateway reports whether a is an opt-in Anthropic APIKey ToolGateway Cell account.
func (a *CellAccount) IsToolGateway() bool {
	return a != nil &&
		a.Platform == domain.PlatformAnthropic &&
		a.Type == AccountTypeAPIKey &&
		ExtraBool(a.Extra, "tool_gateway_mode")
}

// IsActive reports whether the account status is active.
func (a *CellAccount) IsActive() bool {
	return a != nil && a.Status == StatusActive
}

// Credential reads a string value from Credentials.
func (a *CellAccount) Credential(key string) string {
	if a == nil || a.Credentials == nil {
		return ""
	}
	v, _ := a.Credentials[key].(string)
	return v
}

// ExtraString reads a string value from Extra.
func (a *CellAccount) ExtraString(key string) string {
	if a == nil || a.Extra == nil {
		return ""
	}
	v, _ := a.Extra[key].(string)
	return v
}

// HasControl reports whether Node Admin reverse-control credentials are configured.
func (a *CellAccount) HasControl() bool {
	return a.IsToolGateway() && a.Credential("control_base_url") != "" && a.Credential("node_control_token") != ""
}

// TargetDigest computes the 32-byte target destination digest matching PostgreSQL tool_gateway_target_digest.
func (a *CellAccount) TargetDigest() [32]byte {
	if a == nil {
		return [32]byte{}
	}
	cellID := a.ExtraString("cell_id")
	if a.Credential("cell_key_ciphertext") != "" && a.Credential("api_key") == "" {
		var digest [32]byte
		raw, err := hex.DecodeString(a.Credential("cell_target_digest"))
		if err == nil && len(raw) == len(digest) {
			copy(digest[:], raw)
		}
		return digest
	}
	return ComputeTargetDigest(a.Credential("base_url"), cellID, a.Credential("api_key"))
}

// TargetFingerprint returns the lowercase hex encoding of TargetDigest.
func (a *CellAccount) TargetFingerprint() string {
	d := a.TargetDigest()
	return hex.EncodeToString(d[:])
}

// ComputeTargetDigest returns SHA-256(origin + "\x00" + cellID + "\x00" + apiKey).
func ComputeTargetDigest(origin, cellID, apiKey string) [32]byte {
	return sha256.Sum256([]byte(origin + "\x00" + cellID + "\x00" + apiKey))
}

// ComputeTargetDigestHex returns hex(SHA-256(origin + "\x00" + cellID + "\x00" + apiKey)).
func ComputeTargetDigestHex(origin, cellID, apiKey string) string {
	d := ComputeTargetDigest(origin, cellID, apiKey)
	return hex.EncodeToString(d[:])
}

// HardCooldown reports whether a is in hard cooldown for requestedModel at now.
func (a *CellAccount) HardCooldown(requestedModel string, now time.Time) bool {
	return a.HardCooldownWithThreshold(requestedModel, now, 0)
}

// HardCooldownWithThreshold reports whether a is in hard cooldown (including
// account/platform scheduling threshold) for requestedModel at now.
func (a *CellAccount) HardCooldownWithThreshold(requestedModel string, now time.Time, platformThreshold int) bool {
	state, _ := a.HardCooldownDetailWithThreshold(requestedModel, now, platformThreshold)
	return state != ""
}

// HardCooldownDetail returns the active cooldown state ("rate_limited", "overloaded", "cooldown", etc.)
// and recovery deadline for requestedModel at now, or ("", zero) when not cooling down.
func (a *CellAccount) HardCooldownDetail(requestedModel string, now time.Time) (string, time.Time) {
	return a.HardCooldownDetailWithThreshold(requestedModel, now, 0)
}

// SchedulingThresholdDetail evaluates ONLY the subscription account_scheduling_threshold
// (account override > platform default) hard-stop cap for requestedModel at now.
// This gate is strictly zero-penetration and never exempted by in-flight tool_result holds.
func (a *CellAccount) SchedulingThresholdDetail(requestedModel string, now time.Time, platformThreshold int) (bool, time.Time) {
	if a == nil {
		return false, time.Time{}
	}
	return EvaluateSchedulingThresholdCooldown(
		a.ID,
		a.Credentials,
		a.Extra,
		a.requestedModelFamilies(requestedModel),
		now,
		platformThreshold,
	)
}

// BaseHardCooldownDetail evaluates ONLY transient upstream/model cooldowns
// (upstream_health, model_rate_limits, RateLimitResetAt, OverloadUntil),
// excluding subscription account_scheduling_threshold.
func (a *CellAccount) BaseHardCooldownDetail(requestedModel string, now time.Time) (string, time.Time) {
	if a == nil {
		return "", time.Time{}
	}
	return a.baseHardCooldownDetail(requestedModel, now)
}

// HardCooldownDetailWithThreshold merges upstream/model cooldowns with the read-only
// subscription account_scheduling_threshold hard cap, returning the active cooldown
// state and latest effective recovery deadline.
func (a *CellAccount) HardCooldownDetailWithThreshold(requestedModel string, now time.Time, platformThreshold int) (string, time.Time) {
	if a == nil {
		return "", time.Time{}
	}
	baseState, baseUntil := a.BaseHardCooldownDetail(requestedModel, now)
	threshActive, threshUntil := a.SchedulingThresholdDetail(requestedModel, now, platformThreshold)
	if !threshActive {
		return baseState, baseUntil
	}
	if baseState == "" {
		return "rate_limited", threshUntil
	}
	if threshUntil.After(baseUntil) {
		return "rate_limited", threshUntil
	}
	return baseState, baseUntil
}

func (a *CellAccount) requestedModelFamilies(requestedModel string) []string {
	trimmed := strings.TrimSpace(requestedModel)
	if trimmed == "" {
		return nil
	}
	var out []string
	if fam := modelFamily(trimmed); fam != "" {
		out = append(out, fam)
	}
	if mapped, ok := a.ResolveMappedModelNormalized(trimmed); ok && mapped != "" {
		if fam := modelFamily(mapped); fam != "" && (len(out) == 0 || out[0] != fam) {
			out = append(out, fam)
		}
	}
	return out
}

func (a *CellAccount) baseHardCooldownDetail(requestedModel string, now time.Time) (string, time.Time) {
	health, _ := a.Extra["upstream_health"].(map[string]any)
	models, _ := health["model_cooldowns"].(map[string]any)
	model, _ := models[requestedModel].(map[string]any)
	family, _ := models[modelFamily(requestedModel)].(map[string]any)
	for _, cd := range []map[string]any{health, model, family} {
		if IsCooldownActive(cd, now) {
			raw, _ := cd["until"].(string)
			until, _ := time.Parse(time.RFC3339Nano, raw)
			state, _ := cd["state"].(string)
			reason, _ := cd["reason_code"].(string)
			if state == "cooldown" {
				switch reason {
				case "rate_limit", "rate_limited":
					state = "rate_limited"
				case "overloaded":
					state = "overloaded"
				}
			}
			return state, until
		}
	}
	if mrl, ok := a.Extra["model_rate_limits"].(map[string]any); ok && len(mrl) > 0 {
		for _, candidateKey := range a.modelRateLimitKeys(requestedModel) {
			if entry, ok := mrl[candidateKey].(map[string]any); ok {
				if raw, ok := entry["rate_limit_reset_at"].(string); ok && strings.TrimSpace(raw) != "" {
					if resetAt, err := time.Parse(time.RFC3339, strings.TrimSpace(raw)); err == nil && now.Before(resetAt) {
						return "rate_limited", resetAt
					}
					if resetAt, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(raw)); err == nil && now.Before(resetAt) {
						return "rate_limited", resetAt
					}
				}
			}
		}
	}
	if a.RateLimitResetAt != nil && now.Before(*a.RateLimitResetAt) {
		return "rate_limited", *a.RateLimitResetAt
	}
	if a.OverloadUntil != nil && now.Before(*a.OverloadUntil) {
		return "overloaded", *a.OverloadUntil
	}
	return "", time.Time{}
}

func (a *CellAccount) modelRateLimitKeys(requestedModel string) []string {
	trimmed := strings.TrimSpace(requestedModel)
	if trimmed == "" {
		return nil
	}
	keys := []string{trimmed, strings.ToLower(trimmed)}
	if mapped, ok := a.ResolveMappedModelNormalized(trimmed); ok && mapped != "" {
		keys = append(keys, mapped, strings.ToLower(mapped))
	}
	if fam := modelFamily(trimmed); fam != "" {
		keys = append(keys, fam)
	}
	return keys
}

// IsInterceptWarmupEnabled reports whether warmup/suggestion local interception is enabled in Credentials.
func (a *CellAccount) IsInterceptWarmupEnabled() bool {
	if a == nil || a.Credentials == nil {
		return false
	}
	v, _ := a.Credentials["intercept_warmup_requests"].(bool)
	return v
}

// IsNonResidentialTestLogin reports whether login-mode account carries non_residential_test=true.
func (a *CellAccount) IsNonResidentialTestLogin() bool {
	if a == nil || strings.EqualFold(strings.TrimSpace(a.ExtraString("auth_mode")), "env") {
		return false
	}
	return ExtraBool(a.Extra, "non_residential_test")
}

// CacheTTLOverrideTarget returns ("5m"|"1h", true) when cache_ttl_override_enabled is set on Extra.
func (a *CellAccount) CacheTTLOverrideTarget() (string, bool) {
	if a == nil || !ExtraBool(a.Extra, "cache_ttl_override_enabled") {
		return "", false
	}
	if strings.TrimSpace(a.ExtraString("cache_ttl_override_target")) == "1h" {
		return "1h", true
	}
	return "5m", true
}

// ModelMapping extracts any configured model_mapping map from Credentials.
func (a *CellAccount) ModelMapping() map[string]string {
	if a == nil || a.Credentials == nil {
		return nil
	}
	raw, ok := a.Credentials["model_mapping"]
	if !ok || raw == nil {
		return nil
	}
	switch m := raw.(type) {
	case map[string]string:
		if len(m) == 0 {
			return nil
		}
		return m
	case map[string]any:
		out := make(map[string]string, len(m))
		for k, v := range m {
			if s, ok := v.(string); ok {
				out[k] = s
			}
		}
		if len(out) == 0 {
			return nil
		}
		return out
	default:
		return nil
	}
}

// ResolveMappedModel matches requestedModel against exact or prefix-wildcard model_mapping rules.
func (a *CellAccount) ResolveMappedModel(requestedModel string) (string, bool) {
	mapping := a.ModelMapping()
	if len(mapping) == 0 {
		return "", false
	}
	if mapped, ok := mapping[requestedModel]; ok {
		return mapped, true
	}
	bestPrefixLen := -1
	bestTarget := ""
	bestPattern := ""
	matched := false
	for pattern, target := range mapping {
		if !strings.HasSuffix(pattern, "*") {
			continue
		}
		prefix := strings.TrimSuffix(pattern, "*")
		if strings.HasPrefix(requestedModel, prefix) {
			pLen := len(prefix)
			if pLen > bestPrefixLen || (pLen == bestPrefixLen && pattern < bestPattern) {
				bestPrefixLen = pLen
				bestTarget = target
				bestPattern = pattern
				matched = true
			}
		}
	}
	if matched {
		return bestTarget, true
	}
	return "", false
}

func modelFamily(model string) string {
	lower := strings.ToLower(model)
	for _, f := range []string{"opus", "sonnet", "haiku", "fable"} {
		if strings.Contains(lower, f) {
			return f
		}
	}
	return ""
}

// IsAccountSchedulingThresholdTempReason reports whether rawReason came from
// account_scheduling_threshold (JSON payload {"source":"account_scheduling_threshold",...}
// or legacy bare string). Such legacy rows never hard-reject ToolGateway Cells as 503.
func IsAccountSchedulingThresholdTempReason(rawReason string) bool {
	trimmed := strings.TrimSpace(rawReason)
	if trimmed == "" {
		return false
	}
	if strings.EqualFold(trimmed, "account_scheduling_threshold") {
		return true
	}
	var payload struct {
		Source string `json:"source"`
	}
	if err := json.Unmarshal([]byte(trimmed), &payload); err != nil {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(payload.Source), "account_scheduling_threshold")
}

// Admits evaluates row-locked Cell admission for p at now, incorporating Query 2
// traffic-group Sticky-only evaluation with wasGroupSticky when p.New is true.
// SchedulingThresholdDetail is enforced unconditionally before PenetratesHardCooldown.
func (a *CellAccount) Admits(p CellPost, now time.Time, wasGroupSticky bool) bool {
	if !a.admitsPost(p, now, wasGroupSticky) {
		return false
	}
	if threshActive, _ := a.SchedulingThresholdDetail(p.Model, now, p.PlatformSchedulingThreshold); threshActive {
		return false
	}
	if p.PenetratesHardCooldown {
		return true
	}
	if !NodeSchedulable(a.Extra) {
		return false
	}
	baseState, _ := a.BaseHardCooldownDetail(p.Model, now)
	return baseState == ""
}

// AdmitsPost evaluates the non-cooldown Cell eligibility gate for p at now.
func (a *CellAccount) AdmitsPost(p CellPost, now time.Time, wasGroupSticky bool) bool {
	return a.admitsPost(p, now, wasGroupSticky)
}

// SupportsHistoryForkExtra reports whether a Cell's Extra metadata allows
// history-seeded /fork session starts. Legacy nodes that omit history_fork and
// main_only default to true for rolling-upgrade backward compatibility.
func SupportsHistoryForkExtra(extra map[string]any) bool {
	if ExtraBool(extra, "main_only") {
		return false
	}
	if extra != nil {
		if raw, exists := extra["history_fork"]; exists && raw != nil {
			if b, ok := raw.(bool); ok {
				return b
			}
		}
	}
	return true
}

// SupportsHistoryFork reports whether this Cell accepts history-seeded /fork starts.
func (a *CellAccount) SupportsHistoryFork() bool {
	if a == nil {
		return false
	}
	return SupportsHistoryForkExtra(a.Extra)
}

func (a *CellAccount) admitsStructuralPost(p CellPost, now time.Time) bool {
	if !a.IsToolGateway() || !a.IsActive() || !a.Schedulable || ExtraBool(a.Extra, "route_auth_failed") ||
		(a.AutoPauseOnExpired && a.ExpiresAt != nil && !now.Before(*a.ExpiresAt)) {
		return false
	}
	if !NodeSchedulable(a.Extra) && (!p.CanCheckCooldownException() || !IsContinuationSyncReasonAllowed(NodeReason(a.Extra))) {
		return false
	}
	if ExtraBool(a.Extra, "duplicate_subject_conflict") || ExtraBool(a.Extra, "non_residential_test_blocked") {
		return false
	}
	health, _ := a.Extra["upstream_health"].(map[string]any)
	switch IdentityState(a.Extra) {
	case "identity_changed", "duplicate_subject", "signed_out":
		return false
	}
	if health["state"] == "action_required" ||
		(a.TempUnschedulableUntil != nil && now.Before(*a.TempUnschedulableUntil) && !IsAccountSchedulingThresholdTempReason(a.TempUnschedulableReason)) {
		return false
	}
	if a.QuotaExceeded {
		return false
	}
	if p.New && p.HistoryForkSeed && !a.SupportsHistoryFork() {
		return false
	}
	return true
}

func (a *CellAccount) admitsPost(p CellPost, now time.Time, wasGroupSticky bool) bool {
	if !a.admitsStructuralPost(p, now) {
		return false
	}
	if p.New && EvaluateTrafficGroupStickyOnlyWithConcurrency(a.ID, a.Extra, a.Concurrency, now, p.StickyPolicy, wasGroupSticky) {
		return false
	}
	return true
}

// ActivitySnapshot summarizes active holds, total non-expired physical holds
// (including terminal_seen 5-minute short fences), and recent (2h) distinct users for one Cell.
type ActivitySnapshot struct {
	ActiveHolds           int
	TotalHolds            int
	Recent2hDistinctUsers int
}

// WarmAffinityEntry describes one Cell in a user's affinity history.
type WarmAffinityEntry struct {
	AccountID         int64
	HasActiveUserHold bool
	LastSeenAt        time.Time
	Rank              int
}

// FleetSnapshotRequest specifies parameters for reading a point-in-time fleet view.
type FleetSnapshotRequest struct {
	GroupID             int64
	UserID              int64
	SessionID           string
	CandidateAccountIDs []int64
}

// FleetSnapshot provides a unified read view for candidate scheduling and sticky latches.
type FleetSnapshot struct {
	Mode           GroupMode
	BoundAccountID int64
	Accounts       []CellAccount
	TenantAffinity []int64
	WarmAffinity   []WarmAffinityEntry
	Activity       map[int64]ActivitySnapshot
	StickyLatches  map[int64]bool
}

// LeaseRequest specifies the target Cell account and post metadata for SelectAndLease.
type LeaseRequest struct {
	Post  CellPost
	Bound bool
}

// AdmissionReceipt describes the outcome of explicitly admitting a Cell account.
type AdmissionReceipt struct {
	AccountID       int64  `json:"account_id"`
	CellID          string `json:"cell_id"`
	Admitted        bool   `json:"admitted"`
	AlreadyAdmitted bool   `json:"already_admitted"`
	ConfirmedAt     string `json:"confirmed_at"`
}

// CellHealthTelemetry bundles the 13 ASH-T03 self-heal and readiness fields
// synced from nodeadm to sub2api across service and repository boundaries.
type CellHealthTelemetry struct {
	AllRolesRunning         *bool      `json:"all_roles_running,omitempty"`
	NeedsRecover            *bool      `json:"needs_recover,omitempty"`
	ReadinessLatch          string     `json:"readiness_latch,omitempty"`
	RunsUnknown             *bool      `json:"runs_unknown,omitempty"`
	UnreconciledCount       *int       `json:"unreconciled_count,omitempty"`
	SafeReconcilableCount   *int       `json:"safe_reconcilable_count,omitempty"`
	ActiveRunCount          *int       `json:"active_run_count,omitempty"`
	MaxApprovalWaitMS       *int64     `json:"max_approval_wait_ms,omitempty"`
	AutoHealState           string     `json:"auto_heal_state,omitempty"`
	AutoHealAttempts        *int       `json:"auto_heal_attempts,omitempty"`
	LastAutoHealAt          *time.Time `json:"last_auto_heal_at,omitempty"`
	LastAutoHealError       string     `json:"last_auto_heal_error,omitempty"`
	NodeControlCapabilities []string   `json:"node_control_capabilities,omitempty"`
}

func (t CellHealthTelemetry) clone() CellHealthTelemetry {
	out := t
	out.NodeControlCapabilities = append([]string(nil), t.NodeControlCapabilities...)
	return out
}

// NodeSyncCellInput represents one Cell entry in a Node Admin sync bundle.
type NodeSyncCellInput struct {
	ConfigGeneration         int64          `json:"config_generation,omitempty"`
	AccountBindingGeneration int64          `json:"account_binding_generation,omitempty"`
	Revision                 int64          `json:"revision,omitempty"`
	ObservedAt               string         `json:"observed_at,omitempty"`
	AuthMode                 *string        `json:"auth_mode,omitempty"`
	SubscriptionType         *string        `json:"subscription_type,omitempty"`
	SubscriptionTier         *string        `json:"subscription_tier,omitempty"`
	Note                     *string        `json:"note,omitempty"`
	LoginExpiresAt           *string        `json:"login_expires_at,omitempty"`
	LoginExpiresSupported    *bool          `json:"login_expires_supported,omitempty"`
	SubjectHash              *string        `json:"subject_hash,omitempty"`
	IdentityState            *string        `json:"identity_state,omitempty"`
	NodeSchedulable          *bool          `json:"node_schedulable,omitempty"`
	NodeReason               *string        `json:"node_reason,omitempty"`
	UpstreamHealth           map[string]any `json:"upstream_health,omitempty"`
	QuotaSnapshot            map[string]any `json:"quota_snapshot,omitempty"`
	ResetCredits             map[string]any `json:"reset_credits,omitempty"`
	ResetCreditsSummary      map[string]any `json:"reset_credits_summary,omitempty"`
	OperationID              string         `json:"operation_id,omitempty"`
	CellID                   string         `json:"cell_id"`
	Name                     string         `json:"name,omitempty"`
	APIKey                   string         `json:"api_key,omitempty"`
	Concurrency              int            `json:"concurrency,omitempty"`
	MaxScopes                int            `json:"max_scopes,omitempty"`
	MaxMainSessions          int            `json:"max_main_sessions,omitempty"`
	Schedulable              *bool          `json:"schedulable,omitempty"`
	Reason                   string         `json:"reason,omitempty"`
	FreshEmptyVolume         bool           `json:"fresh_empty_volume,omitempty"`
	NonResidentialTest       *bool          `json:"non_residential_test,omitempty"`
	HistoryFork              *bool          `json:"history_fork,omitempty"`
	MainOnly                 *bool          `json:"main_only,omitempty"`
	StickyOnlyEnterPercent   *float64               `json:"sticky_only_enter_percent,omitempty"`
	StickyOnlyExitPercent    *float64               `json:"sticky_only_exit_percent,omitempty"`
	EgressFingerprint        *CellEgressFingerprint `json:"egress_fingerprint,omitempty"`
	EgressCorrelation        *CellEgressCorrelation `json:"egress_correlation,omitempty"`
	CellHealthTelemetry
	CarryoverReceipts []CarryoverSettlementReceipt `json:"carryover_receipts,omitempty"`
}

// SanitizeTelemetryString strips control characters, trims whitespace, and
// bounds the value to at most 256 runes.
func SanitizeTelemetryString(raw string) string {
	cleaned := strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return -1
		}
		return r
	}, strings.TrimSpace(raw))
	if utf8.RuneCountInString(cleaned) > 256 {
		return string([]rune(cleaned)[:256])
	}
	return cleaned
}

// SanitizeCapabilities filters, deduplicates, and caps capability labels to 32 entries.
func SanitizeCapabilities(raw []string) []string {
	if len(raw) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, s := range raw {
		code := SafeCode(s)
		if code == "" {
			continue
		}
		if _, dup := seen[code]; dup {
			continue
		}
		seen[code] = struct{}{}
		out = append(out, code)
		if len(out) >= 32 {
			break
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (c NodeSyncCellInput) HealthTelemetry() CellHealthTelemetry {
	return c.clone()
}

func (c *NodeSyncCellInput) SetHealthTelemetry(t CellHealthTelemetry) {
	c.CellHealthTelemetry = t.clone()
}

// Projection projects NodeSyncCellInput into accounts.extra patch fields.
// Node-level sticky thresholds are written strictly to node_sticky_only_* (setting
// nil when omitted to clear old node baselines) so admin overrides are never clobbered.
func (c NodeSyncCellInput) Projection() map[string]any {
	patch := make(map[string]any)
	for key, value := range map[string]int64{
		"config_generation":          c.ConfigGeneration,
		"account_binding_generation": c.AccountBindingGeneration,
		"revision":                   c.Revision,
	} {
		if value > 0 {
			patch[key] = value
		}
	}
	if c.ObservedAt != "" {
		patch["observed_at"] = c.ObservedAt
	}
	if c.NodeSchedulable != nil {
		patch["node_schedulable"] = *c.NodeSchedulable
	} else if c.Schedulable != nil {
		patch["node_schedulable"] = *c.Schedulable
	}
	if c.NodeReason != nil {
		patch["node_reason"] = SafeCode(*c.NodeReason)
		patch["sync_reason"] = patch["node_reason"]
	} else if c.Schedulable != nil || c.Reason != "" {
		patch["node_reason"] = SafeCode(c.Reason)
		patch["sync_reason"] = patch["node_reason"]
	}
	for key, value := range map[string]*string{
		"auth_mode":         c.AuthMode,
		"subscription_type": c.SubscriptionType,
		"login_expires_at":  c.LoginExpiresAt,
		"subject_hash":      c.SubjectHash,
		"identity_state":    c.IdentityState,
	} {
		if value != nil {
			safe := SafeCode(*value)
			if key == "subject_hash" {
				if normalized := NormalizeSubjectHash(safe); normalized != "" {
					safe = normalized
				}
			}
			patch[key] = safe
		}
	}
	if c.NonResidentialTest != nil {
		patch["non_residential_test"] = *c.NonResidentialTest
	}
	if c.HistoryFork != nil {
		patch["history_fork"] = *c.HistoryFork
	}
	if c.MainOnly != nil {
		patch["main_only"] = *c.MainOnly
	}
	if c.StickyOnlyEnterPercent != nil {
		patch[NodeStickyEnterExtraKey] = *c.StickyOnlyEnterPercent
	} else {
		patch[NodeStickyEnterExtraKey] = nil
	}
	if c.StickyOnlyExitPercent != nil {
		patch[NodeStickyExitExtraKey] = *c.StickyOnlyExitPercent
	} else {
		patch[NodeStickyExitExtraKey] = nil
	}
	if c.LoginExpiresSupported != nil {
		patch["login_expires_supported"] = *c.LoginExpiresSupported
		if !*c.LoginExpiresSupported && c.LoginExpiresAt == nil {
			patch["login_expires_at"] = nil
		}
	}
	resetCredits := c.ResetCredits
	if resetCredits == nil {
		resetCredits = c.ResetCreditsSummary
	}
	for key, value := range map[string]map[string]any{
		"upstream_health": c.UpstreamHealth,
		"quota_snapshot":  c.QuotaSnapshot,
		"reset_credits":   resetCredits,
	} {
		if value != nil {
			patch[key] = PublicSnapshot(key, value)
		}
	}
	if c.SubscriptionTier != nil {
		if tier := NormalizeCellSubscriptionTier(*c.SubscriptionTier); tier != "" {
			patch[SubscriptionTierExtraKey] = tier
		}
	}
	if _, hasTier := patch[SubscriptionTierExtraKey]; !hasTier {
		if snap, ok := patch["quota_snapshot"].(map[string]any); ok && snap != nil {
			if rawTier, ok := snap[SubscriptionTierExtraKey].(string); ok {
				if tier := NormalizeCellSubscriptionTier(rawTier); tier != "" {
					patch[SubscriptionTierExtraKey] = tier
				}
			}
		}
	}
	if c.Note != nil {
		sanitized := SanitizeCellNote(*c.Note)
		if sanitized == "" {
			patch[CellNoteExtraKey] = nil
		} else {
			patch[CellNoteExtraKey] = sanitized
		}
	}
	if c.AllRolesRunning != nil {
		patch["all_roles_running"] = *c.AllRolesRunning
	}
	if c.NeedsRecover != nil {
		patch["needs_recover"] = *c.NeedsRecover
	}
	if c.RunsUnknown != nil || strings.TrimSpace(c.ReadinessLatch) != "" {
		patch["readiness_latch"] = SafeCode(SanitizeTelemetryString(c.ReadinessLatch))
	}
	if c.RunsUnknown != nil {
		patch["runs_unknown"] = *c.RunsUnknown
	}
	if c.UnreconciledCount != nil {
		patch["unreconciled_count"] = *c.UnreconciledCount
	}
	if c.SafeReconcilableCount != nil {
		patch["safe_reconcilable_count"] = *c.SafeReconcilableCount
	}
	if c.ActiveRunCount != nil {
		patch["active_run_count"] = *c.ActiveRunCount
	}
	if c.MaxApprovalWaitMS != nil {
		patch["max_approval_wait_ms"] = *c.MaxApprovalWaitMS
	}
	healState := strings.TrimSpace(c.AutoHealState)
	if healState != "" {
		patch["auto_heal_state"] = SafeCode(healState)
	}
	if c.AutoHealAttempts != nil {
		patch["auto_heal_attempts"] = *c.AutoHealAttempts
	}
	if c.LastAutoHealAt != nil {
		patch["last_auto_heal_at"] = c.LastAutoHealAt.UTC().Format(time.RFC3339Nano)
	} else if healState == "idle" {
		patch["last_auto_heal_at"] = nil
	}
	if c.RunsUnknown != nil || c.AutoHealState != "" || c.AllRolesRunning != nil || strings.TrimSpace(c.LastAutoHealError) != "" {
		patch["last_auto_heal_error"] = SanitizeTelemetryString(c.LastAutoHealError)
	}
	if caps := SanitizeCapabilities(c.NodeControlCapabilities); len(caps) > 0 {
		patch["node_control_capabilities"] = caps
	}
	projAuthMode, _ := patch["auth_mode"].(string)
	projNodeReason, _ := patch["node_reason"].(string)
	clearEgress := (projAuthMode != "" && !strings.EqualFold(strings.TrimSpace(projAuthMode), "login")) ||
		IsCellInactiveLifecycleReason(projNodeReason)
	if clearEgress {
		patch[EgressFingerprintExtraKey] = nil
		patch[EgressCorrelationExtraKey] = nil
	} else {
		if fp := SanitizeEgressFingerprint(c.EgressFingerprint); fp != nil {
			patch[EgressFingerprintExtraKey] = fp.ToMap()
		}
		if corr := SanitizeEgressCorrelation(c.EgressCorrelation); corr != nil {
			patch[EgressCorrelationExtraKey] = corr.ToMap()
		}
	}
	// Hard circuit-breaker gate: CellNodeSchedulable() reads only the boolean
	// extra["node_schedulable"], so force it false whenever circuit_open is set.
	if reasonStr, _ := patch["node_reason"].(string); healState == "circuit_open" || reasonStr == "auto_heal_circuit_open" {
		patch["node_schedulable"] = false
		if reasonStr == "" || (healState == "circuit_open" && reasonStr == "ready") {
			patch["node_reason"] = "auto_heal_circuit_open"
			patch["sync_reason"] = "auto_heal_circuit_open"
		}
	}
	return patch
}

// NodeSyncBatch is a validated or raw batch of Cells pushed by Node Admin.
type NodeSyncBatch struct {
	ControlBaseURL         string              `json:"control_base_url,omitempty"`
	NodeControlToken       string              `json:"node_control_token,omitempty"`
	SnapshotOnly           bool                `json:"snapshot_only,omitempty"`
	SchemaVersion          int                 `json:"schema_version"`
	NodeID                 string              `json:"node_id"`
	IngressBaseURL         string              `json:"ingress_base_url"`
	TargetGroupID          int64               `json:"target_group_id"`
	StickyOnlyEnterPercent *float64            `json:"sticky_only_enter_percent,omitempty"`
	StickyOnlyExitPercent  *float64            `json:"sticky_only_exit_percent,omitempty"`
	Cells                  []NodeSyncCellInput `json:"cells"`
}

// NodeSyncItemResult reports the per-Cell outcome of SyncNodeBatch.
type NodeSyncItemResult struct {
	Stale               bool     `json:"stale,omitempty"`
	KeySHA256           string   `json:"key_sha256,omitempty"`
	CellID              string   `json:"cell_id"`
	AccountID           int64    `json:"account_id,omitempty"`
	Name                string   `json:"name,omitempty"`
	Schedulable         bool     `json:"schedulable"`
	Action              string   `json:"action"`
	CredentialUpdated   bool     `json:"credential_updated,omitempty"`
	Admitted            bool     `json:"admitted,omitempty"`
	Message             string   `json:"message,omitempty"`
	SettledCarryoverIDs []string `json:"settled_carryover_ids,omitempty"`
	GroupIDs            []int64  `json:"-"`
}

// NodeSyncReceipt summarizes the applied SyncNodeBatch transaction.
type NodeSyncReceipt struct {
	NodeID  string               `json:"node_id"`
	Created int                  `json:"created"`
	Updated int                  `json:"updated"`
	Skipped int                  `json:"skipped"`
	Items   []NodeSyncItemResult `json:"items"`
}

// FleetStatusMaps batches admission booleans and active non-expired run-hold counts.
type FleetStatusMaps struct {
	Admitted       map[int64]bool
	ActiveRunHolds map[int64]int
}

// PreflightVerdict is the router-level pre-queue result of Turnstile.Preflight.
type PreflightVerdict struct {
	Mode                  GroupMode
	Dedicated             bool
	SuppressWaitHeartbeat bool
}

// UpstreamErrorEvent carries Gin-free observability metadata for Cell upstream HTTP/transport errors.
type UpstreamErrorEvent struct {
	AccountID      int64
	AccountName    string
	Platform       string
	StatusCode     int
	Headers        http.Header
	Body           []byte
	RequestID      string
	SegmentOutcome string
	Kind           string
	Message        string
}

// DeferredCarryoverEvent carries metadata when a stateful bound ToolGateway
// Cell stream suppresses BillingSourceSSEFallback on a post-disconnect drain
// timeout so the host can log deferred_carryover telemetry and persist a
// 0-token attribution anchor row for out-of-band /cells/sync carryover.
type DeferredCarryoverEvent struct {
	AccountID    int64
	SessionID    string
	RequestID    string
	Model        string
	Stream       bool
	Elapsed      time.Duration
	FirstTokenMs *int
	RawUsage     BillingUsage
	StopReason   string
	ToolWait     bool
	TurnTerminal bool
}

// RedactSessionIDPrefix returns at most the first 8 runes of a trimmed session
// identifier so structured logs never expose full conversation IDs.
func RedactSessionIDPrefix(sessionID string) string {
	trimmed := strings.TrimSpace(sessionID)
	if trimmed == "" {
		return ""
	}
	runes := []rune(trimmed)
	if len(runes) > 8 {
		return string(runes[:8])
	}
	return trimmed
}

// SegmentHooks bridges optional host policy, slot, transport, and telemetry callbacks without Gin/service coupling.
type SegmentHooks struct {
	ValidateGroupAndPlatform      func(ctx context.Context, groupID int64, model string) (context.Context, error)
	GroupStickyPolicy             func(ctx context.Context, groupID int64) *StickyPolicy
	PlatformSchedulingThreshold   func(ctx context.Context) int
	ResolveUserIntensity          func(ctx context.Context, userID int64) string
	ListCandidateAccounts         func(ctx context.Context, groupID int64, model string) ([]CellAccount, bool, error)
	ResolveAuthoritativeAccount   func(ctx context.Context, accountID int64) (*CellAccount, bool, error)
	IsAccountHostEligible         func(ctx context.Context, account *CellAccount, groupID int64, model string, isNew bool) bool
	CheckAccountModeration        func(ctx context.Context, accountID int64) bool
	TryInterceptWarmup            func(account *CellAccount) bool
	AcquireAccountSlot            func(ctx context.Context, accountID int64, maxConcurrency int) (acquired bool, release func(), err error)
	CheckProfitVeto               func(ctx context.Context, accountID int64) (vetoed bool, reason string)
	DoIngress                     func(ctx context.Context, account *CellAccount, req *http.Request) (*http.Response, error)
	EstimateCountTokens           func(body []byte) (int, error)
	FilterResponseHeaders         func(dst, src http.Header)
	OnAccountSelected             func(account *CellAccount)
	OnUpstreamError               func(ev UpstreamErrorEvent)
	OnResponsePayload             func(statusCode int, payload []byte, usage *BillingUsage)
	OnStreamError                 func(errType, message string, statusCode int)
	OnClientBusinessLimited       func(reason string)
	OnRoutingCapacityLimited      func()
	OnClientDisconnectedPreHeader func()
	OnDeferredCarryover           func(ev DeferredCarryoverEvent)
	OnUpdateSessionWindow         func(ctx context.Context, accountID int64, headers http.Header)
	OnStreamTimeout               func(ctx context.Context, accountID int64, model string)
	OnModelNotFound               func(accountID int64, model string)
}

// SegmentRequest is the Gin-free data-plane segment envelope for Turnstile.HandleSegment.
type SegmentRequest struct {
	GroupID            *int64
	UserID             int64
	Path               string
	Subpath            string
	RawQuery           string
	ForceQuery         bool
	ProtoMajor         int
	Header             http.Header
	Body               []byte
	Model              string
	Stream             bool
	StreamStarted      bool
	CountOnly          bool
	MaxAccountSwitches int
	Response           http.ResponseWriter
	Hooks              SegmentHooks
}

const (
	BillingSourceAGWBillable       = "agw_billable"
	BillingSourceSSEFallback       = "sse_fallback"
	BillingSourceZeroBillable      = "zero_billable"
	BillingSourceDeferredCarryover = "deferred_carryover"
)

// BillingUsage carries observed Anthropic token usage for mandatory Cell billing.
type BillingUsage struct {
	InputTokens              int
	OutputTokens             int
	CacheReadInputTokens     int
	CacheCreationInputTokens int
	CacheCreation5mTokens    int
	CacheCreation1hTokens    int
	CallCount                int             `json:"call_count,omitempty"`
	MaxCallInputTokens       int64           `json:"max_call_input_tokens,omitempty"`
	CallTiers                []CallTierUsage `json:"call_tiers,omitempty"`
	CallTiersMalformed       bool            `json:"-"`
	DurationMs               int64
	FirstTokenMs             int `json:"first_token_ms,omitempty"`
	Model                    string
}

// HasObservedTokens reports whether any billable token bucket is positive.
func (u BillingUsage) HasObservedTokens() bool {
	return u.InputTokens > 0 ||
		u.OutputTokens > 0 ||
		u.CacheReadInputTokens > 0 ||
		u.CacheCreationInputTokens > 0 ||
		u.CacheCreation5mTokens > 0 ||
		u.CacheCreation1hTokens > 0
}

// BillingReceipt carries mandatory post-segment billing metadata (never ForceCacheBilling).
type BillingReceipt struct {
	AccountID                     int64
	SessionID                     string
	RequestID                     string
	Model                         string
	UpstreamModel                 string
	UpstreamResponseModel         string
	UpstreamResponseModelConflict bool
	UpstreamResponseServiceTier   string
	ServiceTier                   string
	Stream                        bool
	ClientDisconnect              bool
	Elapsed                       time.Duration
	Duration                      time.Duration
	FirstTokenMs                  *int
	Usage                         BillingUsage
	RawUsage                      BillingUsage
	BillingSource                 string
	StopReason                    string
	ToolWait                      bool
	TurnTerminal                  bool
	ZeroBillable                  bool
	UpstreamHeaders               http.Header
}

// SecretEncryptor seals and unseals Cell API keys at rest.
type SecretEncryptor interface {
	Encrypt(plaintext string) (string, error)
	Decrypt(ciphertext string) (string, error)
}

// QueueWaiter coordinates bounded FIFO waiting for group Cell capacity.
type QueueWaiter interface {
	First(ctx context.Context) (bool, error)
	Wait(ctx context.Context) error
	Close()
}

// ControlAction identifies one of the Node Admin reverse-control endpoints.
type ControlAction string

const (
	ControlActionRefreshUsage        ControlAction = "refresh-usage"
	ControlActionInspectResetCredits ControlAction = "reset-credits"
	ControlActionRedeemResetCredit   ControlAction = "reset-credits/redeem"
	ControlActionClearUpstreamState  ControlAction = "clear-upstream-state"
	ControlActionHealthDetail        ControlAction = "health-detail"
	ControlActionReconcileHistory    ControlAction = "reconcile-history"
	ControlActionRecover             ControlAction = "recover"
	ControlActionResetLedger         ControlAction = "reset-ledger"
	ControlActionStopRun             ControlAction = "stop-run"
	ControlActionGetSelfHealPolicy   ControlAction = "self-heal-policy"
	ControlActionSetSelfHealPolicy   ControlAction = "self-heal-policy-write"
)

// ControlCallRequest describes an outbound Node Admin reverse-control HTTP call.
type ControlCallRequest struct {
	ControlBaseURL   string
	NodeControlToken string
	CellID           string
	Action           ControlAction
	IdempotencyKey   IdempotencyKey
	Force            bool
	Body             map[string]any
	CorrelationID    string
}

// ControlCallResponse contains the decoded Node Admin reverse-control response and audit ID.
type ControlCallResponse struct {
	StatusCode  int
	OperationID string
	Payload     map[string]any
}

// CellTransportPort abstracts outbound HTTP transport to Node Admin / Node Ingress.
type CellTransportPort interface {
	CallControl(ctx context.Context, req ControlCallRequest) (*ControlCallResponse, error)
}

// CellLedgerPort abstracts transactional PostgreSQL + Redis (or in-memory) Cell state,
// enforcing the compile-time three-stage linear typestate hold lifecycle.
type CellLedgerPort interface {
	SelectAndLease(
		ctx context.Context,
		req LeaseRequest,
		fn func(ctx context.Context, seg *ProvisionalSegment) (LeaseDisposition, error),
	) error
	SnapshotFleet(ctx context.Context, req FleetSnapshotRequest) (*FleetSnapshot, error)
	LookupSession(ctx context.Context, key SessionKey) (int64, error)
	GroupMode(ctx context.Context, groupID int64, sessionID string) (GroupMode, error)
	CellIDs(ctx context.Context, groupID int64) ([]int64, error)
	IsAdmitted(ctx context.Context, accountID int64, target [32]byte) (bool, error)
	GetAccount(ctx context.Context, accountID int64) (*CellAccount, error)
	JoinQueue(ctx context.Context, groupID int64, capacity int) (QueueWaiter, error)
	WakeQueue(ctx context.Context, groupID int64) error
	Prune(ctx context.Context) error
	IsGroupStickyLatched(ctx context.Context, accountID, groupID int64) (bool, error)

	InspectFleetStatus(ctx context.Context, accountIDs []int64) (FleetStatusMaps, error)
	AdmitCell(ctx context.Context, accountID int64) (*AdmissionReceipt, error)
	SyncNodeBatch(ctx context.Context, batch *NodeSyncBatch, cipher SecretEncryptor) (*NodeSyncReceipt, error)
	SetCellSchedulable(ctx context.Context, accountID int64, schedulable bool) (*CellAccount, bool, error)
	UpdateCellProjection(ctx context.Context, expected *CellAccount, patch map[string]any, actor, operationID string) error
}

// Turnstile is the unified Gin-free Cell gateway & control-plane interface (CAD-01 §6.1(1)).
type Turnstile interface {
	Ledger() CellLedgerPort
	Preflight(ctx context.Context, groupID *int64, sessionID string) (PreflightVerdict, error)
	HandleSegment(ctx context.Context, req SegmentRequest) (handled bool, receipt *BillingReceipt, err error)

	MarkModelNotFound(accountID int64, model string, now time.Time)
	IsModelNotFoundCooledDown(accountID int64, model string, now time.Time) bool

	AdmitCell(ctx context.Context, accountID int64) (*AdmissionReceipt, error)
	SyncNodeBatch(ctx context.Context, batch *NodeSyncBatch) (*NodeSyncReceipt, error)
	SetCellSchedulable(ctx context.Context, accountID int64, schedulable bool) error
	InspectFleetStatus(ctx context.Context, accountIDs []int64) (FleetStatusMaps, error)
	RefreshUsage(ctx context.Context, accountID int64) (map[string]any, bool, error)
	InspectResetCredits(ctx context.Context, accountID int64) (map[string]any, bool, error)
	RedeemResetCredit(ctx context.Context, accountID int64, key IdempotencyKey) (map[string]any, bool, error)
	ClearUpstreamState(ctx context.Context, accountID int64, callerHasRecoverPerm bool) (bool, error)
}

// ValidateSyncIdentifier validates a node_id or cell_id token.
func ValidateSyncIdentifier(field, raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", fmt.Sprintf("%s is required", field))
	}
	if utf8.RuneCountInString(trimmed) > MaxIdentRunes {
		return "", infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", fmt.Sprintf("%s exceeds %d characters", field, MaxIdentRunes))
	}
	if strings.ContainsFunc(trimmed, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	}) {
		return "", infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", fmt.Sprintf("%s must not contain whitespace or control characters", field))
	}
	return trimmed, nil
}

// ParseNodeIngressOrigin validates an HTTPS Node Ingress origin.
func ParseNodeIngressOrigin(raw string) (*url.URL, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.ForceQuery || u.RawQuery != "" || u.Fragment != "" || (u.EscapedPath() != "" && u.EscapedPath() != "/") {
		return nil, errors.New("ToolGateway requires a Node Ingress HTTPS origin")
	}
	if ip, ipErr := netip.ParseAddr(u.Hostname()); ipErr == nil {
		ip = ip.Unmap()
		if ip.IsLinkLocalUnicast() || ip.IsMulticast() || ip.IsUnspecified() || ip.Zone() != "" {
			return nil, errors.New("invalid Node Ingress address")
		}
	}
	return u, nil
}

// NormalizeIngressOrigin canonicalizes a Node Ingress HTTPS origin URL.
func NormalizeIngressOrigin(raw string) (string, error) {
	u, err := ParseNodeIngressOrigin(raw)
	if err != nil {
		return "", infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", err.Error())
	}
	host := strings.ToLower(u.Hostname())
	if port := u.Port(); port != "" && port != "443" {
		host = net.JoinHostPort(host, port)
	} else if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	u.Host = host
	u.Path = ""
	u.RawPath = ""
	return strings.TrimRight(u.String(), "/"), nil
}

// NormalizeSyncOrigin matches PostgreSQL tool_gateway_sync_origin(origin):
// regexp_replace(lower(rtrim(origin,'/')), ':443$', ”).
func NormalizeSyncOrigin(origin string) string {
	s := strings.ToLower(strings.TrimRight(origin, "/"))
	return strings.TrimSuffix(s, ":443")
}

// TruncateAccountName normalizes and rune-truncates an account display name.
func TruncateAccountName(raw, fallback string) string {
	name := strings.TrimSpace(raw)
	if name == "" {
		name = fallback
	}
	runes := []rune(name)
	if len(runes) > MaxAccountNameLen {
		runes = runes[:MaxAccountNameLen]
	}
	return string(runes)
}
