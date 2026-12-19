package cellgateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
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

	SyncSchemaVersion = 1
	MaxSyncBatchSize  = 200
	MaxIdentRunes     = 128
	MaxAccountNameLen = 100
)

var (
	ErrCellUnavailable        = errors.New("当前会话绑定的专属运行容器正在维护或网络保护中，请稍后重试或新建对话")
	ErrCellBusy               = errors.New("all dedicated cells are busy")
	ErrCellSessionOwner       = errors.New("conversation not resumable")
	ErrInvalidCellSession     = errors.New("invalid conversation identifier")
	ErrIdempotencyKeyRequired = infraerrors.BadRequest("IDEMPOTENCY_KEY_REQUIRED", "idempotency key is required")
)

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
	Model                  string
	ToolResult             bool
	ToolWait               bool
	PenetratesHardCooldown bool
	Continuation           bool
	Key                    SessionKey
	Account                int64
	Target                 [32]byte
	Fence                  string
	CountOnly              bool
	New                    bool
	SideRequest            bool
	SubScope               bool
	CreatedHold            bool
	StickyPolicy           *StickyPolicy
	ClientEcosystem        ClientEcosystem
}

// CanCheckCooldownException reports whether p is a bound tool_result continuation
// eligible to penetrate a transient cooldown when an active Run hold exists.
func (p CellPost) CanCheckCooldownException() bool {
	return !p.New && !p.CountOnly && p.ToolResult
}

// CellAccount is the Gin-free, service-free domain representation of a Cell account.
type CellAccount struct {
	ID                     int64
	Name                   string
	Platform               string
	Type                   string
	Status                 string
	Schedulable            bool
	Concurrency            int
	Priority               int
	AutoPauseOnExpired     bool
	ExpiresAt              *time.Time
	RateLimitResetAt       *time.Time
	OverloadUntil          *time.Time
	TempUnschedulableUntil *time.Time
	ProxyURL               string
	GroupIDs               []int64
	Credentials            map[string]any
	Extra                  map[string]any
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
	if a == nil {
		return false
	}
	health, _ := a.Extra["upstream_health"].(map[string]any)
	models, _ := health["model_cooldowns"].(map[string]any)
	model, _ := models[requestedModel].(map[string]any)
	family, _ := models[modelFamily(requestedModel)].(map[string]any)
	for _, cd := range []map[string]any{health, model, family} {
		if IsCooldownActive(cd, now) {
			return true
		}
	}
	if a.RateLimitResetAt != nil && now.Before(*a.RateLimitResetAt) {
		return true
	}
	if a.OverloadUntil != nil && now.Before(*a.OverloadUntil) {
		return true
	}
	return false
}

func modelFamily(model string) string {
	lower := strings.ToLower(model)
	for _, f := range []string{"opus", "sonnet", "haiku"} {
		if strings.Contains(lower, f) {
			return f
		}
	}
	return ""
}

// Admits evaluates row-locked Cell admission for p at now, incorporating Query 2
// traffic-group Sticky-only evaluation with wasGroupSticky when p.New is true.
func (a *CellAccount) Admits(p CellPost, now time.Time, wasGroupSticky bool) bool {
	return a.admitsPost(p, now, wasGroupSticky) &&
		(p.PenetratesHardCooldown || (NodeSchedulable(a.Extra) && !a.HardCooldown(p.Model, now)))
}

func (a *CellAccount) admitsPost(p CellPost, now time.Time, wasGroupSticky bool) bool {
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
	if health["state"] == "action_required" || (a.TempUnschedulableUntil != nil && now.Before(*a.TempUnschedulableUntil)) {
		return false
	}
	if p.New && EvaluateTrafficGroupStickyOnly(a.ID, a.Extra, now, p.StickyPolicy, wasGroupSticky) {
		return false
	}
	return true
}

// ActivitySnapshot summarizes active holds and recent (2h) distinct users for one Cell.
type ActivitySnapshot struct {
	ActiveHolds           int
	Recent2hDistinctUsers int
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

// NodeSyncCellInput represents one Cell entry in a Node Admin sync bundle.
type NodeSyncCellInput struct {
	ConfigGeneration         int64          `json:"config_generation,omitempty"`
	AccountBindingGeneration int64          `json:"account_binding_generation,omitempty"`
	Revision                 int64          `json:"revision,omitempty"`
	ObservedAt               string         `json:"observed_at,omitempty"`
	AuthMode                 *string        `json:"auth_mode,omitempty"`
	SubscriptionType         *string        `json:"subscription_type,omitempty"`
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
	StickyOnlyEnterPercent   *float64       `json:"sticky_only_enter_percent,omitempty"`
	StickyOnlyExitPercent    *float64       `json:"sticky_only_exit_percent,omitempty"`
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
	Stale             bool   `json:"stale,omitempty"`
	KeySHA256         string `json:"key_sha256,omitempty"`
	CellID            string `json:"cell_id"`
	AccountID         int64  `json:"account_id,omitempty"`
	Name              string `json:"name,omitempty"`
	Schedulable       bool   `json:"schedulable"`
	Action            string `json:"action"`
	CredentialUpdated bool   `json:"credential_updated,omitempty"`
	Admitted          bool   `json:"admitted,omitempty"`
	Message           string `json:"message,omitempty"`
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

// SegmentRequest is the Gin-free data-plane segment envelope for Turnstile.HandleSegment.
type SegmentRequest struct {
	GroupID   *int64
	UserID    int64
	Path      string
	RawQuery  string
	Header    http.Header
	Body      []byte
	Model     string
	Stream    bool
	CountOnly bool
	Response  http.ResponseWriter
}

// BillingUsage carries observed Anthropic token usage for mandatory Cell billing.
type BillingUsage struct {
	InputTokens              int
	OutputTokens             int
	CacheReadInputTokens     int
	CacheCreationInputTokens int
	CacheCreation5mTokens    int
	CacheCreation1hTokens    int
}

// BillingReceipt carries mandatory post-segment billing metadata (never ForceCacheBilling).
type BillingReceipt struct {
	AccountID        int64
	RequestID        string
	Model            string
	UpstreamModel    string
	ServiceTier      string
	Stream           bool
	ClientDisconnect bool
	Duration         time.Duration
	FirstTokenMs     *int
	Usage            BillingUsage
	UpstreamHeaders  http.Header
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

// ControlAction identifies one of the 4 Node Admin reverse-control endpoints.
type ControlAction string

const (
	ControlActionRefreshUsage        ControlAction = "refresh-usage"
	ControlActionInspectResetCredits ControlAction = "reset-credits"
	ControlActionRedeemResetCredit   ControlAction = "reset-credits/redeem"
	ControlActionClearUpstreamState  ControlAction = "clear-upstream-state"
)

// ControlCallRequest describes an outbound Node Admin reverse-control HTTP call.
type ControlCallRequest struct {
	ControlBaseURL   string
	NodeControlToken string
	CellID           string
	Action           ControlAction
	IdempotencyKey   IdempotencyKey
	Force            bool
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
	Preflight(ctx context.Context, groupID *int64, sessionID string) (PreflightVerdict, error)
	HandleSegment(ctx context.Context, req SegmentRequest) (handled bool, receipt *BillingReceipt, err error)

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
