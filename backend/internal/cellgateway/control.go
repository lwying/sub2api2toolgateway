package cellgateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Wei-Shaw/sub2api/internal/config"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/Wei-Shaw/sub2api/internal/pkg/secretbox"
)

var controlCGNATPrefix = netip.MustParsePrefix("100.64.0.0/10")

// ParseControlOrigin validates a Node Admin reverse-control origin URL.
// HTTPS is always allowed; plain HTTP is permitted strictly for loopback,
// RFC1918/ULA private addresses, CGNAT 100.64.0.0/10, and internal single-label hosts.
func ParseControlOrigin(raw string) (*url.URL, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" ||
		(u.Scheme != "http" && u.Scheme != "https") || (u.EscapedPath() != "" && u.EscapedPath() != "/") {
		return nil, errors.New("invalid Cell control origin")
	}
	if u.Scheme == "http" && !controlHTTPHostAllowed(u.Hostname()) {
		return nil, errors.New("cell control requires HTTPS or a private HTTP origin")
	}
	u.Path = ""
	u.RawPath = ""
	return u, nil
}

func controlHTTPHostAllowed(host string) bool {
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip.Zone() == "" && (ip.IsLoopback() || ip.IsPrivate() || controlCGNATPrefix.Contains(ip.Unmap()))
	}
	if _, err := strconv.ParseUint(host, 0, 32); err == nil {
		return false
	}
	return !strings.ContainsAny(host, ".:%[]")
}

const (
	defaultLightControlTimeout = 35 * time.Second
	defaultHeavyControlTimeout = 330 * time.Second
)

// HTTPTransport implements CellTransportPort over redirect-disabled HTTP clients
// with split timeouts: 35s for lightweight actions and 330s for heavy container/
// ledger operations (recover, reset-ledger).
type HTTPTransport struct {
	client      *http.Client
	heavyClient *http.Client
}

// NewHTTPTransport constructs the default CellTransportPort implementation.
func NewHTTPTransport() CellTransportPort {
	return NewHTTPTransportWithTimeouts(defaultLightControlTimeout, defaultHeavyControlTimeout)
}

// NewHTTPTransportWithTimeouts constructs an HTTPTransport with explicit
// lightweight and heavy reverse-control timeouts (redirects always disabled).
func NewHTTPTransportWithTimeouts(lightTimeout, heavyTimeout time.Duration) *HTTPTransport {
	if lightTimeout <= 0 {
		lightTimeout = defaultLightControlTimeout
	}
	if heavyTimeout <= 0 {
		heavyTimeout = defaultHeavyControlTimeout
	}
	noRedirect := func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &HTTPTransport{
		client: &http.Client{
			Timeout:       lightTimeout,
			Transport:     &http.Transport{},
			CheckRedirect: noRedirect,
		},
		heavyClient: &http.Client{
			Timeout:       heavyTimeout,
			Transport:     &http.Transport{},
			CheckRedirect: noRedirect,
		},
	}
}

// DoIngress executes an outbound Node Ingress HTTP request over the redirect-disabled client.
func (t *HTTPTransport) DoIngress(_ context.Context, req *http.Request) (*http.Response, error) {
	if t == nil || t.client == nil {
		return http.DefaultClient.Do(req)
	}
	return t.client.Do(req)
}

// CallControl sends a typed reverse-control request to Node Admin.
func (t *HTTPTransport) CallControl(ctx context.Context, req ControlCallRequest) (*ControlCallResponse, error) {
	method := http.MethodPost
	actionPath := string(req.Action)
	var payload io.Reader
	var idemHeader string
	useHeavy := false

	switch req.Action {
	case ControlActionInspectResetCredits, ControlActionHealthDetail, ControlActionGetSelfHealPolicy:
		method = http.MethodGet
	case ControlActionRedeemResetCredit:
		validKey, err := req.IdempotencyKey.Validate()
		if err != nil {
			return nil, err
		}
		idemHeader = validKey
	case ControlActionRefreshUsage:
		if req.Force {
			payload = strings.NewReader(`{"force":true}`)
		}
	case ControlActionClearUpstreamState:
	case ControlActionReconcileHistory:
		payload = strings.NewReader(`{}`)
	case ControlActionRecover, ControlActionResetLedger:
		useHeavy = true
		if req.IdempotencyKey != "" {
			validKey, err := req.IdempotencyKey.Validate()
			if err != nil {
				return nil, err
			}
			idemHeader = validKey
		}
		raw, err := json.Marshal(req.Body)
		if err != nil || req.Body == nil {
			payload = strings.NewReader(`{}`)
		} else {
			payload = strings.NewReader(string(raw))
		}
	case ControlActionStopRun:
		if err := ValidateCellStopRunPayload(req.Body); err != nil {
			return nil, err
		}
		raw, err := json.Marshal(req.Body)
		if err != nil {
			return nil, infraerrors.BadRequest("INVALID_STOP_REQUEST", "invalid stop-run payload")
		}
		payload = strings.NewReader(string(raw))
	case ControlActionSetSelfHealPolicy:
		actionPath = "self-heal-policy"
		raw, err := json.Marshal(req.Body)
		if err != nil || req.Body == nil {
			return nil, infraerrors.BadRequest("INVALID_SELF_HEAL_POLICY", "policy payload is required")
		}
		payload = strings.NewReader(string(raw))
	default:
		return nil, errors.New("unsupported Cell control action")
	}

	if strings.TrimSpace(req.ControlBaseURL) == "" || strings.TrimSpace(req.NodeControlToken) == "" {
		return nil, infraerrors.New(http.StatusServiceUnavailable, "CELL_CONTROL_UNAVAILABLE", "Cell control is unavailable")
	}
	origin, err := ParseControlOrigin(req.ControlBaseURL)
	if err != nil {
		return nil, infraerrors.New(http.StatusServiceUnavailable, "CELL_CONTROL_UNAVAILABLE", "Cell control is unavailable")
	}
	cellID, err := ValidateSyncIdentifier("cell_id", req.CellID)
	if err != nil || cellID == "." || cellID == ".." {
		return nil, infraerrors.New(http.StatusServiceUnavailable, "CELL_CONTROL_UNAVAILABLE", "Cell control is unavailable")
	}

	endpoint := origin.String() + "/api/v1/node-control/cells/" + url.PathEscape(cellID) + "/" + actionPath
	httpReq, err := http.NewRequestWithContext(ctx, method, endpoint, payload)
	if err != nil {
		return nil, infraerrors.New(http.StatusServiceUnavailable, "CELL_CONTROL_UNAVAILABLE", "Cell control is unavailable")
	}
	httpReq.Header.Set("Authorization", "Bearer "+req.NodeControlToken)
	if payload != nil {
		httpReq.Header.Set("Content-Type", "application/json")
	}
	if idemHeader != "" {
		httpReq.Header.Set("Idempotency-Key", idemHeader)
	}
	if corr := SanitizeTelemetryString(req.CorrelationID); corr != "" {
		httpReq.Header.Set("X-Request-ID", corr)
	}

	client := t.client
	if useHeavy && t.heavyClient != nil {
		client = t.heavyClient
	}
	if client == nil {
		timeout := defaultLightControlTimeout
		if useHeavy {
			timeout = defaultHeavyControlTimeout
		}
		client = &http.Client{
			Timeout: timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}
	// Trust boundary: origin is validated via ParseControlOrigin (HTTPS or private/loopback HTTP,
	// redirects disabled) and cellID is path-escaped after rejecting "." / ".." / control chars.
	resp, err := client.Do(httpReq) //nolint:gosec // G704: origin and path validated by ParseControlOrigin & ValidateSyncIdentifier
	if err != nil {
		return nil, infraerrors.New(http.StatusBadGateway, "CELL_CONTROL_FAILED", "Cell control request failed")
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		if resp.StatusCode < 400 || resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
			return nil, infraerrors.New(http.StatusBadGateway, "CELL_CONTROL_FAILED", "Cell control request failed")
		}
		var errBody struct {
			Error  string `json:"error"`
			Reason string `json:"reason"`
		}
		msg := "Cell control request failed"
		if json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&errBody) == nil {
			code := strings.TrimSpace(errBody.Error)
			if code == "" {
				code = strings.TrimSpace(errBody.Reason)
			}
			if safe := SanitizeTelemetryString(code); safe != "" {
				msg = "Cell control request failed: " + safe
			}
		}
		return nil, infraerrors.New(resp.StatusCode, "CELL_CONTROL_FAILED", msg)
	}

	var raw map[string]any
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&raw); err != nil &&
		(!errors.Is(err, io.EOF) || resp.StatusCode != http.StatusNoContent || req.Action != ControlActionClearUpstreamState) {
		return nil, infraerrors.New(http.StatusBadGateway, "CELL_CONTROL_FAILED", "Invalid Cell control response")
	}
	if data, ok := raw["data"].(map[string]any); ok {
		raw = data
	}
	raw = SanitizeControlPayload(raw)

	opID := resp.Header.Get("X-Nodeadm-Audit-ID")
	if opID == "" {
		opID = resp.Header.Get("X-AGW-Operation-Id")
	}
	if opID == "" {
		opID, _ = raw["operation_id"].(string)
	}

	return &ControlCallResponse{
		StatusCode:  resp.StatusCode,
		OperationID: opID,
		Payload:     raw,
	}, nil
}

type forceRefreshUsageCtxKey struct{}

// WithForceRefreshUsage attaches force=trueprobe semantics to ctx for Turnstile.RefreshUsage.
func WithForceRefreshUsage(ctx context.Context, force bool) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, forceRefreshUsageCtxKey{}, force)
}

// ForceRefreshUsageFromContext extracts any force flag attached via WithForceRefreshUsage.
func ForceRefreshUsageFromContext(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(forceRefreshUsageCtxKey{}).(bool)
	return v
}

type preflightVerdictCtxKey struct{}

// WithPreflightVerdict memoizes a PreflightVerdict on ctx.
func WithPreflightVerdict(ctx context.Context, v PreflightVerdict) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, preflightVerdictCtxKey{}, v)
}

// PreflightFromContext returns a memoized PreflightVerdict if present.
func PreflightFromContext(ctx context.Context) (PreflightVerdict, bool) {
	if ctx == nil {
		return PreflightVerdict{}, false
	}
	v, ok := ctx.Value(preflightVerdictCtxKey{}).(PreflightVerdict)
	return v, ok
}

// Gateway implements Turnstile over CellLedgerPort and CellTransportPort.
type Gateway struct {
	cfg                  *config.Config
	ledger               CellLedgerPort
	transport            CellTransportPort
	ecosystem            ecosystemTracker
	modelNotFound        modelNotFoundTracker
	drainTimeoutOverride time.Duration
	drainAfterFunc       func(time.Duration, func()) func()
	orphanReclaimMu      sync.Mutex
	hardLimitRejects     map[int64]hardLimitRejectState
	orphanStopCooldowns  map[string]time.Time
}

// SetDisconnectDrainTimeoutForTest overrides the 90s post-disconnect drain window in tests.
func (g *Gateway) SetDisconnectDrainTimeoutForTest(d time.Duration) {
	if g != nil {
		g.drainTimeoutOverride = d
	}
}

// SetDisconnectDrainAfterFuncForTest injects a deterministic timer scheduler for
// post-disconnect drain timeouts in tests (returning a stop function).
func (g *Gateway) SetDisconnectDrainAfterFuncForTest(fn func(time.Duration, func()) func()) {
	if g != nil {
		g.drainAfterFunc = fn
	}
}

// IsModelNotFoundCooledDown reports whether (accountID, model) is within its 5-minute model_not_found cooldown.
func (g *Gateway) IsModelNotFoundCooledDown(accountID int64, model string, now time.Time) bool {
	if g == nil {
		return false
	}
	return g.modelNotFound.IsCooledDown(accountID, model, now)
}

// MarkModelNotFound records a 5-minute model_not_found cooldown for (accountID, model).
func (g *Gateway) MarkModelNotFound(accountID int64, model string, now time.Time) {
	if g == nil {
		return
	}
	g.modelNotFound.Mark(accountID, model, now)
}

// RecordEcosystem records an observed client ecosystem signature for anti-correlation scheduling.
func (g *Gateway) RecordEcosystem(accountID int64, eco ClientEcosystem, now time.Time) {
	if g != nil {
		g.ecosystem.Record(accountID, eco, now)
	}
}

// GetEcosystem returns any unexpired recent client ecosystem signature for accountID.
func (g *Gateway) GetEcosystem(accountID int64, now time.Time) (RecentEcosystem, bool) {
	if g == nil {
		return RecentEcosystem{}, false
	}
	return g.ecosystem.Get(accountID, now)
}

// New constructs a Turnstile instance.
func New(cfg *config.Config, ledger CellLedgerPort, transport CellTransportPort) Turnstile {
	return NewGateway(cfg, ledger, transport)
}

// NewGateway constructs a concrete *Gateway implementing Turnstile.
func NewGateway(cfg *config.Config, ledger CellLedgerPort, transport CellTransportPort) *Gateway {
	if transport == nil {
		transport = NewHTTPTransport()
	}
	return &Gateway{
		cfg:       cfg,
		ledger:    ledger,
		transport: transport,
	}
}

// Ledger exposes the underlying CellLedgerPort.
func (g *Gateway) Ledger() CellLedgerPort {
	if g == nil {
		return nil
	}
	return g.ledger
}

// Preflight checks group mode once and determines whether wait-stream heartbeats must be suppressed.
func (g *Gateway) Preflight(ctx context.Context, groupID *int64, sessionID string) (PreflightVerdict, error) {
	if cached, ok := PreflightFromContext(ctx); ok {
		return cached, nil
	}
	if g == nil || g.ledger == nil || groupID == nil || *groupID <= 0 {
		return PreflightVerdict{Mode: GroupModeOrdinary}, nil
	}
	mode, err := g.ledger.GroupMode(ctx, *groupID, sessionID)
	if err != nil {
		return PreflightVerdict{}, err
	}
	return PreflightVerdict{
		Mode:                  mode,
		Dedicated:             mode == GroupModeDedicated,
		SuppressWaitHeartbeat: mode != GroupModeOrdinary,
	}, nil
}

// AdmitCell explicitly admits a single ToolGateway Cell account in the ledger.
func (g *Gateway) AdmitCell(ctx context.Context, accountID int64) (*AdmissionReceipt, error) {
	if accountID <= 0 {
		return nil, infraerrors.BadRequest("INVALID_ACCOUNT_ID", "account id must be > 0")
	}
	if g == nil || g.ledger == nil {
		return nil, infraerrors.New(http.StatusServiceUnavailable, "TOOL_GATEWAY_ADMISSION_UNAVAILABLE", "transactional admission repository required")
	}
	return g.ledger.AdmitCell(ctx, accountID)
}

// InspectFleetStatus batches Cell admission flags and active non-expired run-hold counts.
func (g *Gateway) InspectFleetStatus(ctx context.Context, accountIDs []int64) (FleetStatusMaps, error) {
	if len(accountIDs) == 0 || g == nil || g.ledger == nil {
		return FleetStatusMaps{
			Admitted:       map[int64]bool{},
			ActiveRunHolds: map[int64]int{},
		}, nil
	}
	return g.ledger.InspectFleetStatus(ctx, accountIDs)
}

// SetCellSchedulable transactionally updates schedulability for a ToolGateway Cell account
// under subjectHashLockKey, enforcing duplicate subject gates and single-survivor auto-recovery.
func (g *Gateway) SetCellSchedulable(ctx context.Context, accountID int64, schedulable bool) error {
	if g == nil || g.ledger == nil {
		return infraerrors.New(http.StatusServiceUnavailable, "CELL_LEDGER_UNAVAILABLE", "cell ledger is unavailable")
	}
	_, _, err := g.ledger.SetCellSchedulable(ctx, accountID, schedulable)
	return err
}

// SetCellSchedulableAccount returns the updated CellAccount and whether accountID is a ToolGateway Cell.
func (g *Gateway) SetCellSchedulableAccount(ctx context.Context, accountID int64, schedulable bool) (*CellAccount, bool, error) {
	if g == nil || g.ledger == nil {
		return nil, false, infraerrors.New(http.StatusServiceUnavailable, "CELL_LEDGER_UNAVAILABLE", "cell ledger is unavailable")
	}
	return g.ledger.SetCellSchedulable(ctx, accountID, schedulable)
}

// EffectiveSyncedCellConcurrency derives the authoritative accounts.concurrency
// denominator (matching UI capacity, Turnstile AcquireAccountSlot, and run_holds)
// across rolling upgrades between Node Admin and Commercial Gateway:
//   - max_main_sessions > 0 -> max_main_sessions (clamped to max_scopes when present)
//   - max_scopes > 0        -> max_scopes (legacy blank max_main_sessions fallback)
//   - otherwise             -> concurrency (1 for single-session; 0 preserves existing DB value)
func EffectiveSyncedCellConcurrency(concurrency, maxScopes, maxMainSessions int) int {
	if maxMainSessions > 0 {
		if maxScopes > 0 && maxMainSessions > maxScopes {
			return maxScopes
		}
		return maxMainSessions
	}
	if maxScopes > 0 {
		return maxScopes
	}
	return concurrency
}

// ValidateAndNormalizeSyncBatch validates a NodeSyncBatch and prepares any required SecretEncryptor.
func ValidateAndNormalizeSyncBatch(batch *NodeSyncBatch, cfg *config.Config) (*NodeSyncBatch, SecretEncryptor, error) {
	if batch == nil {
		return nil, nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "sync payload is required")
	}
	if batch.SchemaVersion != SyncSchemaVersion {
		return nil, nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", fmt.Sprintf("unsupported schema_version %d; expected %d", batch.SchemaVersion, SyncSchemaVersion))
	}
	nodeID, err := ValidateSyncIdentifier("node_id", batch.NodeID)
	if err != nil {
		return nil, nil, err
	}
	ingressOrigin, err := NormalizeIngressOrigin(batch.IngressBaseURL)
	if err != nil {
		return nil, nil, err
	}
	if batch.TargetGroupID <= 0 {
		return nil, nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "target_group_id must be > 0")
	}
	if len(batch.Cells) == 0 || len(batch.Cells) > MaxSyncBatchSize {
		return nil, nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", fmt.Sprintf("cells must contain between 1 and %d items", MaxSyncBatchSize))
	}
	if err := ValidateStickyThresholds(batch.StickyOnlyEnterPercent, batch.StickyOnlyExitPercent); err != nil {
		return nil, nil, err
	}

	seenCells := make(map[string]struct{}, len(batch.Cells))
	for _, c := range batch.Cells {
		cellID, err := ValidateSyncIdentifier("cell_id", c.CellID)
		if err != nil {
			return nil, nil, err
		}
		if _, dup := seenCells[cellID]; dup {
			return nil, nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", fmt.Sprintf("duplicate cell_id %q in batch", cellID))
		}
		seenCells[cellID] = struct{}{}
		if c.MaxMainSessions < 0 || c.MaxMainSessions > 64 {
			return nil, nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "max_main_sessions must be between 0 and 64")
		}
		if c.MaxScopes > 0 && c.MaxMainSessions > c.MaxScopes {
			return nil, nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "max_main_sessions must not exceed max_scopes")
		}
		effEnter := c.StickyOnlyEnterPercent
		if effEnter == nil {
			effEnter = batch.StickyOnlyEnterPercent
		}
		effExit := c.StickyOnlyExitPercent
		if effExit == nil && c.StickyOnlyEnterPercent == nil {
			effExit = batch.StickyOnlyExitPercent
		}
		if err := ValidateStickyThresholds(effEnter, effExit); err != nil {
			return nil, nil, err
		}
	}

	normalized := *batch
	normalized.NodeID = nodeID
	normalized.IngressBaseURL = ingressOrigin
	normalized.NodeControlToken = strings.TrimSpace(batch.NodeControlToken)
	if batch.ControlBaseURL == "" || normalized.NodeControlToken == "" {
		normalized.ControlBaseURL, normalized.NodeControlToken = "", ""
	} else {
		u, err := ParseControlOrigin(batch.ControlBaseURL)
		if err != nil {
			return nil, nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "invalid control_base_url")
		}
		normalized.ControlBaseURL = u.String()
		if strings.ContainsFunc(normalized.NodeControlToken, unicode.IsControl) {
			return nil, nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "invalid node_control_token")
		}
	}

	normalized.Cells = append([]NodeSyncCellInput(nil), batch.Cells...)
	var cipher SecretEncryptor
	for i := range normalized.Cells {
		c := &normalized.Cells[i]
		c.CellID = strings.TrimSpace(c.CellID)
		c.APIKey = strings.TrimSpace(c.APIKey)
		if normalized.SnapshotOnly {
			c.APIKey = ""
			c.FreshEmptyVolume = false
		}
		if c.ConfigGeneration < 0 || c.AccountBindingGeneration < 0 || c.Revision < 0 {
			return nil, nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "invalid credential or generation in snapshot")
		}
		if c.ObservedAt != "" {
			if _, err := time.Parse(time.RFC3339Nano, c.ObservedAt); err != nil {
				return nil, nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "invalid observed_at")
			}
		}
		c.Name = TruncateAccountName(c.Name, nodeID+"/"+c.CellID)
		c.Reason = strings.TrimSpace(c.Reason)
		if utf8.RuneCountInString(c.Reason) > 256 {
			c.Reason = string([]rune(c.Reason)[:256])
		}
		c.AutoHealState = strings.TrimSpace(c.AutoHealState)
		switch c.AutoHealState {
		case "", "idle", "probing", "healing", "cooldown", "circuit_open", "blocked":
		default:
			return nil, nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "invalid auto_heal_state")
		}
		for _, pair := range []struct {
			name string
			val  *int
		}{
			{"unreconciled_count", c.UnreconciledCount},
			{"safe_reconcilable_count", c.SafeReconcilableCount},
			{"active_run_count", c.ActiveRunCount},
			{"auto_heal_attempts", c.AutoHealAttempts},
		} {
			if pair.val != nil && *pair.val < 0 {
				return nil, nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", pair.name+" must be >= 0")
			}
		}
		if c.MaxApprovalWaitMS != nil && *c.MaxApprovalWaitMS < 0 {
			return nil, nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "max_approval_wait_ms must be >= 0")
		}
		c.ReadinessLatch = SanitizeTelemetryString(c.ReadinessLatch)
		c.LastAutoHealError = SanitizeTelemetryString(c.LastAutoHealError)
		c.NodeControlCapabilities = SanitizeCapabilities(c.NodeControlCapabilities)
		if len(c.CarryoverReceipts) > 0 {
			validatedReceipts, err := validateCarryoverReceipts(c.CarryoverReceipts)
			if err != nil {
				return nil, nil, err
			}
			c.CarryoverReceipts = validatedReceipts
		}
		c.StickyOnlyEnterPercent, c.StickyOnlyExitPercent = InheritBatchStickyThresholds(
			c.StickyOnlyEnterPercent,
			c.StickyOnlyExitPercent,
			batch.StickyOnlyEnterPercent,
			batch.StickyOnlyExitPercent,
		)
		if c.APIKey != "" && cipher == nil {
			var err error
			cipher, err = newCellKeyCipher(cfg)
			if err != nil {
				return nil, nil, infraerrors.New(http.StatusServiceUnavailable, "TOOL_GATEWAY_SYNC_KEY_UNAVAILABLE", "persistent encryption key required")
			}
		}
	}
	return &normalized, cipher, nil
}

func newCellKeyCipher(cfg *config.Config) (SecretEncryptor, error) {
	if cfg == nil || !cfg.Totp.EncryptionKeyConfigured {
		return nil, errors.New("persistent encryption key required for ToolGateway credentials")
	}
	return secretbox.New(cfg.Totp.EncryptionKey)
}

// SyncNodeBatch validates and applies a Node Admin Cell synchronization batch.
func (g *Gateway) SyncNodeBatch(ctx context.Context, batch *NodeSyncBatch) (*NodeSyncReceipt, error) {
	if g == nil || g.ledger == nil {
		return nil, infraerrors.New(http.StatusServiceUnavailable, "TOOL_GATEWAY_SYNC_UNAVAILABLE", "transactional sync repository required")
	}
	normalized, cipher, err := ValidateAndNormalizeSyncBatch(batch, g.cfg)
	if err != nil {
		return nil, err
	}
	res, err := g.ledger.SyncNodeBatch(ctx, normalized, cipher)
	if err != nil {
		return nil, err
	}
	if res != nil {
		activeByCell := make(map[string]bool, len(normalized.Cells))
		for _, c := range normalized.Cells {
			if c.ActiveRunCount != nil && *c.ActiveRunCount > 0 {
				activeByCell[c.CellID] = true
			}
		}
		if len(activeByCell) > 0 {
			now := g.now()
			for _, item := range res.Items {
				if item.AccountID > 0 && activeByCell[item.CellID] {
					g.seedOrphanReclaimCandidate(item.AccountID, now)
				}
			}
		}
	}
	return res, nil
}

// RefreshUsage invokes Node Admin refresh-usage (or returns passive snapshot when unconfigured).
func (g *Gateway) RefreshUsage(ctx context.Context, accountID int64) (map[string]any, bool, error) {
	acc, ok, err := g.loadToolGatewayAccount(ctx, accountID)
	if err != nil || !ok {
		return nil, false, err
	}
	if !acc.HasControl() {
		rawQuota, _ := acc.Extra["quota_snapshot"].(map[string]any)
		return map[string]any{
			"quota_snapshot": PublicSnapshot("quota_snapshot", rawQuota),
			"source":         "passive",
		}, true, nil
	}
	result, err := g.execControlAndProject(ctx, acc, ControlActionRefreshUsage, "", ForceRefreshUsageFromContext(ctx))
	return result, true, err
}

// InspectResetCredits invokes Node Admin GET reset-credits (or returns cached/default snapshot).
func (g *Gateway) InspectResetCredits(ctx context.Context, accountID int64) (map[string]any, bool, error) {
	acc, ok, err := g.loadToolGatewayAccount(ctx, accountID)
	if err != nil || !ok {
		return nil, false, err
	}
	if !acc.HasControl() {
		if rawCredits, okMap := acc.Extra["reset_credits"].(map[string]any); okMap {
			if cached := PublicSnapshot("reset_credits", rawCredits); cached != nil {
				return cached, true, nil
			}
		}
		state := "not_applicable"
		if acc.ExtraString("auth_mode") == "login" {
			state = "unsupported"
		}
		return map[string]any{
			"state":           state,
			"held_count":      0,
			"available_count": 0,
			"credits":         []any{},
		}, true, nil
	}
	result, err := g.execControlAndProject(ctx, acc, ControlActionInspectResetCredits, "", false)
	return result, true, err
}

// RedeemResetCredit invokes Node Admin POST reset-credits/redeem with a mandatory IdempotencyKey.
func (g *Gateway) RedeemResetCredit(ctx context.Context, accountID int64, key IdempotencyKey) (map[string]any, bool, error) {
	acc, ok, err := g.loadToolGatewayAccount(ctx, accountID)
	if err != nil || !ok {
		return nil, false, err
	}
	if _, err := key.Validate(); err != nil {
		return nil, true, err
	}
	result, err := g.execControlAndProject(ctx, acc, ControlActionRedeemResetCredit, key, false)
	return result, true, err
}

// ClearUpstreamState invokes Node Admin POST clear-upstream-state (or clears local route_auth_failed).
func (g *Gateway) ClearUpstreamState(ctx context.Context, accountID int64, callerHasRecoverPerm bool) (bool, error) {
	_, handled, err := g.ClearUpstreamStateWithResult(ctx, accountID, callerHasRecoverPerm)
	return handled, err
}

// ClearUpstreamStateWithResult returns the projected result map alongside handled and err.
func (g *Gateway) ClearUpstreamStateWithResult(ctx context.Context, accountID int64, callerHasRecoverPerm bool) (map[string]any, bool, error) {
	acc, ok, err := g.loadToolGatewayAccount(ctx, accountID)
	if err != nil || !ok {
		return nil, false, err
	}
	if !callerHasRecoverPerm {
		return nil, true, infraerrors.Forbidden("FORBIDDEN", "Insufficient permissions")
	}
	if !acc.HasControl() {
		err := g.ledger.UpdateCellProjection(ctx, acc, map[string]any{
			"route_auth_failed":    false,
			"route_auth_failed_at": nil,
		}, "admin", "")
		return nil, true, err
	}
	result, err := g.execControlAndProject(ctx, acc, ControlActionClearUpstreamState, "", false)
	return result, true, err
}

func (g *Gateway) loadToolGatewayAccount(ctx context.Context, accountID int64) (*CellAccount, bool, error) {
	if g == nil || g.ledger == nil {
		return nil, false, infraerrors.New(http.StatusServiceUnavailable, "CELL_CONTROL_UNAVAILABLE", "Cell control is unavailable")
	}
	acc, err := g.ledger.GetAccount(ctx, accountID)
	if err != nil {
		return nil, false, err
	}
	if acc == nil || !acc.IsToolGateway() {
		return nil, false, nil
	}
	return acc, true, nil
}

func (g *Gateway) execControlAndProject(
	ctx context.Context,
	acc *CellAccount,
	action ControlAction,
	key IdempotencyKey,
	force bool,
) (map[string]any, error) {
	if g.transport == nil {
		return nil, infraerrors.New(http.StatusServiceUnavailable, "CELL_CONTROL_UNAVAILABLE", "Cell control is unavailable")
	}
	resp, err := g.transport.CallControl(ctx, ControlCallRequest{
		ControlBaseURL:   acc.Credential("control_base_url"),
		NodeControlToken: acc.Credential("node_control_token"),
		CellID:           acc.ExtraString("cell_id"),
		Action:           action,
		IdempotencyKey:   key,
		Force:            force,
	})
	if err != nil {
		return nil, err
	}

	raw := resp.Payload
	patch := make(map[string]any)
	for _, snapKey := range []string{"upstream_health", "quota_snapshot", "reset_credits"} {
		if value, ok := raw[snapKey].(map[string]any); ok {
			patch[snapKey] = PublicSnapshot(snapKey, value)
		}
	}

	result := patch
	switch action {
	case ControlActionInspectResetCredits:
		credits, ok := patch["reset_credits"].(map[string]any)
		if !ok {
			credits = PublicSnapshot("reset_credits", raw)
			patch["reset_credits"] = credits
		}
		switch credits["state"] {
		case "not_applicable", "unsupported", "unknown", "confirmed_zero", "held_not_redeemable", "redeemable":
		default:
			return nil, infraerrors.New(http.StatusBadGateway, "CELL_CONTROL_FAILED", "Invalid Cell reset credits state")
		}
		result = credits

	case ControlActionRedeemResetCredit:
		result = ScalarFields(raw, []string{"status", "outcome", "state", "operation_id", "message", "reason", "retryable", "replayed"})
		status, _ := result["status"].(string)
		outcome, _ := result["outcome"].(string)
		switch status {
		case "completed":
			outcome = "reset"
		case "redeemed_pending_refresh", "not_redeemable":
			outcome = status
		default:
			if outcome == "" {
				outcome = status
			}
		}
		switch outcome {
		case "reset", "redeemed_pending_refresh", "not_redeemable", "already_used", "not_limited", "cooldown", "ineligible":
		default:
			outcome = "unknown"
		}
		result["outcome"] = outcome
		if credits, ok := raw["credits"].(map[string]any); ok {
			patch["reset_credits"] = PublicSnapshot("reset_credits", credits)
		}
		if credits, ok := patch["reset_credits"].(map[string]any); ok {
			result["reset_credits"] = credits
		}
		if raw["replayed"] == true {
			delete(patch, "reset_credits")
		}

	case ControlActionClearUpstreamState:
		patch["route_auth_failed"] = false
		patch["route_auth_failed_at"] = nil
		if _, ok := patch["upstream_health"]; !ok {
			patch["upstream_health"] = nil
		}
	case ControlActionRefreshUsage:
	}

	if len(patch) > 0 && g.ledger != nil {
		persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ledgerSettleTimeout)
		defer cancel()
		if err := g.ledger.UpdateCellProjection(persistCtx, acc, patch, "admin", resp.OperationID); err != nil {
			if action != ControlActionRedeemResetCredit {
				return nil, err
			}
			slog.Warn("cell_redemption_projection_failed", "account_id", acc.ID)
		}
	}
	return result, nil
}
