package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/gin-gonic/gin"
)

var ErrCellUnavailable = cellgateway.ErrCellUnavailable
var ErrCellBusy = cellgateway.ErrCellBusy
var ErrInvalidCellSession = cellgateway.ErrInvalidCellSession

type CellCooldownError = cellgateway.CooldownError

// CellContinuationSyncReasons lists transient/draining node sync states that
// suspend fresh scheduling while still permitting an already admitted Cell to
// finish the exact owner's already confirmed non-provisional run hold.
var CellContinuationSyncReasons = cellgateway.ContinuationSyncReasons

// IsCellContinuationSyncReasonAllowed reports whether reason allows a confirmed
// bound continuation to proceed while fresh admission remains closed.
func IsCellContinuationSyncReasonAllowed(reason string) bool {
	return cellgateway.IsContinuationSyncReasonAllowed(reason)
}

// SetCellGateway wires the Turnstile instance into GatewayService.
func (s *GatewayService) SetCellGateway(cg cellgateway.Turnstile) {
	if s == nil {
		return
	}
	s.cellGatewayMu.Lock()
	s.cellGateway = cg
	s.cellGatewayMu.Unlock()
}

// CellGateway returns the configured Turnstile instance (lazily constructed over cellLedger if needed).
func (s *GatewayService) CellGateway() cellgateway.Turnstile {
	if s == nil {
		return nil
	}
	s.cellGatewayMu.RLock()
	cg := s.cellGateway
	ledger := s.cellLedger
	s.cellGatewayMu.RUnlock()
	if cg != nil {
		return cg
	}
	if ledger == nil {
		return nil
	}
	s.cellGatewayMu.Lock()
	defer s.cellGatewayMu.Unlock()
	if s.cellGateway == nil && s.cellLedger != nil {
		s.cellGateway = cellgateway.New(s.cfg, s.cellLedger, nil)
	}
	return s.cellGateway
}

func (s *GatewayService) turnstileOrDefault() cellgateway.Turnstile {
	if s == nil {
		return nil
	}
	if cg := s.CellGateway(); cg != nil {
		return cg
	}
	s.cellGatewayMu.Lock()
	defer s.cellGatewayMu.Unlock()
	if s.cellGateway == nil {
		s.cellGateway = cellgateway.New(s.cfg, s.cellLedger, nil)
	}
	return s.cellGateway
}

func (s *GatewayService) hasCellLedger() bool {
	if s == nil {
		return false
	}
	s.cellGatewayMu.RLock()
	cg := s.cellGateway
	ledger := s.cellLedger
	s.cellGatewayMu.RUnlock()
	return ledger != nil || (cg != nil && cg.Ledger() != nil)
}

// SetCellLedger wires the CellLedgerPort into GatewayService and initializes a default Turnstile when absent.
func (s *GatewayService) SetCellLedger(ledger cellgateway.CellLedgerPort) {
	if s == nil {
		return
	}
	s.cellGatewayMu.Lock()
	defer s.cellGatewayMu.Unlock()
	s.cellLedger = ledger
	if ledger != nil && (s.cellGateway == nil || s.cellGateway.Ledger() == nil) {
		s.cellGateway = cellgateway.New(s.cfg, ledger, nil)
	}
}

// CellLedger returns the configured CellLedgerPort.
func (s *GatewayService) CellLedger() cellgateway.CellLedgerPort {
	if s == nil {
		return nil
	}
	s.cellGatewayMu.RLock()
	defer s.cellGatewayMu.RUnlock()
	return s.cellLedger
}

// SetUserIntensityResolver wires the TIS-01 UserIntensityResolver into GatewayService.
func (s *GatewayService) SetUserIntensityResolver(r *UserIntensityResolver) {
	if s == nil {
		return
	}
	s.cellGatewayMu.Lock()
	s.userIntensityResolver = r
	s.cellGatewayMu.Unlock()
}

// UserIntensityResolver returns the configured UserIntensityResolver, or nil when unset.
func (s *GatewayService) UserIntensityResolver() *UserIntensityResolver {
	if s == nil {
		return nil
	}
	s.cellGatewayMu.RLock()
	defer s.cellGatewayMu.RUnlock()
	return s.userIntensityResolver
}

func cellTarget(a *Account) [32]byte {
	id, _ := a.Extra["cell_id"].(string)
	if a.GetCredential("cell_key_ciphertext") != "" && a.GetCredential("api_key") == "" {
		var digest [32]byte
		raw, err := hex.DecodeString(a.GetCredential("cell_target_digest"))
		if err == nil && len(raw) == len(digest) {
			copy(digest[:], raw)
		}
		return digest
	}
	return cellDigest(a.GetCredential("base_url"), id, a.GetCredential("api_key"))
}

func cellDigest(origin, id, key string) [32]byte {
	return sha256.Sum256([]byte(origin + "\x00" + id + "\x00" + key))
}

// Preflight runs Turnstile.Preflight (or returns memoized verdict from ctx).
func (s *GatewayService) Preflight(ctx context.Context, groupID *int64, sessionID string) (cellgateway.PreflightVerdict, error) {
	if cached, ok := cellgateway.PreflightFromContext(ctx); ok {
		return cached, nil
	}
	if s == nil || groupID == nil || *groupID <= 0 {
		return cellgateway.PreflightVerdict{Mode: cellgateway.GroupModeOrdinary}, nil
	}
	if cg := s.CellGateway(); cg != nil {
		return cg.Preflight(ctx, groupID, sessionID)
	}
	return cellgateway.PreflightVerdict{Mode: cellgateway.GroupModeOrdinary}, nil
}

// HasCellGroup reports whether groupID/session targets a dedicated Cell route.
func (s *GatewayService) HasCellGroup(ctx context.Context, id *int64, session string) (bool, error) {
	if s == nil || id == nil || !s.hasCellLedger() {
		return false, nil
	}
	verdict, err := s.Preflight(ctx, id, session)
	return verdict.Dedicated, err
}

// Exclude registered Cell accounts from ordinary scheduling, including group fallbacks.
func (s *GatewayService) ordinaryExclusions(ctx context.Context, gid *int64, prior map[int64]struct{}) (map[int64]struct{}, error) {
	ledger := s.CellLedger()
	if s == nil || ledger == nil {
		return prior, nil
	}
	group := int64(0)
	if gid != nil {
		group = *gid
	}
	ids, err := ledger.CellIDs(ctx, group)
	if err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return prior, nil
	}
	out := make(map[int64]struct{}, len(prior)+len(ids))
	for id := range prior {
		out[id] = struct{}{}
	}
	for _, id := range ids {
		out[id] = struct{}{}
	}
	return out, nil
}

func (s *GatewayService) resolveCellStickyPolicy(ctx context.Context, groupID int64) *CellStickyPolicy {
	if s != nil && s.settingService != nil {
		if p := s.settingService.GetToolGatewayGroupStickyPolicy(ctx, groupID); p != nil {
			return p
		}
	}
	if ctx != nil {
		if g, ok := ctx.Value(ctxkey.Group).(*Group); ok && g != nil {
			if p := ParseCellStickyPolicyFromGroupDescription(g.Description); p != nil {
				return p
			}
		}
	}
	return nil
}

func (s *GatewayService) cellAccount(ctx context.Context, id int64) (*Account, error) {
	if s.accountRepo != nil {
		return s.accountRepo.GetByID(ctx, id)
	}
	if s.schedulerSnapshot != nil {
		return s.getSchedulableAccount(ctx, id)
	}
	if ledger := s.CellLedger(); ledger != nil {
		ca, err := ledger.GetAccount(ctx, id)
		if err != nil {
			return nil, err
		}
		return accountFromCellGateway(ca), nil
	}
	return nil, ErrCellUnavailable
}

func accountFromCellGateway(ca *cellgateway.CellAccount) *Account {
	if ca == nil {
		return nil
	}
	groups := make([]AccountGroup, 0, len(ca.GroupIDs))
	for _, gid := range ca.GroupIDs {
		groups = append(groups, AccountGroup{AccountID: ca.ID, GroupID: gid})
	}
	return &Account{
		ID:                      ca.ID,
		Name:                    ca.Name,
		Platform:                ca.Platform,
		Type:                    ca.Type,
		Status:                  ca.Status,
		Schedulable:             ca.Schedulable,
		Concurrency:             ca.Concurrency,
		Priority:                ca.Priority,
		AutoPauseOnExpired:      ca.AutoPauseOnExpired,
		ExpiresAt:               ca.ExpiresAt,
		RateLimitResetAt:        ca.RateLimitResetAt,
		OverloadUntil:           ca.OverloadUntil,
		TempUnschedulableUntil:  ca.TempUnschedulableUntil,
		TempUnschedulableReason: ca.TempUnschedulableReason,
		GroupIDs:                append([]int64(nil), ca.GroupIDs...),
		AccountGroups:           groups,
		Credentials:             ca.Credentials,
		Extra:                   ca.Extra,
	}
}

// ResolveCellBillingAccount returns the *Account corresponding to receipt.AccountID for RecordUsage.
func (s *GatewayService) ResolveCellBillingAccount(ctx context.Context, accountID int64, fallback *Account) *Account {
	if fallback != nil && fallback.ID == accountID {
		return fallback
	}
	if s != nil {
		if acc, err := s.cellAccount(context.WithoutCancel(ctx), accountID); err == nil && acc != nil {
			return acc
		}
	}
	return fallback
}

func (s *GatewayService) isCellHostEligible(ctx context.Context, a *Account, groupID int64, model string) bool {
	if a == nil {
		return false
	}
	if !s.isAccountInGroup(a, &groupID) ||
		s.isAccountBlockedBySchedulingThreshold(ctx, a) ||
		!s.isGatewayAccountProfitEligible(ctx, a) ||
		s.isStickyAccountUpstreamRestricted(ctx, &groupID, a, model) {
		return false
	}
	if a.SupportsAccountQuota() && a.IsQuotaExceeded() {
		return false
	}
	if g, ok := ctx.Value(ctxkey.Group).(*Group); ok && g != nil {
		if a.IsCellNonResidentialTestLogin() && IsToolGatewayProductionGroup(g.Name, g.Description) {
			return false
		}
		if ids := g.GetRoutingAccountIDs(model); len(ids) > 0 {
			for _, id := range ids {
				if id == a.ID {
					return true
				}
			}
			return false
		}
	}
	return true
}

// CellSegmentCallbacks groups optional Gin-layer callbacks provided by GatewayHandler.
type CellSegmentCallbacks struct {
	CheckAccountModeration        func(ctx context.Context, accountID int64) bool
	TryInterceptWarmup            func(account *Account) bool
	OnAccountSelected             func(account *Account)
	OnClientDisconnectedPreHeader func()
	OnRoutingCapacityLimited      func()
}

// BuildCellSegmentHooks constructs a Gin-decoupled cellgateway.SegmentHooks bound to GatewayService's host policies.
func (s *GatewayService) BuildCellSegmentHooks(
	c *gin.Context,
	key *APIKey,
	cb CellSegmentCallbacks,
	selectedOut **Account,
) cellgateway.SegmentHooks {
	var (
		mu             sync.RWMutex
		hostByID       = make(map[int64]*Account)
		forcedPlatform bool
	)

	storeHost := func(a *Account) {
		if a == nil {
			return
		}
		mu.Lock()
		cp := *a
		hostByID[a.ID] = &cp
		mu.Unlock()
	}
	getHost := func(ctx context.Context, id int64, ca *cellgateway.CellAccount) *Account {
		mu.RLock()
		existing := hostByID[id]
		mu.RUnlock()
		if existing != nil {
			return existing
		}
		if s != nil {
			if loaded, err := s.cellAccount(ctx, id); err == nil && loaded != nil {
				storeHost(loaded)
				return loaded
			}
		}
		if ca != nil {
			synth := accountFromCellGateway(ca)
			storeHost(synth)
			return synth
		}
		return nil
	}

	return cellgateway.SegmentHooks{
		ValidateGroupAndPlatform: func(ctx context.Context, groupID int64, model string) (context.Context, error) {
			if s == nil || key == nil {
				return ctx, ErrCellUnavailable
			}
			resolvedCtx, platform, forced, err := s.resolvePlatform(ctx, key.GroupID, key.Group, model)
			if err != nil || platform != PlatformAnthropic {
				return ctx, ErrCellUnavailable
			}
			mu.Lock()
			forcedPlatform = forced
			mu.Unlock()

			group, gid, err := s.checkClaudeCodeRestriction(resolvedCtx, key.GroupID)
			if errors.Is(err, ErrClientOSNotAllowed) {
				return resolvedCtx, cellgateway.ErrClientOSNotAllowed
			}
			if err != nil || gid == nil || *gid != groupID {
				return resolvedCtx, ErrCellUnavailable
			}
			enriched := s.withGatewayProfitControlGate(s.withGroupContext(resolvedCtx, group), gid)
			if s.checkChannelPricingRestriction(enriched, gid, model) {
				return enriched, ErrCellUnavailable
			}
			return enriched, nil
		},
		GroupStickyPolicy: func(ctx context.Context, groupID int64) *cellgateway.StickyPolicy {
			return s.resolveCellStickyPolicy(ctx, groupID)
		},
		PlatformSchedulingThreshold: func(ctx context.Context) int {
			if s == nil || s.settingService == nil {
				return 0
			}
			return s.settingService.GetAccountSchedulingThresholds(ctx)[PlatformAnthropic]
		},
		ResolveUserIntensity: func(ctx context.Context, userID int64) string {
			if s == nil {
				return UserIntensityMedium
			}
			if r := s.UserIntensityResolver(); r != nil {
				return r.Resolve(ctx, userID)
			}
			return UserIntensityMedium
		},
		ListCandidateAccounts: func(ctx context.Context, groupID int64, _ string) ([]cellgateway.CellAccount, bool, error) {
			if s == nil || (s.schedulerSnapshot == nil && s.accountRepo == nil) {
				return nil, false, nil
			}
			mu.RLock()
			forced := forcedPlatform
			mu.RUnlock()
			rows, _, err := s.listSchedulableAccounts(ctx, &groupID, PlatformAnthropic, forced)
			if err != nil {
				return nil, true, err
			}
			out := make([]cellgateway.CellAccount, 0, len(rows))
			for i := range rows {
				storeHost(&rows[i])
				if ca := rows[i].toCellGatewayAccount(); ca != nil {
					out = append(out, *ca)
				}
			}
			return out, true, nil
		},
		ResolveAuthoritativeAccount: func(ctx context.Context, accountID int64) (*cellgateway.CellAccount, bool, error) {
			if s == nil || (s.accountRepo == nil && s.schedulerSnapshot == nil) {
				return nil, false, nil
			}
			acc, err := s.cellAccount(ctx, accountID)
			if err != nil {
				return nil, true, err
			}
			if acc == nil {
				return nil, true, nil
			}
			storeHost(acc)
			return acc.toCellGatewayAccount(), true, nil
		},
		IsAccountHostEligible: func(ctx context.Context, cellAcc *cellgateway.CellAccount, groupID int64, model string, isNew bool) bool {
			if cellAcc == nil {
				return false
			}
			// Always synchronize any fresher Extra/Credentials from cellAcc while keeping host fields (Proxy, ProxyID, AccountGroups).
			hostAcc := getHost(ctx, cellAcc.ID, cellAcc)
			if hostAcc == nil {
				return false
			}
			merged := *hostAcc
			if cellAcc.Extra != nil {
				merged.Extra = cellAcc.Extra
			}
			if cellAcc.Credentials != nil {
				merged.Credentials = cellAcc.Credentials
			}
			merged.Status = cellAcc.Status
			merged.Schedulable = cellAcc.Schedulable
			merged.Concurrency = cellAcc.Concurrency
			merged.RateLimitResetAt = cellAcc.RateLimitResetAt
			merged.OverloadUntil = cellAcc.OverloadUntil
			merged.TempUnschedulableUntil = cellAcc.TempUnschedulableUntil
			merged.TempUnschedulableReason = cellAcc.TempUnschedulableReason
			if isNew && s.isCellModelNotFoundCooledDown(merged.ID, model, time.Now()) {
				return false
			}
			return s.isCellHostEligible(ctx, &merged, groupID, model)
		},
		CheckAccountModeration: cb.CheckAccountModeration,
		TryInterceptWarmup: func(cellAcc *cellgateway.CellAccount) bool {
			if cb.TryInterceptWarmup == nil || cellAcc == nil {
				return false
			}
			hostAcc := getHost(context.Background(), cellAcc.ID, cellAcc)
			return cb.TryInterceptWarmup(hostAcc)
		},
		AcquireAccountSlot: func(ctx context.Context, accountID int64, maxConcurrency int) (bool, func(), error) {
			if s == nil || s.concurrencyService == nil {
				return false, nil, ErrCellUnavailable
			}
			res, err := s.concurrencyService.AcquireAccountSlot(ctx, accountID, max(1, maxConcurrency))
			if err != nil {
				return false, nil, err
			}
			if res == nil || !res.Acquired {
				return false, nil, nil
			}
			return true, res.ReleaseFunc, nil
		},
		CheckProfitVeto: func(ctx context.Context, accountID int64) (bool, string) {
			if s == nil {
				return false, ""
			}
			hostAcc := getHost(ctx, accountID, nil)
			if hostAcc == nil {
				return false, ""
			}
			latest, vetoed, reason := s.GatewayProfitControlVetoLatest(ctx, hostAcc)
			if latest != nil {
				storeHost(latest)
				if !vetoed && !latest.IsActive() {
					return true, "account_inactive"
				}
			}
			return vetoed, reason
		},
		DoIngress: func(ctx context.Context, cellAcc *cellgateway.CellAccount, httpReq *http.Request) (*http.Response, error) {
			hostAcc := getHost(ctx, cellAcc.ID, cellAcc)
			if hostAcc != nil && cellAcc != nil {
				merged := *hostAcc
				if cellAcc.Extra != nil {
					merged.Extra = cellAcc.Extra
				}
				if cellAcc.Concurrency > 0 {
					merged.Concurrency = cellAcc.Concurrency
				}
				hostAcc = &merged
			}
			return s.doCellIngress(ctx, c, hostAcc, httpReq)
		},
		EstimateCountTokens: func(body []byte) (int, error) {
			return estimateAnthropicCountTokensLocally(body)
		},
		FilterResponseHeaders: func(dst, src http.Header) {
			writeAnthropicPassthroughResponseHeaders(dst, src, s.responseHeaderFilter)
		},
		OnAccountSelected: func(cellAcc *cellgateway.CellAccount) {
			if cellAcc == nil {
				return
			}
			hostAcc := getHost(context.Background(), cellAcc.ID, cellAcc)
			if selectedOut != nil && hostAcc != nil {
				*selectedOut = hostAcc
			}
			if cb.OnAccountSelected != nil && hostAcc != nil {
				cb.OnAccountSelected(hostAcc)
			}
		},
		OnUpstreamError: func(ev cellgateway.UpstreamErrorEvent) {
			if c == nil {
				return
			}
			if isCellNegotiableCapabilityRefusal(ev) {
				MarkOpsRequestScopedError(c, "invalid_request_error")
				c.Set(OpsSkipPassthroughKey, true)
				return
			}
			if isCellStickyOnlyNewScopeRefusal(ev) {
				MarkOpsClientBusinessLimited(c, OpsClientBusinessLimitedReasonStickyOnlyNewScope)
				return
			}
			var hostAcc *Account
			if ev.AccountID > 0 {
				hostAcc = getHost(context.Background(), ev.AccountID, nil)
			}
			if ev.Kind == "failover_exhausted" {
				safeguardMatched := (ev.StatusCode == http.StatusBadRequest || ev.StatusCode == http.StatusForbidden) &&
					MarkCellSafeguardError(c, PlatformAnthropic, ev.StatusCode, ev.Body, nil)
				if c.GetInt(OpsUpstreamStatusCodeKey) == 0 && ev.StatusCode > 0 {
					msg := extractUpstreamErrorMessage(ev.Body)
					if safeguardMatched {
						msg = claudeSafeguardClientMessage
					}
					setOpsUpstreamError(c, ev.StatusCode, msg, "")
				}
				return
			}
			if ev.StatusCode == 0 {
				setOpsUpstreamError(c, 0, ev.Message, "")
				return
			}
			overrideMsg := ev.Message
			if (ev.StatusCode == http.StatusBadRequest || ev.StatusCode == http.StatusForbidden) &&
				MarkCellSafeguardError(c, PlatformAnthropic, ev.StatusCode, ev.Body, nil) {
				overrideMsg = claudeSafeguardClientMessage
			}
			s.recordCellOpsUpstreamError(c, hostAcc, ev.StatusCode, ev.Headers, ev.Body, ev.Kind, overrideMsg)
		},
		OnResponsePayload: func(statusCode int, payload []byte, usage *cellgateway.BillingUsage) {
			if c == nil || len(payload) == 0 {
				return
			}
			var cu *ClaudeUsage
			if usage != nil {
				cu = &ClaudeUsage{
					InputTokens:              usage.InputTokens,
					OutputTokens:             usage.OutputTokens,
					CacheCreationInputTokens: usage.CacheCreationInputTokens,
					CacheReadInputTokens:     usage.CacheReadInputTokens,
				}
			}
			if statusCode == http.StatusOK {
				if MarkClaudeRefusalPayload(c, PlatformAnthropic, payload, cu) {
					return
				}
				MarkCellSafeguardError(c, PlatformAnthropic, statusCode, payload, cu)
			}
		},
		OnStreamError: func(errType, message string, statusCode int) {
			if c != nil {
				MarkOpsStreamError(c, errType, message, statusCode)
			}
		},
		OnClientBusinessLimited: func(reason string) {
			if c != nil {
				MarkOpsClientBusinessLimited(c, reason)
			}
		},
		OnRoutingCapacityLimited:      cb.OnRoutingCapacityLimited,
		OnClientDisconnectedPreHeader: cb.OnClientDisconnectedPreHeader,
		OnUpdateSessionWindow: func(ctx context.Context, accountID int64, headers http.Header) {
			if s != nil && s.rateLimitService != nil {
				if hostAcc := getHost(ctx, accountID, nil); hostAcc != nil {
					s.rateLimitService.UpdateSessionWindow(ctx, hostAcc, headers)
				}
			}
		},
		OnStreamTimeout: func(ctx context.Context, accountID int64, model string) {
			if s != nil && s.rateLimitService != nil {
				if hostAcc := getHost(ctx, accountID, nil); hostAcc != nil {
					s.rateLimitService.HandleStreamTimeout(ctx, hostAcc, model)
				}
			}
		},
		OnModelNotFound: func(accountID int64, model string) {
			s.markCellModelNotFound(accountID, model, time.Now())
		},
	}
}

func (s *GatewayService) doCellIngress(
	ctx context.Context,
	c *gin.Context,
	a *Account,
	httpReq *http.Request,
) (*http.Response, error) {
	if s == nil || s.httpUpstream == nil || a == nil || httpReq == nil || httpReq.URL == nil {
		return nil, fmt.Errorf("%w: node ingress transport unavailable", cellgateway.ErrCellPreSendRejected)
	}
	originURL := httpReq.URL.Scheme + "://" + httpReq.URL.Host
	if _, err := s.validateUpstreamBaseURL(originURL); err != nil {
		return nil, fmt.Errorf("%w: %w", cellgateway.ErrCellPreSendRejected, err)
	}
	ctx = prepareToolGatewayOutboundContext(ctx, s.cfg, httpReq.URL)
	reqWithCtx := httpReq.WithContext(ctx)

	proxy, err := a.cellProxyURL()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", cellgateway.ErrCellPreSendRejected, err)
	}
	resp, err := s.httpUpstream.Do(reqWithCtx, proxy, a.ID, a.ToolGatewayTransportConcurrency())
	if err != nil {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		const reason = "node_ingress_transport_error"
		if c != nil {
			setOpsUpstreamError(c, 0, reason, "")
		}
		if cooldown := classifyUpstreamTransportError(err).cooldown(); cooldown > 0 {
			s.tempUnscheduleTransportError(ctx, a, reason, cooldown)
		}
		if isCellPreWriteDialError(err) {
			return nil, cellgateway.ErrCellDialRefused
		}
		return nil, errors.New(reason)
	}
	return resp, nil
}

func stringsEqualFoldTrim(a, b string) bool {
	var i, j int
	for i < len(a) && (a[i] == ' ' || a[i] == '\t' || a[i] == '\r' || a[i] == '\n') {
		i++
	}
	ea := len(a)
	for ea > i && (a[ea-1] == ' ' || a[ea-1] == '\t' || a[ea-1] == '\r' || a[ea-1] == '\n') {
		ea--
	}
	if ea-i != len(b) {
		return false
	}
	for j = 0; j < len(b); j++ {
		ca, cb := a[i+j], b[j]
		if ca >= 'A' && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if cb >= 'A' && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

func isCellNegotiableCapabilityRefusal(ev cellgateway.UpstreamErrorEvent) bool {
	if ev.StatusCode != http.StatusBadRequest {
		return false
	}
	if !stringsEqualFoldTrim(ev.SegmentOutcome, cellgateway.SegmentOutcomeRefusedBeforeStart) {
		return false
	}
	if ev.Headers != nil && stringsEqualFoldTrim(ev.Headers.Get(cellgateway.ErrorCodeHeader), cellgateway.ErrorCodeNegotiableCapabilityRejected) {
		return true
	}
	msg := strings.ToLower(strings.TrimSpace(extractUpstreamErrorMessage(ev.Body)))
	return msg == "unsupported request field: safeguards" || msg == "unsupported request field: speed"
}

func isCellStickyOnlyNewScopeRefusal(ev cellgateway.UpstreamErrorEvent) bool {
	if ev.StatusCode != http.StatusTooManyRequests {
		return false
	}
	return ev.Headers != nil && stringsEqualFoldTrim(ev.Headers.Get(cellgateway.ErrorCodeHeader), OpsClientBusinessLimitedReasonStickyOnlyNewScope)
}

func isCellPreWriteDialError(err error) bool {
	var op *net.OpError
	return errors.As(err, &op) && op.Op == "dial"
}
