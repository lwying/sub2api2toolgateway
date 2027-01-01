package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"go.uber.org/zap"
)

// CarryoverSettlementReceipt aliases the wire DTO shared with cellgateway.
type CarryoverSettlementReceipt = cellgateway.CarryoverSettlementReceipt

// ErrCarryoverAttributionNotFound is returned when a carryover receipt cannot
// be traced to an authoritative active (user, api_key, account, session) chain.
var ErrCarryoverAttributionNotFound = errors.New("tool gateway carryover attribution not found")

// ToolGatewayCarryoverAttribution holds the server-authoritative billing owner
// resolved from tool_gateway_session_owners, tool_gateway_session_bindings, and
// historical usage_logs (including 0-token first hops).
type ToolGatewayCarryoverAttribution struct {
	UserID                int64
	APIKeyID              int64
	GroupID               int64
	SubscriptionID        *int64
	BillingType           int8
	AccountType           string
	AccountRateMultiplier float64
	GroupRateMultiplier   float64
}

// ToolGatewayCarryoverAttributionRepo resolves server-authoritative attribution
// for out-of-band carryover settlement receipts without widening UsageLogRepository.
type ToolGatewayCarryoverAttributionRepo interface {
	ResolveCarryoverAttribution(ctx context.Context, groupIDs []int64, accountID int64, sessionID string, observedAt time.Time) (*ToolGatewayCarryoverAttribution, error)
}

// carryoverUsageLogRequestID maps carryover_id (up to 255 chars, stored verbatim
// in usage_billing_dedup.request_id) into usage_logs.request_id (VARCHAR(64)).
func carryoverUsageLogRequestID(carryoverID string) string {
	if len(carryoverID) <= 64 {
		return carryoverID
	}
	sum := sha256.Sum256([]byte(carryoverID))
	return "agwc:" + hex.EncodeToString(sum[:])[:59]
}

func (s *adminServiceImpl) settleCarryoverReceipts(ctx context.Context, batch *cellgateway.NodeSyncBatch, res *ToolGatewaySyncResult) {
	if s == nil || batch == nil || res == nil {
		return
	}
	byCell := make(map[string][]CarryoverSettlementReceipt, len(batch.Cells))
	hasAny := false
	for _, c := range batch.Cells {
		if len(c.CarryoverReceipts) > 0 {
			byCell[c.CellID] = c.CarryoverReceipts
			hasAny = true
		}
	}
	if !hasAny {
		return
	}
	if s.carryoverAttrRepo == nil || s.usageBillingRepo == nil || s.billingService == nil {
		logger.LegacyPrintf("service.tool_gateway_sync", "[Carryover] Warning: carryover settlement dependencies not configured; leaving receipts unsettled")
		return
	}

	for i := range res.Items {
		item := &res.Items[i]
		receipts := byCell[item.CellID]
		if len(receipts) == 0 {
			continue
		}
		if item.AccountID <= 0 || item.Stale || item.Action == "skipped_unregistered" {
			continue
		}
		candidateGroups := CarryoverCandidateGroupIDs(item.GroupIDs)
		for _, r := range receipts {
			if s.settleOneCarryoverReceipt(ctx, candidateGroups, item.AccountID, r) {
				item.SettledCarryoverIDs = append(item.SettledCarryoverIDs, r.CarryoverID)
			}
		}
	}
}

// CarryoverCandidateGroupIDs returns unique positive group IDs in deterministic
// ascending order (nil when no active bound groups exist).
func CarryoverCandidateGroupIDs(groupIDs []int64) []int64 {
	var out []int64
	for _, gid := range groupIDs {
		if gid > 0 && !slices.Contains(out, gid) {
			out = append(out, gid)
		}
	}
	slices.Sort(out)
	return out
}

// carryoverUsageTokens maps the wire receipt's 6 token counters and per-call
// call_tiers metadata into UsageTokens.
func carryoverUsageTokens(r CarryoverSettlementReceipt) UsageTokens {
	tokens := UsageTokens{
		InputTokens:           int(r.InputTokens),
		OutputTokens:          int(r.OutputTokens),
		CacheCreationTokens:   int(r.CacheCreationInputTokens),
		CacheReadTokens:       int(r.CacheReadInputTokens),
		CacheCreation5mTokens: int(r.CacheCreation5mTokens),
		CacheCreation1hTokens: int(r.CacheCreation1hTokens),
		CallCount:             r.CallCount,
		MaxCallInputTokens:    int(r.MaxCallInputTokens),
		ToolGatewayCoalesced:  true,
	}
	if len(r.CallTiers) > 0 {
		tokens.CallTiers = make([]UsageCallTier, len(r.CallTiers))
		for i, tier := range r.CallTiers {
			tokens.CallTiers[i] = UsageCallTier{
				MaxTotalInput:         int(tier.MaxTotalInput),
				InputTokens:           int(tier.InputTokens),
				OutputTokens:          int(tier.OutputTokens),
				CacheCreationTokens:   int(tier.CacheCreationInputTokens),
				CacheReadTokens:       int(tier.CacheReadInputTokens),
				CacheCreation5mTokens: int(tier.CacheCreation5mTokens),
				CacheCreation1hTokens: int(tier.CacheCreation1hTokens),
			}
		}
	}
	return tokens
}

func applyUsageTokensCacheTTLOverride(tokens *UsageTokens, target string) bool {
	if tokens == nil {
		return false
	}
	changed := reclassifyCacheCreationTTLInt(&tokens.CacheCreationTokens, &tokens.CacheCreation5mTokens, &tokens.CacheCreation1hTokens, target)
	if len(tokens.CallTiers) > 0 && applyUsageCallTiersCacheTTLOverride(tokens.CallTiers, target) {
		changed = true
	}
	return changed
}

func (s *adminServiceImpl) settleOneCarryoverReceipt(ctx context.Context, candidateGroupIDs []int64, accountID int64, r CarryoverSettlementReceipt) bool {
	start := time.Now()
	var observedAt time.Time
	if r.ObservedAt != "" {
		if parsed, err := time.Parse(time.RFC3339Nano, r.ObservedAt); err == nil {
			observedAt = parsed.UTC()
		}
	}
	attr, err := s.carryoverAttrRepo.ResolveCarryoverAttribution(ctx, candidateGroupIDs, accountID, r.SessionID, observedAt)
	if err != nil {
		if errors.Is(err, ErrCarryoverAttributionNotFound) {
			logger.LegacyPrintf("service.tool_gateway_sync", "[Carryover] Warning: attribution not found carryover_id=%s account_id=%d", r.CarryoverID, accountID)
		} else {
			logger.LegacyPrintf("service.tool_gateway_sync", "[Carryover] Warning: attribution lookup aborted carryover_id=%s account_id=%d err=%v", r.CarryoverID, accountID, err)
		}
		return false
	}

	groupID := attr.GroupID
	if groupID <= 0 && len(candidateGroupIDs) == 1 && candidateGroupIDs[0] > 0 {
		groupID = candidateGroupIDs[0]
	}
	var group *Group
	if s.groupRepo != nil && groupID > 0 {
		if loaded, gErr := s.groupRepo.GetByID(ctx, groupID); gErr == nil {
			group = loaded
		} else if !errors.Is(gErr, ErrGroupNotFound) {
			logger.LegacyPrintf("service.tool_gateway_sync", "[Carryover] Warning: group lookup aborted carryover_id=%s group_id=%d err=%v", r.CarryoverID, groupID, gErr)
			return false
		}
	}
	pricingAt := observedAt
	if pricingAt.IsZero() {
		pricingAt = time.Now().UTC()
	}
	rateMultiplier := attr.GroupRateMultiplier
	if rateMultiplier <= 0 {
		rateMultiplier = 1.0
	}
	if s.userGroupRateRepo != nil && groupID > 0 {
		if custom, err := s.userGroupRateRepo.GetByUserAndGroup(ctx, attr.UserID, groupID); err == nil && custom != nil && *custom >= 0 {
			rateMultiplier = *custom
		}
	}
	if group != nil {
		rateMultiplier *= group.PeakMultiplierAt(pricingAt)
	}
	accountRateMultiplier := attr.AccountRateMultiplier
	if accountRateMultiplier <= 0 {
		accountRateMultiplier = 1.0
	}

	var acct *Account
	if s.accountRepo != nil && accountID > 0 {
		loadedAcct, acctErr := s.accountRepo.GetByID(ctx, accountID)
		if acctErr == nil {
			acct = loadedAcct
		} else if !errors.Is(acctErr, ErrAccountNotFound) {
			logger.LegacyPrintf("service.tool_gateway_sync", "[Carryover] Warning: account lookup aborted carryover_id=%s account_id=%d err=%v", r.CarryoverID, accountID, acctErr)
			return false
		}
	}

	tokens := carryoverUsageTokens(r)
	cacheTTLOverridden := false
	if acct != nil && acct.IsCacheTTLOverrideEnabled() {
		applyUsageTokensCacheTTLOverride(&tokens, acct.GetCacheTTLOverrideTarget())
		cacheTTLOverridden = (tokens.CacheCreation5mTokens + tokens.CacheCreation1hTokens) > 0
	}
	resolver := s.pricingResolver
	if resolver == nil {
		resolver = NewModelPricingResolver(nil, s.billingService)
	}
	var gidPtr *int64
	if groupID > 0 {
		g := groupID
		gidPtr = &g
	}
	resolved := resolver.Resolve(ctx, PricingInput{
		Model:   r.Model,
		GroupID: gidPtr,
		Group:   group,
	})
	cost, err := s.billingService.CalculateCostUnified(CostInput{
		Ctx:            ctx,
		Model:          r.Model,
		Group:          group,
		GroupID:        gidPtr,
		Tokens:         tokens,
		RequestCount:   1,
		RateMultiplier: rateMultiplier,
		PricingAt:      pricingAt,
		Resolver:       resolver,
		Resolved:       resolved,
	})
	if err != nil {
		logger.LegacyPrintf("service.tool_gateway_sync", "[Carryover] Warning: cost calculation aborted carryover_id=%s account_id=%d model=%s err=%v", r.CarryoverID, accountID, r.Model, err)
		return false
	}

	cmd := &UsageBillingCommand{
		RequestID:           r.CarryoverID,
		APIKeyID:            attr.APIKeyID,
		UserID:              attr.UserID,
		AccountID:           accountID,
		SubscriptionID:      attr.SubscriptionID,
		AccountType:         attr.AccountType,
		Model:               r.Model,
		BillingType:         attr.BillingType,
		InputTokens:         tokens.InputTokens,
		OutputTokens:        tokens.OutputTokens,
		CacheCreationTokens: tokens.CacheCreationTokens,
		CacheReadTokens:     tokens.CacheReadTokens,
	}
	isSub := attr.BillingType == BillingTypeSubscription && attr.SubscriptionID != nil && *attr.SubscriptionID > 0
	if isSub {
		cmd.SubscriptionCost = cost.ActualCost
	} else {
		cmd.BalanceCost = cost.ActualCost
	}
	cmd.APIKeyQuotaCost = cost.ActualCost
	cmd.APIKeyRateLimitCost = cost.ActualCost
	if acct != nil {
		if cost.TotalCost > 0 && acct.SupportsAccountQuota() && acct.HasAnyQuotaLimit() {
			cmd.AccountQuotaCost = cost.TotalCost * accountRateMultiplier
			cmd.AccountQuotaHasDailyLimit = acct.GetQuotaDailyLimit() > 0
			cmd.AccountQuotaHasWeeklyLimit = acct.GetQuotaWeeklyLimit() > 0
		}
	} else if (s.accountRepo == nil || accountID <= 0) && AccountTypeSupportsQuota(attr.AccountType) {
		cmd.AccountQuotaCost = cost.TotalCost * accountRateMultiplier
	}
	cmd.Normalize()

	applyRes, err := s.usageBillingRepo.Apply(ctx, cmd)
	if err != nil {
		if errors.Is(err, ErrUsageBillingRequestConflict) {
			logger.LegacyPrintf("service.tool_gateway_sync", "[Carryover] error: billing fingerprint conflict carryover_id=%s account_id=%d", r.CarryoverID, accountID)
		} else {
			logger.LegacyPrintf("service.tool_gateway_sync", "[Carryover] Warning: billing apply aborted carryover_id=%s account_id=%d err=%v", r.CarryoverID, accountID, err)
		}
		return false
	}

	if s.usageLogRepo != nil {
		upReqID := r.CarryoverID
		if len(upReqID) > 128 {
			upReqID = upReqID[:128]
		}
		billingMode := string(BillingModeToken)
		if cost.BillingMode != "" {
			billingMode = cost.BillingMode
		}
		arm := accountRateMultiplier
		logEntry := &UsageLog{
			UserID:                    attr.UserID,
			APIKeyID:                  attr.APIKeyID,
			AccountID:                 accountID,
			GroupID:                   gidPtr,
			SubscriptionID:            attr.SubscriptionID,
			RequestID:                 carryoverUsageLogRequestID(r.CarryoverID),
			UpstreamRequestID:         &upReqID,
			Model:                     r.Model,
			RequestedModel:            r.Model,
			SessionID:                 &r.SessionID,
			BillingMode:               &billingMode,
			InputTokens:               tokens.InputTokens,
			OutputTokens:              tokens.OutputTokens,
			CacheCreationTokens:       tokens.CacheCreationTokens,
			CacheReadTokens:           tokens.CacheReadTokens,
			CacheCreation5mTokens:     tokens.CacheCreation5mTokens,
			CacheCreation1hTokens:     tokens.CacheCreation1hTokens,
			InputCost:                 cost.InputCost,
			OutputCost:                cost.OutputCost,
			CacheCreationCost:         cost.CacheCreationCost,
			CacheReadCost:             cost.CacheReadCost,
			TotalCost:                 cost.TotalCost,
			ActualCost:                cost.ActualCost,
			RateMultiplier:            rateMultiplier,
			AccountRateMultiplier:     &arm,
			CacheTTLOverridden:        cacheTTLOverridden,
			LongContextBillingApplied: cost.LongContextBillingApplied,
			BillingType:               attr.BillingType,
			RequestType:               RequestTypeSync,
			Stream:                    false,
			CreatedAt:                 pricingAt,
		}
		if _, logErr := s.usageLogRepo.Create(ctx, logEntry); logErr != nil {
			logger.LegacyPrintf("service.tool_gateway_sync", "[Carryover] Warning: usage log write aborted carryover_id=%s account_id=%d err=%v", r.CarryoverID, accountID, logErr)
			return false
		}
	}

	if applyRes != nil && applyRes.Applied && s.billingCacheService != nil && cmd.BalanceCost > 0 {
		_ = s.billingCacheService.InvalidateUserBalance(ctx, attr.UserID)
	}
	logger.L().Named("toolgateway.billing").Info("toolgateway carryover billing settled",
		zap.String("component", "toolgateway.billing"),
		zap.Int64("account_id", accountID),
		zap.Int64("user_id", attr.UserID),
		zap.Int64("api_key_id", attr.APIKeyID),
		zap.Int64("group_id", groupID),
		zap.String("model", r.Model),
		zap.Int("billed_input_tokens", tokens.InputTokens),
		zap.Int("billed_output_tokens", tokens.OutputTokens),
		zap.Int("billed_cache_read_tokens", tokens.CacheReadTokens),
		zap.Int("billed_cache_creation_tokens", tokens.CacheCreationTokens),
		zap.Int64("duration_ms", time.Since(start).Milliseconds()),
		zap.String("session_id_prefix", redactCarryoverSessionIDPrefix(r.SessionID)),
	)
	return true
}

func redactCarryoverSessionIDPrefix(sessionID string) string {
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
