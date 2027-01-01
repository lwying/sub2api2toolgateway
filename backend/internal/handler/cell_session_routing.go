package handler

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ip"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

// SetCellGateway wires the Turnstile instance into GatewayHandler.
func (h *GatewayHandler) SetCellGateway(cg cellgateway.Turnstile) {
	if h == nil {
		return
	}
	h.cellGateway = cg
	if h.gatewayService != nil && cg != nil {
		h.gatewayService.SetCellGateway(cg)
	}
}

func (h *GatewayHandler) turnstile() cellgateway.Turnstile {
	if h == nil {
		return nil
	}
	if h.cellGateway != nil {
		return h.cellGateway
	}
	if h.gatewayService != nil {
		return h.gatewayService.CellGateway()
	}
	return nil
}

// Preflight evaluates GroupMode at most once per request and memoizes the
// PreflightVerdict on c.Request.Context().
func (h *GatewayHandler) Preflight(c *gin.Context) (cellgateway.PreflightVerdict, error) {
	if c == nil || c.Request == nil {
		return cellgateway.PreflightVerdict{Mode: cellgateway.GroupModeOrdinary}, nil
	}
	if cached, ok := cellgateway.PreflightFromContext(c.Request.Context()); ok {
		return cached, nil
	}
	key, ok := middleware.GetAPIKeyFromContext(c)
	if !ok || key == nil || key.GroupID == nil {
		return cellgateway.PreflightVerdict{Mode: cellgateway.GroupModeOrdinary}, nil
	}
	cg := h.turnstile()
	if cg == nil {
		return cellgateway.PreflightVerdict{Mode: cellgateway.GroupModeOrdinary}, nil
	}
	verdict, err := cg.Preflight(c.Request.Context(), key.GroupID, c.GetHeader(cellgateway.ClaudeCodeSessionHeader))
	if err != nil {
		return cellgateway.PreflightVerdict{}, err
	}
	c.Request = c.Request.WithContext(cellgateway.WithPreflightVerdict(c.Request.Context(), verdict))
	return verdict, nil
}

// isAllowedDedicatedCellRoute reports whether method + fullPath is permitted on a
// Cell-dedicated group. Non-Messages inference protocols (Responses, ChatCompletions,
// Gemini, Antigravity forced routes, SystemOne, Embeddings, Media, Voice, etc.)
// fail closed with HTTP 503 before queuing or selection.
func isAllowedDedicatedCellRoute(method, fullPath, rawPath string) bool {
	path := fullPath
	if path == "" {
		path = rawPath
	}
	switch method {
	case http.MethodPost:
		return path == "/v1/messages" ||
			path == "/v1/messages/*subpath" ||
			strings.HasPrefix(rawPath, "/v1/messages/") ||
			path == "/messages/count_tokens"
	case http.MethodGet:
		switch path {
		case "/v1/models", "/v1/models/:model", "/models", "/models/:model", "/v1/usage", "/v1/sub2api/billing":
			return true
		default:
			return false
		}
	default:
		return false
	}
}

// PreflightMiddleware memoizes GroupMode once on c.Request.Context() prior to
// routing/queuing and fails closed with 503 on non-Messages protocol routes
// targeting Cell-dedicated groups.
func (h *GatewayHandler) PreflightMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		if h == nil || c == nil || c.Request == nil {
			c.Next()
			return
		}
		verdict, err := h.Preflight(c)
		if err != nil {
			h.errorResponse(c, http.StatusServiceUnavailable, "api_error", service.ErrCellUnavailable.Error())
			c.Abort()
			return
		}
		if verdict.Dedicated && !isAllowedDedicatedCellRoute(c.Request.Method, c.FullPath(), c.Request.URL.Path) {
			h.errorResponse(c, http.StatusServiceUnavailable, "api_error", service.ErrCellUnavailable.Error())
			c.Abort()
			return
		}
		c.Next()
	}
}

// AllowOtherMessagesPlatform is called before the public router dispatches to a
// different protocol handler. A reconfigured pinned group must fail closed.
func (h *GatewayHandler) AllowOtherMessagesPlatform(c *gin.Context) bool {
	if h == nil {
		return true
	}
	verdict, err := h.Preflight(c)
	if err != nil || verdict.Dedicated {
		h.errorResponse(c, http.StatusServiceUnavailable, "api_error", service.ErrCellUnavailable.Error())
		return false
	}
	return true
}

type cellSegmentInput struct {
	apiKey             *service.APIKey
	subject            middleware.AuthSubject
	body               []byte
	model              string
	subpath            string
	stream             bool
	streamStarted      bool
	countOnly          bool
	tryInterceptWarmup func(*service.Account) bool
}

func (h *GatewayHandler) dispatchCellSegment(
	c *gin.Context,
	in cellSegmentInput,
) (bool, *cellgateway.BillingReceipt, *service.Account, error) {
	cg := h.turnstile()
	if cg == nil || in.apiKey == nil || in.apiKey.GroupID == nil {
		return false, nil, nil, nil
	}

	var selectedAccount *service.Account
	hooks := h.gatewayService.BuildCellSegmentHooks(c, in.apiKey, service.CellSegmentCallbacks{
		CheckAccountModeration: func(_ context.Context, accountID int64) bool {
			return rejectSelectedAccountIfModerated(c, accountID, nil, h.anthropicSecurityAuditError)
		},
		TryInterceptWarmup: in.tryInterceptWarmup,
		OnAccountSelected: func(account *service.Account) {
			if account != nil {
				setOpsSelectedAccount(c, account.ID, account.Platform)
			}
		},
		OnClientDisconnectedPreHeader: func() {
			failoverClientGone(c)
		},
		OnRoutingCapacityLimited: func() {
			markOpsRoutingCapacityLimited(c)
		},
	}, &selectedAccount)

	if !in.countOnly {
		hooks.OnDeferredCarryover = func(ev cellgateway.DeferredCarryoverEvent) {
			h.handleDeferredCarryoverAnchor(c, in.apiKey, in.subject, selectedAccount, ev, in.model)
		}
	}

	maxSwitches := 0
	if !in.countOnly {
		maxSwitches = h.maxAccountSwitches
	}
	segReq := cellgateway.SegmentRequest{
		GroupID:            in.apiKey.GroupID,
		UserID:             in.apiKey.UserID,
		Path:               c.Request.URL.Path,
		Subpath:            in.subpath,
		RawQuery:           c.Request.URL.RawQuery,
		ForceQuery:         c.Request.URL.ForceQuery,
		ProtoMajor:         c.Request.ProtoMajor,
		Header:             c.Request.Header,
		Body:               in.body,
		Model:              in.model,
		Stream:             in.stream,
		StreamStarted:      in.streamStarted,
		CountOnly:          in.countOnly,
		MaxAccountSwitches: maxSwitches,
		Response:           c.Writer,
		Hooks:              hooks,
	}
	if segReq.UserID <= 0 && in.subject.UserID > 0 {
		segReq.UserID = in.subject.UserID
	}

	handled, receipt, err := cg.HandleSegment(c.Request.Context(), segReq)
	return handled, receipt, selectedAccount, err
}

func (h *GatewayHandler) handleCellMessagesSegment(
	c *gin.Context,
	apiKey *service.APIKey,
	subject middleware.AuthSubject,
	cellBody []byte,
	parsedReq *service.ParsedRequest,
	reqModel string,
	reqStream bool,
	isClaudeCodeClient bool,
	streamStarted bool,
	subpathSuffix string,
) (bool, *cellgateway.BillingReceipt, *service.Account, error) {
	if h.turnstile() != nil && apiKey != nil && apiKey.GroupID != nil {
		if h.rejectGatewayCyberSessionBlocked(c, apiKey, cellBody, reqModel, cyberBlockFormatAnthropic) {
			return true, nil, nil, nil
		}
	}
	return h.dispatchCellSegment(c, cellSegmentInput{
		apiKey:        apiKey,
		subject:       subject,
		body:          cellBody,
		model:         reqModel,
		subpath:       subpathSuffix,
		stream:        reqStream,
		streamStarted: streamStarted,
		tryInterceptWarmup: func(account *service.Account) bool {
			if account == nil || !account.IsInterceptWarmupEnabled() {
				return false
			}
			interceptType := detectInterceptType(cellBody, reqModel, parsedReq.MaxTokens, isClaudeCodeClient)
			if interceptType == InterceptTypeNone {
				return false
			}
			if reqStream {
				sendMockInterceptStream(c, reqModel, interceptType)
			} else {
				sendMockInterceptResponse(c, reqModel, interceptType)
			}
			return true
		},
	})
}

func (h *GatewayHandler) handleCellCountTokensSegment(
	c *gin.Context,
	apiKey *service.APIKey,
	subject middleware.AuthSubject,
	cellBody []byte,
	reqModel string,
) (bool, error) {
	handled, _, _, err := h.dispatchCellSegment(c, cellSegmentInput{
		apiKey:    apiKey,
		subject:   subject,
		body:      cellBody,
		model:     reqModel,
		countOnly: true,
	})
	return handled, err
}

func (h *GatewayHandler) submitCellBillingReceipt(
	c *gin.Context,
	apiKey *service.APIKey,
	subject middleware.AuthSubject,
	subscription *service.UserSubscription,
	receipt *cellgateway.BillingReceipt,
	selectedAccount *service.Account,
	cellBody []byte,
	parsedReq *service.ParsedRequest,
	reqModel string,
	pricingAt time.Time,
	channelMapping service.ChannelMappingResult,
) {
	if h == nil || h.gatewayService == nil || receipt == nil || apiKey == nil {
		return
	}
	account := h.gatewayService.ResolveCellBillingAccount(c.Request.Context(), receipt.AccountID, selectedAccount)
	if account == nil {
		account = &service.Account{
			ID:       receipt.AccountID,
			Platform: service.PlatformAnthropic,
			Type:     service.AccountTypeAPIKey,
			Extra:    map[string]any{"tool_gateway_mode": true},
		}
	}

	var tierPtr *string
	if receipt.ServiceTier != "" {
		t := receipt.ServiceTier
		tierPtr = &t
	}
	result := &service.ForwardResult{
		RequestID:       receipt.RequestID,
		UpstreamHeaders: receipt.UpstreamHeaders,
		Usage: service.ClaudeUsage{
			InputTokens:              receipt.Usage.InputTokens,
			OutputTokens:             receipt.Usage.OutputTokens,
			CacheReadInputTokens:     receipt.Usage.CacheReadInputTokens,
			CacheCreationInputTokens: receipt.Usage.CacheCreationInputTokens,
			CacheCreation5mTokens:    receipt.Usage.CacheCreation5mTokens,
			CacheCreation1hTokens:    receipt.Usage.CacheCreation1hTokens,
		},
		Model:                         receipt.Model,
		UpstreamModel:                 receipt.UpstreamModel,
		UpstreamResponseModel:         receipt.UpstreamResponseModel,
		UpstreamResponseModelConflict: receipt.UpstreamResponseModelConflict,
		UpstreamResponseServiceTier:   receipt.UpstreamResponseServiceTier,
		ServiceTier:                   tierPtr,
		Stream:                        receipt.Stream,
		Duration:                      receipt.Duration,
		FirstTokenMs:                  receipt.FirstTokenMs,
		ClientDisconnect:              receipt.ClientDisconnect,
	}

	if parsedReq != nil {
		stampForwardRequestedReasoningEffort(result, service.NormalizeClaudeOutputEffort(parsedReq.OutputEffort))
		if result.ReasoningEffort == nil {
			result.ReasoningEffort = service.NormalizeClaudeOutputEffort(parsedReq.OutputEffort)
		}
		if result.ReasoningEffort == nil && parsedReq.ThinkingEnabled {
			protocolModel := result.UpstreamModel
			if protocolModel == "" {
				protocolModel = result.Model
			}
			result.ReasoningEffort = service.DefaultEffortForThinkingEnabled(protocolModel)
		}
	}

	userAgent := c.GetHeader("User-Agent")
	clientIP := ip.GetClientIP(c)
	requestPayloadHash := service.HashUsageRequestPayload(cellBody)
	inboundEndpoint := GetInboundEndpoint(c)
	upstreamEndpoint := GetUpstreamEndpoint(c, account.Platform)
	quotaPlatform := service.QuotaPlatform(c.Request.Context(), apiKey)
	sessionID := receipt.SessionID
	if sessionID == "" {
		sessionID = service.ClaudeCodeSessionIDFromHeader(c)
	}
	channelUsageFields := clientRequestedUsageFields(c, channelMapping, reqModel, result.UpstreamModel)

	emitToolGatewayBillingSettledLog(c, apiKey, subject, account, receipt, reqModel, sessionID)

	// Strictly ForceCacheBilling: false on all Cell BillingReceipts (zero 90% failover discount leak),
	// and unconditionally submitted via submitMandatoryUsageRecordTask even when err != nil.
	detachedParent := context.WithoutCancel(c.Request.Context())
	h.submitMandatoryUsageRecordTask(detachedParent, func(ctx context.Context) {
		if err := h.gatewayService.RecordUsage(ctx, &service.RecordUsageInput{
			Result:             result,
			QuotaPlatform:      quotaPlatform,
			APIKey:             apiKey,
			User:               apiKey.User,
			Account:            account,
			Subscription:       subscription,
			PricingAt:          pricingAt,
			InboundEndpoint:    inboundEndpoint,
			UpstreamEndpoint:   upstreamEndpoint,
			UserAgent:          userAgent,
			IPAddress:          clientIP,
			SessionID:          sessionID,
			RequestPayloadHash: requestPayloadHash,
			ForceCacheBilling:  false,
			APIKeyService:      h.apiKeyService,
			ToolGatewayUsage:   buildToolGatewayUsageMeta(receipt),
			ChannelUsageFields: channelUsageFields,
		}); err != nil {
			logger.L().With(
				zap.String("component", "handler.gateway.messages"),
				zap.Int64("user_id", subject.UserID),
				zap.Int64("api_key_id", apiKey.ID),
				zap.Any("group_id", apiKey.GroupID),
				zap.String("model", reqModel),
				zap.Int64("account_id", account.ID),
			).Error("gateway.record_usage_failed", zap.Error(err))
		}
	})
}

func (h *GatewayHandler) handleDeferredCarryoverAnchor(
	c *gin.Context,
	apiKey *service.APIKey,
	subject middleware.AuthSubject,
	selectedAccount *service.Account,
	ev cellgateway.DeferredCarryoverEvent,
	reqModel string,
) {
	if h == nil || h.gatewayService == nil || apiKey == nil {
		return
	}
	detachedParent := context.WithoutCancel(c.Request.Context())
	account := h.gatewayService.ResolveCellBillingAccount(detachedParent, ev.AccountID, selectedAccount)
	if account == nil {
		account = &service.Account{
			ID:       ev.AccountID,
			Platform: service.PlatformAnthropic,
			Type:     service.AccountTypeAPIKey,
			Extra:    map[string]any{"tool_gateway_mode": true},
		}
	}
	sessionID := strings.TrimSpace(ev.SessionID)
	if sessionID == "" {
		sessionID = service.ClaudeCodeSessionIDFromHeader(c)
	}
	model := strings.TrimSpace(ev.Model)
	if model == "" {
		model = strings.TrimSpace(reqModel)
	}
	emitToolGatewayBillingSettledLog(c, apiKey, subject, account, &cellgateway.BillingReceipt{
		AccountID:        account.ID,
		SessionID:        sessionID,
		RequestID:        ev.RequestID,
		Model:            model,
		Stream:           ev.Stream,
		ClientDisconnect: true,
		Elapsed:          ev.Elapsed,
		Duration:         ev.Elapsed,
		FirstTokenMs:     ev.FirstTokenMs,
		RawUsage:         ev.RawUsage,
		BillingSource:    cellgateway.BillingSourceDeferredCarryover,
		StopReason:       ev.StopReason,
		ToolWait:         ev.ToolWait,
		TurnTerminal:     ev.TurnTerminal,
		ZeroBillable:     true,
	}, reqModel, sessionID)

	subscription, _ := middleware.GetSubscriptionFromContext(c)
	userAgent := c.GetHeader("User-Agent")
	clientIP := ip.GetClientIP(c)
	inboundEndpoint := GetInboundEndpoint(c)
	upstreamEndpoint := GetUpstreamEndpoint(c, account.Platform)

	h.submitMandatoryUsageRecordTask(detachedParent, func(ctx context.Context) {
		if err := h.gatewayService.RecordDeferredCarryoverAnchor(ctx, &service.DeferredCarryoverAnchorInput{
			APIKey:           apiKey,
			User:             apiKey.User,
			Account:          account,
			Subscription:     subscription,
			RequestID:        ev.RequestID,
			Model:            model,
			Stream:           ev.Stream,
			Duration:         ev.Elapsed,
			FirstTokenMs:     ev.FirstTokenMs,
			InboundEndpoint:  inboundEndpoint,
			UpstreamEndpoint: upstreamEndpoint,
			UserAgent:        userAgent,
			IPAddress:        clientIP,
			SessionID:        sessionID,
		}); err != nil {
			logger.L().With(
				zap.String("component", "handler.gateway.messages"),
				zap.Int64("user_id", subject.UserID),
				zap.Int64("api_key_id", apiKey.ID),
				zap.Any("group_id", apiKey.GroupID),
				zap.String("model", model),
				zap.Int64("account_id", account.ID),
			).Error("gateway.record_deferred_carryover_anchor_failed", zap.Error(err))
		}
	})
}

func buildToolGatewayUsageMeta(receipt *cellgateway.BillingReceipt) *service.ToolGatewayUsageMeta {
	if receipt == nil {
		return nil
	}
	meta := &service.ToolGatewayUsageMeta{
		CallCount:          receipt.Usage.CallCount,
		MaxCallInputTokens: int(receipt.Usage.MaxCallInputTokens),
		CallTiersMalformed: receipt.Usage.CallTiersMalformed,
		Coalesced:          receipt.BillingSource == cellgateway.BillingSourceAGWBillable,
	}
	if len(receipt.Usage.CallTiers) > 0 {
		meta.CallTiers = make([]service.UsageCallTier, len(receipt.Usage.CallTiers))
		for i, tier := range receipt.Usage.CallTiers {
			meta.CallTiers[i] = service.UsageCallTier{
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
	return meta
}

func emitToolGatewayBillingSettledLog(
	c *gin.Context,
	apiKey *service.APIKey,
	subject middleware.AuthSubject,
	account *service.Account,
	receipt *cellgateway.BillingReceipt,
	reqModel string,
	sessionID string,
) {
	if receipt == nil || apiKey == nil || account == nil {
		return
	}
	requestID := ""
	if c != nil && c.Request != nil {
		requestID, _ = c.Request.Context().Value(ctxkey.RequestID).(string)
		requestID = strings.TrimSpace(requestID)
	}
	if requestID == "" {
		requestID = strings.TrimSpace(receipt.RequestID)
	}
	userID := apiKey.UserID
	if userID <= 0 {
		userID = subject.UserID
	}
	var groupID int64
	if apiKey.GroupID != nil {
		groupID = *apiKey.GroupID
	}
	model := strings.TrimSpace(receipt.Model)
	if model == "" {
		model = strings.TrimSpace(reqModel)
	}
	billingSource := receipt.BillingSource
	if billingSource == "" {
		if receipt.ZeroBillable {
			billingSource = cellgateway.BillingSourceZeroBillable
		} else {
			billingSource = cellgateway.BillingSourceSSEFallback
		}
	}
	firstTokenMs := 0
	if receipt.FirstTokenMs != nil {
		firstTokenMs = *receipt.FirstTokenMs
	}
	agwFirstTokenMs := 0
	if receipt.Usage.FirstTokenMs > 0 && receipt.Usage.DurationMs > 0 && receipt.Usage.HasObservedTokens() {
		agwFirstTokenMs = receipt.Usage.FirstTokenMs
	}
	localFirstTokenMs := receipt.RawUsage.FirstTokenMs
	if localFirstTokenMs == 0 && receipt.Stream && agwFirstTokenMs == 0 && receipt.FirstTokenMs != nil {
		localFirstTokenMs = *receipt.FirstTokenMs
	}

	logger.L().Named("toolgateway.billing").Info("toolgateway billing settled",
		zap.String("component", "toolgateway.billing"),
		zap.String("request_id", requestID),
		zap.Int64("account_id", account.ID),
		zap.Int64("user_id", userID),
		zap.Int64("api_key_id", apiKey.ID),
		zap.Int64("group_id", groupID),
		zap.String("model", model),
		zap.Bool("stream", receipt.Stream),
		zap.String("billing_source", billingSource),
		zap.Int("raw_input_tokens", receipt.RawUsage.InputTokens),
		zap.Int("raw_output_tokens", receipt.RawUsage.OutputTokens),
		zap.Int("raw_cache_read_tokens", receipt.RawUsage.CacheReadInputTokens),
		zap.Int("raw_cache_creation_tokens", receipt.RawUsage.CacheCreationInputTokens),
		zap.Int("billed_input_tokens", receipt.Usage.InputTokens),
		zap.Int("billed_output_tokens", receipt.Usage.OutputTokens),
		zap.Int("billed_cache_read_tokens", receipt.Usage.CacheReadInputTokens),
		zap.Int("billed_cache_creation_tokens", receipt.Usage.CacheCreationInputTokens),
		zap.Int64("elapsed_ms", receipt.Elapsed.Milliseconds()),
		zap.Int64("billed_duration_ms", receipt.Duration.Milliseconds()),
		zap.Int("first_token_ms", firstTokenMs),
		zap.Int("local_first_token_ms", localFirstTokenMs),
		zap.Int("agw_first_token_ms", agwFirstTokenMs),
		zap.String("stop_reason", receipt.StopReason),
		zap.Bool("tool_wait", receipt.ToolWait),
		zap.Bool("turn_terminal", receipt.TurnTerminal),
		zap.Bool("zero_billable", receipt.ZeroBillable),
		zap.String("session_id_prefix", cellgateway.RedactSessionIDPrefix(sessionID)),
	)
}
