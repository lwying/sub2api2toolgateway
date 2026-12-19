package service

import (
	"context"
	"errors"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/claude"
	"github.com/gin-gonic/gin"
)

// ErrCellResponseWritten is a terminal protocol reply, not a failed account attempt.
var ErrCellResponseWritten = errors.New("cell returned a protocol response")

func isCellToollessSideRequest(body []byte) bool {
	return cellgateway.IsToollessSideRequest(body)
}

// IsToolGateway is deliberately opt-in: ordinary Anthropic passthrough still applies its compatibility rewrites.
func (a *Account) IsToolGateway() bool {
	return a != nil && a.Platform == PlatformAnthropic && a.Type == AccountTypeAPIKey && a.Extra["tool_gateway_mode"] == true
}

func parseNodeIngressOrigin(raw string) (*url.URL, error) {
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

func (a *Account) cellOrigin() (*url.URL, error) {
	id, _ := a.Extra["cell_id"].(string)
	if strings.TrimSpace(id) == "" || (strings.TrimSpace(a.GetCredential("api_key")) == "" && a.GetCredential("cell_key_ciphertext") == "") {
		return nil, errors.New("ToolGateway requires a Cell ID and Cell API key")
	}
	return parseNodeIngressOrigin(a.GetCredential("base_url"))
}

func (a *Account) resolveCellAPIKey(cfg *config.Config) (string, error) {
	ca := a.toCellGatewayAccount()
	if ca == nil {
		return "", errors.New("missing Cell account")
	}
	return ca.ResolveCellAPIKey(cfg)
}

func (a *Account) cellProxyURL() (string, error) {
	if a.ProxyFallbackOriginID != nil && a.ProxyID == nil {
		return "", errors.New("cell proxy unavailable; direct fallback disabled")
	}
	proxy := ""
	if a.ProxyID != nil {
		if a.Proxy == nil {
			return "", errors.New("configured Cell proxy unavailable")
		}
		proxy = a.Proxy.URL()
		if proxy == "" {
			return "", errors.New("empty Cell proxy")
		}
	}
	return proxy, nil
}

// CanStartMessagesWaitStream is queried only on the first pre-selection heartbeat.
// A Cell may return a protocol status and operation ID; committing 200 before
// selection makes it impossible to relay either. Ordinary groups keep their ping.
func (s *GatewayService) CanStartMessagesWaitStream(ctx context.Context, key *APIKey, model, session string) bool {
	if cached, ok := cellgateway.PreflightFromContext(ctx); ok {
		return !cached.SuppressWaitHeartbeat
	}
	if s != nil && (s.cellGateway != nil || s.cellLedger != nil) && key != nil && key.GroupID != nil {
		verdict, err := s.Preflight(ctx, key.GroupID, session)
		return err == nil && !verdict.SuppressWaitHeartbeat
	}
	if s == nil || key == nil {
		return true
	}
	ctx, platform, forced, err := s.resolvePlatform(ctx, key.GroupID, key.Group, model)
	if err != nil {
		return false
	}
	if platform != PlatformAnthropic {
		return true
	}
	accounts, _, err := s.listSchedulableAccounts(ctx, key.GroupID, platform, forced)
	if err != nil {
		return false
	}
	for i := range accounts {
		if accounts[i].IsToolGateway() {
			return false
		}
	}
	return true
}

// StripInboundSpoofedAGWHeaders removes any client-spoofed internal X-AGW-*
// control headers while preserving legitimate X-AGW-Branch fork metadata.
func StripInboundSpoofedAGWHeaders(h http.Header) {
	cellgateway.StripInboundSpoofedAGWHeaders(h)
}

// StripOutboundAGWHeaders removes all internal X-AGW-* headers from an
// external client response header map.
func StripOutboundAGWHeaders(h http.Header) {
	cellgateway.StripOutboundAGWHeaders(h)
}

type anthropicMessagesSubpathCtxKey struct{}

// WithAnthropicMessagesSubpath records a validated /v1/messages/<subpath>
// suffix (e.g. "/evaluate_safeguards") on ctx for Turnstile segment routing.
func WithAnthropicMessagesSubpath(ctx context.Context, suffix string) context.Context {
	if ctx == nil || suffix == "" {
		return ctx
	}
	return context.WithValue(ctx, anthropicMessagesSubpathCtxKey{}, suffix)
}

// AnthropicMessagesSubpathFromContext returns any validated /v1/messages/<subpath>
// suffix stored on ctx.
func AnthropicMessagesSubpathFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := ctx.Value(anthropicMessagesSubpathCtxKey{}).(string)
	return v
}

// AnthropicMessagesSubpathSuffix extracts and validates the path suffix after
// "/messages" using upstream_path_guard.go's closed allowlist and rejecting any
// percent-encoded or backslash path traversal attempts.
func AnthropicMessagesSubpathSuffix(c *gin.Context) (string, bool) {
	if c == nil || c.Request == nil || c.Request.URL == nil {
		return "", false
	}
	for _, rawCandidate := range []string{
		stripQueryFromRawURI(c.Request.RequestURI),
		c.Request.URL.RawPath,
		c.Request.URL.EscapedPath(),
	} {
		if rawCandidate == "" {
			continue
		}
		if idx := strings.Index(rawCandidate, "/messages"); idx >= 0 {
			after := rawCandidate[idx+len("/messages"):]
			if strings.ContainsRune(after, '%') || strings.ContainsRune(after, '\\') {
				return "", false
			}
		}
	}
	reqPath := strings.TrimSpace(c.Request.URL.Path)
	if reqPath == "/v1/messages" || reqPath == "/messages" || reqPath == "/antigravity/v1/messages" {
		return "", true
	}
	const marker = "/messages/"
	idx := strings.Index(reqPath, marker)
	if idx < 0 {
		return "", false
	}
	prefix := reqPath[:idx]
	if prefix != "" && prefix != "/v1" && prefix != "/antigravity/v1" {
		return "", false
	}
	rawSuffix := reqPath[idx+len("/messages"):]
	sanitized, ok := sanitizedUpstreamPathSuffix(rawSuffix)
	if !ok || sanitized == "" {
		return "", false
	}
	return sanitized, true
}

func stripQueryFromRawURI(raw string) string {
	if q := strings.IndexByte(raw, '?'); q >= 0 {
		return raw[:q]
	}
	return raw
}

// IsForwardableAnthropicMessagesSubpath reports whether c targets a non-empty,
// path-traversal-safe /v1/messages/* subpath.
func IsForwardableAnthropicMessagesSubpath(c *gin.Context) bool {
	suffix, ok := AnthropicMessagesSubpathSuffix(c)
	return ok && suffix != ""
}

// IsAnthropicMessagesCountTokensRequestPath reports whether c targets the
// exact /v1/messages/count_tokens endpoint.
func IsAnthropicMessagesCountTokensRequestPath(c *gin.Context) bool {
	suffix, ok := AnthropicMessagesSubpathSuffix(c)
	return ok && suffix == "/count_tokens"
}

// IsAnthropicMessagesNonCountSubpath returns (suffix, true) when c targets a
// valid /v1/messages/* subpath other than /count_tokens.
func IsAnthropicMessagesNonCountSubpath(c *gin.Context) (string, bool) {
	suffix, ok := AnthropicMessagesSubpathSuffix(c)
	if !ok || suffix == "" || suffix == "/count_tokens" {
		return "", false
	}
	return suffix, true
}

func cellOpsRequestID(headers http.Header) string {
	if headers == nil {
		return ""
	}
	if opID := strings.TrimSpace(headers.Get(cellgateway.OperationIDHeader)); opID != "" {
		return opID
	}
	return strings.TrimSpace(headers.Get("x-request-id"))
}

func (s *GatewayService) recordCellOpsUpstreamError(c *gin.Context, a *Account, statusCode int, headers http.Header, body []byte, kind, overrideMsg string) {
	if c == nil || statusCode < 400 {
		return
	}
	msg := strings.TrimSpace(overrideMsg)
	if msg == "" {
		msg = strings.TrimSpace(extractUpstreamErrorMessage(body))
	}
	if msg == "" {
		msg = http.StatusText(statusCode)
	}
	detail := ""
	if s != nil && s.cfg != nil && s.cfg.Gateway.LogUpstreamErrorBody && len(body) > 0 {
		detail = truncateString(string(body), s.cfg.Gateway.LogUpstreamErrorBodyMaxBytes)
	}
	reqID := cellOpsRequestID(headers)
	setOpsUpstreamError(c, statusCode, msg, detail)
	ev := OpsUpstreamErrorEvent{
		Passthrough:        true,
		UpstreamStatusCode: statusCode,
		UpstreamRequestID:  reqID,
		Kind:               kind,
		Message:            msg,
		Detail:             detail,
	}
	if a != nil {
		ev.Platform = a.Platform
		ev.AccountID = a.ID
		ev.AccountName = a.Name
		ev.ProxyID = opsUpstreamProxyID(a)
		ev.ProxyName = opsUpstreamProxyName(a)
	}
	appendOpsUpstreamError(c, ev)
}

// WriteCellClientError writes a sanitized external-customer error response.
func WriteCellClientError(c *gin.Context, statusCode int, respHeaders http.Header, rawBody []byte, streamStarted bool) {
	if c == nil {
		return
	}
	cellgateway.WriteClientError(c.Writer, statusCode, respHeaders, rawBody, streamStarted, func(errType, clientMsg string, clientStatus int) {
		MarkOpsStreamError(c, errType, clientMsg, clientStatus)
	})
}

// WriteCellFailoverExhaustedError writes the final client response when a fresh
// first-turn Cell failover attempt exhausts all candidate Cells.
func WriteCellFailoverExhaustedError(c *gin.Context, failoverErr *UpstreamFailoverError, streamStarted bool) {
	if c == nil || failoverErr == nil {
		return
	}
	if c.GetInt(OpsUpstreamStatusCodeKey) == 0 && failoverErr.StatusCode > 0 {
		setOpsUpstreamError(c, failoverErr.StatusCode, extractUpstreamErrorMessage(failoverErr.ResponseBody), "")
	}
	WriteCellClientError(c, failoverErr.StatusCode, failoverErr.ResponseHeaders, failoverErr.ResponseBody, streamStarted)
}

const cellModelNotFoundCooldownTTL = 5 * time.Minute

type cellModelCooldownKey struct {
	accountID int64
	model     string
}

func normalizeCellCooldownModel(model string) string {
	base := normalizeClaudeCodeLongContextModel(strings.TrimSpace(model))
	if base == "" {
		return ""
	}
	return strings.ToLower(claude.NormalizeModelID(strings.ToLower(base)))
}

func (s *GatewayService) markCellModelNotFound(accountID int64, model string, now time.Time) {
	if s == nil || accountID <= 0 {
		return
	}
	norm := normalizeCellCooldownModel(model)
	if norm == "" {
		return
	}
	s.cellModelNotFound.Store(cellModelCooldownKey{accountID: accountID, model: norm}, now.Add(cellModelNotFoundCooldownTTL))
	s.InvalidateAvailableModelsCache(nil, PlatformAnthropic)
}

func (s *GatewayService) isCellModelNotFoundCooledDown(accountID int64, model string, now time.Time) bool {
	if s == nil || accountID <= 0 {
		return false
	}
	norm := normalizeCellCooldownModel(model)
	if norm == "" {
		return false
	}
	k := cellModelCooldownKey{accountID: accountID, model: norm}
	v, ok := s.cellModelNotFound.Load(k)
	if !ok {
		return false
	}
	until, ok := v.(time.Time)
	if !ok || !until.After(now) {
		s.cellModelNotFound.Delete(k)
		return false
	}
	return true
}
