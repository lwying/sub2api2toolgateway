package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/claude"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/tidwall/gjson"
)

const (
	agwBillableUsageHeader           = "X-AGW-Billable-Usage"
	agwBillableUsageSSEPrefix        = ": agw-billable-usage "
	agwSegmentOutcomeHeader          = "X-AGW-Segment-Outcome"
	agwTurnTerminalHeader            = "X-AGW-Turn-Terminal"
	CellStreamErrorWrittenKey        = "tool_gateway_stream_error_written"
	cellClientDisconnectDrainTimeout = 90 * time.Second
)

func isClientContextCanceled(c *gin.Context) bool {
	return c != nil && c.Request != nil && c.Request.Context().Err() != nil
}

func parseAGWBillableUsage(raw string) *ClaudeUsage {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	var wire struct {
		InputTokens              *int `json:"input_tokens"`
		OutputTokens             *int `json:"output_tokens"`
		CacheReadInputTokens     *int `json:"cache_read_input_tokens"`
		CacheCreationInputTokens *int `json:"cache_creation_input_tokens"`
		CacheCreation            *struct {
			Ephemeral5mInputTokens *int `json:"ephemeral_5m_input_tokens"`
			Ephemeral1hInputTokens *int `json:"ephemeral_1h_input_tokens"`
		} `json:"cache_creation"`
	}
	if err := json.Unmarshal([]byte(trimmed), &wire); err != nil {
		return nil
	}
	if wire.InputTokens == nil || wire.OutputTokens == nil || *wire.InputTokens < 0 || *wire.OutputTokens < 0 {
		return nil
	}
	cr, cw, cw5m, cw1h := 0, 0, 0, 0
	if wire.CacheReadInputTokens != nil {
		if *wire.CacheReadInputTokens < 0 {
			return nil
		}
		cr = *wire.CacheReadInputTokens
	}
	if wire.CacheCreationInputTokens != nil {
		if *wire.CacheCreationInputTokens < 0 {
			return nil
		}
		cw = *wire.CacheCreationInputTokens
	}
	if wire.CacheCreation != nil {
		if wire.CacheCreation.Ephemeral5mInputTokens != nil {
			if *wire.CacheCreation.Ephemeral5mInputTokens < 0 {
				return nil
			}
			cw5m = *wire.CacheCreation.Ephemeral5mInputTokens
		}
		if wire.CacheCreation.Ephemeral1hInputTokens != nil {
			if *wire.CacheCreation.Ephemeral1hInputTokens < 0 {
				return nil
			}
			cw1h = *wire.CacheCreation.Ephemeral1hInputTokens
		}
	}
	return &ClaudeUsage{
		InputTokens:              *wire.InputTokens,
		OutputTokens:             *wire.OutputTokens,
		CacheReadInputTokens:     cr,
		CacheCreationInputTokens: cw,
		CacheCreation5mTokens:    cw5m,
		CacheCreation1hTokens:    cw1h,
	}
}

func (s *GatewayService) normalizeAGWBillableUsage(ctx context.Context, account *Account, u *ClaudeUsage) *ClaudeUsage {
	if u == nil {
		return nil
	}
	if IsForceCacheBilling(ctx) && u.InputTokens > 0 {
		u.CacheReadInputTokens += u.InputTokens
		u.InputTokens = 0
	}
	if overrideTarget, ok := s.resolveCacheTTLUsageOverrideTarget(ctx, account); ok {
		applyCacheTTLOverride(u, overrideTarget)
	}
	return u
}

func (s *GatewayService) parseAGWBillableUsageHeader(ctx context.Context, account *Account, h http.Header) *ClaudeUsage {
	if h == nil {
		return nil
	}
	return s.normalizeAGWBillableUsage(ctx, account, parseAGWBillableUsage(h.Get(agwBillableUsageHeader)))
}

func isCellToollessSideRequest(body []byte) bool {
	tools := gjson.GetBytes(body, "tools")
	if tools.Exists() && tools.Type != gjson.Null && (!tools.IsArray() || len(tools.Array()) > 0) {
		return false
	}
	hasToolBlock := false
	gjson.GetBytes(body, "messages").ForEach(func(_, m gjson.Result) bool {
		if blocks := m.Get("content"); blocks.IsArray() {
			blocks.ForEach(func(_, block gjson.Result) bool {
				t := block.Get("type").String()
				if t == "tool_result" || t == "tool_use" {
					hasToolBlock = true
					return false
				}
				return true
			})
		}
		return !hasToolBlock
	})
	return !hasToolBlock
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
	key := strings.TrimSpace(a.GetCredential("api_key"))
	if encrypted := a.GetCredential("cell_key_ciphertext"); encrypted != "" {
		cipher, err := cellKeyCipher(cfg)
		if err != nil {
			return "", err
		}
		decrypted, err := cipher.Decrypt(encrypted)
		id, _ := a.Extra["cell_id"].(string)
		if err != nil || decrypted == "" || cellDigest(a.GetCredential("base_url"), id, decrypted) != cellTarget(a) {
			return "", errors.New("cell credential binding unavailable")
		}
		return decrypted, nil
	}
	return key, nil
}

var cellForwardedHeaders = [...]string{"Content-Type", "Accept", "X-Claude-Code-Session-Id", "X-Claude-Code-Agent-Id", "X-Claude-Code-Parent-Agent-Id", "X-Claude-Code-Request-Class", "X-AGW-Branch", "Anthropic-Version", "Anthropic-Beta"}

func (s *GatewayService) requestCell(ctx context.Context, c *gin.Context, a *Account, body []byte, path string, r *CellRoute) (*http.Response, error) {
	u, err := a.cellOrigin()
	if err != nil {
		return nil, err
	}
	if _, err := s.validateUpstreamBaseURL(u.String()); err != nil {
		return nil, err
	}
	// Never relax the node boundary just because legacy accounts allow arbitrary
	// private URLs. Only a named static IP may opt into private routing.
	ip, ipErr := netip.ParseAddr(u.Hostname())
	ip = ip.Unmap()
	privateNode := false
	if ipErr == nil && (ip.IsPrivate() || ip.IsLoopback()) && s.cfg.Security.URLAllowlist.Enabled && s.cfg.Security.URLAllowlist.AllowPrivateHosts {
		for _, host := range s.cfg.Security.URLAllowlist.UpstreamHosts {
			if strings.EqualFold(strings.TrimSpace(host), u.Hostname()) {
				privateNode = true
				break
			}
		}
	}
	if !privateNode {
		ctx = WithHTTPUpstreamPublicHostsOnly(ctx)
	}
	key, err := a.resolveCellAPIKey(s.cfg)
	if err != nil {
		return nil, err
	}
	u.Path = path
	u.RawQuery = c.Request.URL.RawQuery
	u.ForceQuery = c.Request.URL.ForceQuery
	ctx = WithHTTPUpstreamProfile(ctx, HTTPUpstreamProfileToolGateway)
	req, err := http.NewRequestWithContext(WithHTTPUpstreamRedirectsDisabled(ctx), http.MethodPost, u.String(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	for _, h := range cellForwardedHeaders {
		if strings.HasPrefix(strings.ToLower(h), "x-agw-") && !strings.EqualFold(h, "X-AGW-Branch") {
			continue
		}
		for _, v := range c.Request.Header.Values(h) {
			req.Header.Add(h, v)
		}
	}
	if shouldInferCellAuxiliaryClass(c.Request.Header, body, r) {
		req.Header.Set("X-Claude-Code-Request-Class", "auxiliary")
	}
	if r != nil && r.syntheticSession {
		req.Header.Set(claudeCodeSessionHeader, r.post.Key.ID)
	}
	req.Header.Set("X-Api-Key", key)
	proxy, err := a.cellProxyURL()
	if err != nil {
		return nil, err
	}
	if r != nil {
		r.sent.Store(true)
	}
	resp, err := s.httpUpstream.Do(req, proxy, a.ID, a.Concurrency)
	if err != nil {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		// A POST may have been accepted. Record only a safe classification, not
		// url.Error (which includes the client's entire query), and never replay it.
		const reason = "node_ingress_transport_error"
		setOpsUpstreamError(c, 0, reason, "")
		if classifyUpstreamTransportError(err) != upstreamTransportTransient {
			s.tempUnscheduleTransportError(ctx, a, reason)
		}
		if isCellPreWriteDialError(err) {
			return nil, errCellDialRefused
		}
		return nil, errors.New(reason)
	}
	return resp, nil
}

// errCellDialRefused is requestCell's proof that the TCP/DNS connect to Node
// Ingress never completed, so not a single request byte left this process and
// the Cell cannot have started anything. It carries the same safe message as
// the ambiguous transport error; callers distinguish it with errors.Is.
var errCellDialRefused = errors.New("node_ingress_transport_error")

// isCellPreWriteDialError reports a connect-phase failure only. Every other
// transport error (read/write after connect, TLS, proxyconnect, timeouts after
// headers, EOF, opaque errors) remains ambiguous: the POST may have been
// accepted, so the provisional hold must be kept and the request never replayed.
func isCellPreWriteDialError(err error) bool {
	var op *net.OpError
	return errors.As(err, &op) && op.Op == "dial"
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
	if s.cellPins != nil && key.GroupID != nil {
		dedicated, err := s.HasCellGroup(ctx, key.GroupID, session)
		return err == nil && !dedicated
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

// ErrCellResponseWritten is a terminal protocol reply, not a failed account attempt.
var ErrCellResponseWritten = errors.New("cell returned a protocol response")

var (
	cellAGWHeaderPrefixRe = regexp.MustCompile(`(?i)x-agw-`)
	cellAGWTokenRe        = regexp.MustCompile(`(?i)agw[-_]?`)
	cellAGWWordRe         = regexp.MustCompile(`(?i)agw`)
)

// StripInboundSpoofedAGWHeaders removes any client-spoofed internal X-AGW-*
// control headers while preserving legitimate X-AGW-Branch fork metadata.
func StripInboundSpoofedAGWHeaders(h http.Header) {
	if h == nil {
		return
	}
	for k := range h {
		trimmed := strings.TrimSpace(k)
		if strings.HasPrefix(strings.ToLower(trimmed), "x-agw-") && !strings.EqualFold(trimmed, "X-AGW-Branch") {
			delete(h, k)
		}
	}
}

// StripOutboundAGWHeaders removes all internal X-AGW-* headers from an
// external client response header map.
func StripOutboundAGWHeaders(h http.Header) {
	stripAGWHeaders(h)
}

type anthropicMessagesSubpathCtxKey struct{}

// WithAnthropicMessagesSubpath records a validated /v1/messages/<subpath>
// suffix (e.g. "/evaluate_safeguards") on ctx for RouteCell and forwardCellMessages.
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
//
// Returns ("", true) for the exact /messages root, (suffix, true) for a valid
// non-empty subpath (such as "/count_tokens", "/evaluate_safeguards",
// "/threads/thr_01/messages"), or ("", false) when malformed/unsafe.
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

func stripAGWHeaders(h http.Header) {
	if h == nil {
		return
	}
	for k := range h {
		if strings.HasPrefix(strings.ToLower(strings.TrimSpace(k)), "x-agw-") {
			delete(h, k)
		}
	}
}

func sanitizeCellRequestID(opID string) string {
	cleaned := cellAGWTokenRe.ReplaceAllString(strings.TrimSpace(opID), "")
	cleaned = strings.TrimLeft(cleaned, "-_")
	if cleaned == "" {
		cleaned = strings.ReplaceAll(uuid.NewString(), "-", "")[:16]
	}
	if strings.HasPrefix(strings.ToLower(cleaned), "req_") {
		return cleaned
	}
	return "req_" + cleaned
}

func applyCellClientRequestID(dst, src http.Header) {
	if dst == nil || src == nil {
		return
	}
	if v := strings.TrimSpace(src.Get("x-request-id")); v != "" {
		dst.Set("x-request-id", v)
		return
	}
	if strings.TrimSpace(dst.Get("x-request-id")) != "" {
		return
	}
	if opID := strings.TrimSpace(src.Get("X-AGW-Operation-Id")); opID != "" {
		dst.Set("x-request-id", sanitizeCellRequestID(opID))
	}
}

func neutralizeAGWText(msg string) string {
	out := cellAGWHeaderPrefixRe.ReplaceAllString(msg, "x-gateway-")
	out = cellAGWWordRe.ReplaceAllString(out, "gateway")
	return out
}

func marshalCellErrorJSON(errType, message string) []byte {
	payload := struct {
		Type  string `json:"type"`
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}{
		Type: "error",
	}
	payload.Error.Type = errType
	payload.Error.Message = message
	b, _ := json.Marshal(payload)
	return b
}

func cellOpsRequestID(headers http.Header) string {
	if headers == nil {
		return ""
	}
	if opID := strings.TrimSpace(headers.Get("X-AGW-Operation-Id")); opID != "" {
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

func sanitizeCellClientError(statusCode int, rawBody []byte) (clientStatus int, errType, clientMsg string, clientBody []byte, defaultShouldRetry string) {
	const genericUnavailable = "Service temporarily unavailable"
	rawErrType := strings.TrimSpace(gjson.GetBytes(rawBody, "error.type").String())
	rawErrMsg := strings.TrimSpace(gjson.GetBytes(rawBody, "error.message").String())
	rawLower := strings.ToLower(string(rawBody))
	trimmedBody := bytes.TrimSpace(rawBody)

	switch statusCode {
	case http.StatusBadRequest:
		if strings.EqualFold(rawErrMsg, "upstream_invalid_request") {
			const msg = "Invalid request rejected by upstream"
			return http.StatusBadRequest, "invalid_request_error", msg, marshalCellErrorJSON("invalid_request_error", msg), "false"
		}
		if len(trimmedBody) > 0 && json.Valid(rawBody) && !strings.Contains(rawLower, "agw") {
			et := rawErrType
			if et == "" {
				et = "invalid_request_error"
			}
			cm := rawErrMsg
			if cm == "" {
				cm = "Invalid request"
			}
			return http.StatusBadRequest, et, cm, rawBody, "false"
		}
		msg := neutralizeAGWText(rawErrMsg)
		if msg == "" {
			msg = "Invalid request"
		}
		return http.StatusBadRequest, "invalid_request_error", msg, marshalCellErrorJSON("invalid_request_error", msg), "false"

	case http.StatusUnauthorized:
		return http.StatusServiceUnavailable, "api_error", genericUnavailable, marshalCellErrorJSON("api_error", genericUnavailable), ""

	case http.StatusForbidden:
		const msg = "Request not permitted for current plan or model"
		return http.StatusForbidden, "permission_error", msg, marshalCellErrorJSON("permission_error", msg), "false"

	case http.StatusNotFound:
		if isCellModelNotFoundBody(rawBody) {
			return http.StatusNotFound, "not_found_error", "model_not_found", marshalCellErrorJSON("not_found_error", "model_not_found"), ""
		}
		return http.StatusNotFound, "not_found_error", "Route unavailable", marshalCellErrorJSON("not_found_error", "Route unavailable"), ""

	case http.StatusConflict:
		if strings.Contains(rawLower, "env_unsafe") {
			return http.StatusServiceUnavailable, "api_error", genericUnavailable, marshalCellErrorJSON("api_error", genericUnavailable), "false"
		}
		lowerMsg := strings.ToLower(rawErrMsg)
		lowerErrField := strings.ToLower(strings.TrimSpace(gjson.GetBytes(rawBody, "error").String()))
		retryDefault := "false"
		if strings.Contains(lowerMsg, "session_busy") || lowerMsg == "busy" || lowerErrField == "busy" {
			retryDefault = ""
		}
		et := rawErrType
		if et == "" {
			et = "invalid_request_error"
		}
		cm := rawErrMsg
		if cm == "" {
			cm = "Conflict"
		}
		if len(trimmedBody) > 0 && json.Valid(rawBody) && !strings.Contains(rawLower, "agw") {
			return http.StatusConflict, et, cm, rawBody, retryDefault
		}
		msg := neutralizeAGWText(cm)
		return http.StatusConflict, et, msg, marshalCellErrorJSON(et, msg), retryDefault

	case http.StatusTooManyRequests:
		const msg = "Rate limit exceeded, please retry later"
		return http.StatusTooManyRequests, "rate_limit_error", msg, marshalCellErrorJSON("rate_limit_error", msg), ""

	case 529:
		const msg = "Upstream service overloaded, please retry later"
		return 529, "overloaded_error", msg, marshalCellErrorJSON("overloaded_error", msg), ""

	default:
		return http.StatusServiceUnavailable, "api_error", genericUnavailable, marshalCellErrorJSON("api_error", genericUnavailable), ""
	}
}

// WriteCellClientError writes a sanitized external-customer error response for
// both direct Cell JSON replies and first-turn CellFirstPostRefused failover
// exhaustion, guaranteeing zero X-AGW-* headers and consistent Retry-After /
// X-Should-Retry control headers.
func WriteCellClientError(c *gin.Context, statusCode int, respHeaders http.Header, rawBody []byte, streamStarted bool) {
	if c == nil {
		return
	}
	stripAGWHeaders(c.Writer.Header())
	clientStatus, errType, clientMsg, clientBody, defaultShouldRetry := sanitizeCellClientError(statusCode, rawBody)

	if streamStarted {
		MarkOpsStreamError(c, errType, clientMsg, clientStatus)
		if flusher, ok := c.Writer.(http.Flusher); ok {
			errorEvent := `data: {"type":"error","error":{"type":` + strconv.Quote(errType) + `,"message":` + strconv.Quote(clientMsg) + `}}` + "\n\n"
			if _, err := fmt.Fprint(c.Writer, errorEvent); err != nil {
				_ = c.Error(err)
			}
			flusher.Flush()
		}
		return
	}

	applyCellClientRequestID(c.Writer.Header(), respHeaders)
	if respHeaders != nil {
		for _, name := range []string{"X-Should-Retry", "Retry-After"} {
			if value := strings.TrimSpace(respHeaders.Get(name)); value != "" {
				c.Header(name, value)
			}
		}
	}
	if defaultShouldRetry != "" && strings.TrimSpace(c.Writer.Header().Get("X-Should-Retry")) == "" {
		c.Header("X-Should-Retry", defaultShouldRetry)
	}
	c.Data(clientStatus, "application/json", clientBody)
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

func (s *GatewayService) writeCellJSON(ctx context.Context, c *gin.Context, a *Account, resp *http.Response) error {
	if resp.StatusCode == http.StatusUnauthorized {
		code := "upstream_auth_unavailable"
		if resp.Header.Get("X-AGW-Ingress-Auth-Refused") == "cell_key" {
			code = "cell_route_unavailable"
			if repo, ok := s.accountRepo.(CellProjectionRepository); ok {
				persist, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
				defer cancel()
				patch := map[string]any{
					"route_auth_failed":    true,
					"route_auth_failed_at": time.Now().UTC().Format(time.RFC3339Nano),
				}
				if err := repo.UpdateCellProjection(persist, a, patch, "gateway", resp.Header.Get("X-AGW-Operation-Id")); err != nil {
					slog.Warn("cell_route_auth_failure_update_failed", "account_id", a.ID)
				}
			}
		}
		s.recordCellOpsUpstreamError(c, a, http.StatusUnauthorized, resp.Header, nil, "http_error", code)
		WriteCellClientError(c, http.StatusUnauthorized, resp.Header, nil, false)
		return nil
	}
	body, err := ReadUpstreamResponseBody(resp.Body, s.cfg, c, anthropicTooLargeError)
	if err != nil {
		return err
	}
	if resp.StatusCode >= 400 {
		s.recordCellOpsUpstreamError(c, a, resp.StatusCode, resp.Header, body, "http_error", "")
		WriteCellClientError(c, resp.StatusCode, resp.Header, body, false)
		return nil
	}
	stripAGWHeaders(c.Writer.Header())
	applyCellClientRequestID(c.Writer.Header(), resp.Header)
	for _, name := range []string{"X-Should-Retry", "Retry-After"} {
		if value := resp.Header.Get(name); value != "" {
			c.Header(name, value)
		}
	}
	c.Data(resp.StatusCode, "application/json", body)
	return nil
}

func isCellExplicitSubScopeHeader(header http.Header) bool {
	return headerHasAnyValue(header, "X-Claude-Code-Agent-Id") ||
		headerHasAnyValue(header, "X-AGW-Branch")
}

func isCellSubScopePayload(header http.Header, body []byte) bool {
	return isCellExplicitSubScopeHeader(header) ||
		strings.TrimSpace(header.Get("X-Claude-Code-Request-Class")) == "auxiliary" ||
		isCellToollessSideRequest(body) ||
		isCellNativeWebSearchRequest(body) ||
		isCellAutoClassifierRequest(body)
}

func isCellSubScopeRequest(header http.Header, body []byte, r *CellRoute) bool {
	if r != nil && r.post.SubScope {
		return true
	}
	if isCellExplicitSubScopeHeader(header) {
		return true
	}
	return r != nil && !r.post.New && isCellSubScopePayload(header, body)
}

func (s *GatewayService) forwardCellMessages(ctx context.Context, c *gin.Context, a *Account, p *ParsedRequest, start time.Time) (*ForwardResult, error) {
	if err := ValidateToolGatewayAccountRequest(a, p.Body.Bytes(), p.Model); err != nil {
		_ = s.finishCellPost(ctx, p.CellRoute, true)
		stripAGWHeaders(c.Writer.Header())
		c.Data(http.StatusBadRequest, "application/json", marshalCellErrorJSON("invalid_request_error", err.Error()))
		return nil, ErrCellResponseWritten
	}
	if err := s.validateCellDispatch(p, a, c.Request.Header, false); err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"type": "error", "error": gin.H{"type": "api_error", "message": ErrCellUnavailable.Error()}})
		return nil, ErrCellResponseWritten
	}
	clientCanceled := func() bool {
		return ctx.Err() != nil || isClientContextCanceled(c)
	}
	if clientCanceled() {
		return nil, context.Canceled
	}
	// Once dispatched to a Cell, HTTP disconnect does not abort the Cell's run.
	// Keep a bounded post-disconnect drain window so pre-header client timeouts
	// (e.g. stateless side requests or WebSearch) still settle billable usage
	// and release Cell holds cleanly without leaking upstream spend.
	cellCtx, cancelCell := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelCell()
	var drainTimerMu sync.Mutex
	var drainTimer *time.Timer
	armDrain := func() {
		drainTimerMu.Lock()
		defer drainTimerMu.Unlock()
		if drainTimer == nil {
			drainTimer = time.AfterFunc(cellClientDisconnectDrainTimeout, cancelCell)
		}
	}
	stopCtxWatch := context.AfterFunc(ctx, armDrain)
	defer stopCtxWatch()
	if c != nil && c.Request != nil && c.Request.Context() != ctx {
		stopReqWatch := context.AfterFunc(c.Request.Context(), armDrain)
		defer stopReqWatch()
	}
	defer func() {
		drainTimerMu.Lock()
		if drainTimer != nil {
			drainTimer.Stop()
		}
		drainTimerMu.Unlock()
	}()

	stateless := p.CellRoute != nil && p.CellRoute.post.New && p.CellRoute.post.SideRequest
	subScope := isCellSubScopeRequest(c.Request.Header, p.Body.Bytes(), p.CellRoute)
	preserveParentHold := subScope && (p.CellRoute == nil || !p.CellRoute.post.CreatedHold)
	targetPath := "/v1/messages"
	if subpath := AnthropicMessagesSubpathFromContext(ctx); subpath != "" {
		targetPath = "/v1/messages" + subpath
	} else if subpath, ok := IsAnthropicMessagesNonCountSubpath(c); ok {
		targetPath = "/v1/messages" + subpath
	}
	resp, err := s.requestCell(cellCtx, c, a, p.Body.Bytes(), targetPath, p.CellRoute)
	if err != nil {
		if errors.Is(err, errCellDialRefused) {
			// Connect to Node Ingress never completed: zero bytes were sent, so
			// settle the reservation exactly like refused_before_start and let a
			// fresh request fail over to a healthy sibling Cell. A bound session
			// is hard-pinned and never hops.
			if finishErr := s.finishCellPost(cellCtx, p.CellRoute, true); finishErr == nil &&
				!clientCanceled() && p.CellRoute != nil && p.CellRoute.post.New {
				body := marshalCellErrorJSON("api_error", "Service temporarily unavailable")
				return nil, &UpstreamFailoverError{StatusCode: http.StatusServiceUnavailable, ResponseBody: body, CellFirstPostRefused: true}
			}
		}
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	outcome := strings.TrimSpace(resp.Header.Get(agwSegmentOutcomeHeader))
	turnTerminal := strings.TrimSpace(resp.Header.Get(agwTurnTerminalHeader)) == "true"
	resp.Header.Del(agwSegmentOutcomeHeader)
	resp.Header.Del(agwTurnTerminalHeader)
	if resp.StatusCode >= 300 {
		// Pre-read 404 body once so we can detect model_not_found cleanly for both
		// per-(account, model) cooldown and fresh first-turn failover without double-reading resp.Body.
		// Never return early on readErr before the outcome switch settles any Cell run hold.
		var cached404Body []byte
		var cached404ReadErr error
		isModelNotFound404 := false
		if resp.StatusCode == http.StatusNotFound {
			cached404Body, cached404ReadErr = ReadUpstreamResponseBody(resp.Body, s.cfg, c, anthropicTooLargeError)
			if cached404ReadErr == nil {
				if targetPath != "/v1/messages" {
					isModelNotFound404 = isCellExplicitModelNotFoundBody(cached404Body)
				} else {
					isModelNotFound404 = isCellModelNotFoundBody(cached404Body)
				}
				if isModelNotFound404 {
					s.markCellModelNotFound(a.ID, p.Model, time.Now())
				}
			}
		}
		readErrorBody := func() ([]byte, error) {
			if resp.StatusCode == http.StatusNotFound {
				return cached404Body, cached404ReadErr
			}
			return ReadUpstreamResponseBody(resp.Body, s.cfg, c, anthropicTooLargeError)
		}
		retryableStatus := cellRetryStatus(resp.StatusCode) || isModelNotFound404
		switch outcome {
		case "refused_before_start":
			if err := s.finishCellPost(cellCtx, p.CellRoute, true); err == nil &&
				!clientCanceled() &&
				p.CellRoute != nil && p.CellRoute.post.New &&
				retryableStatus {
				// refused_before_start proves nothing ran on this Cell, so even a
				// stateless/tool-less side request (never bound, synthetic or
				// unbound session id) may fail over. Bound sessions are post.New=false
				// and never reach here; accepted/unknown outcomes keep !stateless
				// semantics below because they may already have executed.
				body, err := readErrorBody()
				if err != nil {
					return nil, err
				}
				s.recordCellOpsUpstreamError(c, a, resp.StatusCode, resp.Header, body, "failover", "")
				stripAGWHeaders(c.Writer.Header())
				return nil, &UpstreamFailoverError{StatusCode: resp.StatusCode, ResponseBody: body, ResponseHeaders: resp.Header, CellFirstPostRefused: true}
			}
		case "accepted":
			if turnTerminal {
				if p.CellRoute != nil && p.CellRoute.post.New && !stateless {
					// Fresh first-turn zero-tool terminal failure: release provisional
					// run_posts and run_holds without writing a 30-day session binding,
					// and fail over to a healthy sibling Cell on retryable statuses (incl. 404 model_not_found).
					if err := s.finishCellPost(cellCtx, p.CellRoute, true); err != nil {
						slog.Warn("cell_fresh_terminal_error_release_failed", "account_id", a.ID)
					} else if !clientCanceled() && retryableStatus {
						body, err := readErrorBody()
						if err != nil {
							return nil, err
						}
						s.recordCellOpsUpstreamError(c, a, resp.StatusCode, resp.Header, body, "failover", "")
						stripAGWHeaders(c.Writer.Header())
						return nil, &UpstreamFailoverError{StatusCode: resp.StatusCode, ResponseBody: body, ResponseHeaders: resp.Header, CellFirstPostRefused: true}
					}
				} else if err := s.acceptCellPost(cellCtx, p.CellRoute); err != nil {
					slog.Warn("cell_error_acceptance_persist_failed", "account_id", a.ID)
				} else if stateless || !preserveParentHold {
					// Stateless side request, bound main session, or bound side request
					// that created its own fresh hold (no active parent run): keep sticky
					// Cell (per ADR-0008) and immediately retire both run_posts and run_holds.
					if releaseErr := s.finishCellPost(cellCtx, p.CellRoute, false); releaseErr != nil {
						slog.Warn("cell_terminal_error_hold_release_failed", "account_id", a.ID)
					}
				} else {
					// Bound sub-scope terminal error that joined an active parent hold:
					// finish only its own POST fence while preserving the parent's hold.
					if retainErr := s.retainCellPost(cellCtx, p.CellRoute); retainErr != nil {
						slog.Warn("cell_subscope_hold_retain_failed", "account_id", a.ID)
					}
				}
			} else if err := s.acceptCellPost(cellCtx, p.CellRoute); err != nil {
				slog.Warn("cell_error_acceptance_persist_failed", "account_id", a.ID)
			} else if stateless {
				// A stateless side request can never be resumed after an error reply.
				if releaseErr := s.finishCellPost(cellCtx, p.CellRoute, false); releaseErr != nil {
					slog.Warn("cell_side_request_hold_release_failed", "account_id", a.ID)
				}
			} else {
				// Non-terminal accepted error (e.g. 409 session_busy, turn_interrupted,
				// or older Cell without X-AGW-Turn-Terminal): retire this completed HTTP
				// POST fence while strictly preserving tool_gateway_run_holds.
				if retainErr := s.retainCellPost(cellCtx, p.CellRoute); retainErr != nil {
					slog.Warn("cell_nonterminal_error_hold_retain_failed", "account_id", a.ID)
				}
			}
		}
		var partial *ForwardResult
		if billable := s.parseAGWBillableUsageHeader(cellCtx, a, resp.Header); billable != nil && billable.hasObservedTokens() {
			partial = &ForwardResult{
				RequestID:       resp.Header.Get("x-request-id"),
				UpstreamHeaders: resp.Header,
				Usage:           *billable,
				Model:           p.Model,
				UpstreamModel:   p.Model,
				Stream:          p.Stream,
				Duration:        time.Since(start),
			}
		}
		if clientCanceled() {
			if cached404Body == nil {
				_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
			}
			if partial != nil {
				partial.ClientDisconnect = true
			}
			return partial, context.Canceled
		}
		if cached404Body != nil {
			resp.Body = io.NopCloser(bytes.NewReader(cached404Body))
		}
		if err := s.writeCellJSON(cellCtx, c, a, resp); err != nil {
			return nil, err
		}
		return partial, ErrCellResponseWritten
	}
	if err := s.acceptCellPost(cellCtx, p.CellRoute); err != nil {
		return nil, ErrCellUnavailable
	}
	if p.OnUpstreamAccepted != nil {
		p.OnUpstreamAccepted()
	}
	result, err := s.finishAnthropicPassthrough(cellCtx, c, a, anthropicPassthroughForwardInput{RequestStream: p.Stream, RequestModel: p.Model, OriginalModel: p.Model, StartTime: start}, resp)
	if stateless {
		// Stateless side requests use a one-shot synthetic/unowned hold that can
		// never be resumed; always release it once the HTTP exchange finishes.
		if releaseErr := s.finishCellPost(cellCtx, p.CellRoute, false); releaseErr != nil {
			slog.Warn("cell_side_request_hold_release_failed", "account_id", a.ID)
		}
		if err == nil && clientCanceled() && (c == nil || c.Writer == nil || !c.Writer.Written()) {
			if result != nil {
				result.ClientDisconnect = true
			}
			return result, context.Canceled
		}
		return result, err
	}
	if err == nil && c.GetBool(cellToolWaitKey) {
		if e := s.toolWaitCellPost(cellCtx, p.CellRoute); e != nil {
			slog.Warn("cell_tool_wait_hold_failed", "account_id", a.ID)
		}
	}
	if c.GetBool(cellStreamModelNotFoundKey) {
		s.markCellModelNotFound(a.ID, p.Model, time.Now())
	}
	streamEnded := (err == nil && c.GetBool(cellTerminalKey)) || c.GetBool(CellStreamErrorWrittenKey)
	if streamEnded {
		if preserveParentHold {
			if e := s.retainCellPost(cellCtx, p.CellRoute); e != nil {
				slog.Warn("cell_subscope_hold_retain_failed", "account_id", a.ID)
			}
		} else if releaseErr := s.finishCellPost(cellCtx, p.CellRoute, false); releaseErr != nil {
			slog.Warn("cell_terminal_hold_release_failed", "account_id", a.ID)
		}
	}
	if err == nil && clientCanceled() && (c == nil || c.Writer == nil || !c.Writer.Written()) {
		if result != nil {
			result.ClientDisconnect = true
		}
		return result, context.Canceled
	}
	return result, err
}

const cellToolWaitKey = "tool_gateway_tool_wait_observed"
const cellTerminalKey = "tool_gateway_terminal_observed"
const cellStreamModelNotFoundKey = "tool_gateway_stream_model_not_found"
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

func isCellExplicitModelNotFoundBody(body []byte) bool {
	if len(body) == 0 {
		return false
	}
	errMsg := strings.ToLower(strings.TrimSpace(gjson.GetBytes(body, "error.message").String()))
	return strings.Contains(errMsg, "model")
}

func isCellModelNotFoundBody(body []byte) bool {
	if len(body) == 0 {
		return false
	}
	errType := strings.ToLower(strings.TrimSpace(gjson.GetBytes(body, "error.type").String()))
	errMsg := strings.ToLower(strings.TrimSpace(gjson.GetBytes(body, "error.message").String()))
	if errType == "not_found_error" {
		return strings.Contains(errMsg, "model") || errMsg == "" || errMsg == "not_found"
	}
	return strings.Contains(errMsg, "model_not_found") || strings.Contains(errMsg, "model not found")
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

func cellRetryStatus(status int) bool {
	return status == http.StatusTooManyRequests || status == 529 || status == http.StatusServiceUnavailable
}

func cellEndsTurn(reason string) bool {
	switch reason {
	case "end_turn", "max_tokens", "stop_sequence", "refusal", "model_context_window_exceeded":
		return true
	}
	return false
}
