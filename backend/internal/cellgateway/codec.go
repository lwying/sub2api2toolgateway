package cellgateway

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/Wei-Shaw/sub2api/internal/config"
)

const (
	BillableUsageHeader                   = "X-AGW-Billable-Usage"
	billableUsageSSEPrefix                = ": agw-billable-usage "
	turnTerminalSSEPrefix                 = ": agw-turn-terminal "
	turnTerminalSSEBare                   = ": agw-turn-terminal"
	CompactionSettledParentHeader         = "X-AGW-Compaction-Settled-Parent"
	compactionSettledParentSSEPrefix      = ": agw-compaction-settled-parent "
	compactionSettledParentSSEBare        = ": agw-compaction-settled-parent"
	RunCancelTokenHeader                  = "X-AGW-Run-Cancel-Token"
	runCancelTokenSSEPrefix               = ": agw-run-cancel-token "
	runCancelTokenSSEBare                 = ": agw-run-cancel-token"
	SegmentOutcomeHeader                  = "X-AGW-Segment-Outcome"
	SegmentOutcomeRefusedBeforeStart      = "refused_before_start"
	TurnTerminalHeader                    = "X-AGW-Turn-Terminal"
	TurnTerminalValueTrue                 = "true"
	TurnTerminalValueStateCommitted       = "state_committed"
	IngressAuthRefusedHeader              = "X-AGW-Ingress-Auth-Refused"
	OperationIDHeader                     = "X-AGW-Operation-Id"
	ErrorCodeHeader                       = "X-AGW-Error-Code"
	ErrorCodeNegotiableCapabilityRejected = "negotiable_capability_rejected"
	defaultMaxLineSize                    = 10 << 20
	defaultSSEQueueMaxBytes               = 8 << 20
	defaultSSEEventMaxLines               = 4096
	defaultUpstreamResponseReadLimit      = config.DefaultUpstreamResponseReadMaxBytes
	noopDeltaKeepaliveMinCLIVersion       = "2.1.193"
	responseModelMaxRunes                 = 200
)

var (
	ErrResponseBodyTooLarge = errors.New("upstream response body too large")
	errSSETransportLimit    = errors.New("upstream SSE transport limit exceeded")

	agwHeaderPrefixRe          = regexp.MustCompile(`(?i)x-agw-`)
	agwTokenRe                 = regexp.MustCompile(`(?i)agw[-_]?`)
	agwWordRe                  = regexp.MustCompile(`(?i)agw`)
	internalLeaseWordRe        = regexp.MustCompile(`(?i)\blease\b`)
	claudeCodeUAVersionPattern = regexp.MustCompile(`(?i)claude-cli/(\d+\.\d+\.\d+)`)
)

// ForwardedHeaders lists the strict allowlist of inbound customer headers forwarded to Node Ingress.
var ForwardedHeaders = [...]string{
	"Content-Type",
	"Accept",
	"X-Claude-Code-Session-Id",
	"X-Claude-Code-Agent-Id",
	"X-Claude-Code-Parent-Agent-Id",
	"X-Claude-Code-Request-Class",
	"X-AGW-Branch",
	"Anthropic-Version",
	"Anthropic-Beta",
}

// ResolveCellAPIKey resolves the plaintext or AES-256-GCM encrypted Cell API key,
// verifying that decrypted credentials match TargetDigest().
func (a *CellAccount) ResolveCellAPIKey(cfg *config.Config) (string, error) {
	if a == nil {
		return "", errors.New("missing Cell account")
	}
	key := strings.TrimSpace(a.Credential("api_key"))
	if encrypted := a.Credential("cell_key_ciphertext"); encrypted != "" {
		box, err := newCellKeyCipher(cfg)
		if err != nil {
			return "", err
		}
		decrypted, err := box.Decrypt(encrypted)
		cellID := a.ExtraString("cell_id")
		if err != nil || decrypted == "" || ComputeTargetDigest(a.Credential("base_url"), cellID, decrypted) != a.TargetDigest() {
			return "", errors.New("cell credential binding unavailable")
		}
		return decrypted, nil
	}
	return key, nil
}

// CellOrigin validates and parses the Node Ingress HTTPS origin for a.
func (a *CellAccount) CellOrigin() (string, error) {
	if a == nil {
		return "", errors.New("missing Cell account")
	}
	cellID := strings.TrimSpace(a.ExtraString("cell_id"))
	if cellID == "" || (strings.TrimSpace(a.Credential("api_key")) == "" && a.Credential("cell_key_ciphertext") == "") {
		return "", errors.New("ToolGateway requires a Cell ID and Cell API key")
	}
	u, err := ParseNodeIngressOrigin(a.Credential("base_url"))
	if err != nil {
		return "", err
	}
	return strings.TrimRight(u.String(), "/"), nil
}

// BuildIngressHeaders constructs the outbound HTTP header map for Node Ingress.
func BuildIngressHeaders(src http.Header, body []byte, sessionID, cellAPIKey string, isNew, countOnly, syntheticSession bool) http.Header {
	dst := make(http.Header, len(ForwardedHeaders)+2)
	if src != nil {
		for _, h := range ForwardedHeaders {
			if strings.HasPrefix(strings.ToLower(h), "x-agw-") && !strings.EqualFold(h, "X-AGW-Branch") {
				continue
			}
			for _, v := range src.Values(h) {
				dst.Add(h, v)
			}
		}
	}
	if ShouldInferAuxiliaryClass(src, body, isNew, countOnly, syntheticSession) {
		dst.Set("X-Claude-Code-Request-Class", "auxiliary")
	}
	if syntheticSession && sessionID != "" {
		dst.Set(ClaudeCodeSessionHeader, sessionID)
	}
	dst.Set("X-Api-Key", cellAPIKey)
	return dst
}

// SanitizeClientRequestID converts an internal X-AGW-Operation-Id into a safe external req_* identifier.
func SanitizeClientRequestID(opID string) string {
	cleaned := agwTokenRe.ReplaceAllString(strings.TrimSpace(opID), "")
	cleaned = strings.TrimLeft(cleaned, "-_")
	if cleaned == "" {
		cleaned = strings.ReplaceAll(NewFenceUUID(), "-", "")[:16]
	}
	if strings.HasPrefix(strings.ToLower(cleaned), "req_") {
		return cleaned
	}
	return "req_" + cleaned
}

// ApplyClientRequestID sets x-request-id on dst from src's x-request-id or sanitized X-AGW-Operation-Id.
func ApplyClientRequestID(dst, src http.Header) {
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
	if opID := strings.TrimSpace(src.Get(OperationIDHeader)); opID != "" {
		dst.Set("x-request-id", SanitizeClientRequestID(opID))
	}
}

func neutralizeAGWText(msg string) string {
	out := agwHeaderPrefixRe.ReplaceAllString(msg, "x-gateway-")
	out = agwWordRe.ReplaceAllString(out, "gateway")
	return out
}

// MarshalAnthropicErrorJSON serializes an Anthropic-shaped JSON error envelope.
func MarshalAnthropicErrorJSON(errType, message string) []byte {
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

// IsExplicitModelNotFoundBody reports whether a 404 subpath error body explicitly mentions model.
func IsExplicitModelNotFoundBody(body []byte) bool {
	if len(body) == 0 {
		return false
	}
	errMsg := strings.ToLower(strings.TrimSpace(jGetBytes(body, "error.message").String()))
	return strings.Contains(errMsg, "model")
}

// IsModelNotFoundBody reports whether a 404 or SSE error body indicates model_not_found.
func IsModelNotFoundBody(body []byte) bool {
	if len(body) == 0 {
		return false
	}
	errType := strings.ToLower(strings.TrimSpace(jGetBytes(body, "error.type").String()))
	errMsg := strings.ToLower(strings.TrimSpace(jGetBytes(body, "error.message").String()))
	if errType == "not_found_error" {
		return strings.Contains(errMsg, "model") || errMsg == "" || errMsg == "not_found"
	}
	return strings.Contains(errMsg, "model_not_found") || strings.Contains(errMsg, "model not found")
}

// IsRetryableStatus reports whether an HTTP status from a fresh Cell is retryable on another candidate.
func IsRetryableStatus(status int) bool {
	return status == http.StatusTooManyRequests || status == 529 || status == http.StatusServiceUnavailable
}

// EndsTurn reports whether an Anthropic stop_reason terminates the Run hold.
func EndsTurn(reason string) bool {
	switch reason {
	case "end_turn", "max_tokens", "stop_sequence", "refusal", "model_context_window_exceeded":
		return true
	default:
		return false
	}
}

func containsHanRune(s string) bool {
	for _, r := range s {
		if unicode.Is(unicode.Han, r) {
			return true
		}
	}
	return false
}

func containsInternalInfraToken(lower string) bool {
	for _, tok := range []string{
		"agw",
		"env_unsafe",
		"egress_",
		"witness",
		"fencing",
		"commit_unknown",
		"gateway_draining",
		"ownership_lost",
		"capacity_exceeded",
		"storage_unavailable",
		"storage_inconsistent",
		"storage_contention",
		"storage_reserve_unavailable",
		"upstream_egress_challenged",
		"upstream_auth_unavailable",
		"upstream_account_unavailable",
		"upstream_server_error",
		"runtime_unavailable",
		"tenant_not_ready",
		"cell_route_unavailable",
		"node_ingress",
		"history_fork",
	} {
		if strings.Contains(lower, tok) {
			return true
		}
	}
	return internalLeaseWordRe.MatchString(lower)
}

func containsInternalErrorText(msg string) bool {
	if msg == "" {
		return false
	}
	if containsHanRune(msg) {
		return true
	}
	lower := strings.ToLower(msg)
	if containsInternalInfraToken(lower) {
		return true
	}
	for _, tok := range []string{
		"upstream_rate_limited",
		"upstream_overloaded",
		"upstream_safeguard_refused",
		"upstream_invalid_request",
		"upstream_permission_denied",
		"upstream_request_too_large",
		"conversation_history_diverged",
		"tool_result_expired",
	} {
		if strings.Contains(lower, tok) {
			return true
		}
	}
	return false
}

// SanitizeClientError maps an internal Cell HTTP error status & body into a zero-leak external response.
func SanitizeClientError(statusCode int, rawBody []byte) (clientStatus int, errType, clientMsg string, clientBody []byte, defaultShouldRetry string) {
	return SanitizeClientErrorWithHeaders(statusCode, nil, rawBody)
}

// SanitizeClientErrorWithHeaders maps an internal Cell HTTP error status, headers (including X-AGW-Error-Code),
// and body into a zero-leak external response.
func SanitizeClientErrorWithHeaders(statusCode int, respHeaders http.Header, rawBody []byte) (clientStatus int, errType, clientMsg string, clientBody []byte, defaultShouldRetry string) {
	const genericUnavailable = "Service temporarily unavailable"
	rawErrType := strings.TrimSpace(jGetBytes(rawBody, "error.type").String())
	rawErrMsg := strings.TrimSpace(jGetBytes(rawBody, "error.message").String())
	rawLower := strings.ToLower(string(rawBody))
	trimmedBody := bytes.TrimSpace(rawBody)
	errCode := ""
	if respHeaders != nil {
		errCode = strings.ToLower(strings.TrimSpace(respHeaders.Get(ErrorCodeHeader)))
	}

	switch statusCode {
	case http.StatusBadRequest:
		if strings.EqualFold(rawErrMsg, "upstream_safeguard_refused") || errCode == "upstream_safeguard_refused" {
			const msg = "Request blocked by safety policy"
			return http.StatusBadRequest, "invalid_request_error", msg, MarshalAnthropicErrorJSON("invalid_request_error", msg), "false"
		}
		if strings.EqualFold(rawErrMsg, "upstream_invalid_request") || errCode == "upstream_invalid_request" {
			const msg = "Invalid request rejected by upstream"
			return http.StatusBadRequest, "invalid_request_error", msg, MarshalAnthropicErrorJSON("invalid_request_error", msg), "false"
		}
		if len(trimmedBody) > 0 && json.Valid(rawBody) && !strings.Contains(rawLower, "agw") && !containsHanRune(string(rawBody)) && !containsInternalErrorText(rawErrMsg) && !containsInternalInfraToken(rawLower) {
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
		if msg == "" || containsHanRune(msg) || containsInternalErrorText(msg) || containsInternalInfraToken(strings.ToLower(msg)) {
			msg = "Invalid request"
		}
		return http.StatusBadRequest, "invalid_request_error", msg, MarshalAnthropicErrorJSON("invalid_request_error", msg), "false"

	case http.StatusUnauthorized:
		return http.StatusServiceUnavailable, "api_error", genericUnavailable, MarshalAnthropicErrorJSON("api_error", genericUnavailable), ""

	case http.StatusForbidden:
		const msg = "Request not permitted for current plan or model"
		return http.StatusForbidden, "permission_error", msg, MarshalAnthropicErrorJSON("permission_error", msg), "false"

	case http.StatusNotFound:
		if IsModelNotFoundBody(rawBody) || errCode == "model_not_found" {
			return http.StatusNotFound, "not_found_error", "model_not_found", MarshalAnthropicErrorJSON("not_found_error", "model_not_found"), "false"
		}
		return http.StatusNotFound, "not_found_error", "Route unavailable", MarshalAnthropicErrorJSON("not_found_error", "Route unavailable"), "false"

	case http.StatusMethodNotAllowed:
		const msg = "HTTP method not allowed for this endpoint."
		return http.StatusMethodNotAllowed, "invalid_request_error", msg, MarshalAnthropicErrorJSON("invalid_request_error", msg), "false"

	case http.StatusConflict:
		if errCode == "env_unsafe" || strings.Contains(rawLower, "env_unsafe") {
			return http.StatusServiceUnavailable, "api_error", genericUnavailable, MarshalAnthropicErrorJSON("api_error", genericUnavailable), "false"
		}
		lowerMsg := strings.ToLower(rawErrMsg)
		lowerErrField := strings.ToLower(strings.TrimSpace(jGetBytes(rawBody, "error").String()))
		if errCode == "session_busy" || strings.Contains(lowerMsg, "session_busy") || lowerMsg == "busy" || lowerErrField == "busy" {
			return http.StatusConflict, "conflict_error", ClientSessionBusyMessage, MarshalAnthropicErrorJSON("conflict_error", ClientSessionBusyMessage), ""
		}
		if errCode == "conversation_history_diverged" || strings.Contains(lowerMsg, "conversation_history_diverged") || strings.Contains(lowerMsg, "history_fork") {
			const msg = "Conversation history has diverged from the server state. Please start a new conversation."
			return http.StatusConflict, "conflict_error", msg, MarshalAnthropicErrorJSON("conflict_error", msg), "false"
		}
		et := rawErrType
		if et == "" || et == "invalid_request_error" {
			et = "conflict_error"
		}
		cm := rawErrMsg
		if cm == "" || containsInternalErrorText(cm) {
			cm = "The request could not be completed due to a conversation state conflict."
		}
		if len(trimmedBody) > 0 && json.Valid(rawBody) && rawErrType == et && (rawErrMsg == cm || (rawErrMsg == "" && et != "conflict_error")) && !strings.Contains(rawLower, "agw") && !containsHanRune(string(rawBody)) && !containsInternalInfraToken(rawLower) {
			return http.StatusConflict, et, cm, rawBody, "false"
		}
		msg := neutralizeAGWText(cm)
		if msg == "" || containsHanRune(msg) {
			msg = "The request could not be completed due to a conversation state conflict."
		}
		return http.StatusConflict, et, msg, MarshalAnthropicErrorJSON(et, msg), "false"

	case http.StatusGone:
		const defaultGone = "The tool execution window has expired and can no longer be resumed. Please send a new message to continue."
		msg := rawErrMsg
		if msg == "" || containsInternalErrorText(msg) {
			msg = defaultGone
		}
		return http.StatusGone, "invalid_request_error", msg, MarshalAnthropicErrorJSON("invalid_request_error", msg), "false"

	case http.StatusRequestEntityTooLarge:
		const msg = "Request exceeds maximum allowed size"
		return http.StatusRequestEntityTooLarge, "request_too_large", msg, MarshalAnthropicErrorJSON("request_too_large", msg), "false"

	case http.StatusTooManyRequests:
		return http.StatusTooManyRequests, "rate_limit_error", ClientRateLimitMessage, MarshalAnthropicErrorJSON("rate_limit_error", ClientRateLimitMessage), ""

	case http.StatusBadGateway:
		const msg = "Upstream service returned an invalid response. Please retry."
		return http.StatusBadGateway, "api_error", msg, MarshalAnthropicErrorJSON("api_error", msg), ""

	case http.StatusGatewayTimeout:
		const msg = "Gateway timed out waiting for upstream response. Please retry."
		return http.StatusGatewayTimeout, "timeout_error", msg, MarshalAnthropicErrorJSON("timeout_error", msg), ""

	case 529:
		return 529, "overloaded_error", ClientOverloadedMessage, MarshalAnthropicErrorJSON("overloaded_error", ClientOverloadedMessage), ""

	default:
		retryDefault := ""
		if errCode == "env_unsafe" || errCode == "upstream_egress_challenged" || errCode == "commit_unknown" || errCode == "stop_unconfirmed" || strings.Contains(rawLower, "env_unsafe") {
			retryDefault = "false"
		}
		return http.StatusServiceUnavailable, "api_error", genericUnavailable, MarshalAnthropicErrorJSON("api_error", genericUnavailable), retryDefault
	}
}

func sanitizeStreamErrorFrame(trimmed string) (statusCode int, errType, errMsg string, clientBody []byte) {
	rawErrType := strings.TrimSpace(jGet(trimmed, "error.type").String())
	rawErrMsg := strings.TrimSpace(jGet(trimmed, "error.message").String())
	lowerType := strings.ToLower(rawErrType)
	lowerMsg := strings.ToLower(rawErrMsg)

	var inferredStatus int
	switch {
	case lowerType == "rate_limit_error" || strings.Contains(lowerMsg, "upstream_rate_limited") || strings.Contains(lowerMsg, "rate_limit_exceeded"):
		inferredStatus = http.StatusTooManyRequests
	case lowerType == "overloaded_error" || strings.Contains(lowerMsg, "upstream_overloaded"):
		inferredStatus = 529
	case strings.EqualFold(rawErrMsg, "upstream_safeguard_refused") || strings.EqualFold(rawErrMsg, "upstream_invalid_request"):
		inferredStatus = http.StatusBadRequest
	case strings.EqualFold(rawErrMsg, "upstream_permission_denied"):
		inferredStatus = http.StatusForbidden
	case strings.EqualFold(rawErrMsg, "upstream_request_too_large"):
		inferredStatus = http.StatusRequestEntityTooLarge
	case IsModelNotFoundBody([]byte(trimmed)):
		inferredStatus = http.StatusNotFound
	case containsInternalInfraToken(lowerMsg):
		inferredStatus = http.StatusServiceUnavailable
	case lowerType == "invalid_request_error":
		inferredStatus = http.StatusBadRequest
	case lowerType == "request_too_large":
		inferredStatus = http.StatusRequestEntityTooLarge
	case lowerType == "permission_error":
		inferredStatus = http.StatusForbidden
	case lowerType == "not_found_error":
		inferredStatus = http.StatusNotFound
	case lowerType == "conflict_error":
		inferredStatus = http.StatusConflict
	case lowerType == "timeout_error":
		inferredStatus = http.StatusGatewayTimeout
	case lowerType == "authentication_error":
		inferredStatus = http.StatusUnauthorized
	case lowerType == "api_error":
		inferredStatus = http.StatusServiceUnavailable
	default:
		inferredStatus = http.StatusBadGateway
	}

	statusCode, errType, errMsg, clientBody, _ = SanitizeClientErrorWithHeaders(inferredStatus, nil, []byte(trimmed))
	return statusCode, errType, errMsg, clientBody
}

// WriteClientError writes a sanitized JSON or SSE error to w without Gin dependencies.
func WriteClientError(
	w http.ResponseWriter,
	statusCode int,
	respHeaders http.Header,
	rawBody []byte,
	streamStarted bool,
	onStreamError func(errType, message string, statusCode int),
) {
	if w == nil {
		return
	}
	StripOutboundAGWHeaders(w.Header())
	clientStatus, errType, clientMsg, clientBody, defaultShouldRetry := SanitizeClientErrorWithHeaders(statusCode, respHeaders, rawBody)

	if streamStarted {
		if onStreamError != nil {
			onStreamError(errType, clientMsg, clientStatus)
		}
		if flusher, ok := w.(http.Flusher); ok {
			errorEvent := `data: {"type":"error","error":{"type":` + strconv.Quote(errType) + `,"message":` + strconv.Quote(clientMsg) + `}}` + "\n\n"
			_, _ = fmt.Fprint(w, errorEvent)
			flusher.Flush()
		}
		return
	}

	ApplyClientRequestID(w.Header(), respHeaders)
	if respHeaders != nil {
		for _, name := range []string{"X-Should-Retry", "Retry-After"} {
			if value := strings.TrimSpace(respHeaders.Get(name)); value != "" {
				w.Header().Set(name, value)
			}
		}
	}
	if defaultShouldRetry != "" && strings.TrimSpace(w.Header().Get("X-Should-Retry")) == "" {
		w.Header().Set("X-Should-Retry", defaultShouldRetry)
	}
	writeJSONBytes(w, clientStatus, "application/json", clientBody)
}

func writeJSONBytes(w http.ResponseWriter, statusCode int, contentType string, body []byte) {
	if w == nil {
		return
	}
	if contentType == "" {
		contentType = "application/json; charset=utf-8"
	}
	w.Header().Set("Content-Type", contentType)
	w.WriteHeader(statusCode)
	_, _ = w.Write(body)
}

// turnTerminalState classifies the internal X-AGW-Turn-Terminal response header
// into three mutually exclusive states.
type turnTerminalState uint8

const (
	turnTerminalNone turnTerminalState = iota
	turnTerminalZeroStateTrue
	turnTerminalStateCommitted
)

func parseTurnTerminalHeader(h http.Header) turnTerminalState {
	if h == nil {
		return turnTerminalNone
	}
	switch strings.TrimSpace(h.Get(TurnTerminalHeader)) {
	case TurnTerminalValueTrue:
		return turnTerminalZeroStateTrue
	case TurnTerminalValueStateCommitted:
		return turnTerminalStateCommitted
	default:
		return turnTerminalNone
	}
}

// UpstreamCorrelationRequestID extracts the canonical correlation ID from
// upstream ToolGateway response headers (X-AGW-Operation-Id preferred, falling
// back to x-request-id).
func UpstreamCorrelationRequestID(h http.Header) string {
	if h == nil {
		return ""
	}
	if opID := strings.TrimSpace(h.Get(OperationIDHeader)); opID != "" {
		return opID
	}
	return strings.TrimSpace(h.Get("x-request-id"))
}

func truncateResponseModel(model string) string {
	trimmed := strings.TrimSpace(model)
	if trimmed == "" {
		return ""
	}
	runes := []rune(trimmed)
	if len(runes) > responseModelMaxRunes {
		return string(runes[:responseModelMaxRunes])
	}
	return trimmed
}

// ParseBillableUsage parses X-AGW-Billable-Usage JSON wire format (strictly prohibiting ForceCacheBilling).
func ParseBillableUsage(raw string) *BillingUsage {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	var wire struct {
		InputTokens              *int            `json:"input_tokens"`
		OutputTokens             *int            `json:"output_tokens"`
		CacheReadInputTokens     *int            `json:"cache_read_input_tokens"`
		CacheCreationInputTokens *int            `json:"cache_creation_input_tokens"`
		CacheCreation5mTokens    *int            `json:"cache_creation_5m_tokens"`
		CacheCreation1hTokens    *int            `json:"cache_creation_1h_tokens"`
		CallCount                *int            `json:"call_count"`
		MaxCallInputTokens       *int64          `json:"max_call_input_tokens"`
		CallTiers                json.RawMessage `json:"call_tiers"`
		DurationMs               *int64          `json:"duration_ms"`
		FirstTokenMs             *int64          `json:"first_token_ms,omitempty"`
		Model                    string          `json:"model"`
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
	var durationMs int64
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
	if wire.DurationMs != nil {
		if *wire.DurationMs < 0 || *wire.DurationMs > 1<<31-1 {
			return nil
		}
		durationMs = *wire.DurationMs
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
	} else {
		if wire.CacheCreation5mTokens != nil {
			if *wire.CacheCreation5mTokens < 0 {
				return nil
			}
			cw5m = *wire.CacheCreation5mTokens
		}
		if wire.CacheCreation1hTokens != nil {
			if *wire.CacheCreation1hTokens < 0 {
				return nil
			}
			cw1h = *wire.CacheCreation1hTokens
		}
	}
	if wire.CacheCreationInputTokens == nil && (cw5m > 0 || cw1h > 0) {
		cw = cw5m + cw1h
	}
	var callCount int
	var maxCallInput int64
	var callTiers []CallTierUsage
	callTiersMalformed := false
	if wire.CallCount != nil {
		if *wire.CallCount < 0 {
			callTiersMalformed = true
		} else {
			callCount = *wire.CallCount
		}
	}
	if wire.MaxCallInputTokens != nil {
		if *wire.MaxCallInputTokens < 0 {
			callTiersMalformed = true
		} else {
			maxCallInput = *wire.MaxCallInputTokens
		}
	}
	if rawTiers := bytes.TrimSpace(wire.CallTiers); len(rawTiers) > 0 && !bytes.Equal(rawTiers, []byte("null")) {
		var parsedTiers []CallTierUsage
		if err := json.Unmarshal(rawTiers, &parsedTiers); err != nil || len(parsedTiers) > maxCallTierBuckets {
			callTiersMalformed = true
		} else {
			callTiers = parsedTiers
		}
	}
	var firstTokenMs int
	if wire.FirstTokenMs != nil && *wire.FirstTokenMs > 0 {
		ft := *wire.FirstTokenMs
		if ft > 1<<31-1 {
			ft = 1<<31 - 1
		}
		if durationMs > 0 && ft > durationMs {
			ft = durationMs
		}
		firstTokenMs = int(ft)
	}
	model := truncateResponseModel(wire.Model)
	return &BillingUsage{
		InputTokens:              *wire.InputTokens,
		OutputTokens:             *wire.OutputTokens,
		CacheReadInputTokens:     cr,
		CacheCreationInputTokens: cw,
		CacheCreation5mTokens:    cw5m,
		CacheCreation1hTokens:    cw1h,
		CallCount:                callCount,
		MaxCallInputTokens:       maxCallInput,
		CallTiers:                callTiers,
		CallTiersMalformed:       callTiersMalformed,
		DurationMs:               durationMs,
		FirstTokenMs:             firstTokenMs,
		Model:                    model,
	}
}

const maxCallTierBuckets = 64

func reclassifyCacheCreationTTLInt64(total, v5m, v1h *int64, target string) bool {
	eff := max(*total, int64(0))
	if eff == 0 {
		eff = max(*v5m, int64(0)) + max(*v1h, int64(0))
	}
	if *total == 0 && eff > 0 {
		*total = eff
	}
	switch target {
	case "1h":
		if *v1h == eff && *v5m == 0 {
			return false
		}
		*v1h = eff
		*v5m = 0
		return true
	default:
		if *v5m == eff && *v1h == 0 {
			return false
		}
		*v5m = eff
		*v1h = 0
		return true
	}
}

// ApplyCacheTTLOverride reclassifies cache creation tokens into "5m" or "1h" in
// a single pass across both top-level totals and every call_tiers bucket.
func ApplyCacheTTLOverride(usage *BillingUsage, target string) bool {
	if usage == nil {
		return false
	}
	topTotal := int64(usage.CacheCreationInputTokens)
	top5m := int64(usage.CacheCreation5mTokens)
	top1h := int64(usage.CacheCreation1hTokens)
	changed := reclassifyCacheCreationTTLInt64(&topTotal, &top5m, &top1h, target)
	usage.CacheCreationInputTokens = int(topTotal)
	usage.CacheCreation5mTokens = int(top5m)
	usage.CacheCreation1hTokens = int(top1h)

	for i := range usage.CallTiers {
		b := &usage.CallTiers[i]
		// Preserve negative malformed fields untouched so downstream validation catches them.
		if b.CacheCreationInputTokens < 0 || b.CacheCreation5mTokens < 0 || b.CacheCreation1hTokens < 0 {
			continue
		}
		if reclassifyCacheCreationTTLInt64(&b.CacheCreationInputTokens, &b.CacheCreation5mTokens, &b.CacheCreation1hTokens, target) {
			changed = true
		}
	}
	return changed
}

func normalizeBillableUsage(account *CellAccount, u *BillingUsage) *BillingUsage {
	if u == nil {
		return nil
	}
	if target, ok := account.CacheTTLOverrideTarget(); ok {
		ApplyCacheTTLOverride(u, target)
	}
	return u
}

func parseBillableUsageHeader(account *CellAccount, h http.Header) *BillingUsage {
	if h == nil {
		return nil
	}
	return normalizeBillableUsage(account, ParseBillableUsage(h.Get(BillableUsageHeader)))
}

type responseObserver struct {
	first             string
	conflict          bool
	firstTier         string
	firstTierConflict bool
}

func (o *responseObserver) ObserveAnthropic(payload []byte) {
	if o == nil || len(payload) == 0 {
		return
	}
	model := truncateResponseModel(firstTrimmedGJSONString(payload, "message.model", "model"))
	if model == "" {
		return
	}
	if o.first != "" && !strings.EqualFold(o.first, model) {
		o.conflict = true
	}
	if o.first == "" {
		o.first = model
	}
	speed := strings.ToLower(firstTrimmedGJSONString(payload, "message.usage.speed", "usage.speed"))
	if speed == "fast" || speed == "standard" {
		if o.firstTier == "" {
			o.firstTier = speed
		} else if o.firstTier != speed {
			o.firstTierConflict = true
		}
	}
}

func (o *responseObserver) Model() string {
	if o == nil {
		return ""
	}
	return o.first
}

func (o *responseObserver) Conflict() bool {
	return o != nil && o.conflict
}

func (o *responseObserver) ServiceTier() string {
	if o == nil || o.firstTierConflict {
		return ""
	}
	return o.firstTier
}

func firstTrimmedGJSONString(payload []byte, paths ...string) string {
	for _, path := range paths {
		res := jGetBytes(payload, path)
		if res.Type == jString {
			if s := strings.TrimSpace(res.String()); s != "" {
				return s
			}
		}
	}
	return ""
}

type rawUsageAccumulator struct {
	BillingUsage
	ccPresent     bool
	ccFromDetails bool
}

func (u *rawUsageAccumulator) mergeCacheCreation(node jNode) {
	if !node.Exists() || node.Type == jNull {
		return
	}
	agg := node.Get("cache_creation_input_tokens")
	if agg.Exists() && agg.Type != jNull {
		val := int(agg.Int())
		if val > 0 || u.CacheCreationInputTokens <= 0 {
			u.CacheCreationInputTokens = max(val, 0)
			u.ccPresent = true
			u.ccFromDetails = false
		}
	}
	t5m := node.Get("cache_creation.ephemeral_5m_input_tokens")
	t1h := node.Get("cache_creation.ephemeral_1h_input_tokens")
	has5m := t5m.Exists() && t5m.Type != jNull
	has1h := t1h.Exists() && t1h.Type != jNull
	if has5m {
		u.CacheCreation5mTokens = max(int(t5m.Int()), 0)
	}
	if has1h {
		u.CacheCreation1hTokens = max(int(t1h.Int()), 0)
	}
	if (!u.ccPresent || u.ccFromDetails || u.CacheCreationInputTokens <= 0) && (has5m || has1h) {
		u.CacheCreationInputTokens = u.CacheCreation5mTokens + u.CacheCreation1hTokens
		u.ccFromDetails = true
	}
}

func parseSSEDataUsage(data string, acc *rawUsageAccumulator) {
	if acc == nil || data == "" || data == "[DONE]" {
		return
	}
	parsed := jParse(data)
	switch parsed.Get("type").String() {
	case "message_start":
		msgUsage := parsed.Get("message.usage")
		if msgUsage.Exists() {
			acc.InputTokens = max(int(msgUsage.Get("input_tokens").Int()), 0)
			if v := msgUsage.Get("output_tokens").Int(); v > 0 {
				acc.OutputTokens = int(v)
			}
			acc.mergeCacheCreation(msgUsage)
		}
	case "message_delta":
		deltaUsage := parsed.Get("usage")
		if deltaUsage.Exists() {
			if v := deltaUsage.Get("input_tokens").Int(); v > 0 {
				acc.InputTokens = int(v)
			}
			if v := deltaUsage.Get("output_tokens").Int(); v > 0 {
				acc.OutputTokens = int(v)
			}
			acc.mergeCacheCreation(deltaUsage)
		}
	default:
		usageNode := parsed.Get("usage")
		if !usageNode.Exists() || usageNode.Type == jNull {
			usageNode = parsed.Get("message.usage")
		}
		acc.mergeCacheCreation(usageNode)
	}

	usageNode := parsed.Get("usage")
	if parsed.Get("type").String() == "message_start" || !usageNode.Exists() || usageNode.Type == jNull {
		usageNode = parsed.Get("message.usage")
	}
	for _, path := range []string{"cache_read_input_tokens", "cached_tokens", "prompt_tokens_details.cached_tokens", "prompt_cache_hit_tokens"} {
		if value := usageNode.Get(path); value.Exists() && value.Type != jNull {
			if tokens := int(value.Int()); tokens > 0 {
				acc.CacheReadInputTokens = tokens
				break
			}
		}
	}
}

func parseBodyUsage(body []byte) BillingUsage {
	var acc rawUsageAccumulator
	if len(body) == 0 {
		return acc.BillingUsage
	}
	parsed := jParseBytes(body)
	usageNode := parsed.Get("usage")
	if !usageNode.Exists() {
		return acc.BillingUsage
	}
	acc.InputTokens = max(int(usageNode.Get("input_tokens").Int()), 0)
	acc.OutputTokens = max(int(usageNode.Get("output_tokens").Int()), 0)
	acc.CacheReadInputTokens = max(int(usageNode.Get("cache_read_input_tokens").Int()), 0)
	acc.mergeCacheCreation(usageNode)
	if acc.CacheReadInputTokens == 0 {
		if cached := usageNode.Get("cached_tokens").Int(); cached > 0 {
			acc.CacheReadInputTokens = int(cached)
		}
	}
	return acc.BillingUsage
}

// IsAnthropicSSEFirstTokenEvent reports whether an SSE data JSON payload carries real
// generated content (excluding immediate message_start/ping/empty placeholder frames).
func IsAnthropicSSEFirstTokenEvent(trimmed string) bool {
	if trimmed == "" || trimmed == "[DONE]" {
		return false
	}
	switch jGet(trimmed, "type").String() {
	case "content_block_delta":
		switch jGet(trimmed, "delta.type").String() {
		case "":
			return false
		case "text_delta":
			return jGet(trimmed, "delta.text").String() != ""
		case "thinking_delta":
			return jGet(trimmed, "delta.thinking").String() != ""
		case "input_json_delta":
			return jGet(trimmed, "delta.partial_json").String() != ""
		case "signature_delta":
			return jGet(trimmed, "delta.signature").String() != ""
		default:
			return true
		}
	case "content_block_start":
		switch jGet(trimmed, "content_block.type").String() {
		case "":
			return false
		case "text":
			return jGet(trimmed, "content_block.text").String() != ""
		case "thinking":
			return jGet(trimmed, "content_block.thinking").String() != ""
		default:
			return true
		}
	default:
		return false
	}
}

func extractSSEDataLine(line string) (string, bool) {
	if !strings.HasPrefix(line, "data:") {
		return "", false
	}
	start := len("data:")
	for start < len(line) {
		if line[start] != ' ' && line[start] != '\t' {
			break
		}
		start++
	}
	return line[start:], true
}

func isStreamEventTerminal(evName, trimmedData string) bool {
	if strings.EqualFold(strings.TrimSpace(evName), "message_stop") {
		return true
	}
	if trimmedData == "" {
		return false
	}
	if trimmedData == "[DONE]" {
		return true
	}
	t := jGet(trimmedData, "type").String()
	if t == "message_stop" {
		return true
	}
	return t == "error" && json.Valid([]byte(trimmedData))
}

func shouldUseNoopDeltaKeepalive(userAgent string) bool {
	matches := claudeCodeUAVersionPattern.FindStringSubmatch(userAgent)
	if len(matches) < 2 || matches[1] == "" {
		return false
	}
	return compareSemver(matches[1], noopDeltaKeepaliveMinCLIVersion) >= 0
}

func compareSemver(a, b string) int {
	pa, pb := parseSemverParts(a), parseSemverParts(b)
	for i := 0; i < 3; i++ {
		if pa[i] < pb[i] {
			return -1
		}
		if pa[i] > pb[i] {
			return 1
		}
	}
	return 0
}

func parseSemverParts(v string) [3]int {
	v = strings.TrimPrefix(v, "v")
	parts := strings.Split(v, ".")
	var out [3]int
	for i := 0; i < len(parts) && i < 3; i++ {
		if n, err := strconv.Atoi(parts[i]); err == nil {
			out[i] = n
		}
	}
	return out
}

func keepaliveDeltaTypeForBlock(blockType string) string {
	switch blockType {
	case "text":
		return "text_delta"
	case "tool_use":
		return "input_json_delta"
	case "thinking":
		return "thinking_delta"
	default:
		return ""
	}
}

func keepaliveFieldForDeltaType(deltaType string) string {
	switch deltaType {
	case "text_delta":
		return "text"
	case "input_json_delta":
		return "partial_json"
	case "thinking_delta":
		return "thinking"
	default:
		return ""
	}
}

func buildNoopDeltaKeepalive(index int, deltaType string) (string, bool) {
	fieldName := keepaliveFieldForDeltaType(deltaType)
	if fieldName == "" {
		return "", false
	}
	return fmt.Sprintf("event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":%d,\"delta\":{\"type\":\"%s\",\"%s\":\"\"}}\n\n", index, deltaType, fieldName), true
}

func readResponseBodyBounded(reader io.Reader, cfg *config.Config) ([]byte, error) {
	if reader == nil {
		return nil, errors.New("response body is nil")
	}
	maxBytes := int64(defaultUpstreamResponseReadLimit)
	if cfg != nil && cfg.Gateway.UpstreamResponseReadMaxBytes > 0 {
		maxBytes = cfg.Gateway.UpstreamResponseReadMaxBytes
	}
	if maxBytes <= 0 {
		maxBytes = 32 << 20
	}
	body, err := io.ReadAll(io.LimitReader(reader, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > maxBytes {
		return nil, fmt.Errorf("%w: limit=%d", ErrResponseBodyTooLarge, maxBytes)
	}
	return body, nil
}

func writePassthroughHeaders(dst, src http.Header, filterFn func(dst, src http.Header)) {
	if dst == nil || src == nil {
		return
	}
	if filterFn != nil {
		filterFn(dst, src)
		return
	}
	if v := strings.TrimSpace(src.Get("Content-Type")); v != "" {
		dst.Set("Content-Type", v)
	}
	if v := strings.TrimSpace(src.Get("x-request-id")); v != "" {
		dst.Set("x-request-id", v)
	}
}

type sseScannerBuf64K [64 * 1024]byte

var sseScannerBufPool = sync.Pool{
	New: func() any {
		return new(sseScannerBuf64K)
	},
}

type sseQueueBudget struct {
	limit     int64
	used      atomic.Int64
	available chan struct{}
}

func newSSEQueueBudget(cfg *config.Config) *sseQueueBudget {
	limit := int64(defaultSSEQueueMaxBytes)
	if cfg != nil && cfg.Gateway.SSEQueueMaxBytes > 0 {
		limit = cfg.Gateway.SSEQueueMaxBytes
	}
	return &sseQueueBudget{limit: limit, available: make(chan struct{}, 1)}
}

func (b *sseQueueBudget) weight(size int) int64 {
	return min(int64(size), b.limit)
}

func (b *sseQueueBudget) acquire(size int, done <-chan struct{}) bool {
	weight := b.weight(size)
	for {
		select {
		case <-done:
			return false
		default:
		}
		used := b.used.Load()
		if weight <= b.limit-used && b.used.CompareAndSwap(used, used+weight) {
			return true
		}
		select {
		case <-done:
			return false
		case <-b.available:
		}
	}
}

func (b *sseQueueBudget) release(size int) {
	if size == 0 {
		return
	}
	b.used.Add(-b.weight(size))
	select {
	case b.available <- struct{}{}:
	default:
	}
}

type sseEventLimits struct {
	maxBytes int64
	maxLines int
	bytes    int64
	lines    int
}

func newSSEEventLimits(cfg *config.Config, maxLineSize int) *sseEventLimits {
	if maxLineSize <= 0 {
		maxLineSize = defaultMaxLineSize
	}
	limits := &sseEventLimits{maxBytes: int64(maxLineSize), maxLines: defaultSSEEventMaxLines}
	if cfg != nil {
		if cfg.Gateway.SSEEventMaxBytes > 0 {
			limits.maxBytes = cfg.Gateway.SSEEventMaxBytes
		}
		if cfg.Gateway.SSEEventMaxLines > 0 {
			limits.maxLines = cfg.Gateway.SSEEventMaxLines
		}
	}
	return limits
}

func (l *sseEventLimits) observe(line []byte, wireBytes int) error {
	if len(bytes.TrimRight(line, "\r\n")) == 0 {
		l.bytes, l.lines = 0, 0
		return nil
	}
	if int64(wireBytes) > l.maxBytes-l.bytes || l.lines >= l.maxLines {
		return l.exceeded()
	}
	l.bytes += int64(wireBytes)
	l.lines++
	return nil
}

func (l *sseEventLimits) exceeded() error {
	return fmt.Errorf("%w: %w: SSE event exceeds %d bytes or %d lines", errSSETransportLimit, bufio.ErrTooLong, l.maxBytes, l.maxLines)
}

func newBoundedSSESplit(cfg *config.Config, maxLineSize int) bufio.SplitFunc {
	limits := newSSEEventLimits(cfg, maxLineSize)
	return func(data []byte, atEOF bool) (int, []byte, error) {
		advance, token, err := bufio.ScanLines(data, atEOF)
		if err != nil {
			return advance, token, err
		}
		if token != nil {
			if err := limits.observe(token, advance); err != nil {
				return 0, nil, err
			}
		} else if int64(len(data)) > limits.maxBytes-limits.bytes {
			return 0, nil, limits.exceeded()
		}
		return advance, token, nil
	}
}

type segmentSinkOutcome struct {
	usage                    BillingUsage
	rawUsage                 BillingUsage
	billingSource            string
	stopReason               string
	zeroBillable             bool
	hasBillableUsage         bool
	firstTokenMs             *int
	clientDisconnect         bool
	wroteToClient            bool
	toolUseDeliveredToClient bool
	runCancelToken           string
	turnTerminal             bool
	agwTurnTerminal          bool
	compactionSettledParent  bool
	toolWait                 bool
	streamErrorWritten       bool
	streamModelNotFound      bool
	observer                 responseObserver
}

func (g *Gateway) relayNonStreamingResponse(
	ctx context.Context,
	req SegmentRequest,
	account *CellAccount,
	resp *http.Response,
	clientCanceled func() bool,
) (segmentSinkOutcome, error) {
	var out segmentSinkOutcome
	if req.Hooks.OnUpdateSessionWindow != nil {
		req.Hooks.OnUpdateSessionWindow(ctx, account.ID, resp.Header)
	}

	preDisconnected := clientCanceled()
	body, err := readResponseBodyBounded(resp.Body, g.cfg)
	if err != nil {
		if errors.Is(err, ErrResponseBodyTooLarge) {
			if req.Hooks.OnUpstreamError != nil {
				req.Hooks.OnUpstreamError(UpstreamErrorEvent{
					AccountID:   account.ID,
					AccountName: account.Name,
					Platform:    account.Platform,
					StatusCode:  http.StatusBadGateway,
					Headers:     resp.Header,
					Kind:        "http_error",
					Message:     "upstream response too large",
				})
			}
			if !preDisconnected && req.Response != nil {
				StripOutboundAGWHeaders(req.Response.Header())
				writeJSONBytes(req.Response, http.StatusBadGateway, "application/json", MarshalAnthropicErrorJSON("upstream_error", "Upstream response too large"))
				out.wroteToClient = true
			}
		}
		return out, err
	}

	out.observer.ObserveAnthropic(body)

	if resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices {
		var raw json.RawMessage
		if err := json.Unmarshal(body, &raw); err != nil {
			return out, errors.New("invalid Node Ingress response")
		}
	}

	isMessage := jGetBytes(body, "type").String() == "message"
	reason := jGetBytes(body, "stop_reason").String()
	out.stopReason = reason
	out.turnTerminal = isMessage && EndsTurn(reason)
	out.toolWait = isMessage && reason == "tool_use"
	out.compactionSettledParent = strings.EqualFold(strings.TrimSpace(resp.Header.Get(CompactionSettledParentHeader)), "true")

	rawUsage := parseBodyUsage(body)
	out.rawUsage = rawUsage
	if billable := parseBillableUsageHeader(account, resp.Header); billable != nil {
		out.usage = *billable
		out.hasBillableUsage = true
		if billable.HasObservedTokens() {
			out.billingSource = BillingSourceAGWBillable
			out.zeroBillable = false
		} else {
			out.billingSource = BillingSourceZeroBillable
			out.zeroBillable = true
		}
	} else {
		parsed := rawUsage
		normalizeBillableUsage(account, &parsed)
		out.usage = parsed
		out.hasBillableUsage = true
		out.billingSource = BillingSourceSSEFallback
		out.zeroBillable = !parsed.HasObservedTokens()
	}

	if req.Hooks.OnResponsePayload != nil && resp.StatusCode == http.StatusOK {
		uCopy := out.usage
		req.Hooks.OnResponsePayload(resp.StatusCode, body, &uCopy)
	}

	if preDisconnected || clientCanceled() {
		out.clientDisconnect = true
		return out, nil
	}

	if req.Response != nil {
		writePassthroughHeaders(req.Response.Header(), resp.Header, req.Hooks.FilterResponseHeaders)
		StripOutboundAGWHeaders(req.Response.Header())
		ApplyClientRequestID(req.Response.Header(), resp.Header)
		contentType := strings.TrimSpace(resp.Header.Get("Content-Type"))
		if contentType == "" {
			contentType = "application/json"
		}
		req.Response.Header().Set("Content-Type", contentType)
		req.Response.WriteHeader(resp.StatusCode)
		n, wErr := req.Response.Write(body)
		if n > 0 {
			out.toolUseDeliveredToClient = true
		}
		if wErr != nil {
			out.clientDisconnect = true
		}
		out.wroteToClient = true
	}
	return out, nil
}

func (g *Gateway) relayStreamingResponse(
	ctx context.Context,
	req SegmentRequest,
	account *CellAccount,
	resp *http.Response,
	startTime time.Time,
	clientCanceled func() bool,
) (segmentSinkOutcome, error) {
	var out segmentSinkOutcome
	if req.Hooks.OnUpdateSessionWindow != nil {
		req.Hooks.OnUpdateSessionWindow(ctx, account.ID, resp.Header)
	}

	preDisconnected := clientCanceled()
	w := req.Response
	var flusher http.Flusher
	if w != nil {
		flusher, _ = w.(http.Flusher)
	}
	if flusher == nil && !preDisconnected {
		return out, errors.New("streaming not supported")
	}

	if !preDisconnected && w != nil {
		writePassthroughHeaders(w.Header(), resp.Header, req.Hooks.FilterResponseHeaders)
		StripOutboundAGWHeaders(w.Header())
		ApplyClientRequestID(w.Header(), resp.Header)
		contentType := strings.TrimSpace(resp.Header.Get("Content-Type"))
		if contentType == "" {
			contentType = "text/event-stream"
		}
		w.Header().Set("Content-Type", contentType)
		if w.Header().Get("Cache-Control") == "" {
			w.Header().Set("Cache-Control", "no-cache")
		}
		if req.ProtoMajor >= 2 {
			w.Header().Del("Connection")
		} else if w.Header().Get("Connection") == "" {
			w.Header().Set("Connection", "keep-alive")
		}
		w.Header().Set("X-Accel-Buffering", "no")
		w.WriteHeader(resp.StatusCode)
		out.wroteToClient = true
	}

	var accUsage rawUsageAccumulator
	var agwBillable *BillingUsage
	skipBlankAfterAGWComment := false
	clientDisconnected := preDisconnected
	sawTerminalEvent := false
	inSSEErrorEvent := false
	cellReason := ""

	maxLineSize := defaultMaxLineSize
	if g.cfg != nil && g.cfg.Gateway.MaxLineSize > 0 {
		maxLineSize = g.cfg.Gateway.MaxLineSize
	}
	scanBuf, _ := sseScannerBufPool.Get().(*sseScannerBuf64K)
	if scanBuf == nil {
		scanBuf = new(sseScannerBuf64K)
	}
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(scanBuf[:0], maxLineSize)
	scanner.Split(newBoundedSSESplit(g.cfg, maxLineSize))

	type scanEvent struct {
		line string
		err  error
	}
	events := make(chan scanEvent, 16)
	done := make(chan struct{})
	queueBudget := newSSEQueueBudget(g.cfg)
	sendEvent := func(ev scanEvent) bool {
		if !queueBudget.acquire(len(ev.line), done) {
			return false
		}
		select {
		case events <- ev:
			return true
		case <-done:
			queueBudget.release(len(ev.line))
			return false
		}
	}

	var lastReadAt int64
	atomic.StoreInt64(&lastReadAt, time.Now().UnixNano())
	go func(buf *sseScannerBuf64K) {
		defer sseScannerBufPool.Put(buf)
		defer close(events)
		for scanner.Scan() {
			atomic.StoreInt64(&lastReadAt, time.Now().UnixNano())
			if !sendEvent(scanEvent{line: scanner.Text()}) {
				return
			}
		}
		if err := scanner.Err(); err != nil {
			_ = sendEvent(scanEvent{err: err})
		}
	}(scanBuf)
	defer close(done)

	streamInterval := time.Duration(0)
	if g.cfg != nil && g.cfg.Gateway.StreamDataIntervalTimeout > 0 {
		streamInterval = time.Duration(g.cfg.Gateway.StreamDataIntervalTimeout) * time.Second
	}
	var intervalTicker *time.Ticker
	var intervalCh <-chan time.Time
	if streamInterval > 0 {
		intervalTicker = time.NewTicker(streamInterval)
		defer intervalTicker.Stop()
		intervalCh = intervalTicker.C
	}

	keepaliveInterval := time.Duration(0)
	if g.cfg != nil && g.cfg.Gateway.StreamKeepaliveInterval > 0 {
		keepaliveInterval = time.Duration(g.cfg.Gateway.StreamKeepaliveInterval) * time.Second
	}
	var keepaliveTimer *time.Timer
	var keepaliveCh <-chan time.Time
	if keepaliveInterval > 0 {
		keepaliveTimer = time.NewTimer(keepaliveInterval)
		defer keepaliveTimer.Stop()
		keepaliveCh = keepaliveTimer.C
	}
	lastDataAt := time.Now()
	resetKeepaliveTimer := func() {
		if keepaliveTimer == nil {
			return
		}
		if !keepaliveTimer.Stop() {
			select {
			case <-keepaliveTimer.C:
			default:
			}
		}
		keepaliveTimer.Reset(keepaliveInterval)
	}

	inPartialEvent := false
	inToolUseBlockStartEvent := false
	userAgent := ""
	if req.Header != nil {
		userAgent = req.Header.Get("User-Agent")
	}
	useNoopDeltaKeepalive := shouldUseNoopDeltaKeepalive(userAgent)
	noopBlockIndex := -1
	noopDeltaType := ""

	finalizeOutcome := func() {
		out.clientDisconnect = clientDisconnected
		out.rawUsage = accUsage.BillingUsage
		if out.firstTokenMs != nil && *out.firstTokenMs >= 0 {
			out.rawUsage.FirstTokenMs = *out.firstTokenMs
		}
		out.stopReason = cellReason
		if agwBillable != nil {
			out.usage = *agwBillable
			out.hasBillableUsage = true
			if agwBillable.HasObservedTokens() {
				out.billingSource = BillingSourceAGWBillable
				out.zeroBillable = false
			} else {
				out.billingSource = BillingSourceZeroBillable
				out.zeroBillable = true
			}
			return
		}
		u := accUsage.BillingUsage
		normalizeBillableUsage(account, &u)
		out.usage = u
		out.hasBillableUsage = u.HasObservedTokens()
		out.billingSource = BillingSourceSSEFallback
		out.zeroBillable = !u.HasObservedTokens()
	}

	for {
		select {
		case ev, ok := <-events:
			if ok {
				queueBudget.release(len(ev.line))
			}
			if !ok {
				if !clientDisconnected && !clientCanceled() && flusher != nil {
					flusher.Flush()
				} else if clientCanceled() {
					clientDisconnected = true
				}
				finalizeOutcome()
				if !sawTerminalEvent {
					if clientDisconnected && streamInterval > 0 {
						lastRead := time.Unix(0, atomic.LoadInt64(&lastReadAt))
						if time.Since(lastRead) >= streamInterval {
							return out, fmt.Errorf("stream usage incomplete after timeout")
						}
					}
					return out, fmt.Errorf("stream usage incomplete: missing terminal event")
				}
				if !out.streamErrorWritten {
					out.hasBillableUsage = true
				}
				return out, nil
			}
			if ev.err != nil {
				if clientCanceled() {
					clientDisconnected = true
				}
				if sawTerminalEvent {
					finalizeOutcome()
					if !out.streamErrorWritten {
						out.hasBillableUsage = true
					}
					return out, nil
				}
				if clientDisconnected {
					finalizeOutcome()
					return out, fmt.Errorf("stream usage incomplete after disconnect: %w", ev.err)
				}
				if errors.Is(ev.err, context.Canceled) || errors.Is(ev.err, context.DeadlineExceeded) {
					clientDisconnected = true
					finalizeOutcome()
					return out, fmt.Errorf("stream usage incomplete: %w", ev.err)
				}
				finalizeOutcome()
				if errors.Is(ev.err, bufio.ErrTooLong) {
					return out, ev.err
				}
				return out, fmt.Errorf("stream read error: %w", ev.err)
			}

			line := ev.line
			if after, hasPrefix := strings.CutPrefix(line, billableUsageSSEPrefix); hasPrefix {
				if parsed := normalizeBillableUsage(account, ParseBillableUsage(after)); parsed != nil {
					agwBillable = parsed
				}
				skipBlankAfterAGWComment = !inPartialEvent
				continue
			}
			if after, hasPrefix := strings.CutPrefix(line, turnTerminalSSEPrefix); hasPrefix {
				val := strings.TrimSpace(after)
				out.agwTurnTerminal = val == TurnTerminalValueTrue || val == TurnTerminalValueStateCommitted
				skipBlankAfterAGWComment = !inPartialEvent
				continue
			}
			if line == turnTerminalSSEBare {
				out.agwTurnTerminal = false
				skipBlankAfterAGWComment = !inPartialEvent
				continue
			}
			if after, hasPrefix := strings.CutPrefix(line, compactionSettledParentSSEPrefix); hasPrefix {
				out.compactionSettledParent = strings.EqualFold(strings.TrimSpace(after), "true")
				skipBlankAfterAGWComment = !inPartialEvent
				continue
			}
			if line == compactionSettledParentSSEBare {
				out.compactionSettledParent = false
				skipBlankAfterAGWComment = !inPartialEvent
				continue
			}
			if after, hasPrefix := strings.CutPrefix(line, runCancelTokenSSEPrefix); hasPrefix {
				out.runCancelToken = strings.TrimSpace(after)
				skipBlankAfterAGWComment = !inPartialEvent
				continue
			}
			if line == runCancelTokenSSEBare {
				out.runCancelToken = ""
				skipBlankAfterAGWComment = !inPartialEvent
				continue
			}
			if strings.HasPrefix(line, ": agw-") {
				skipBlankAfterAGWComment = !inPartialEvent
				continue
			}
			if skipBlankAfterAGWComment && line == "" {
				skipBlankAfterAGWComment = false
				continue
			}
			skipBlankAfterAGWComment = false

			if data, isData := extractSSEDataLine(line); isData {
				trimmed := strings.TrimSpace(data)
				out.observer.ObserveAnthropic([]byte(trimmed))
				if inSSEErrorEvent && !json.Valid([]byte(trimmed)) {
					out.streamErrorWritten = true
					line = "data: " + string(MarshalAnthropicErrorJSON("api_error", "Service temporarily unavailable"))
				}
				switch jGet(trimmed, "type").String() {
				case "content_block_start":
					if jGet(trimmed, "content_block.type").String() == "tool_use" {
						inToolUseBlockStartEvent = true
					}
				case "message_start":
					if strings.EqualFold(strings.TrimSpace(jGet(trimmed, "message.stop_reason").String()), "refusal") && req.Hooks.OnResponsePayload != nil {
						uCopy := accUsage.BillingUsage
						if agwBillable != nil {
							uCopy = *agwBillable
						}
						req.Hooks.OnResponsePayload(http.StatusOK, []byte(trimmed), &uCopy)
					}
				case "message_delta":
					if v := jGet(trimmed, "delta.stop_reason"); v.Exists() {
						cellReason = v.String()
						out.turnTerminal = false
						if strings.EqualFold(strings.TrimSpace(cellReason), "refusal") && req.Hooks.OnResponsePayload != nil {
							uCopy := accUsage.BillingUsage
							if agwBillable != nil {
								uCopy = *agwBillable
							}
							req.Hooks.OnResponsePayload(http.StatusOK, []byte(trimmed), &uCopy)
						}
					}
				case "message_stop":
					out.turnTerminal = EndsTurn(cellReason)
					out.toolWait = cellReason == "tool_use"
				case "error":
					if !json.Valid([]byte(trimmed)) {
						out.streamErrorWritten = true
						line = "data: " + string(MarshalAnthropicErrorJSON("api_error", "Service temporarily unavailable"))
						break
					}
					out.streamErrorWritten = true
					if IsModelNotFoundBody([]byte(trimmed)) {
						out.streamModelNotFound = true
					}
					if req.Hooks.OnResponsePayload != nil {
						uCopy := accUsage.BillingUsage
						if agwBillable != nil {
							uCopy = *agwBillable
						}
						req.Hooks.OnResponsePayload(http.StatusOK, []byte(trimmed), &uCopy)
					}
					mappedStatus, errType, errMsg, sanitizedBody := sanitizeStreamErrorFrame(trimmed)
					line = "data: " + string(sanitizedBody)
					if req.Hooks.OnStreamError != nil {
						req.Hooks.OnStreamError(errType, errMsg, mappedStatus)
					}
				}
				if useNoopDeltaKeepalive {
					switch jGet(trimmed, "type").String() {
					case "content_block_start":
						if idxRes := jGet(trimmed, "index"); idxRes.Exists() {
							noopBlockIndex = -1
							noopDeltaType = ""
							blockType := jGet(trimmed, "content_block.type").String()
							if dt := keepaliveDeltaTypeForBlock(blockType); dt != "" {
								noopBlockIndex = int(idxRes.Int())
								noopDeltaType = dt
							}
						}
					case "content_block_delta":
						if idxRes := jGet(trimmed, "index"); idxRes.Exists() {
							dt := jGet(trimmed, "delta.type").String()
							if keepaliveFieldForDeltaType(dt) != "" {
								noopBlockIndex = int(idxRes.Int())
								noopDeltaType = dt
							}
						}
					case "content_block_stop":
						if idxRes := jGet(trimmed, "index"); idxRes.Exists() && int(idxRes.Int()) == noopBlockIndex {
							noopBlockIndex = -1
							noopDeltaType = ""
						}
					case "message_stop", "error":
						noopBlockIndex = -1
						noopDeltaType = ""
					}
				}
				if isStreamEventTerminal("", trimmed) {
					sawTerminalEvent = true
				}
				if out.firstTokenMs == nil && IsAnthropicSSEFirstTokenEvent(trimmed) {
					ms := int(time.Since(startTime).Milliseconds())
					out.firstTokenMs = &ms
				}
				parseSSEDataUsage(data, &accUsage)
			} else {
				trimmed := strings.TrimSpace(line)
				if strings.HasPrefix(trimmed, "event:") {
					evName := strings.TrimSpace(strings.TrimPrefix(trimmed, "event:"))
					if strings.EqualFold(evName, "error") {
						out.streamErrorWritten = true
						inSSEErrorEvent = true
					} else {
						inSSEErrorEvent = false
					}
					if isStreamEventTerminal(evName, "") {
						sawTerminalEvent = true
					}
				} else if trimmed == "" {
					inSSEErrorEvent = false
				}
			}

			if !clientDisconnected && clientCanceled() {
				clientDisconnected = true
			}
			if !clientDisconnected && w != nil {
				n, err := io.WriteString(w, line)
				if inToolUseBlockStartEvent && n > 0 {
					out.toolUseDeliveredToClient = true
				}
				if err != nil {
					clientDisconnected = true
				} else if _, err := io.WriteString(w, "\n"); err != nil {
					clientDisconnected = true
				} else if line == "" {
					flusher.Flush()
					lastDataAt = time.Now()
					resetKeepaliveTimer()
					inPartialEvent = false
					inToolUseBlockStartEvent = false
				} else {
					inPartialEvent = true
				}
			} else if line == "" {
				inToolUseBlockStartEvent = false
			}

		case <-intervalCh:
			lastRead := time.Unix(0, atomic.LoadInt64(&lastReadAt))
			if time.Since(lastRead) < streamInterval {
				continue
			}
			if clientDisconnected || clientCanceled() {
				clientDisconnected = true
				finalizeOutcome()
				return out, fmt.Errorf("stream usage incomplete after timeout")
			}
			if req.Hooks.OnStreamTimeout != nil {
				req.Hooks.OnStreamTimeout(ctx, account.ID, req.Model)
			}
			finalizeOutcome()
			return out, fmt.Errorf("stream data interval timeout")

		case <-keepaliveCh:
			if !clientDisconnected && clientCanceled() {
				clientDisconnected = true
			}
			if clientDisconnected || w == nil {
				continue
			}
			if inPartialEvent || time.Since(lastDataAt) < keepaliveInterval {
				resetKeepaliveTimer()
				continue
			}
			keepaliveBlock := "event: ping\ndata: {\"type\": \"ping\"}\n\n"
			if useNoopDeltaKeepalive && noopBlockIndex >= 0 {
				if block, ok := buildNoopDeltaKeepalive(noopBlockIndex, noopDeltaType); ok {
					keepaliveBlock = block
				}
			}
			if _, err := fmt.Fprint(w, keepaliveBlock); err != nil {
				clientDisconnected = true
				continue
			}
			flusher.Flush()
			lastDataAt = time.Now()
			resetKeepaliveTimer()
		}
	}
}
