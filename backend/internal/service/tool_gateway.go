package service

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
)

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
	key := a.GetCredential("api_key")
	if encrypted := a.GetCredential("cell_key_ciphertext"); encrypted != "" {
		cipher, err := cellKeyCipher(s.cfg)
		if err != nil {
			return nil, err
		}
		key, err = cipher.Decrypt(encrypted)
		id, _ := a.Extra["cell_id"].(string)
		if err != nil || key == "" || cellDigest(a.GetCredential("base_url"), id, key) != cellTarget(a) {
			return nil, errors.New("Cell credential binding unavailable")
		}
	}
	u.Path = path
	u.RawQuery = c.Request.URL.RawQuery
	u.ForceQuery = c.Request.URL.ForceQuery
	ctx = WithHTTPUpstreamProfile(ctx, HTTPUpstreamProfileToolGateway)
	req, err := http.NewRequestWithContext(WithHTTPUpstreamRedirectsDisabled(ctx), http.MethodPost, u.String(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	for _, h := range []string{"Content-Type", "Accept", "X-Claude-Code-Session-Id", "X-Claude-Code-Agent-Id", "X-AGW-Branch", "Anthropic-Version", "Anthropic-Beta"} {
		for _, v := range c.Request.Header.Values(h) {
			req.Header.Add(h, v)
		}
	}
	req.Header.Set("X-Api-Key", key)
	if a.ProxyFallbackOriginID != nil && a.ProxyID == nil {
		return nil, errors.New("Cell proxy unavailable; direct fallback disabled")
	}
	proxy := ""
	if a.ProxyID != nil {
		if a.Proxy == nil {
			return nil, errors.New("configured Cell proxy unavailable")
		}
		proxy = a.Proxy.URL()
		if proxy == "" {
			return nil, errors.New("empty Cell proxy")
		}
	}
	if r != nil {
		r.sent.Store(true)
	}
	resp, err := s.httpUpstream.Do(req, proxy, a.ID, a.Concurrency)
	if err != nil {
		if resp != nil && resp.Body != nil {
			resp.Body.Close()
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
		return nil, errors.New(reason)
	}
	if id := resp.Header.Get("X-AGW-Operation-Id"); id != "" {
		c.Header("X-AGW-Operation-Id", id)
	}
	return resp, nil
}

// CanStartMessagesWaitStream is queried only on the first pre-selection heartbeat.
// A Cell may return a protocol status and operation ID; committing 200 before
// selection makes it impossible to relay either. Ordinary groups keep their ping.
func (s *GatewayService) CanStartMessagesWaitStream(ctx context.Context, key *APIKey, model, session string) bool {
	if s.cellPins != nil && key.GroupID != nil {
		dedicated, err := s.HasCellGroup(ctx, key.GroupID, session)
		return err == nil && !dedicated
	}
	platform, forced, err := s.resolvePlatform(ctx, key.GroupID, key.Group, model)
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

func (s *GatewayService) writeCellJSON(ctx context.Context, c *gin.Context, a *Account, resp *http.Response) error {
	body, err := ReadUpstreamResponseBody(resp.Body, s.cfg, c, anthropicTooLargeError)
	if err != nil {
		return err
	}
	if resp.StatusCode == http.StatusUnauthorized && s.rateLimitService != nil {
		s.rateLimitService.HandleUpstreamError(ctx, a, resp.StatusCode, resp.Header, nil)
	}
	c.Data(resp.StatusCode, "application/json", body)
	return nil
}

func (s *GatewayService) forwardCellMessages(ctx context.Context, c *gin.Context, a *Account, p *ParsedRequest, start time.Time) (*ForwardResult, error) {
	if err := s.validateCellDispatch(p, a, c.Request.Header, false); err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"type": "error", "error": gin.H{"type": "api_error", "message": ErrCellUnavailable.Error()}})
		return nil, ErrCellResponseWritten
	}
	resp, err := s.requestCell(ctx, c, a, p.Body.Bytes(), "/v1/messages", p.CellRoute)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		// Only a definite request refusal can discard a fresh reservation. A 409
		// means the Cell itself reports busy; never infer that run is finished.
		if resp.StatusCode == 400 || resp.StatusCode == 401 || resp.StatusCode == 403 || (resp.StatusCode == 409 && p.CellRoute != nil && !p.CellRoute.post.New) {
			_ = s.finishCellPost(ctx, p.CellRoute, true)
		}
		if err := s.writeCellJSON(ctx, c, a, resp); err != nil {
			return nil, err
		}
		return nil, ErrCellResponseWritten
	}
	if err := s.acceptCellPost(ctx, p.CellRoute); err != nil {
		return nil, ErrCellUnavailable
	}
	if p.OnUpstreamAccepted != nil {
		p.OnUpstreamAccepted()
	}
	result, err := s.finishAnthropicPassthrough(ctx, c, a, anthropicPassthroughForwardInput{RequestStream: p.Stream, RequestModel: p.Model, OriginalModel: p.Model, StartTime: start}, resp)
	if err == nil && p.CellRoute != nil && c.GetBool(cellToolWaitKey) {
		mark, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		if e := s.cellPins.ToolWait(mark, p.CellRoute.post); e != nil {
			slog.Warn("cell_tool_wait_hold_failed", "account_id", a.ID)
		}
	}
	if err == nil && c.GetBool(cellTerminalKey) {
		if releaseErr := s.finishCellPost(ctx, p.CellRoute, false); releaseErr != nil {
			slog.Warn("cell_terminal_hold_release_failed", "account_id", a.ID)
		}
	}
	return result, err
}

const cellToolWaitKey = "tool_gateway_tool_wait_observed"
const cellTerminalKey = "tool_gateway_terminal_observed"

func cellEndsTurn(reason string) bool {
	switch reason {
	case "end_turn", "max_tokens", "stop_sequence", "refusal", "model_context_window_exceeded":
		return true
	}
	return false
}
