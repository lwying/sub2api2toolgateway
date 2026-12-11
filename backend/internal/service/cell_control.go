package service

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

const (
	CellRefreshUsage  = "refresh-usage"
	CellResetCredits  = "reset-credits"
	CellRedeemCredit  = "reset-credits/redeem"
	CellClearUpstream = "clear-upstream-state"
)

var cellControlCGNATPrefix = netip.MustParsePrefix("100.64.0.0/10")

var cellControlClient = &http.Client{
	Timeout:   35 * time.Second,
	Transport: &http.Transport{},
	CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

func parseCellControlOrigin(raw string) (*url.URL, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" ||
		(u.Scheme != "http" && u.Scheme != "https") || (u.EscapedPath() != "" && u.EscapedPath() != "/") {
		return nil, errors.New("invalid Cell control origin")
	}
	if u.Scheme == "http" && !cellControlHTTPHostAllowed(u.Hostname()) {
		return nil, errors.New("cell control requires HTTPS or a private HTTP origin")
	}
	u.Path = ""
	u.RawPath = ""
	return u, nil
}

func cellControlHTTPHostAllowed(host string) bool {
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip.Zone() == "" && (ip.IsLoopback() || ip.IsPrivate() || cellControlCGNATPrefix.Contains(ip.Unmap()))
	}
	if _, err := strconv.ParseUint(host, 0, 32); err == nil {
		return false
	}
	return !strings.ContainsAny(host, ".:%[]")
}

func (a *Account) hasCellControl() bool {
	return a.IsToolGateway() && a.GetCredential("control_base_url") != "" && a.GetCredential("node_control_token") != ""
}

func callCellControl(ctx context.Context, repo AccountRepository, a *Account, action, idempotencyKey string, force bool) (map[string]any, error) {
	method := http.MethodPost
	var payload io.Reader
	switch action {
	case CellResetCredits:
		method = http.MethodGet
	case CellRedeemCredit:
		if strings.TrimSpace(idempotencyKey) == "" {
			return nil, ErrIdempotencyKeyRequired
		}
	case CellRefreshUsage:
		if force {
			payload = strings.NewReader(`{"force":true}`)
		}
	case CellClearUpstream:
	default:
		return nil, errors.New("unsupported Cell control action")
	}
	origin, err := parseCellControlOrigin(a.GetCredential("control_base_url"))
	if err != nil || !a.hasCellControl() {
		return nil, infraerrors.New(503, "CELL_CONTROL_UNAVAILABLE", "Cell control is unavailable")
	}
	id, err := validateToolGatewaySyncIdentifier("cell_id", a.GetExtraString("cell_id"))
	if err != nil || id == "." || id == ".." {
		return nil, infraerrors.New(503, "CELL_CONTROL_UNAVAILABLE", "Cell control is unavailable")
	}
	endpoint := origin.String() + "/api/v1/node-control/cells/" + url.PathEscape(id) + "/" + action
	req, err := http.NewRequestWithContext(ctx, method, endpoint, payload)
	if err != nil {
		return nil, infraerrors.New(503, "CELL_CONTROL_UNAVAILABLE", "Cell control is unavailable")
	}
	req.Header.Set("Authorization", "Bearer "+a.GetCredential("node_control_token"))
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if action == CellRedeemCredit {
		req.Header.Set("Idempotency-Key", idempotencyKey)
	}
	resp, err := cellControlClient.Do(req)
	if err != nil {
		return nil, infraerrors.New(502, "CELL_CONTROL_FAILED", "Cell control request failed")
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		status := resp.StatusCode
		if status < 400 || status == 401 || status == 403 {
			status = 502
		}
		return nil, infraerrors.New(status, "CELL_CONTROL_FAILED", "Cell control request failed")
	}
	var raw map[string]any
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&raw); err != nil &&
		(!errors.Is(err, io.EOF) || resp.StatusCode != http.StatusNoContent || action != CellClearUpstream) {
		return nil, infraerrors.New(502, "CELL_CONTROL_FAILED", "Invalid Cell control response")
	}
	if data, ok := raw["data"].(map[string]any); ok {
		raw = data
	}
	patch := make(map[string]any)
	for _, key := range []string{"upstream_health", "quota_snapshot", "reset_credits"} {
		if value, ok := raw[key].(map[string]any); ok {
			patch[key] = CellPublicSnapshot(key, value)
		}
	}
	result := patch
	switch action {
	case CellResetCredits:
		credits, ok := patch["reset_credits"].(map[string]any)
		if !ok {
			credits = CellPublicSnapshot("reset_credits", raw)
			patch["reset_credits"] = credits
		}
		switch credits["state"] {
		case "not_applicable", "unsupported", "unknown", "confirmed_zero", "held_not_redeemable", "redeemable":
		default:
			return nil, infraerrors.New(502, "CELL_CONTROL_FAILED", "Invalid Cell reset credits state")
		}
		result = credits
	case CellRedeemCredit:
		result = cellScalarFields(raw, []string{"status", "outcome", "state", "operation_id", "message", "reason", "retryable", "replayed"})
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
			patch["reset_credits"] = CellPublicSnapshot("reset_credits", credits)
		}
		if credits, ok := patch["reset_credits"].(map[string]any); ok {
			result["reset_credits"] = credits
		}
		if raw["replayed"] == true {
			delete(patch, "reset_credits")
		}
	case CellClearUpstream:
		patch["route_auth_failed"] = false
		patch["route_auth_failed_at"] = nil
		if _, ok := patch["upstream_health"]; !ok {
			patch["upstream_health"] = nil
		}
	}
	if len(patch) > 0 {
		projector, ok := repo.(CellProjectionRepository)
		if !ok {
			return nil, infraerrors.New(503, "CELL_CONTROL_UNAVAILABLE", "Cell projection is unavailable")
		}
		operationID := resp.Header.Get("X-Nodeadm-Audit-ID")
		if operationID == "" {
			operationID = resp.Header.Get("X-AGW-Operation-Id")
		}
		if operationID == "" {
			operationID, _ = raw["operation_id"].(string)
		}
		// An acknowledged operator action should still be recorded on disconnect.
		persist, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		if err := projector.UpdateCellProjection(persist, a, patch, "admin", operationID); err != nil {
			if action != CellRedeemCredit {
				return nil, err
			}
			// The confirmed redemption and its key belong to nodeadm. A
			// local persistence error cannot turn it into a fresh attempt.
			slog.Warn("cell_redemption_projection_failed", "account_id", a.ID)
		}
	}
	return result, nil
}

func (s *adminServiceImpl) ControlCell(ctx context.Context, id int64, action, key string) (any, bool, error) {
	a, err := s.accountRepo.GetByID(ctx, id)
	if err != nil {
		return nil, false, err
	}
	if !a.IsToolGateway() {
		return nil, false, nil
	}
	if action == CellClearUpstream {
		if err := scopedAccountAccess(ctx, s.accountRepo, a, "accounts.recover", false); err != nil {
			return nil, true, err
		}
	}
	if !a.hasCellControl() {
		switch action {
		case CellResetCredits:
			state := "not_applicable"
			if a.GetExtraString("auth_mode") == "login" {
				state = "unsupported"
			}
			if cached := a.CellPublicSnapshot("reset_credits"); cached != nil {
				return cached, true, nil
			}
			return map[string]any{"state": state, "held_count": 0, "available_count": 0, "credits": []any{}}, true, nil
		case CellClearUpstream:
			if repo, ok := s.accountRepo.(CellProjectionRepository); ok {
				err = repo.UpdateCellProjection(ctx, a, map[string]any{"route_auth_failed": false, "route_auth_failed_at": nil}, "admin", "")
			}
			return nil, true, err
		}
	}
	result, err := callCellControl(ctx, s.accountRepo, a, action, key, false)
	return result, true, err
}
