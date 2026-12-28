package cellgateway

import (
	"context"
	"net/http"
	"strings"
	"unicode"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

// CellRecoverRequest describes a remote Cell recover call.
type CellRecoverRequest struct {
	ExpectedGeneration int64 `json:"expected_generation,omitempty"`
	ResetBreaker       bool  `json:"reset_breaker,omitempty"`
}

// CellResetLedgerRequest describes a remote Cell reset-ledger call.
type CellResetLedgerRequest struct {
	Force              bool  `json:"force,omitempty"`
	ExpectedGeneration int64 `json:"expected_generation,omitempty"`
}

var sensitiveControlKeys = map[string]bool{
	"node_control_token": true,
	"api_key":            true,
	"admin_api_key":      true,
	"password":           true,
	"secret":             true,
	"email":              true,
	"access_token":       true,
	"refresh_token":      true,
}

func sanitizeControlValue(v any, key string) any {
	switch x := v.(type) {
	case map[string]any:
		return SanitizeControlPayload(x)
	case []any:
		out := make([]any, len(x))
		for i, elem := range x {
			out[i] = sanitizeControlValue(elem, key)
		}
		return out
	case string:
		lowKey := strings.ToLower(key)
		if strings.Contains(lowKey, "error") || strings.Contains(lowKey, "reason") || strings.Contains(lowKey, "latch") {
			return SanitizeTelemetryString(x)
		}
		return x
	default:
		return v
	}
}

// SanitizeControlPayload recursively removes sensitive secret/PII keys and
// strips control characters / truncates error, reason, and latch strings to 256 runes.
func SanitizeControlPayload(raw map[string]any) map[string]any {
	if raw == nil {
		return nil
	}
	out := make(map[string]any, len(raw))
	for k, v := range raw {
		if sensitiveControlKeys[strings.ToLower(k)] {
			continue
		}
		out[k] = sanitizeControlValue(v, k)
	}
	return out
}

func validStrictStopToken(raw string) bool {
	if raw == "" || strings.TrimSpace(raw) != raw || strings.Contains(raw, "*") {
		return false
	}
	return !strings.ContainsFunc(raw, unicode.IsControl)
}

// ValidateCellStopRunPayload strictly enforces the non-empty 7-tuple plus
// operation_id with zero wildcard characters before dialing Node Admin.
func ValidateCellStopRunPayload(body map[string]any) error {
	if body == nil {
		return infraerrors.BadRequest("INVALID_STOP_REQUEST", "stop-run payload is required")
	}
	scope, ok := body["scope"].(map[string]any)
	if !ok {
		return infraerrors.BadRequest("INVALID_STOP_REQUEST", "stop-run scope is required")
	}
	for _, field := range []string{"tenant", "runtime", "session"} {
		val, _ := scope[field].(string)
		if !validStrictStopToken(val) {
			return infraerrors.BadRequest("INVALID_STOP_REQUEST", "invalid stop-run scope field: "+field)
		}
	}
	for _, opt := range []string{"agent", "branch"} {
		if val, exists := scope[opt]; exists {
			s, _ := val.(string)
			if s != "" && !validStrictStopToken(s) {
				return infraerrors.BadRequest("INVALID_STOP_REQUEST", "invalid stop-run scope field: "+opt)
			}
		}
	}
	for _, field := range []string{"owner", "incarnation", "run", "generation", "operation_id"} {
		val, _ := body[field].(string)
		if !validStrictStopToken(val) {
			return infraerrors.BadRequest("INVALID_STOP_REQUEST", "invalid stop-run field: "+field)
		}
	}
	var fence int64
	switch f := body["fence"].(type) {
	case float64:
		fence = int64(f)
	case int64:
		fence = f
	case int:
		fence = int64(f)
	}
	if fence <= 0 {
		return infraerrors.BadRequest("INVALID_STOP_REQUEST", "stop-run fence must be > 0")
	}
	return nil
}

func buildSnapshotHealthFallback(acc *CellAccount) map[string]any {
	out := map[string]any{
		"source":               "snapshot_fallback",
		"cell_id":              acc.ExtraString("cell_id"),
		"observed_at":          acc.ExtraString("observed_at"),
		"node_reason":          acc.ExtraString("node_reason"),
		"readiness_latch":      acc.ExtraString("readiness_latch"),
		"auto_heal_state":      acc.ExtraString("auto_heal_state"),
		"last_auto_heal_at":    acc.ExtraString("last_auto_heal_at"),
		"last_auto_heal_error": SanitizeTelemetryString(acc.ExtraString("last_auto_heal_error")),
	}
	for _, key := range []string{
		"all_roles_running", "needs_recover", "runs_unknown",
		"unreconciled_count", "safe_reconcilable_count",
		"active_run_count", "max_approval_wait_ms", "auto_heal_attempts",
	} {
		if v, exists := acc.Extra[key]; exists {
			out[key] = v
		}
	}
	return out
}

type controlCorrelationCtxKey struct{}

// WithControlCorrelationID attaches an inbound request correlation ID to ctx
// for forwarding as X-Request-ID on outbound Node Admin reverse-control calls.
func WithControlCorrelationID(ctx context.Context, corrID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	trimmed := SanitizeTelemetryString(corrID)
	if trimmed == "" {
		return ctx
	}
	return context.WithValue(ctx, controlCorrelationCtxKey{}, trimmed)
}

// ControlCorrelationID returns the sanitized correlation ID attached to ctx, or "".
func ControlCorrelationID(ctx context.Context) string {
	return controlCorrelationFromContext(ctx)
}

func controlCorrelationFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := ctx.Value(controlCorrelationCtxKey{}).(string)
	return v
}

func (g *Gateway) callFleetAction(
	ctx context.Context,
	acc *CellAccount,
	action ControlAction,
	body map[string]any,
	idemKey string,
	corrID string,
) (map[string]any, error) {
	if g.transport == nil {
		return nil, infraerrors.New(http.StatusServiceUnavailable, "CELL_CONTROL_UNAVAILABLE", "Cell control is unavailable")
	}
	if !acc.HasControl() {
		return nil, infraerrors.New(http.StatusNotImplemented, "CELL_CONTROL_UNSUPPORTED", "node control is not configured")
	}
	if corrID == "" {
		corrID = controlCorrelationFromContext(ctx)
	}
	resp, err := g.transport.CallControl(ctx, ControlCallRequest{
		ControlBaseURL:   acc.Credential("control_base_url"),
		NodeControlToken: acc.Credential("node_control_token"),
		CellID:           acc.ExtraString("cell_id"),
		Action:           action,
		IdempotencyKey:   IdempotencyKey(strings.TrimSpace(idemKey)),
		Body:             body,
		CorrelationID:    corrID,
	})
	if err != nil {
		return nil, err
	}
	return SanitizeControlPayload(resp.Payload), nil
}

// GetCellHealthDetail queries live Node Admin health-detail and gracefully
// falls back to the latest persisted S3-07 snapshot when unreachable.
func (g *Gateway) GetCellHealthDetail(ctx context.Context, accountID int64) (map[string]any, bool, error) {
	acc, ok, err := g.loadToolGatewayAccount(ctx, accountID)
	if err != nil || !ok {
		return nil, false, err
	}
	if !acc.HasControl() {
		return buildSnapshotHealthFallback(acc), true, nil
	}
	payload, err := g.callFleetAction(ctx, acc, ControlActionHealthDetail, nil, "", "")
	if err != nil {
		return buildSnapshotHealthFallback(acc), true, nil
	}
	payload["source"] = "live"
	return payload, true, nil
}

// ReconcileCellHistory triggers safe historical reconciliation on Node Admin.
func (g *Gateway) ReconcileCellHistory(ctx context.Context, accountID int64, idemKey string) (map[string]any, bool, error) {
	acc, ok, err := g.loadToolGatewayAccount(ctx, accountID)
	if err != nil || !ok {
		return nil, false, err
	}
	res, err := g.callFleetAction(ctx, acc, ControlActionReconcileHistory, map[string]any{}, idemKey, "")
	return res, true, err
}

// RecoverCell triggers compliant container/latch recovery on Node Admin using the heavy timeout.
func (g *Gateway) RecoverCell(ctx context.Context, accountID int64, req CellRecoverRequest, idemKey string) (map[string]any, bool, error) {
	acc, ok, err := g.loadToolGatewayAccount(ctx, accountID)
	if err != nil || !ok {
		return nil, false, err
	}
	body := map[string]any{"reset_breaker": req.ResetBreaker}
	if req.ExpectedGeneration > 0 {
		body["expected_generation"] = req.ExpectedGeneration
	}
	res, err := g.callFleetAction(ctx, acc, ControlActionRecover, body, idemKey, "")
	return res, true, err
}

// ResetCellLedger triggers guarded ledger rebuild on Node Admin using the heavy timeout.
func (g *Gateway) ResetCellLedger(ctx context.Context, accountID int64, req CellResetLedgerRequest, idemKey string) (map[string]any, bool, error) {
	acc, ok, err := g.loadToolGatewayAccount(ctx, accountID)
	if err != nil || !ok {
		return nil, false, err
	}
	body := map[string]any{"force": req.Force}
	if req.ExpectedGeneration > 0 {
		body["expected_generation"] = req.ExpectedGeneration
	}
	res, err := g.callFleetAction(ctx, acc, ControlActionResetLedger, body, idemKey, "")
	return res, true, err
}

// StopCellRun forwards a validated strict 7-tuple stop-run command to Node Admin.
func (g *Gateway) StopCellRun(ctx context.Context, accountID int64, body map[string]any) (map[string]any, bool, error) {
	acc, ok, err := g.loadToolGatewayAccount(ctx, accountID)
	if err != nil || !ok {
		return nil, false, err
	}
	if err := ValidateCellStopRunPayload(body); err != nil {
		return nil, true, err
	}
	res, err := g.callFleetAction(ctx, acc, ControlActionStopRun, body, "", "")
	return res, true, err
}

// GetCellSelfHealPolicy reads the effective per-Cell SelfHealPolicy from Node Admin.
func (g *Gateway) GetCellSelfHealPolicy(ctx context.Context, accountID int64) (map[string]any, bool, error) {
	acc, ok, err := g.loadToolGatewayAccount(ctx, accountID)
	if err != nil || !ok {
		return nil, false, err
	}
	res, err := g.callFleetAction(ctx, acc, ControlActionGetSelfHealPolicy, nil, "", "")
	return res, true, err
}

// SetCellSelfHealPolicy updates the per-Cell SelfHealPolicy on Node Admin.
func (g *Gateway) SetCellSelfHealPolicy(ctx context.Context, accountID int64, patch map[string]any) (map[string]any, bool, error) {
	acc, ok, err := g.loadToolGatewayAccount(ctx, accountID)
	if err != nil || !ok {
		return nil, false, err
	}
	res, err := g.callFleetAction(ctx, acc, ControlActionSetSelfHealPolicy, patch, "", "")
	return res, true, err
}
