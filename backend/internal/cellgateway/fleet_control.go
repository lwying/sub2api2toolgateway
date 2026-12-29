package cellgateway

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"strings"
	"time"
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

// maxStopRunFence mirrors agent-cli internal/store.MaxFence (2^53 - 1).
const maxStopRunFence int64 = 9007199254740991

func validStrictStopToken(raw string) bool {
	if raw == "" || len(raw) > 256 || strings.TrimSpace(raw) != raw || strings.ContainsAny(raw, "*?[]\\") {
		return false
	}
	return !strings.ContainsFunc(raw, func(r rune) bool {
		return unicode.IsControl(r) || unicode.IsSpace(r)
	})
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
		if math.IsNaN(f) || math.IsInf(f, 0) || math.Trunc(f) != f || f <= 0 {
			return infraerrors.BadRequest("INVALID_STOP_REQUEST", "stop-run fence must be a positive integer")
		}
		if f > float64(maxStopRunFence) {
			return infraerrors.BadRequest("INVALID_STOP_REQUEST", fmt.Sprintf("stop-run fence must be between 1 and %d", maxStopRunFence))
		}
		fence = int64(f)
	case int64:
		fence = f
	case int:
		fence = int64(f)
	}
	if fence <= 0 || fence > maxStopRunFence {
		return infraerrors.BadRequest("INVALID_STOP_REQUEST", fmt.Sprintf("stop-run fence must be between 1 and %d", maxStopRunFence))
	}
	return nil
}

func buildSnapshotHealthFallback(acc *CellAccount, fallbackReason string) map[string]any {
	nodeReason := acc.ExtraString("node_reason")
	healState := acc.ExtraString("auto_heal_state")
	if healState == "" && nodeReason == "auto_heal_circuit_open" {
		healState = "circuit_open"
	}
	out := map[string]any{
		"source":               "snapshot_fallback",
		"has_control":          acc.HasControl(),
		"fallback_reason":      SanitizeTelemetryString(fallbackReason),
		"cell_id":              acc.ExtraString("cell_id"),
		"observed_at":          acc.ExtraString("observed_at"),
		"node_reason":          nodeReason,
		"readiness_latch":      acc.ExtraString("readiness_latch"),
		"auto_heal_state":      healState,
		"last_auto_heal_at":    acc.ExtraString("last_auto_heal_at"),
		"last_auto_heal_error": SanitizeTelemetryString(acc.ExtraString("last_auto_heal_error")),
	}
	for _, key := range []string{
		"all_roles_running", "needs_recover", "runs_unknown",
		"unreconciled_count", "safe_reconcilable_count",
		"active_run_count", "max_approval_wait_ms", "auto_heal_attempts",
		"config_generation", "node_control_capabilities",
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
) (map[string]any, string, error) {
	if g.transport == nil {
		return nil, "", infraerrors.New(http.StatusServiceUnavailable, "CELL_CONTROL_UNAVAILABLE", "Cell control is unavailable")
	}
	if !acc.HasControl() {
		return nil, "", infraerrors.New(http.StatusNotImplemented, "CELL_CONTROL_UNSUPPORTED", "node control is not configured")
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
		return nil, "", err
	}
	return SanitizeControlPayload(resp.Payload), resp.OperationID, nil
}

func (g *Gateway) projectFleetActionPatch(ctx context.Context, acc *CellAccount, patch map[string]any, opID string) {
	if len(patch) == 0 || g == nil || g.ledger == nil || acc == nil {
		return
	}
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ledgerSettleTimeout)
	defer cancel()
	if err := g.ledger.UpdateCellProjection(persistCtx, acc, patch, "admin", opID); err != nil {
		slog.Warn("cell_fleet_action_projection_failed", "account_id", acc.ID, "error", err)
	}
}

// FormatControlError extracts a clean, sanitized message from err without
// leaking infraerrors.ApplicationError Go struct formatting (code=... metadata=map[]).
func FormatControlError(err error) string {
	if err == nil {
		return ""
	}
	var appErr *infraerrors.ApplicationError
	if errors.As(err, &appErr) && appErr != nil {
		if msg := SanitizeTelemetryString(appErr.Message); msg != "" {
			return msg
		}
		if reason := SanitizeTelemetryString(appErr.Reason); reason != "" {
			return reason
		}
	}
	return SanitizeTelemetryString(err.Error())
}

// GuardAdminProjectionPatch filters stale admin-action projection fields against
// the locked current account extra row so a post-RPC nodeadm sync that already
// committed under FOR UPDATE is never clobbered or regressed.
func GuardAdminProjectionPatch(current, expected, patch map[string]any) {
	if len(patch) == 0 {
		return
	}
	curSchedulable, _ := current["node_schedulable"].(bool)
	expSchedulable, _ := expected["node_schedulable"].(bool)
	curReason, _ := current["node_reason"].(string)
	expReason, _ := expected["node_reason"].(string)
	curHealState, _ := current["auto_heal_state"].(string)
	expHealState, _ := expected["auto_heal_state"].(string)
	curGen := ExtraInt64(current, "config_generation")
	expGen := ExtraInt64(expected, "config_generation")
	curRev := ExtraInt64(current, "revision")
	expRev := ExtraInt64(expected, "revision")

	patchGen, hasPatchGen := jsonInt64(patch["config_generation"])
	if hasPatchGen && curGen >= patchGen {
		delete(patch, "config_generation")
	}

	// Never write recover_pending_sync unless the locked row is still
	// unschedulable with node_reason == "auto_heal_circuit_open".
	isRecoverPending := patch["node_reason"] == "recover_pending_sync" || patch["sync_reason"] == "recover_pending_sync"
	if isRecoverPending && (curSchedulable || curReason != "auto_heal_circuit_open") {
		delete(patch, "node_reason")
		delete(patch, "sync_reason")
	}

	// Detect whether a fresher post-action nodeadm sync already committed under
	// the row lock so stale RPC responses never regress fresher sync telemetry.
	fresherPostSync := (curSchedulable && !expSchedulable) ||
		(hasPatchGen && patchGen > expGen && curGen >= patchGen) ||
		(curRev > expRev && (curSchedulable || (curReason != "" && curReason != expReason) || (curHealState != "" && curHealState != expHealState)))

	if fresherPostSync {
		delete(patch, "node_reason")
		delete(patch, "sync_reason")
		delete(patch, "auto_heal_state")
		delete(patch, "auto_heal_attempts")
		delete(patch, "last_auto_heal_error")
		delete(patch, "last_auto_heal_at")
		delete(patch, "needs_recover")
		delete(patch, "runs_unknown")
		delete(patch, "unreconciled_count")
		delete(patch, "safe_reconcilable_count")
	}
}

// GetCellHealthDetail queries live Node Admin health-detail and gracefully
// falls back to the latest persisted S3-07 snapshot when unreachable.
func (g *Gateway) GetCellHealthDetail(ctx context.Context, accountID int64) (map[string]any, bool, error) {
	acc, ok, err := g.loadToolGatewayAccount(ctx, accountID)
	if err != nil || !ok {
		return nil, false, err
	}
	if !acc.HasControl() {
		return buildSnapshotHealthFallback(acc, "control_not_configured"), true, nil
	}
	payload, _, err := g.callFleetAction(ctx, acc, ControlActionHealthDetail, nil, "", "")
	if err != nil {
		reason := "node_unreachable"
		code := infraerrors.Code(err)
		switch {
		case code == http.StatusNotFound:
			reason = "cell_not_found"
		case code == http.StatusBadGateway || code == http.StatusServiceUnavailable ||
			code == http.StatusGatewayTimeout || infraerrors.Reason(err) == "CELL_CONTROL_FAILED":
			reason = "node_unreachable"
		default:
			if safe := FormatControlError(err); safe != "" {
				reason = safe
			}
		}
		return buildSnapshotHealthFallback(acc, reason), true, nil
	}
	if payload == nil {
		payload = map[string]any{}
	}
	payload["source"] = "live"
	payload["has_control"] = true
	if obs, _ := payload["observed_at"].(string); strings.TrimSpace(obs) == "" {
		payload["observed_at"] = time.Now().UTC().Format(time.RFC3339)
	}
	normalizeHealthDetailSelfHeal(payload)
	return payload, true, nil
}

func normalizeHealthDetailSelfHeal(payload map[string]any) {
	if sh, ok := payload["self_heal"].(map[string]any); ok && sh != nil {
		if _, exists := payload["auto_heal_state"]; !exists {
			if st, ok := sh["state"].(string); ok && strings.TrimSpace(st) != "" {
				payload["auto_heal_state"] = SafeCode(st)
			} else {
				payload["auto_heal_state"] = "idle"
			}
		}
		if _, exists := payload["auto_heal_attempts"]; !exists {
			if att, ok := sh["attempts"]; ok && att != nil {
				payload["auto_heal_attempts"] = att
			}
		}
		if _, exists := payload["last_auto_heal_at"]; !exists {
			if at, ok := sh["last_auto_heal_at"].(string); ok && at != "" {
				payload["last_auto_heal_at"] = SafeCode(at)
			}
		}
		if _, exists := payload["last_auto_heal_error"]; !exists {
			if errStr, ok := sh["last_auto_heal_error"].(string); ok {
				payload["last_auto_heal_error"] = errStr
			}
		}
	}
	if st, _ := payload["auto_heal_state"].(string); strings.TrimSpace(st) == "" {
		payload["auto_heal_state"] = "idle"
	}
	if _, exists := payload["auto_heal_attempts"]; !exists {
		payload["auto_heal_attempts"] = 0
	}
}

func buildRecoverOrResetProjectionPatch(res map[string]any) map[string]any {
	if res == nil {
		return nil
	}
	patch := make(map[string]any)
	if gen, ok := jsonInt64(res["config_generation"]); ok && gen > 0 {
		patch["config_generation"] = gen
	}
	if sh, ok := res["self_heal"].(map[string]any); ok && sh != nil {
		if st, _ := sh["state"].(string); strings.TrimSpace(st) == "idle" {
			patch["auto_heal_state"] = "idle"
			patch["auto_heal_attempts"] = 0
			patch["last_auto_heal_error"] = ""
			patch["last_auto_heal_at"] = nil
			// GuardAdminProjectionPatch evaluates the locked DB row under FOR UPDATE
			// and only retains recover_pending_sync when still auto_heal_circuit_open.
			patch["node_reason"] = "recover_pending_sync"
			patch["sync_reason"] = "recover_pending_sync"
		}
	}
	if len(patch) == 0 {
		return nil
	}
	return patch
}

// ReconcileCellHistory triggers safe historical reconciliation on Node Admin.
func (g *Gateway) ReconcileCellHistory(ctx context.Context, accountID int64, idemKey string) (map[string]any, bool, error) {
	acc, ok, err := g.loadToolGatewayAccount(ctx, accountID)
	if err != nil || !ok {
		return nil, false, err
	}
	res, opID, err := g.callFleetAction(ctx, acc, ControlActionReconcileHistory, map[string]any{}, idemKey, "")
	if err == nil && res != nil {
		if rem, okRem := res["remaining_unknown"].(bool); okRem && !rem {
			g.projectFleetActionPatch(ctx, acc, map[string]any{
				"runs_unknown":            false,
				"unreconciled_count":      0,
				"safe_reconcilable_count": 0,
			}, opID)
		}
	}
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
	res, opID, err := g.callFleetAction(ctx, acc, ControlActionRecover, body, idemKey, "")
	if err == nil && res != nil {
		g.projectFleetActionPatch(ctx, acc, buildRecoverOrResetProjectionPatch(res), opID)
	}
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
	res, opID, err := g.callFleetAction(ctx, acc, ControlActionResetLedger, body, idemKey, "")
	if err == nil && res != nil {
		g.projectFleetActionPatch(ctx, acc, buildRecoverOrResetProjectionPatch(res), opID)
	}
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
	res, _, err := g.callFleetAction(ctx, acc, ControlActionStopRun, body, "", "")
	return res, true, err
}

// GetCellSelfHealPolicy reads the effective per-Cell SelfHealPolicy from Node Admin.
func (g *Gateway) GetCellSelfHealPolicy(ctx context.Context, accountID int64) (map[string]any, bool, error) {
	acc, ok, err := g.loadToolGatewayAccount(ctx, accountID)
	if err != nil || !ok {
		return nil, false, err
	}
	res, _, err := g.callFleetAction(ctx, acc, ControlActionGetSelfHealPolicy, nil, "", "")
	return res, true, err
}

// SetCellSelfHealPolicy updates the per-Cell SelfHealPolicy on Node Admin.
func (g *Gateway) SetCellSelfHealPolicy(ctx context.Context, accountID int64, patch map[string]any) (map[string]any, bool, error) {
	acc, ok, err := g.loadToolGatewayAccount(ctx, accountID)
	if err != nil || !ok {
		return nil, false, err
	}
	res, _, err := g.callFleetAction(ctx, acc, ControlActionSetSelfHealPolicy, patch, "", "")
	return res, true, err
}
