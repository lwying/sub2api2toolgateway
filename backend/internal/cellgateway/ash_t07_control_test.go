//go:build unit

package cellgateway

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/stretchr/testify/require"
)

func TestASHT07SplitTimeoutsAndSixActions(t *testing.T) {
	var mu sync.Mutex
	seen := make([]string, 0, 8)
	var seenReqID, seenIdem string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, r.Method+" "+r.URL.Path)
		if r.Header.Get("X-Request-ID") != "" {
			seenReqID = r.Header.Get("X-Request-ID")
		}
		if r.Header.Get("Idempotency-Key") != "" {
			seenIdem = r.Header.Get("Idempotency-Key")
		}
		mu.Unlock()
		require.Equal(t, "Bearer ctrl-tok-123456", r.Header.Get("Authorization"))

		if strings.HasSuffix(r.URL.Path, "/recover") || strings.HasSuffix(r.URL.Path, "/reset-ledger") {
			// Exceeds lightTimeout (80ms) but fits inside heavyTimeout (2s).
			time.Sleep(180 * time.Millisecond)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Nodeadm-Audit-ID", "audit-01")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":                   true,
			"node_control_token":   "MUST-NOT-LEAK",
			"email":                "secret@example.com",
			"password":             "hunter2",
			"last_auto_heal_error": "clean_err\x00" + strings.Repeat("e", 300),
		})
	}))
	defer srv.Close()

	// Test redirect rejection & split timeouts.
	tr := NewHTTPTransportWithTimeouts(80*time.Millisecond, 2*time.Second)

	// Heavy actions survive past lightTimeout.
	recResp, err := tr.CallControl(context.Background(), ControlCallRequest{
		ControlBaseURL:   srv.URL,
		NodeControlToken: "ctrl-tok-123456",
		CellID:           "cell-01",
		Action:           ControlActionRecover,
		IdempotencyKey:   IdempotencyKey("idem-rec-1"),
		CorrelationID:    "req-corr-1",
		Body:             map[string]any{"reset_breaker": true},
	})
	require.NoError(t, err)
	require.Equal(t, 200, recResp.StatusCode)
	require.Equal(t, "audit-01", recResp.OperationID)
	require.NotContains(t, recResp.Payload, "node_control_token")
	require.NotContains(t, recResp.Payload, "email")
	require.NotContains(t, recResp.Payload, "password")
	errStr, _ := recResp.Payload["last_auto_heal_error"].(string)
	require.LessOrEqual(t, len([]rune(errStr)), 256)
	require.NotContains(t, errStr, "\x00")

	rlResp, err := tr.CallControl(context.Background(), ControlCallRequest{
		ControlBaseURL:   srv.URL,
		NodeControlToken: "ctrl-tok-123456",
		CellID:           "cell-01",
		Action:           ControlActionResetLedger,
		Body:             map[string]any{"force": false},
	})
	require.NoError(t, err)
	require.Equal(t, 200, rlResp.StatusCode)

	// Lightweight action times out cleanly at lightTimeout (80ms) and unblocks immediately on cancel.
	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
			return
		case <-time.After(5 * time.Second):
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer slowSrv.Close()
	_, err = tr.CallControl(context.Background(), ControlCallRequest{
		ControlBaseURL:   slowSrv.URL,
		NodeControlToken: "ctrl-tok-123456",
		CellID:           "cell-01",
		Action:           ControlActionHealthDetail,
	})
	require.Error(t, err)

	// Remaining actions: health-detail, reconcile-history, stop-run (strict 7-tuple), get/set self-heal-policy.
	for _, tc := range []struct {
		action ControlAction
		body   map[string]any
	}{
		{ControlActionHealthDetail, nil},
		{ControlActionReconcileHistory, map[string]any{}},
		{ControlActionGetSelfHealPolicy, nil},
		{ControlActionSetSelfHealPolicy, map[string]any{"auto_recover_enabled": true}},
		{ControlActionStopRun, map[string]any{
			"scope":        map[string]any{"tenant": "t1", "runtime": "rt1", "session": "s1"},
			"owner":        "o1",
			"incarnation":  "i1",
			"run":          "r1",
			"fence":        float64(3),
			"generation":   "gen-1",
			"operation_id": "op-stop-1",
		}},
	} {
		_, err := tr.CallControl(context.Background(), ControlCallRequest{
			ControlBaseURL:   srv.URL,
			NodeControlToken: "ctrl-tok-123456",
			CellID:           "cell-01",
			Action:           tc.action,
			Body:             tc.body,
		})
		require.NoError(t, err, "action=%s", tc.action)
	}

	// Wildcard/incomplete stop-run rejected locally before hitting remote.
	_, err = tr.CallControl(context.Background(), ControlCallRequest{
		ControlBaseURL:   srv.URL,
		NodeControlToken: "ctrl-tok-123456",
		CellID:           "cell-01",
		Action:           ControlActionStopRun,
		Body: map[string]any{
			"scope":        map[string]any{"tenant": "t1", "runtime": "*", "session": "s1"},
			"owner":        "o1",
			"incarnation":  "i1",
			"run":          "r1",
			"fence":        float64(1),
			"generation":   "gen-1",
			"operation_id": "op-bad",
		},
	})
	require.Error(t, err)

	// Missing generation must be rejected locally before hitting remote.
	_, err = tr.CallControl(context.Background(), ControlCallRequest{
		ControlBaseURL:   srv.URL,
		NodeControlToken: "ctrl-tok-123456",
		CellID:           "cell-01",
		Action:           ControlActionStopRun,
		Body: map[string]any{
			"scope":        map[string]any{"tenant": "t1", "runtime": "rt1", "session": "s1"},
			"owner":        "o1",
			"incarnation":  "i1",
			"run":          "r1",
			"fence":        float64(1),
			"operation_id": "op-no-gen",
		},
	})
	require.Error(t, err)

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, "req-corr-1", seenReqID)
	require.Equal(t, "idem-rec-1", seenIdem)
	require.Contains(t, seen, "GET /api/v1/node-control/cells/cell-01/health-detail")
	require.Contains(t, seen, "POST /api/v1/node-control/cells/cell-01/reconcile-history")
	require.Contains(t, seen, "POST /api/v1/node-control/cells/cell-01/recover")
	require.Contains(t, seen, "POST /api/v1/node-control/cells/cell-01/reset-ledger")
	require.Contains(t, seen, "POST /api/v1/node-control/cells/cell-01/stop-run")
	require.Contains(t, seen, "GET /api/v1/node-control/cells/cell-01/self-heal-policy")
	require.Contains(t, seen, "POST /api/v1/node-control/cells/cell-01/self-heal-policy")
}

func TestASHT07HealthDetailSnapshotFallback(t *testing.T) {
	ledger := NewMemCellLedgerAdapter()
	acc := &CellAccount{
		ID:       101,
		Platform: "anthropic",
		Type:     AccountTypeAPIKey,
		Status:   StatusActive,
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"cell_id":           "cell-01",
			"observed_at":       "2026-12-28T05:00:00Z",
			"all_roles_running": true,
			"needs_recover":     false,
			"runs_unknown":      true,
			"auto_heal_state":   "cooldown",
		},
	}
	ledger.PutAccount(*acc)
	gw := NewGateway(nil, ledger, NewHTTPTransportWithTimeouts(50*time.Millisecond, 200*time.Millisecond))

	detail, handled, err := gw.GetCellHealthDetail(context.Background(), 101)
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, "snapshot_fallback", detail["source"])
	require.Equal(t, "2026-12-28T05:00:00Z", detail["observed_at"])
	require.Equal(t, true, detail["runs_unknown"])
}

func TestASHT07CallControlPropagates409CodeAndRedacts401(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/recover") {
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"error":"cell_still_has_active_runs"}`))
			return
		}
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"bad_secret_token"}`))
	}))
	defer srv.Close()

	tr := NewHTTPTransportWithTimeouts(time.Second, 2*time.Second)

	_, err := tr.CallControl(context.Background(), ControlCallRequest{
		ControlBaseURL:   srv.URL,
		NodeControlToken: "ctrl-tok-123456",
		CellID:           "cell-01",
		Action:           ControlActionRecover,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "cell_still_has_active_runs")

	_, err = tr.CallControl(context.Background(), ControlCallRequest{
		ControlBaseURL:   srv.URL,
		NodeControlToken: "ctrl-tok-123456",
		CellID:           "cell-01",
		Action:           ControlActionHealthDetail,
	})
	require.Error(t, err)
	require.NotContains(t, err.Error(), "bad_secret_token")
	require.Contains(t, err.Error(), "Cell control request failed")
}

func TestASHT07HealthDetailNormalizesNestedSelfHeal(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"cell_id": "cell-01",
			"state": "running",
			"all_roles_running": true,
			"ready": true,
			"self_heal": {
				"state": "circuit_open",
				"attempts": 3,
				"last_auto_heal_at": "2026-12-29T07:44:40Z",
				"last_auto_heal_error": "recover_requires_reconciliation\nsecret_leak"
			}
		}`))
	}))
	defer srv.Close()

	ledger := NewMemCellLedgerAdapter()
	ledger.PutAccount(CellAccount{
		ID:       102,
		Platform: "anthropic",
		Type:     AccountTypeAPIKey,
		Status:   StatusActive,
		Credentials: map[string]any{
			"control_base_url":   srv.URL,
			"node_control_token": "ctrl-tok-123456",
		},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"cell_id":           "cell-01",
		},
	})

	gw := NewGateway(nil, ledger, NewHTTPTransportWithTimeouts(time.Second, 2*time.Second))
	detail, handled, err := gw.GetCellHealthDetail(context.Background(), 102)
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, "live", detail["source"])
	require.Equal(t, "circuit_open", detail["auto_heal_state"])
	require.Equal(t, float64(3), detail["auto_heal_attempts"])
	require.Equal(t, "2026-12-29T07:44:40Z", detail["last_auto_heal_at"])
	errStr, _ := detail["last_auto_heal_error"].(string)
	require.NotContains(t, errStr, "\n")
	require.Contains(t, errStr, "recover_requires_reconciliation")
}

func TestASHT03ManagedExtraKeysCoverAllTelemetryFields(t *testing.T) {
	want := []string{
		"all_roles_running",
		"needs_recover",
		"readiness_latch",
		"runs_unknown",
		"unreconciled_count",
		"safe_reconcilable_count",
		"active_run_count",
		"max_approval_wait_ms",
		"auto_heal_state",
		"auto_heal_attempts",
		"last_auto_heal_at",
		"last_auto_heal_error",
		"node_control_capabilities",
		SubscriptionTierExtraKey,
		CellNoteExtraKey,
	}
	present := make(map[string]bool, len(ManagedExtraKeys))
	for _, k := range ManagedExtraKeys {
		present[k] = true
	}
	for _, k := range want {
		require.True(t, present[k], "ManagedExtraKeys missing %q", k)
	}
	require.False(t, present[AdminSubscriptionTierExtraKey], "ManagedExtraKeys MUST NOT include %q", AdminSubscriptionTierExtraKey)
}

func TestASHT07HealthDetailNormalizesNilSelfHealAndStampsObservedAtAndFallbackReason(t *testing.T) {
	liveSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"cell_id":"cell-01","state":"running","all_roles_running":true,"ready":true,"self_heal":null}`))
	}))
	defer liveSrv.Close()

	notFoundSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"not_found"}`))
	}))
	defer notFoundSrv.Close()

	ledger := NewMemCellLedgerAdapter()
	ledger.PutAccount(CellAccount{
		ID:       201,
		Platform: "anthropic",
		Type:     AccountTypeAPIKey,
		Status:   StatusActive,
		Credentials: map[string]any{
			"control_base_url":   liveSrv.URL,
			"node_control_token": "ctrl-tok-123456",
		},
		Extra: map[string]any{"tool_gateway_mode": true, "cell_id": "cell-01"},
	})
	ledger.PutAccount(CellAccount{
		ID:       202,
		Platform: "anthropic",
		Type:     AccountTypeAPIKey,
		Status:   StatusActive,
		Credentials: map[string]any{
			"control_base_url":   notFoundSrv.URL,
			"node_control_token": "ctrl-tok-123456",
		},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"cell_id":           "cell-02",
			"node_reason":       "auto_heal_circuit_open",
		},
	})
	ledger.PutAccount(CellAccount{
		ID:       203,
		Platform: "anthropic",
		Type:     AccountTypeAPIKey,
		Status:   StatusActive,
		Extra:    map[string]any{"tool_gateway_mode": true, "cell_id": "cell-03"},
	})

	gw := NewGateway(nil, ledger, NewHTTPTransportWithTimeouts(time.Second, 2*time.Second))

	d1, handled, err := gw.GetCellHealthDetail(context.Background(), 201)
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, "live", d1["source"])
	require.Equal(t, true, d1["has_control"])
	require.Equal(t, "idle", d1["auto_heal_state"])
	require.Equal(t, 0, d1["auto_heal_attempts"])
	obsAt, _ := d1["observed_at"].(string)
	require.NotEmpty(t, obsAt)

	d2, handled, err := gw.GetCellHealthDetail(context.Background(), 202)
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, "snapshot_fallback", d2["source"])
	require.Equal(t, "cell_not_found", d2["fallback_reason"])
	require.Equal(t, true, d2["has_control"])
	require.Equal(t, "circuit_open", d2["auto_heal_state"])

	d3, handled, err := gw.GetCellHealthDetail(context.Background(), 203)
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, "snapshot_fallback", d3["source"])
	require.Equal(t, "control_not_configured", d3["fallback_reason"])
	require.Equal(t, false, d3["has_control"])
}

func TestASHT07ValidateStopRunRejectsFractionalFenceAndSpecialChars(t *testing.T) {
	base := func() map[string]any {
		return map[string]any{
			"scope":        map[string]any{"tenant": "t1", "runtime": "rt1", "session": "s1"},
			"owner":        "o1",
			"incarnation":  "i1",
			"run":          "r1",
			"fence":        float64(1),
			"generation":   "gen-1",
			"operation_id": "op-1",
		}
	}
	cases := []struct {
		name   string
		mutate func(map[string]any)
	}{
		{"fractional_fence", func(m map[string]any) { m["fence"] = 1.5 }},
		{"float_fence_exceeds_max_int64", func(m map[string]any) { m["fence"] = float64(1e20) }},
		{"int64_fence_exceeds_max_safe", func(m map[string]any) { m["fence"] = int64(9007199254740992) }},
		{"space_in_runtime", func(m map[string]any) { m["scope"].(map[string]any)["runtime"] = "rt 1" }},
		{"question_mark_in_runtime", func(m map[string]any) { m["scope"].(map[string]any)["runtime"] = "rt?" }},
		{"brackets_in_session", func(m map[string]any) { m["scope"].(map[string]any)["session"] = "s[1]" }},
		{"backslash_in_owner", func(m map[string]any) { m["owner"] = `a\b` }},
		{"token_over_256", func(m map[string]any) { m["run"] = strings.Repeat("r", 257) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := base()
			tc.mutate(body)
			require.Error(t, ValidateCellStopRunPayload(body))
		})
	}
	okMax := base()
	okMax["fence"] = float64(9007199254740991)
	require.NoError(t, ValidateCellStopRunPayload(okMax))
}

func TestASHT07FleetWriteActionsProjectConfirmedStateWithoutPrematureSchedulable(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Nodeadm-Audit-ID", "audit-proj-1")
		switch {
		case strings.HasSuffix(r.URL.Path, "/recover"):
			_, _ = w.Write([]byte(`{"cell_id":"cell-01","state":"running","config_generation":12,"self_heal":{"state":"idle","attempts":0}}`))
		case strings.HasSuffix(r.URL.Path, "/reconcile-history"):
			_, _ = w.Write([]byte(`{"reconciled_count":2,"skipped_count":0,"remaining_unknown":false}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	ledger := NewMemCellLedgerAdapter()
	ledger.PutAccount(CellAccount{
		ID:       301,
		Platform: "anthropic",
		Type:     AccountTypeAPIKey,
		Status:   StatusActive,
		Credentials: map[string]any{
			"control_base_url":   srv.URL,
			"node_control_token": "ctrl-tok-123456",
		},
		Extra: map[string]any{
			"tool_gateway_mode":       true,
			"cell_id":                 "cell-01",
			"node_schedulable":        false,
			"node_reason":             "auto_heal_circuit_open",
			"sync_reason":             "auto_heal_circuit_open",
			"auto_heal_state":         "circuit_open",
			"auto_heal_attempts":      3,
			"last_auto_heal_error":    "recover_failed",
			"last_auto_heal_at":       "2026-12-29T07:44:40Z",
			"runs_unknown":            true,
			"unreconciled_count":      2,
			"safe_reconcilable_count": 2,
		},
	})
	gw := NewGateway(nil, ledger, NewHTTPTransportWithTimeouts(time.Second, 2*time.Second))

	_, handled, err := gw.RecoverCell(context.Background(), 301, CellRecoverRequest{ResetBreaker: true}, "idem-1")
	require.NoError(t, err)
	require.True(t, handled)
	acc, err := ledger.GetAccount(context.Background(), 301)
	require.NoError(t, err)
	require.Equal(t, "idle", acc.Extra["auto_heal_state"])
	require.EqualValues(t, 0, acc.Extra["auto_heal_attempts"])
	require.Equal(t, "", acc.Extra["last_auto_heal_error"])
	_, hasAt := acc.Extra["last_auto_heal_at"]
	require.False(t, hasAt, "last_auto_heal_at should be cleared on idle projection")
	require.EqualValues(t, 12, acc.Extra["config_generation"])
	require.Equal(t, "recover_pending_sync", acc.Extra["node_reason"])
	require.Equal(t, false, acc.Extra["node_schedulable"], "must never flip node_schedulable=true before nodeadm sync")

	_, handled, err = gw.ReconcileCellHistory(context.Background(), 301, "idem-2")
	require.NoError(t, err)
	require.True(t, handled)
	acc, err = ledger.GetAccount(context.Background(), 301)
	require.NoError(t, err)
	require.Equal(t, false, acc.Extra["runs_unknown"])
	require.EqualValues(t, 0, acc.Extra["unreconciled_count"])
	require.EqualValues(t, 0, acc.Extra["safe_reconcilable_count"])
}

type stubControlTransportFunc func(ctx context.Context, req ControlCallRequest) (*ControlCallResponse, error)

func (f stubControlTransportFunc) CallControl(ctx context.Context, req ControlCallRequest) (*ControlCallResponse, error) {
	return f(ctx, req)
}

func TestASHT07HealthDetailFallbackPreservesNodeUnreachableAndCleanErrors(t *testing.T) {
	srv502 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(`{"error":"upstream_down"}`))
	}))
	defer srv502.Close()

	srv503 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv503.Close()

	closedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	closedURL := closedSrv.URL
	closedSrv.Close()

	ledger := NewMemCellLedgerAdapter()
	put := func(id int64, url string) {
		ledger.PutAccount(CellAccount{
			ID:       id,
			Platform: "anthropic",
			Type:     AccountTypeAPIKey,
			Status:   StatusActive,
			Credentials: map[string]any{
				"control_base_url":   url,
				"node_control_token": "ctrl-tok-123456",
			},
			Extra: map[string]any{"tool_gateway_mode": true, "cell_id": "cell-01"},
		})
	}
	put(401, srv502.URL)
	put(402, srv503.URL)
	put(403, closedURL)

	gw := NewGateway(nil, ledger, NewHTTPTransportWithTimeouts(time.Second, 2*time.Second))
	for _, tc := range []struct {
		name string
		id   int64
	}{
		{"http_502_cell_control_failed", 401},
		{"http_503_unavailable", 402},
		{"transport_dial_error", 403},
	} {
		t.Run(tc.name, func(t *testing.T) {
			detail, handled, err := gw.GetCellHealthDetail(context.Background(), tc.id)
			require.NoError(t, err)
			require.True(t, handled)
			require.Equal(t, "snapshot_fallback", detail["source"])
			require.Equal(t, "node_unreachable", detail["fallback_reason"])
		})
	}

	// Non-404/502/503 ApplicationError must extract clean Message without Go struct metadata dump.
	gwCustom := NewGateway(nil, ledger, stubControlTransportFunc(func(ctx context.Context, req ControlCallRequest) (*ControlCallResponse, error) {
		return nil, infraerrors.New(http.StatusTooManyRequests, "RATE_LIMITED", "Too many control requests")
	}))
	detail, handled, err := gwCustom.GetCellHealthDetail(context.Background(), 401)
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, "snapshot_fallback", detail["source"])
	reason, _ := detail["fallback_reason"].(string)
	require.Equal(t, "Too many control requests", reason)
	require.NotContains(t, reason, "metadata=map[]")
	require.NotContains(t, reason, "error: code=")
}

func TestASHT07RecoverAndResetLedgerDoNotClobberPostRPCSyncReady(t *testing.T) {
	for _, action := range []string{"recover", "reset-ledger"} {
		t.Run(action, func(t *testing.T) {
			ledger := NewMemCellLedgerAdapter()
			var srv *httptest.Server
			srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				// Simulate nodeadm's async post-recovery sync committing BEFORE HTTP 200 returns.
				cur, err := ledger.GetAccount(context.Background(), 501)
				require.NoError(t, err)
				cur.Extra["node_schedulable"] = true
				cur.Extra["node_reason"] = "ready"
				cur.Extra["sync_reason"] = "ready"
				cur.Extra["auto_heal_state"] = "idle"
				cur.Extra["auto_heal_attempts"] = 0
				cur.Extra["config_generation"] = int64(12)
				cur.Extra["revision"] = int64(8)
				ledger.PutAccount(*cur)

				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Nodeadm-Audit-ID", "audit-race-1")
				_, _ = w.Write([]byte(`{"cell_id":"cell-01","state":"running","config_generation":12,"self_heal":{"state":"idle","attempts":0}}`))
			}))
			defer srv.Close()

			ledger.PutAccount(CellAccount{
				ID:       501,
				Platform: "anthropic",
				Type:     AccountTypeAPIKey,
				Status:   StatusActive,
				Credentials: map[string]any{
					"control_base_url":   srv.URL,
					"node_control_token": "ctrl-tok-123456",
				},
				Extra: map[string]any{
					"tool_gateway_mode":  true,
					"cell_id":            "cell-01",
					"node_schedulable":   false,
					"node_reason":        "auto_heal_circuit_open",
					"sync_reason":        "auto_heal_circuit_open",
					"auto_heal_state":    "circuit_open",
					"auto_heal_attempts": 3,
					"config_generation":  int64(11),
					"revision":           int64(7),
				},
			})

			gw := NewGateway(nil, ledger, NewHTTPTransportWithTimeouts(time.Second, 2*time.Second))
			var err error
			if action == "recover" {
				_, _, err = gw.RecoverCell(context.Background(), 501, CellRecoverRequest{ResetBreaker: true}, "idem-race-1")
			} else {
				_, _, err = gw.ResetCellLedger(context.Background(), 501, CellResetLedgerRequest{Force: false}, "idem-race-2")
			}
			require.NoError(t, err)

			after, err := ledger.GetAccount(context.Background(), 501)
			require.NoError(t, err)
			require.Equal(t, true, after.Extra["node_schedulable"], "must preserve post-RPC synced node_schedulable=true")
			require.Equal(t, "ready", after.Extra["node_reason"], "must NOT clobber synced ready with recover_pending_sync")
			require.Equal(t, "ready", after.Extra["sync_reason"], "must NOT clobber synced ready sync_reason")
		})
	}
}
