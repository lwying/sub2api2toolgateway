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
		if strings.HasSuffix(r.URL.Path, "/health-detail") && r.URL.Query().Get("slow") == "1" {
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

	// Lightweight action times out cleanly at lightTimeout (80ms < 180ms).
	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(180 * time.Millisecond)
		w.WriteHeader(200)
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
