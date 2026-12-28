//go:build unit

package admin

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type ashT07FleetServiceStub struct {
	service.AdminService
	denyWrites bool
	seenCorr   []string
}

func (s *ashT07FleetServiceStub) recordCorr(ctx context.Context) {
	s.seenCorr = append(s.seenCorr, cellgateway.ControlCorrelationID(ctx))
}

func (s *ashT07FleetServiceStub) GetCellHealthDetail(ctx context.Context, _ int64) (map[string]any, bool, error) {
	s.recordCorr(ctx)
	return map[string]any{"source": "live", "all_roles_running": true}, true, nil
}
func (s *ashT07FleetServiceStub) ReconcileCellHistory(ctx context.Context, _ int64, _ string) (map[string]any, bool, error) {
	s.recordCorr(ctx)
	if s.denyWrites {
		return nil, true, infraerrors.Forbidden("FORBIDDEN", "Insufficient permissions")
	}
	return map[string]any{"reconciled_count": 1}, true, nil
}
func (s *ashT07FleetServiceStub) RecoverCell(ctx context.Context, _ int64, _ cellgateway.CellRecoverRequest, _ string) (map[string]any, bool, error) {
	s.recordCorr(ctx)
	if s.denyWrites {
		return nil, true, infraerrors.Forbidden("FORBIDDEN", "Insufficient permissions")
	}
	return map[string]any{"state": "running"}, true, nil
}
func (s *ashT07FleetServiceStub) ResetCellLedger(ctx context.Context, _ int64, _ cellgateway.CellResetLedgerRequest, _ string) (map[string]any, bool, error) {
	s.recordCorr(ctx)
	if s.denyWrites {
		return nil, true, infraerrors.Forbidden("FORBIDDEN", "Insufficient permissions")
	}
	return map[string]any{"state": "running"}, true, nil
}
func (s *ashT07FleetServiceStub) StopCellRun(ctx context.Context, _ int64, _ map[string]any) (map[string]any, bool, error) {
	s.recordCorr(ctx)
	if s.denyWrites {
		return nil, true, infraerrors.Forbidden("FORBIDDEN", "Insufficient permissions")
	}
	return map[string]any{"stopped": true}, true, nil
}
func (s *ashT07FleetServiceStub) GetCellSelfHealPolicy(ctx context.Context, _ int64) (map[string]any, bool, error) {
	s.recordCorr(ctx)
	return map[string]any{"source": "default"}, true, nil
}
func (s *ashT07FleetServiceStub) SetCellSelfHealPolicy(ctx context.Context, _ int64, _ map[string]any) (map[string]any, bool, error) {
	s.recordCorr(ctx)
	if s.denyWrites {
		return nil, true, infraerrors.Forbidden("FORBIDDEN", "Insufficient permissions")
	}
	return map[string]any{"source": "override"}, true, nil
}
func (s *ashT07FleetServiceStub) BatchCellControl(ctx context.Context, req service.BatchCellControlRequest) (*service.BatchCellControlReceipt, error) {
	s.recordCorr(ctx)
	if s.denyWrites {
		return nil, infraerrors.Forbidden("FORBIDDEN", "Insufficient permissions")
	}
	if len(req.AccountIDs) > 50 {
		return nil, infraerrors.BadRequest("INVALID_BATCH_REQUEST", "maximum 50 account_ids")
	}
	return &service.BatchCellControlReceipt{Total: len(req.AccountIDs), Succeeded: len(req.AccountIDs)}, nil
}

func TestASHT07FleetControlHandlerContractAndRBAC(t *testing.T) {
	gin.SetMode(gin.TestMode)
	stub := &ashT07FleetServiceStub{denyWrites: true}
	h := &AccountHandler{adminService: stub}
	r := gin.New()
	r.GET("/accounts/:id/cell/health-detail", h.GetCellHealthDetail)
	r.POST("/accounts/:id/cell/reconcile-history", h.ReconcileCellHistory)
	r.POST("/accounts/:id/cell/recover", h.RecoverCell)
	r.POST("/accounts/:id/cell/reset-ledger", h.ResetCellLedger)
	r.POST("/accounts/:id/cell/stop-run", h.StopCellRun)
	r.GET("/accounts/:id/cell/self-heal-policy", h.GetCellSelfHealPolicy)
	r.POST("/accounts/:id/cell/self-heal-policy", h.SetCellSelfHealPolicy)
	r.POST("/accounts/cell/batch-control", h.BatchCellControl)

	// Read-only allowed even when denyWrites=true.
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/accounts/1/cell/health-detail", nil))
	require.Equal(t, http.StatusOK, w.Code)
	require.Empty(t, w.Header().Get("X-AGW-Segment-Outcome"))

	// Write denied -> 403.
	w = httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/accounts/1/cell/recover", bytes.NewBufferString(`{"reset_breaker":true}`)))
	require.Equal(t, http.StatusForbidden, w.Code)

	w = httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/accounts/cell/batch-control", bytes.NewBufferString(`{"account_ids":[1],"action":"recover"}`)))
	require.Equal(t, http.StatusForbidden, w.Code)

	// Full admin succeeds.
	stub.denyWrites = false
	w = httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/accounts/cell/batch-control", bytes.NewBufferString(`{"account_ids":[1,2],"action":"recover"}`)))
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"succeeded":2`)

	// All 8 fleet control endpoints must propagate X-Request-ID via fleetControlCtx.
	stub.seenCorr = nil
	for i, tc := range []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodGet, "/accounts/1/cell/health-detail", ""},
		{http.MethodPost, "/accounts/1/cell/reconcile-history", `{}`},
		{http.MethodPost, "/accounts/1/cell/recover", `{}`},
		{http.MethodPost, "/accounts/1/cell/reset-ledger", `{}`},
		{http.MethodPost, "/accounts/1/cell/stop-run", `{}`},
		{http.MethodGet, "/accounts/1/cell/self-heal-policy", ""},
		{http.MethodPost, "/accounts/1/cell/self-heal-policy", `{}`},
		{http.MethodPost, "/accounts/cell/batch-control", `{"account_ids":[1],"action":"recover"}`},
	} {
		reqID := "corr-id-" + string(rune('a'+i))
		var req *http.Request
		if tc.body != "" {
			req = httptest.NewRequest(tc.method, tc.path, bytes.NewBufferString(tc.body))
			req.Header.Set("Content-Type", "application/json")
		} else {
			req = httptest.NewRequest(tc.method, tc.path, nil)
		}
		req.Header.Set("X-Request-ID", reqID)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code, "endpoint %s %s", tc.method, tc.path)
		require.Equal(t, reqID, stub.seenCorr[len(stub.seenCorr)-1], "correlation ID dropped on %s %s", tc.method, tc.path)
	}
	require.Len(t, stub.seenCorr, 8)
}
