package admin

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/adminaccess"
	pkghttputil "github.com/Wei-Shaw/sub2api/internal/pkg/httputil"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type stubToolGatewaySyncAdminService struct {
	service.AdminService
	calls int
	last  *service.ToolGatewaySyncInput
}

func (s *stubToolGatewaySyncAdminService) SyncToolGatewayCells(_ context.Context, input *service.ToolGatewaySyncInput) (*service.ToolGatewaySyncResult, error) {
	s.calls++
	s.last = input
	items := make([]service.ToolGatewaySyncItemResult, 0, len(input.Cells))
	for i, c := range input.Cells {
		sched := true
		if c.Schedulable != nil {
			sched = *c.Schedulable
		}
		items = append(items, service.ToolGatewaySyncItemResult{
			CellID:      c.CellID,
			AccountID:   int64(200 + i),
			Name:        c.Name,
			Schedulable: sched,
			Action:      "created",
		})
	}
	return &service.ToolGatewaySyncResult{
		NodeID:  input.NodeID,
		Created: len(items),
		Items:   items,
	}, nil
}

func TestToolGatewaySyncHandlerContract(t *testing.T) {
	gin.SetMode(gin.TestMode)
	svc := &stubToolGatewaySyncAdminService{}
	h := NewAccountHandler(svc, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)

	// 1. Restricted scoped principal without FullAccess is denied 403.
	wDenied := httptest.NewRecorder()
	cDenied, _ := gin.CreateTestContext(wDenied)
	reqDenied := httptest.NewRequest(http.MethodPost, "/api/v1/admin/tool-gateway/cells/sync", strings.NewReader(`{"schema_version":1}`))
	reqDenied = reqDenied.WithContext(adminaccess.WithPrincipal(reqDenied.Context(), &adminaccess.Principal{
		KeyID:  "1",
		Policy: adminaccess.Policy{FullAccess: false},
	}))
	cDenied.Request = reqDenied
	h.SyncToolGatewayCells(cDenied)
	require.Equal(t, http.StatusForbidden, wDenied.Code)
	require.Equal(t, 0, svc.calls)

	// 2. Valid 3-cell sync bundle succeeds and omits plaintext api_key in response.
	body := `{
		"schema_version": 1,
		"node_id": "us-node-01",
		"ingress_base_url": "https://198.51.100.10:8443",
		"target_group_id": 3,
		"cells": [
			{"cell_id":"cell-01","name":"us-node-01/cell-01","api_key":"agw_secret_1","concurrency":1,"schedulable":true},
			{"cell_id":"cell-02","name":"us-node-01/cell-02","api_key":"agw_secret_2","concurrency":1,"schedulable":false},
			{"cell_id":"cell-03","name":"us-node-01/cell-03","api_key":"agw_secret_3","concurrency":1,"schedulable":true}
		]
	}`
	wOK := httptest.NewRecorder()
	cOK, _ := gin.CreateTestContext(wOK)
	cOK.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/tool-gateway/cells/sync", strings.NewReader(body))
	cOK.Request.Header.Set("Content-Type", "application/json")
	h.SyncToolGatewayCells(cOK)
	require.Equal(t, http.StatusOK, wOK.Code, wOK.Body.String())
	require.NotContains(t, wOK.Body.String(), "agw_secret_")

	var envelope struct {
		Code int                           `json:"code"`
		Data service.ToolGatewaySyncResult `json:"data"`
	}
	require.NoError(t, json.Unmarshal(wOK.Body.Bytes(), &envelope))
	require.Equal(t, 0, envelope.Code)
	require.Equal(t, 3, envelope.Data.Created)
	require.False(t, envelope.Data.Items[1].Schedulable)

	// 3. Explicit 0/0 sticky-only thresholds survive JSON decoding as non-nil pointers to 0.0.
	zeroBody := `{
		"schema_version": 1,
		"node_id": "us-node-01",
		"ingress_base_url": "https://198.51.100.10:8443",
		"target_group_id": 3,
		"sticky_only_enter_percent": 0,
		"sticky_only_exit_percent": 0,
		"cells": [
			{"cell_id":"cell-01","api_key":"agw_secret_1","sticky_only_enter_percent":0,"sticky_only_exit_percent":0}
		]
	}`
	wZero := httptest.NewRecorder()
	cZero, _ := gin.CreateTestContext(wZero)
	cZero.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/tool-gateway/cells/sync", strings.NewReader(zeroBody))
	cZero.Request.Header.Set("Content-Type", "application/json")
	h.SyncToolGatewayCells(cZero)
	require.Equal(t, http.StatusOK, wZero.Code, wZero.Body.String())
	require.NotNil(t, svc.last)
	require.NotNil(t, svc.last.StickyOnlyEnterPercent)
	require.NotNil(t, svc.last.StickyOnlyExitPercent)
	require.Equal(t, 0.0, *svc.last.StickyOnlyEnterPercent)
	require.Equal(t, 0.0, *svc.last.StickyOnlyExitPercent)
	require.Len(t, svc.last.Cells, 1)
	require.NotNil(t, svc.last.Cells[0].StickyOnlyEnterPercent)
	require.NotNil(t, svc.last.Cells[0].StickyOnlyExitPercent)
	require.Equal(t, 0.0, *svc.last.Cells[0].StickyOnlyEnterPercent)
	require.Equal(t, 0.0, *svc.last.Cells[0].StickyOnlyExitPercent)
}

func TestToolGatewaySyncIngressLimits(t *testing.T) {
	svc := &stubToolGatewaySyncAdminService{}
	h := NewAccountHandler(svc, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	for _, tc := range []struct {
		name   string
		body   string
		budget int64
		want   int
	}{{"request limit", strings.Repeat(" ", maxToolGatewaySyncBodyBytes+1), 0, 413}, {"instance budget", "{}", 1, 503}} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			req := httptest.NewRequest("POST", "/", strings.NewReader(tc.body))
			req.ContentLength = -1
			ctx, end := pkghttputil.WithRequestBodyMemoryBudget(req.Context(), pkghttputil.NewBodyMemoryBudget(tc.budget))
			defer end()
			c.Request = req.WithContext(ctx)
			h.SyncToolGatewayCells(c)
			require.Equal(t, tc.want, w.Code)
			require.Zero(t, svc.calls)
		})
	}
}
