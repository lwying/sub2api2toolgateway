package admin

import (
	"context"
	"net/http"
	"strconv"

	"github.com/Wei-Shaw/sub2api/internal/pkg/adminaccess"
	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

// enrichToolGatewayCellAdmissions batch-hydrates CellAccountProjection.CellAdmitted
// for all ToolGateway accounts in items from PostgreSQL tool_gateway_cell_admissions.
// Lookup errors fail closed (CellAdmitted remains false).
func (h *AccountHandler) enrichToolGatewayCellAdmissions(ctx context.Context, items []AccountWithConcurrency) {
	if h == nil || h.adminService == nil || len(items) == 0 {
		return
	}
	admitter, ok := h.adminService.(service.ToolGatewayAdmissionService)
	if !ok {
		return
	}
	seen := make(map[int64]struct{})
	ids := make([]int64, 0)
	for i := range items {
		a := items[i].Account
		if a == nil || a.CellAccountProjection == nil || a.ID <= 0 {
			continue
		}
		if _, dup := seen[a.ID]; dup {
			continue
		}
		seen[a.ID] = struct{}{}
		ids = append(ids, a.ID)
	}
	if len(ids) == 0 {
		return
	}
	admittedMap, err := admitter.GetToolGatewayCellAdmissionMap(ctx, ids)
	if err != nil {
		return
	}
	for i := range items {
		a := items[i].Account
		if a == nil || a.CellAccountProjection == nil {
			continue
		}
		a.CellAdmitted = admittedMap[a.ID]
	}
}

// enrichToolGatewayCellDiagnostics batch-hydrates real-time fleet-wide advisory
// egress anti-association correlations and non_cc_group_mix configuration warnings
// for all ToolGateway accounts in items. Errors are non-fatal (advisory only).
func (h *AccountHandler) enrichToolGatewayCellDiagnostics(ctx context.Context, items []AccountWithConcurrency) {
	if h == nil || h.adminService == nil || len(items) == 0 {
		return
	}
	diagSvc, ok := h.adminService.(service.ToolGatewayDiagnosticsService)
	if !ok {
		return
	}
	seen := make(map[int64]struct{})
	ids := make([]int64, 0)
	for i := range items {
		a := items[i].Account
		if a == nil || a.CellAccountProjection == nil || a.ID <= 0 {
			continue
		}
		if _, dup := seen[a.ID]; dup {
			continue
		}
		seen[a.ID] = struct{}{}
		ids = append(ids, a.ID)
	}
	if len(ids) == 0 {
		return
	}
	diagMap, err := diagSvc.GetToolGatewayCellDiagnostics(ctx, ids)
	if err != nil {
		return
	}
	for i := range items {
		a := items[i].Account
		if a == nil || a.CellAccountProjection == nil {
			continue
		}
		diag, ok := diagMap[a.ID]
		if !ok {
			a.EgressCorrelation = nil
			a.ConfigWarnings = nil
			a.NonCCGroupNames = nil
			continue
		}
		a.EgressCorrelation = diag.EgressCorrelation
		if len(diag.ConfigWarnings) > 0 {
			a.ConfigWarnings = append([]string(nil), diag.ConfigWarnings...)
			a.NonCCGroupNames = append([]string(nil), diag.NonCCGroupNames...)
		} else {
			a.ConfigWarnings = nil
			a.NonCCGroupNames = nil
		}
	}
}

// AdmitToolGatewayCell explicitly admits a single ToolGateway Cell account for routing.
// POST /api/v1/admin/accounts/:id/admit-cell
func (h *AccountHandler) AdmitToolGatewayCell(c *gin.Context) {
	if p := adminaccess.RestrictedFromContext(c.Request.Context()); p != nil && !p.Policy.FullAccess {
		response.Error(c, http.StatusForbidden, "Full admin access is required to admit ToolGateway cells")
		return
	}
	accountID, err := strconv.ParseInt(c.Param("id"), 10, 64)
	if err != nil || accountID <= 0 {
		response.BadRequest(c, "Invalid account ID")
		return
	}
	if h == nil || h.adminService == nil {
		response.Error(c, http.StatusServiceUnavailable, "ToolGateway admission service is unavailable")
		return
	}
	admitter, ok := h.adminService.(service.ToolGatewayAdmissionService)
	if !ok {
		response.Error(c, http.StatusServiceUnavailable, "ToolGateway admission service is unavailable")
		return
	}
	result, err := admitter.AdmitToolGatewayCell(c.Request.Context(), accountID)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, result)
}
