package admin

import (
	"context"
	"net/http"
	"strconv"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

func (h *AccountHandler) fleetControlService() (service.CellFleetControlAdminService, bool) {
	svc, ok := h.adminService.(service.CellFleetControlAdminService)
	return svc, ok
}

func parseCellAccountID(c *gin.Context) (int64, bool) {
	id, err := strconv.ParseInt(c.Param("id"), 10, 64)
	if err != nil || id <= 0 {
		response.BadRequest(c, "Invalid account ID")
		return 0, false
	}
	return id, true
}

func fleetControlCtx(c *gin.Context) context.Context {
	return cellgateway.WithControlCorrelationID(c.Request.Context(), c.GetHeader("X-Request-ID"))
}

// GetCellHealthDetail returns live Node Admin health-detail (or latest S3-07 fallback).
func (h *AccountHandler) GetCellHealthDetail(c *gin.Context) {
	id, ok := parseCellAccountID(c)
	if !ok {
		return
	}
	svc, ok := h.fleetControlService()
	if !ok {
		response.Error(c, http.StatusServiceUnavailable, "Cell fleet control unavailable")
		return
	}
	res, handled, err := svc.GetCellHealthDetail(fleetControlCtx(c), id)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	if !handled {
		response.NotFound(c, "Account is not a ToolGateway Cell")
		return
	}
	response.Success(c, res)
}

// ReconcileCellHistory triggers safe historical reconciliation on Node Admin.
func (h *AccountHandler) ReconcileCellHistory(c *gin.Context) {
	id, ok := parseCellAccountID(c)
	if !ok {
		return
	}
	svc, ok := h.fleetControlService()
	if !ok {
		response.Error(c, http.StatusServiceUnavailable, "Cell fleet control unavailable")
		return
	}
	res, handled, err := svc.ReconcileCellHistory(c.Request.Context(), id, c.GetHeader("Idempotency-Key"))
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	if !handled {
		response.NotFound(c, "Account is not a ToolGateway Cell")
		return
	}
	response.Success(c, res)
}

// RecoverCell triggers compliant container/latch recovery on Node Admin.
func (h *AccountHandler) RecoverCell(c *gin.Context) {
	id, ok := parseCellAccountID(c)
	if !ok {
		return
	}
	var req cellgateway.CellRecoverRequest
	if c.Request.ContentLength != 0 {
		if err := c.ShouldBindJSON(&req); err != nil {
			response.BadRequest(c, "Invalid recover payload")
			return
		}
	}
	svc, ok := h.fleetControlService()
	if !ok {
		response.Error(c, http.StatusServiceUnavailable, "Cell fleet control unavailable")
		return
	}
	res, handled, err := svc.RecoverCell(fleetControlCtx(c), id, req, c.GetHeader("Idempotency-Key"))
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	if !handled {
		response.NotFound(c, "Account is not a ToolGateway Cell")
		return
	}
	response.Success(c, res)
}

// ResetCellLedger triggers guarded runtime ledger rebuild on Node Admin.
func (h *AccountHandler) ResetCellLedger(c *gin.Context) {
	id, ok := parseCellAccountID(c)
	if !ok {
		return
	}
	var req cellgateway.CellResetLedgerRequest
	if c.Request.ContentLength != 0 {
		if err := c.ShouldBindJSON(&req); err != nil {
			response.BadRequest(c, "Invalid reset-ledger payload")
			return
		}
	}
	svc, ok := h.fleetControlService()
	if !ok {
		response.Error(c, http.StatusServiceUnavailable, "Cell fleet control unavailable")
		return
	}
	res, handled, err := svc.ResetCellLedger(fleetControlCtx(c), id, req, c.GetHeader("Idempotency-Key"))
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	if !handled {
		response.NotFound(c, "Account is not a ToolGateway Cell")
		return
	}
	response.Success(c, res)
}

// StopCellRun forwards an exact 7-tuple stop-run command to Node Admin.
func (h *AccountHandler) StopCellRun(c *gin.Context) {
	id, ok := parseCellAccountID(c)
	if !ok {
		return
	}
	var body map[string]any
	if err := c.ShouldBindJSON(&body); err != nil {
		response.BadRequest(c, "Invalid stop-run payload")
		return
	}
	svc, ok := h.fleetControlService()
	if !ok {
		response.Error(c, http.StatusServiceUnavailable, "Cell fleet control unavailable")
		return
	}
	res, handled, err := svc.StopCellRun(c.Request.Context(), id, body)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	if !handled {
		response.NotFound(c, "Account is not a ToolGateway Cell")
		return
	}
	response.Success(c, res)
}

// GetCellSelfHealPolicy reads the effective per-Cell self-heal policy from Node Admin.
func (h *AccountHandler) GetCellSelfHealPolicy(c *gin.Context) {
	id, ok := parseCellAccountID(c)
	if !ok {
		return
	}
	svc, ok := h.fleetControlService()
	if !ok {
		response.Error(c, http.StatusServiceUnavailable, "Cell fleet control unavailable")
		return
	}
	res, handled, err := svc.GetCellSelfHealPolicy(c.Request.Context(), id)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	if !handled {
		response.NotFound(c, "Account is not a ToolGateway Cell")
		return
	}
	response.Success(c, res)
}

// SetCellSelfHealPolicy updates the per-Cell self-heal policy on Node Admin.
func (h *AccountHandler) SetCellSelfHealPolicy(c *gin.Context) {
	id, ok := parseCellAccountID(c)
	if !ok {
		return
	}
	var patch map[string]any
	if err := c.ShouldBindJSON(&patch); err != nil {
		response.BadRequest(c, "Invalid self-heal policy payload")
		return
	}
	svc, ok := h.fleetControlService()
	if !ok {
		response.Error(c, http.StatusServiceUnavailable, "Cell fleet control unavailable")
		return
	}
	res, handled, err := svc.SetCellSelfHealPolicy(c.Request.Context(), id, patch)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	if !handled {
		response.NotFound(c, "Account is not a ToolGateway Cell")
		return
	}
	response.Success(c, res)
}

// BatchCellControl runs a bounded, per-node throttled fleet remediation or policy update.
func (h *AccountHandler) BatchCellControl(c *gin.Context) {
	var req service.BatchCellControlRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		response.BadRequest(c, "Invalid batch control payload")
		return
	}
	svc, ok := h.fleetControlService()
	if !ok {
		response.Error(c, http.StatusServiceUnavailable, "Cell fleet control unavailable")
		return
	}
	receipt, err := svc.BatchCellControl(fleetControlCtx(c), req)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, receipt)
}
