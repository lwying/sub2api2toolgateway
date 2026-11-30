package admin

import (
	"encoding/json"
	"errors"
	pkghttputil "github.com/Wei-Shaw/sub2api/internal/pkg/httputil"
	"net/http"

	"github.com/Wei-Shaw/sub2api/internal/pkg/adminaccess"
	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

const maxToolGatewaySyncBodyBytes = 1 << 20 // 1 MiB

// SyncToolGatewayCells handles idempotent batch Cell import and status sync from Node Admin or Admin UI.
// POST /api/v1/admin/tool-gateway/cells/sync
func (h *AccountHandler) SyncToolGatewayCells(c *gin.Context) {
	if p := adminaccess.RestrictedFromContext(c.Request.Context()); p != nil && !p.Policy.FullAccess {
		response.Error(c, http.StatusForbidden, "Full admin access is required to sync ToolGateway cells")
		return
	}
	if h == nil || h.adminService == nil {
		response.Error(c, http.StatusServiceUnavailable, "ToolGateway sync service is unavailable")
		return
	}
	syncer, ok := h.adminService.(service.ToolGatewaySyncService)
	if !ok {
		response.Error(c, http.StatusServiceUnavailable, "ToolGateway sync service is unavailable")
		return
	}

	if c.Request.ContentLength > maxToolGatewaySyncBodyBytes {
		response.Error(c, 413, "sync payload too large")
		return
	}
	if enc := c.GetHeader("Content-Encoding"); enc != "" && enc != "identity" {
		response.Error(c, 415, "unsupported sync payload encoding")
		return
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxToolGatewaySyncBodyBytes)
	raw, err := pkghttputil.ReadRequestBodyWithPrealloc(c.Request)
	var limit *http.MaxBytesError
	switch {
	case errors.As(err, &limit) || len(raw) > maxToolGatewaySyncBodyBytes:
		response.Error(c, 413, "sync payload too large")
		return
	case errors.Is(err, pkghttputil.ErrRequestBodyMemoryBudget):
		c.Header("Retry-After", "1")
		response.Error(c, 503, "sync ingress busy")
		return
	case err != nil:
		response.BadRequest(c, "invalid sync body")
		return
	}
	if err = pkghttputil.ReserveRequestBodyMemory(c.Request.Context(), int64(len(raw))*2); err != nil {
		c.Header("Retry-After", "1")
		response.Error(c, 503, "sync ingress busy")
		return
	}
	var input service.ToolGatewaySyncInput
	if json.Unmarshal(raw, &input) != nil {
		response.BadRequest(c, "Invalid ToolGateway sync payload")
		return
	}

	result, err := syncer.SyncToolGatewayCells(c.Request.Context(), &input)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}

	response.Success(c, result)
}
