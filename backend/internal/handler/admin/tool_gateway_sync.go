package admin

import (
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

	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxToolGatewaySyncBodyBytes)
	var input service.ToolGatewaySyncInput
	if err := c.ShouldBindJSON(&input); err != nil {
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
