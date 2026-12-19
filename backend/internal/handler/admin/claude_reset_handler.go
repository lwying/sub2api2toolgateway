package admin

import (
	"context"
	"strconv"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

type claudeResetReader interface {
	Query(context.Context, int64) (*service.ClaudeResetCredits, error)
	Redeem(context.Context, int64, string) (*service.ClaudeResetOutcome, error)
}

func (h *AccountHandler) SetClaudeResetCreditService(s *service.ClaudeResetCreditService) {
	h.claudeResetCredits = s
}

func (h *AccountHandler) ClaudeResetCredits(c *gin.Context) {
	id, err := strconv.ParseInt(c.Param("id"), 10, 64)
	if err != nil || id <= 0 {
		response.BadRequest(c, "Invalid account ID")
		return
	}
	if ctrl, ok := h.adminService.(service.CellControlAdminService); ok {
		if result, handled, err := ctrl.InspectCellResetCredits(c.Request.Context(), id); err != nil {
			response.ErrorFrom(c, err)
			return
		} else if handled {
			response.Success(c, result)
			return
		}
	} else if result, handled, err := h.controlCell(c, id, service.CellResetCredits, ""); err != nil {
		response.ErrorFrom(c, err)
		return
	} else if handled {
		response.Success(c, result)
		return
	}
	if h.claudeResetCredits == nil {
		response.Error(c, 503, "Claude reset service unavailable")
		return
	}
	status, err := h.claudeResetCredits.Query(c.Request.Context(), id)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, status)
}

// RedeemClaudeResetCredit consumes the upstream next reset credit. The request has
// no body: the server picks the grant; the Idempotency-Key header identifies one
// operator confirmation and replays its outcome.
func (h *AccountHandler) RedeemClaudeResetCredit(c *gin.Context) {
	id, err := strconv.ParseInt(c.Param("id"), 10, 64)
	if err != nil || id <= 0 {
		response.BadRequest(c, "Invalid account ID")
		return
	}
	rawKey := c.GetHeader("Idempotency-Key")
	if ctrl, ok := h.adminService.(service.CellControlAdminService); ok {
		var typedKey cellgateway.IdempotencyKey
		if rawKey != "" {
			typedKey, err = cellgateway.NewIdempotencyKey(rawKey)
			if err != nil {
				response.ErrorFrom(c, err)
				return
			}
		}
		if result, handled, err := ctrl.RedeemCellResetCredit(c.Request.Context(), id, typedKey); err != nil {
			response.ErrorFrom(c, err)
			return
		} else if handled {
			response.Success(c, result)
			return
		}
	} else if result, handled, err := h.controlCell(c, id, service.CellRedeemCredit, rawKey); err != nil {
		response.ErrorFrom(c, err)
		return
	} else if handled {
		response.Success(c, result)
		return
	}
	if h.claudeResetCredits == nil {
		response.Error(c, 503, "Claude reset service unavailable")
		return
	}
	result, err := h.claudeResetCredits.Redeem(c.Request.Context(), id, rawKey)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, result)
}

func (h *AccountHandler) controlCell(c *gin.Context, id int64, action, key string) (any, bool, error) {
	if action == service.CellClearUpstream {
		if ctrl, ok := h.adminService.(service.CellControlAdminService); ok {
			handled, err := ctrl.ClearCellUpstreamState(c.Request.Context(), id)
			return nil, handled, err
		}
	}
	control, ok := h.adminService.(interface {
		ControlCell(context.Context, int64, string, string) (any, bool, error)
	})
	if !ok {
		return nil, false, nil
	}
	return control.ControlCell(c.Request.Context(), id, action, key)
}
