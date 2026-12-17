package handler

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

// AllowOtherMessagesPlatform is called before the public router dispatches to a
// different protocol handler. A reconfigured pinned group must fail closed.
func (h *GatewayHandler) AllowOtherMessagesPlatform(c *gin.Context) bool {
	if h == nil || h.gatewayService == nil {
		return true
	}
	key, ok := middleware.GetAPIKeyFromContext(c)
	if !ok || key == nil {
		return true
	}
	dedicated, err := h.gatewayService.HasCellGroup(c.Request.Context(), key.GroupID, c.GetHeader("X-Claude-Code-Session-Id"))
	if err != nil || dedicated {
		h.errorResponse(c, http.StatusServiceUnavailable, "api_error", service.ErrCellUnavailable.Error())
		return false
	}
	return true
}

func (h *GatewayHandler) selectCellRoute(c *gin.Context, key *service.APIKey, body []byte, model string, count bool) (*service.CellRoute, bool) {
	r, err := h.gatewayService.RouteCell(c.Request.Context(), key, c.Request.Header, body, c.Request.URL.RawQuery, model, count)
	if err == nil {
		return r, true
	}
	var cooldown *service.CellCooldownError
	switch {
	case errors.As(err, &cooldown):
		if seconds := cooldown.RetryAfterSeconds(service.DownstreamRetryAfterMaxSeconds(h.cfg)); seconds > 0 {
			c.Header("Retry-After", strconv.Itoa(seconds))
		}
		if cooldown.State == "overloaded" {
			h.errorResponse(c, 529, "overloaded_error", err.Error())
		} else {
			h.errorResponse(c, http.StatusTooManyRequests, "rate_limit_error", err.Error())
		}
	case errors.Is(err, service.ErrClientOSNotAllowed):
		service.MarkOpsClientBusinessLimited(c, service.OpsClientBusinessLimitedReasonLocalPolicyDenied)
		h.errorResponse(c, http.StatusForbidden, "permission_error", service.ErrClientOSNotAllowed.Error())
	case errors.Is(err, service.ErrInvalidCellSession):
		h.errorResponse(c, http.StatusBadRequest, "invalid_request_error", "An explicit valid conversation identifier is required")
	case errors.Is(err, service.ErrCellSessionOwner):
		h.errorResponse(c, http.StatusBadRequest, "invalid_request_error", "conversation_not_resumable")
	case errors.Is(err, service.ErrCellBusy):
		h.errorResponse(c, http.StatusServiceUnavailable, "overloaded_error", service.ErrCellBusy.Error())
	default:
		h.errorResponse(c, http.StatusServiceUnavailable, "api_error", service.ErrCellUnavailable.Error())
	}
	return nil, false
}
