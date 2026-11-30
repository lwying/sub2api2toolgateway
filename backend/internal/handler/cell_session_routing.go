package handler

import (
	"errors"
	"net/http"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

func (h *GatewayHandler) selectCellRoute(c *gin.Context, key *service.APIKey, body []byte, model string) (*service.CellRoute, bool) {
	r, err := h.gatewayService.RouteCell(c.Request.Context(), key, c.Request.Header, body, model)
	if err == nil {
		return r, true
	}
	switch {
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
