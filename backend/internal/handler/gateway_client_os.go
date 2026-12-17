package handler

import (
	"errors"
	"net/http"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

// enforceGroupClientOS detects and attaches the canonical client OS onto
// c.Request.Context() (when not already attached by GroupClientOS middleware)
// and enforces group.AllowedClientOS fail-closed before user slot acquisition,
// account selection, or Cell hold creation.
func enforceGroupClientOS(c *gin.Context, group *service.Group, body []byte, writeErr func(*gin.Context, int, string, string)) bool {
	if c == nil || c.Request == nil || group == nil {
		return true
	}
	hasRestriction := group.HasClientOSRestriction()
	hasFallback := group.FallbackGroupID != nil || group.FallbackGroupIDOnInvalidRequest != nil
	if !hasRestriction && !hasFallback {
		return true
	}
	clientOS, alreadyDetected := service.ClientOSFromContext(c.Request.Context())
	if !alreadyDetected {
		clientOS = service.DetectClientOS(c.Request.Header, body)
		c.Request = c.Request.WithContext(service.WithClientOS(c.Request.Context(), clientOS))
	}
	if !hasRestriction {
		return true
	}
	if group.AllowsClientOS(clientOS) {
		return true
	}
	service.MarkOpsClientBusinessLimited(c, service.OpsClientBusinessLimitedReasonLocalPolicyDenied)
	writeErr(c, http.StatusForbidden, "permission_error", service.ErrClientOSNotAllowed.Error())
	return false
}

// handleClientOSSelectionError maps service.ErrClientOSNotAllowed returned by
// scheduler/fallback group resolution to a 403 permission_error response.
func handleClientOSSelectionError(c *gin.Context, err error, writeErr func(*gin.Context, int, string, string)) bool {
	if !errors.Is(err, service.ErrClientOSNotAllowed) {
		return false
	}
	service.MarkOpsClientBusinessLimited(c, service.OpsClientBusinessLimitedReasonLocalPolicyDenied)
	writeErr(c, http.StatusForbidden, "permission_error", service.ErrClientOSNotAllowed.Error())
	return true
}
