package middleware

import (
	"net/http"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/pkg/httputil"
	"github.com/Wei-Shaw/sub2api/internal/pkg/requestmodel"
	"github.com/Wei-Shaw/sub2api/internal/service"

	"github.com/gin-gonic/gin"
)

// GroupClientOS enforces per-group client OS allowlists (groups.allowed_client_os)
// at gateway ingress before model allowlist checks, composite route rewrites,
// user concurrency slot acquisition, account selection, or Cell hold creation.
//
// Fast path: when the API key has no group or AllowedClientOS is empty, this
// middleware performs zero request-body reads and passes straight through.
func GroupClientOS() gin.HandlerFunc {
	return func(c *gin.Context) {
		apiKey, ok := GetAPIKeyFromContext(c)
		if !ok || apiKey == nil || apiKey.Group == nil || c.Request == nil {
			c.Next()
			return
		}
		group := apiKey.Group
		if !group.HasClientOSRestriction() {
			// Unrestricted group: zero body read. Only inspect headers when a fallback
			// group exists so downstream fallback OS checks have header-detected OS.
			if group.FallbackGroupID != nil || group.FallbackGroupIDOnInvalidRequest != nil {
				if detected, definitive := service.DetectClientOSFromHeaders(c.Request.Header); definitive {
					c.Request = c.Request.WithContext(service.WithClientOS(c.Request.Context(), detected))
				}
			}
			c.Next()
			return
		}

		detected, definitive := service.DetectClientOSFromHeaders(c.Request.Header)
		if !definitive && detected == "" {
			switch c.Request.Method {
			case http.MethodPost, http.MethodPut, http.MethodPatch:
				body, err := httputil.ReadRequestBodyWithPrealloc(c.Request)
				if err != nil {
					if RejectRequestBodyReadError(c, "middleware.group_client_os", err) {
						return
					}
					AbortWithRequestBodyReadFailure(c, "middleware.group_client_os", err)
					return
				}
				requestmodel.ResetRequestBody(c.Request, body)
				detected = service.DetectClientOSFromBody(body)
			}
		}

		c.Request = c.Request.WithContext(service.WithClientOS(c.Request.Context(), detected))
		if group.AllowsClientOS(detected) {
			c.Next()
			return
		}

		service.MarkOpsClientBusinessLimited(c, service.OpsClientBusinessLimitedReasonLocalPolicyDenied)
		MarkIngressRejected(c, IngressRejectClientOSNotAllowed)
		writeClientOSForbiddenError(c, service.ErrClientOSNotAllowed.Error())
		c.Abort()
	}
}

func writeClientOSForbiddenError(c *gin.Context, message string) {
	path := ""
	if c.Request != nil && c.Request.URL != nil {
		path = c.Request.URL.Path
	}
	switch {
	case strings.HasPrefix(path, "/v1beta") || strings.HasPrefix(path, "/antigravity/v1beta"):
		GoogleErrorWriter(c, http.StatusForbidden, message)
	case strings.Contains(path, "/messages"):
		AnthropicErrorWriter(c, http.StatusForbidden, message)
	default:
		c.JSON(http.StatusForbidden, gin.H{
			"error": gin.H{
				"type":    "permission_error",
				"message": message,
			},
		})
	}
}
