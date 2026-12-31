package middleware

import (
	"context"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

const clientRequestIDHeader = "X-Client-Request-ID"

// ClientRequestID ensures every request has a unique client_request_id in request.Context().
//
// This is used by the Ops monitoring module for end-to-end request correlation.
func ClientRequestID() gin.HandlerFunc {
	return func(c *gin.Context) {
		if c.Request == nil {
			c.Next()
			return
		}

		ctx := c.Request.Context()
		rawID, _ := ctx.Value(ctxkey.ClientRequestID).(string)
		id, valid := normalizeCorrelationID(rawID)
		if !valid {
			id = uuid.New().String()
		}

		c.Header(clientRequestIDHeader, id)
		ctx = context.WithValue(ctx, ctxkey.ClientRequestID, id)

		if managed, _ := ctx.Value(requestLoggerManagedKey).(bool); managed {
			requestID, _ := ctx.Value(ctxkey.RequestID).(string)
			requestID, validRequestID := normalizeCorrelationID(requestID)
			if !validRequestID {
				requestID = ""
			}
			reqLogger, boundKeys := buildRequestContextLogger(c, requestID, id)
			ctx = withRequestLoggerBoundKeys(ctx, boundKeys)
			ctx = logger.IntoContext(ctx, reqLogger)
		} else if !RequestLoggerHasBoundKey(ctx, "client_request_id") {
			reqLogger := WrapLoggerDedupFields(logger.FromContext(ctx), "service", "env").With(
				zap.String("client_request_id", strings.TrimSpace(id)),
			)
			ctx = appendRequestLoggerBoundKey(ctx, "client_request_id")
			ctx = logger.IntoContext(ctx, reqLogger)
		}

		c.Request = c.Request.WithContext(ctx)
		c.Next()
	}
}
