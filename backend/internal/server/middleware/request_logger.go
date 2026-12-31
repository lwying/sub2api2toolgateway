package middleware

import (
	"context"
	"slices"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

const requestIDHeader = "X-Request-ID"

type requestLoggerContextKey string

const (
	requestLoggerManagedKey   requestLoggerContextKey = "sub2api.middleware.request_logger_managed"
	requestLoggerBoundKeysKey requestLoggerContextKey = "sub2api.middleware.request_logger_bound_keys"
)

func buildRequestContextLogger(c *gin.Context, requestID, clientRequestID string) (*zap.Logger, []string) {
	fields := make([]zap.Field, 0, 4)
	boundKeys := make([]string, 0, 4)
	if requestID != "" {
		fields = append(fields, zap.String("request_id", requestID))
		boundKeys = append(boundKeys, "request_id")
	}
	if clientRequestID != "" {
		fields = append(fields, zap.String("client_request_id", clientRequestID))
		boundKeys = append(boundKeys, "client_request_id")
	}
	if c != nil && c.Request != nil {
		if c.Request.URL != nil {
			fields = append(fields, zap.String("path", c.Request.URL.Path))
			boundKeys = append(boundKeys, "path")
		}
		fields = append(fields, zap.String("method", c.Request.Method))
		boundKeys = append(boundKeys, "method")
	}
	// Use Named("http") instead of zap.String("component", "http") so downstream
	// handlers and services can attach their own single "component" field without
	// emitting duplicate JSON keys, while ops_system_logs still falls back to
	// entry.LoggerName ("http") when no explicit component field is attached.
	return logger.L().Named("http").With(fields...), boundKeys
}

func withRequestLoggerBoundKeys(ctx context.Context, keys []string) context.Context {
	return context.WithValue(ctx, requestLoggerBoundKeysKey, slices.Clone(keys))
}

func appendRequestLoggerBoundKey(ctx context.Context, key string) context.Context {
	existing := RequestLoggerBoundKeys(ctx)
	if slices.Contains(existing, key) {
		return ctx
	}
	next := make([]string, len(existing), len(existing)+1)
	copy(next, existing)
	next = append(next, key)
	return context.WithValue(ctx, requestLoggerBoundKeysKey, next)
}

// RequestLoggerBoundKeys returns the structured field keys already bound to the
// request-scoped logger in ctx by RequestLogger / ClientRequestID.
func RequestLoggerBoundKeys(ctx context.Context) []string {
	if ctx == nil {
		return nil
	}
	keys, _ := ctx.Value(requestLoggerBoundKeysKey).([]string)
	if len(keys) == 0 {
		return nil
	}
	return slices.Clone(keys)
}

// RequestLoggerHasBoundKey reports whether key is already bound to the
// request-scoped logger in ctx by RequestLogger / ClientRequestID.
func RequestLoggerHasBoundKey(ctx context.Context, key string) bool {
	if ctx == nil || key == "" {
		return false
	}
	keys, _ := ctx.Value(requestLoggerBoundKeysKey).([]string)
	return slices.Contains(keys, key)
}

// RequestLogger 在请求入口注入 request-scoped logger。
func RequestLogger() gin.HandlerFunc {
	return func(c *gin.Context) {
		if c.Request == nil {
			c.Next()
			return
		}

		requestID, validRequestID := normalizeCorrelationID(c.GetHeader(requestIDHeader))
		if !validRequestID {
			requestID = uuid.NewString()
		}
		c.Header(requestIDHeader, requestID)

		ctx := context.WithValue(c.Request.Context(), ctxkey.RequestID, requestID)
		rawClientRequestID, _ := ctx.Value(ctxkey.ClientRequestID).(string)
		clientRequestID, validClientRequestID := normalizeCorrelationID(rawClientRequestID)
		if !validClientRequestID {
			clientRequestID = ""
		}

		reqLogger, boundKeys := buildRequestContextLogger(c, requestID, clientRequestID)
		ctx = context.WithValue(ctx, requestLoggerManagedKey, true)
		ctx = withRequestLoggerBoundKeys(ctx, boundKeys)
		ctx = logger.IntoContext(ctx, reqLogger)
		c.Request = c.Request.WithContext(ctx)
		c.Next()
	}
}
