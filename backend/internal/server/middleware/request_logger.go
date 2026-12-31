package middleware

import (
	"context"
	"slices"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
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
	// Wrap with dedupFieldsCore seeded with global logger keys ("service", "env")
	// so every direct logger.FromContext(ctx) caller also emits zero duplicate keys.
	base := WrapLoggerDedupFields(logger.L().Named("http"), "service", "env")
	return base.With(fields...), boundKeys
}

// WrapLoggerDedupFields wraps l's zapcore.Core with an immutable key-deduplicating
// core seeded with preboundKeys so subsequent With(...) and Write(...) calls never
// emit duplicate JSON keys.
func WrapLoggerDedupFields(l *zap.Logger, preboundKeys ...string) *zap.Logger {
	if l == nil {
		return zap.NewNop()
	}
	return l.WithOptions(zap.WrapCore(func(core zapcore.Core) zapcore.Core {
		if existing, ok := core.(*dedupFieldsCore); ok {
			return existing.withSeededKeys(preboundKeys)
		}
		keys := make(map[string]struct{}, len(preboundKeys)+8)
		for _, k := range preboundKeys {
			if k != "" {
				keys[k] = struct{}{}
			}
		}
		return &dedupFieldsCore{
			Core: core,
			keys: keys,
		}
	}))
}

type dedupFieldsCore struct {
	zapcore.Core
	keys map[string]struct{}
}

func (d *dedupFieldsCore) withSeededKeys(extra []string) *dedupFieldsCore {
	if len(extra) == 0 {
		return d
	}
	next := make(map[string]struct{}, len(d.keys)+len(extra))
	for k := range d.keys {
		next[k] = struct{}{}
	}
	for _, k := range extra {
		if k != "" {
			next[k] = struct{}{}
		}
	}
	return &dedupFieldsCore{Core: d.Core, keys: next}
}

func (d *dedupFieldsCore) With(fields []zapcore.Field) zapcore.Core {
	filtered, added := d.filterFields(fields)
	if len(filtered) == 0 {
		return d
	}
	nextKeys := make(map[string]struct{}, len(d.keys)+len(added))
	for k := range d.keys {
		nextKeys[k] = struct{}{}
	}
	for _, k := range added {
		nextKeys[k] = struct{}{}
	}
	return &dedupFieldsCore{
		Core: d.Core.With(filtered),
		keys: nextKeys,
	}
}

func (d *dedupFieldsCore) Check(entry zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if d.Enabled(entry.Level) {
		return ce.AddCore(entry, d)
	}
	return ce
}

func (d *dedupFieldsCore) Write(entry zapcore.Entry, fields []zapcore.Field) error {
	filtered, _ := d.filterFields(fields)
	if ce := d.Core.Check(entry, nil); ce != nil {
		ce.Write(filtered...)
	}
	return nil
}

func (d *dedupFieldsCore) filterFields(fields []zapcore.Field) ([]zapcore.Field, []string) {
	if len(fields) == 0 {
		return nil, nil
	}
	var seen map[string]struct{}
	var filtered []zapcore.Field
	var added []string
	for i, f := range fields {
		key := f.Key
		duplicate := false
		if key != "" {
			if _, ok := d.keys[key]; ok {
				duplicate = true
			} else if seen != nil {
				if _, ok := seen[key]; ok {
					duplicate = true
				}
			}
		}
		if duplicate {
			if filtered == nil {
				filtered = make([]zapcore.Field, 0, len(fields)-1)
				filtered = append(filtered, fields[:i]...)
			}
			continue
		}
		if key != "" {
			if seen == nil {
				seen = make(map[string]struct{}, len(fields))
			}
			seen[key] = struct{}{}
			added = append(added, key)
		}
		if filtered != nil {
			filtered = append(filtered, f)
		}
	}
	if filtered == nil {
		return fields, added
	}
	return filtered, added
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
