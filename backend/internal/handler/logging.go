package handler

import (
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	middleware2 "github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func requestLogger(c *gin.Context, component string, fields ...zap.Field) *zap.Logger {
	base := logger.L()
	var preboundKeys []string
	if c != nil && c.Request != nil {
		ctx := c.Request.Context()
		base = logger.FromContext(ctx)
		preboundKeys = middleware2.RequestLoggerBoundKeys(ctx)
	}

	if component != "" {
		fields = append([]zap.Field{zap.String("component", component)}, fields...)
	}
	base = wrapLoggerWithDedupCore(base, preboundKeys)
	if len(fields) == 0 {
		return base
	}
	return base.With(fields...)
}

func wrapLoggerWithDedupCore(l *zap.Logger, preboundKeys []string) *zap.Logger {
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
