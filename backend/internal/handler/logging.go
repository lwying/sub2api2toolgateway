package handler

import (
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	middleware2 "github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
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
	base = middleware2.WrapLoggerDedupFields(base, preboundKeys...)
	if len(fields) == 0 {
		return base
	}
	return base.With(fields...)
}
