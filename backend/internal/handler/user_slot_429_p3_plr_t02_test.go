//go:build unit

package handler

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func assertOpsUserConcurrencyP3Routing(t *testing.T, entry *service.OpsInsertErrorLogInput) {
	t.Helper()
	require.NotNil(t, entry, "expected ops_error_logs entry")
	require.Equal(t, http.StatusTooManyRequests, entry.StatusCode)
	require.Nil(t, entry.UpstreamStatusCode, "user concurrency 429 must never populate UpstreamStatusCode (must stay 0/nil)")
	require.Nil(t, entry.UpstreamErrorMessage, "user concurrency 429 must never populate UpstreamErrorMessage")
	require.True(t, entry.IsBusinessLimited, "user concurrency 429 must set is_business_limited=true")
	require.Equal(t, "P3", entry.Severity, "user concurrency 429 must be severity P3")
	require.Equal(t, "platform", entry.ErrorOwner, "user concurrency 429 must have error_owner=platform")
	require.Equal(t, "routing", entry.ErrorPhase, "user concurrency 429 must have error_phase=routing")
	require.Equal(t, "gateway", entry.ErrorSource, "user concurrency 429 must have error_source=gateway")
}

func runOpsMiddlewareSeam(t *testing.T, path string, handlerFn gin.HandlerFunc) (*httptest.ResponseRecorder, *service.OpsInsertErrorLogInput) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	setupOpsErrorLogTestQueue(t, 16)

	ops := service.NewOpsService(&ingressRejectOpsRepo{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	r := gin.New()
	r.Use(OpsErrorLoggerMiddleware(ops))
	r.POST(path, handlerFn)

	req := httptest.NewRequest(http.MethodPost, path, nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	require.Equal(t, int64(1), OpsErrorLogQueueLength(), "expected exactly one ops_error_logs entry")
	job := <-opsErrorLogQueue
	return rec, job.entry
}

func TestPLRT02_UserConcurrencyTimeout429_NonStreamAndKeepaliveStreamAreP3Routing(t *testing.T) {
	gwHandler := &GatewayHandler{cfg: &config.Config{}}
	openAIHandler := &OpenAIGatewayHandler{cfg: &config.Config{}}

	t.Run("GatewayHandler non-streaming user slot timeout -> P3 routing", func(t *testing.T) {
		rec, entry := runOpsMiddlewareSeam(t, "/v1/messages", func(c *gin.Context) {
			gwHandler.handleConcurrencyError(c, &ConcurrencyError{SlotType: "user", IsTimeout: true}, "user", false)
		})
		require.Equal(t, http.StatusTooManyRequests, rec.Code)
		assertOpsUserConcurrencyP3Routing(t, entry)
	})

	t.Run("GatewayHandler non-streaming user wait queue full -> P3 routing", func(t *testing.T) {
		rec, entry := runOpsMiddlewareSeam(t, "/v1/chat/completions", func(c *gin.Context) {
			gwHandler.handleConcurrencyError(c, &WaitQueueFullError{SlotType: "user"}, "user", false)
		})
		require.Equal(t, http.StatusTooManyRequests, rec.Code)
		assertOpsUserConcurrencyP3Routing(t, entry)
	})

	t.Run("GatewayHandler streamStarted=true wait-stream keepalive user slot timeout -> P3 routing with zero UpstreamStatusCode", func(t *testing.T) {
		for _, path := range []string{"/v1/messages", "/v1/chat/completions", "/v1/responses"} {
			t.Run(path, func(t *testing.T) {
				rec, entry := runOpsMiddlewareSeam(t, path, func(c *gin.Context) {
					setOpsRequestContext(c, "claude-sonnet-5-5", true)
					c.Header("Content-Type", "text/event-stream")
					c.Status(http.StatusOK)
					_, _ = fmt.Fprint(c.Writer, ": ping\n\n")
					c.Writer.(http.Flusher).Flush()
					gwHandler.handleConcurrencyError(c, &ConcurrencyError{SlotType: "user", IsTimeout: true}, "user", true)
				})
				require.Equal(t, http.StatusOK, rec.Code)
				assertOpsUserConcurrencyP3Routing(t, entry)
			})
		}
	})

	t.Run("OpenAIGatewayHandler non-stream and streamStarted=true wait-stream user slot timeout -> P3 routing", func(t *testing.T) {
		for _, streamStarted := range []bool{false, true} {
			name := "non_stream"
			if streamStarted {
				name = "stream_started_keepalive"
			}
			t.Run(name, func(t *testing.T) {
				rec, entry := runOpsMiddlewareSeam(t, "/v1/responses", func(c *gin.Context) {
					setOpsRequestContext(c, "gpt-5.4", streamStarted)
					if streamStarted {
						c.Header("Content-Type", "text/event-stream")
						c.Status(http.StatusOK)
						_, _ = fmt.Fprint(c.Writer, ": ping\n\n")
						c.Writer.(http.Flusher).Flush()
					}
					openAIHandler.handleConcurrencyError(c, &ConcurrencyError{SlotType: "user", IsTimeout: true}, "user", streamStarted)
				})
				if streamStarted {
					require.Equal(t, http.StatusOK, rec.Code)
				} else {
					require.Equal(t, http.StatusTooManyRequests, rec.Code)
				}
				assertOpsUserConcurrencyP3Routing(t, entry)
			})
		}
	})

	t.Run("Gemini googleConcurrencyError user slot timeout -> P3 routing", func(t *testing.T) {
		rec, entry := runOpsMiddlewareSeam(t, "/v1beta/models/gemini-2.5-pro:generateContent", func(c *gin.Context) {
			googleConcurrencyError(c, &ConcurrencyError{SlotType: "user", IsTimeout: true}, "user")
		})
		require.Equal(t, http.StatusTooManyRequests, rec.Code)
		assertOpsUserConcurrencyP3Routing(t, entry)
	})

	t.Run("OpenAI Live user slot rejection -> P3 routing", func(t *testing.T) {
		rec, entry := runOpsMiddlewareSeam(t, "/v1/realtime/calls", func(c *gin.Context) {
			markOpsUserConcurrencyLimited(c)
			openAIHandler.errorResponse(c, http.StatusTooManyRequests, "rate_limit_error", "Live concurrency limit reached")
		})
		require.Equal(t, http.StatusTooManyRequests, rec.Code)
		assertOpsUserConcurrencyP3Routing(t, entry)
	})

	t.Run("Account-slot exhaustion stays distinct from user-slot P3 routing", func(t *testing.T) {
		rec, entry := runOpsMiddlewareSeam(t, "/v1/messages", func(c *gin.Context) {
			gwHandler.handleConcurrencyError(c, &ConcurrencyError{SlotType: "account", IsTimeout: true}, "account", false)
		})
		require.Equal(t, http.StatusTooManyRequests, rec.Code)
		require.NotNil(t, entry)
		require.Equal(t, "P1", entry.Severity, "account-slot exhaustion must keep its distinct P1 severity")
		require.NotEqual(t, "routing", entry.ErrorPhase, "account-slot exhaustion must not be reclassified as user-slot routing")

		recStream, entryStream := runOpsMiddlewareSeam(t, "/v1/messages", func(c *gin.Context) {
			setOpsRequestContext(c, "claude-sonnet-5-5", true)
			c.Header("Content-Type", "text/event-stream")
			c.Status(http.StatusOK)
			_, _ = fmt.Fprint(c.Writer, ": ping\n\n")
			c.Writer.(http.Flusher).Flush()
			gwHandler.handleConcurrencyError(c, &ConcurrencyError{SlotType: "account", IsTimeout: true}, "account", true)
		})
		require.Equal(t, http.StatusOK, recStream.Code)
		require.NotNil(t, entryStream)
		require.Equal(t, "P1", entryStream.Severity, "account-slot wait-stream timeout must remain distinct from user-slot P3")
		require.NotEqual(t, "routing", entryStream.ErrorPhase)
	})
}
