//go:build unit

package handler

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestOpsErrorLogger_CapturesRetryAfterSeconds_Cooldown429Seam(t *testing.T) {
	now := time.Now().UTC()
	resetAt := now.Add(45 * time.Minute)
	const userTurnBody = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"continue"}]}`

	acc := newSQDT05CellAccount(9701, "cell-ra-95", 96.0, 95, now, resetAt)
	f := newSQDT05Fixture(t, []*service.Account{acc}, func(*http.Request) (*http.Response, error) {
		t.Fatal("95% scheduling threshold must reject locally with zero upstream calls")
		return nil, nil
	})
	// Configure a non-default RetryAfterMaxSeconds to verify end-to-end config wiring + ops persistence.
	f.handler.cfg.Gateway.RetryAfterMaxSeconds = 77
	f.ledger.SeedSessionBinding(*f.key.GroupID, f.key.UserID, "sess-ra-bound", acc.ID)

	rec, entry := f.postThroughOps(t, "/v1/messages", "sess-ra-bound", userTurnBody, nil)
	assertCanonicalRateLimit429(t, rec)
	require.Equal(t, "77", rec.Header().Get("Retry-After"))
	require.NotNil(t, entry)
	require.NotNil(t, entry.RetryAfterSeconds, "ops_error_logs input must persist outbound Retry-After seconds")
	require.Equal(t, 77, *entry.RetryAfterSeconds)
}

func TestOpsErrorLogger_ParsesOutboundRetryAfterHeaderVariants(t *testing.T) {
	gin.SetMode(gin.TestMode)

	runCase := func(t *testing.T, status int, retryAfterHeader string) *service.OpsInsertErrorLogInput {
		t.Helper()
		setupOpsErrorLogTestQueue(t, 4)
		ops := service.NewOpsService(&ingressRejectOpsRepo{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		router := gin.New()
		router.Use(OpsErrorLoggerMiddleware(ops))
		router.POST("/v1/messages", func(c *gin.Context) {
			if retryAfterHeader != "" {
				c.Header("Retry-After", retryAfterHeader)
			}
			c.JSON(status, gin.H{"type": "error", "error": gin.H{"type": "rate_limit_error", "message": "limited"}})
		})

		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/messages", nil))
		require.Equal(t, status, rec.Code)
		require.Equal(t, int64(1), OpsErrorLogQueueLength())
		job := <-opsErrorLogQueue
		return job.entry
	}

	t.Run("positive_integer_seconds_on_429_529_503", func(t *testing.T) {
		for _, tc := range []struct {
			status int
			val    int
		}{
			{http.StatusTooManyRequests, 45},
			{529, 120},
			{http.StatusServiceUnavailable, 15},
		} {
			entry := runCase(t, tc.status, strconv.Itoa(tc.val))
			require.NotNil(t, entry.RetryAfterSeconds)
			require.Equal(t, tc.val, *entry.RetryAfterSeconds)
		}
	})

	t.Run("http_date_future_converts_to_positive_seconds", func(t *testing.T) {
		future := time.Now().UTC().Add(90 * time.Second).Truncate(time.Second)
		entry := runCase(t, http.StatusTooManyRequests, future.Format(http.TimeFormat))
		require.NotNil(t, entry.RetryAfterSeconds)
		require.GreaterOrEqual(t, *entry.RetryAfterSeconds, 85)
		require.LessOrEqual(t, *entry.RetryAfterSeconds, 95)
	})

	t.Run("non_positive_invalid_or_missing_ignored", func(t *testing.T) {
		past := time.Now().UTC().Add(-30 * time.Second).Format(http.TimeFormat)
		for _, raw := range []string{"", "0", "-5", "not-a-number", past} {
			entry := runCase(t, http.StatusTooManyRequests, raw)
			require.Nil(t, entry.RetryAfterSeconds, "raw=%q should produce nil RetryAfterSeconds", raw)
		}
	})

	t.Run("huge_integer_clamped_to_int32_max", func(t *testing.T) {
		entry := runCase(t, http.StatusTooManyRequests, "9999999999")
		require.NotNil(t, entry.RetryAfterSeconds)
		require.Equal(t, 2147483647, *entry.RetryAfterSeconds)
	})
}
