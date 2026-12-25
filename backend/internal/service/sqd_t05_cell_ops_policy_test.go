//go:build unit

package service

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestSQDT05_GatewayPolicyRateLimitContextHelpers(t *testing.T) {
	gin.SetMode(gin.TestMode)

	require.True(t, IsOpsGatewayPolicyRateLimitReason(OpsClientBusinessLimitedReasonStickyOnlyNewScope))
	require.True(t, IsOpsGatewayPolicyRateLimitReason("  sticky_only_new_scope  "))
	require.True(t, IsOpsGatewayPolicyRateLimitReason(OpsClientBusinessLimitedReasonAccountSchedulingThreshold))
	require.False(t, IsOpsGatewayPolicyRateLimitReason(OpsClientBusinessLimitedReasonLocalPolicyDenied))
	require.False(t, IsOpsGatewayPolicyRateLimitReason(OpsClientBusinessLimitedReasonLocalModelConfiguration))
	require.False(t, IsOpsGatewayPolicyRateLimitReason(""))

	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	require.False(t, IsOpsGatewayPolicyRateLimited(c))

	// Bare reason without OpsClientBusinessLimitedKey must remain false.
	c.Set(OpsClientBusinessLimitedReasonKey, OpsClientBusinessLimitedReasonStickyOnlyNewScope)
	require.False(t, IsOpsGatewayPolicyRateLimited(c))

	MarkOpsClientBusinessLimited(c, OpsClientBusinessLimitedReasonAccountSchedulingThreshold)
	require.True(t, IsOpsGatewayPolicyRateLimited(c))
	ClearOpsGatewayPolicyRateLimit(c)
	require.False(t, HasOpsClientBusinessLimited(c))
	require.Empty(t, OpsClientBusinessLimitedReason(c))
	require.False(t, IsOpsGatewayPolicyRateLimited(c))

	// Non-policy business-limited markers must NOT be cleared by ClearOpsGatewayPolicyRateLimit.
	MarkOpsClientBusinessLimited(c, OpsClientBusinessLimitedReasonLocalPolicyDenied)
	ClearOpsGatewayPolicyRateLimit(c)
	require.True(t, HasOpsClientBusinessLimited(c))
	require.Equal(t, OpsClientBusinessLimitedReasonLocalPolicyDenied, OpsClientBusinessLimitedReason(c))
}

func TestSQDT05_BuildCellSegmentHooks_OnUpstreamError_StickyOnlyNewScope(t *testing.T) {
	gin.SetMode(gin.TestMode)
	gwSvc := &GatewayService{}

	for _, kind := range []string{"http_error", "failover", "failover_exhausted"} {
		t.Run("intercepts_sticky_only_new_scope_"+kind, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			hooks := gwSvc.BuildCellSegmentHooks(c, nil, CellSegmentCallbacks{}, nil)
			hdr := make(http.Header)
			hdr.Set(cellgateway.ErrorCodeHeader, "  STICKY_ONLY_NEW_SCOPE  ")
			hooks.OnUpstreamError(cellgateway.UpstreamErrorEvent{
				AccountID:      42,
				AccountName:    "cell-42",
				Platform:       PlatformAnthropic,
				StatusCode:     http.StatusTooManyRequests,
				Headers:        hdr,
				Body:           []byte(`{"type":"error","error":{"type":"rate_limit_error","message":"sticky_only_new_scope"}}`),
				SegmentOutcome: cellgateway.SegmentOutcomeRefusedBeforeStart,
				Kind:           kind,
			})

			require.True(t, HasOpsClientBusinessLimited(c))
			require.Equal(t, OpsClientBusinessLimitedReasonStickyOnlyNewScope, OpsClientBusinessLimitedReason(c))
			require.True(t, IsOpsGatewayPolicyRateLimited(c))
			require.Zero(t, c.GetInt(OpsUpstreamStatusCodeKey), "must not populate OpsUpstreamStatusCodeKey")
			_, hasUpstreamErrs := c.Get(OpsUpstreamErrorsKey)
			require.False(t, hasUpstreamErrs, "must not populate OpsUpstreamErrorsKey")
			require.False(t, c.GetBool(OpsSkipPassthroughKey), "must persist in ops_error_logs as routing/P3, not skip logging")
		})
	}

	t.Run("records_genuine_upstream_rate_limited_429_as_upstream_error", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		hooks := gwSvc.BuildCellSegmentHooks(c, nil, CellSegmentCallbacks{}, nil)
		hdr := make(http.Header)
		hdr.Set(cellgateway.ErrorCodeHeader, "upstream_rate_limited")
		hooks.OnUpstreamError(cellgateway.UpstreamErrorEvent{
			AccountID:      42,
			AccountName:    "cell-42",
			Platform:       PlatformAnthropic,
			StatusCode:     http.StatusTooManyRequests,
			Headers:        hdr,
			Body:           []byte(`{"type":"error","error":{"type":"rate_limit_error","message":"upstream_rate_limited"}}`),
			SegmentOutcome: "accepted",
			Kind:           "http_error",
		})

		require.False(t, HasOpsClientBusinessLimited(c))
		require.Equal(t, http.StatusTooManyRequests, c.GetInt(OpsUpstreamStatusCodeKey))
		rawErrs, ok := c.Get(OpsUpstreamErrorsKey)
		require.True(t, ok)
		events, ok := rawErrs.([]*OpsUpstreamErrorEvent)
		require.True(t, ok)
		require.Len(t, events, 1)
	})

	t.Run("non_429_status_with_sticky_only_header_is_not_intercepted", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		hooks := gwSvc.BuildCellSegmentHooks(c, nil, CellSegmentCallbacks{}, nil)
		hdr := make(http.Header)
		hdr.Set(cellgateway.ErrorCodeHeader, "sticky_only_new_scope")
		hooks.OnUpstreamError(cellgateway.UpstreamErrorEvent{
			AccountID:  42,
			Platform:   PlatformAnthropic,
			StatusCode: http.StatusServiceUnavailable,
			Headers:    hdr,
			Body:       []byte(`{"type":"error","error":{"type":"api_error","message":"upstream_unavailable"}}`),
			Kind:       "http_error",
		})

		require.False(t, HasOpsClientBusinessLimited(c))
		require.Equal(t, http.StatusServiceUnavailable, c.GetInt(OpsUpstreamStatusCodeKey))
	})
}
