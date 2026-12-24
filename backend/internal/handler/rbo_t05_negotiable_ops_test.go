//go:build unit

package handler

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestRBOT05_Negotiable400_OpsAttributionPurification(t *testing.T) {
	gin.SetMode(gin.TestMode)

	runThroughOps := func(t *testing.T, ev cellgateway.UpstreamErrorEvent) (*httptest.ResponseRecorder, *service.OpsInsertErrorLogInput) {
		t.Helper()
		setupOpsErrorLogTestQueue(t, 4)
		repo := &ingressRejectOpsRepo{}
		ops := service.NewOpsService(repo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		gwSvc := &service.GatewayService{}

		router := gin.New()
		router.Use(OpsErrorLoggerMiddleware(ops))
		router.POST("/v1/messages", func(c *gin.Context) {
			hooks := gwSvc.BuildCellSegmentHooks(c, nil, service.CellSegmentCallbacks{}, nil)
			hooks.OnUpstreamError(ev)
			cellgateway.WriteClientError(c.Writer, ev.StatusCode, ev.Headers, ev.Body, false, nil)
		})

		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/messages", nil))

		require.Equal(t, int64(1), OpsErrorLogQueueLength(), "middleware should enqueue one ops log row")
		job := <-opsErrorLogQueue
		return rec, job.entry
	}

	t.Run("new Cell 400 refused_before_start negotiable_capability_rejected classified as request/client without upstream errors", func(t *testing.T) {
		hdr := make(http.Header)
		hdr.Set(cellgateway.ErrorCodeHeader, "negotiable_capability_rejected")
		hdr.Set(cellgateway.OperationIDHeader, "op-neg-400")
		body := []byte(`{"type":"error","error":{"type":"invalid_request_error","message":"unsupported request field: safeguards"}}`)
		rec, entry := runThroughOps(t, cellgateway.UpstreamErrorEvent{
			AccountID:      7,
			AccountName:    "cell-01",
			Platform:       service.PlatformAnthropic,
			StatusCode:     http.StatusBadRequest,
			Headers:        hdr,
			Body:           body,
			RequestID:      "op-neg-400",
			SegmentOutcome: "refused_before_start",
			Kind:           "http_error",
		})

		require.Equal(t, http.StatusBadRequest, rec.Code)
		require.Contains(t, rec.Body.String(), "unsupported request field: safeguards")
		require.Empty(t, rec.Header().Get(cellgateway.ErrorCodeHeader))
		require.Equal(t, "request", entry.ErrorPhase, "negotiable 400 must not be classified as upstream")
		require.Equal(t, "client", entry.ErrorOwner, "negotiable 400 must be client-owned, not provider")
		require.Nil(t, entry.UpstreamErrorsJSON, "negotiable 400 must NOT pollute ops_upstream_errors")
	})

	for _, field := range []string{"safeguards", "speed"} {
		t.Run("legacy Cell 400 refused_before_start without ErrorCodeHeader for "+field+" classified as request/client", func(t *testing.T) {
			body := []byte(`{"type":"error","error":{"type":"invalid_request_error","message":"unsupported request field: ` + field + `"}}`)
			rec, entry := runThroughOps(t, cellgateway.UpstreamErrorEvent{
				AccountID:      7,
				AccountName:    "cell-01",
				Platform:       service.PlatformAnthropic,
				StatusCode:     http.StatusBadRequest,
				Headers:        http.Header{},
				Body:           body,
				SegmentOutcome: "refused_before_start",
				Kind:           "http_error",
			})

			require.Equal(t, http.StatusBadRequest, rec.Code)
			require.Contains(t, rec.Body.String(), "unsupported request field: "+field)
			require.Equal(t, "request", entry.ErrorPhase)
			require.Equal(t, "client", entry.ErrorOwner)
			require.Nil(t, entry.UpstreamErrorsJSON)
		})
	}

	t.Run("genuine accepted upstream 400 retains upstream/provider attribution and ops_upstream_errors", func(t *testing.T) {
		body := []byte(`{"type":"error","error":{"type":"invalid_request_error","message":"unsupported request field: safeguards"}}`)
		hdr := make(http.Header)
		hdr.Set(cellgateway.ErrorCodeHeader, "negotiable_capability_rejected")
		rec, entry := runThroughOps(t, cellgateway.UpstreamErrorEvent{
			AccountID:      7,
			AccountName:    "cell-01",
			Platform:       service.PlatformAnthropic,
			StatusCode:     http.StatusBadRequest,
			Headers:        hdr,
			Body:           body,
			SegmentOutcome: "accepted",
			Kind:           "http_error",
		})

		require.Equal(t, http.StatusBadRequest, rec.Code)
		require.Equal(t, "upstream", entry.ErrorPhase, "accepted 400 must remain upstream phase")
		require.Equal(t, "provider", entry.ErrorOwner, "accepted 400 must remain provider owner")
		require.NotNil(t, entry.UpstreamErrorsJSON, "accepted 400 must record ops_upstream_errors")
	})
}
