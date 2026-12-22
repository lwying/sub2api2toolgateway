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

func TestC56T05_OnUpstreamError_SafeguardRewritesOpsMessageAndHandlesFailoverExhausted(t *testing.T) {
	gin.SetMode(gin.TestMode)
	s := &GatewayService{}

	for _, kind := range []string{"upstream_error", "failover_exhausted"} {
		t.Run(kind, func(t *testing.T) {
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)

			hooks := s.BuildCellSegmentHooks(c, nil, CellSegmentCallbacks{}, nil)
			hooks.OnUpstreamError(cellgateway.UpstreamErrorEvent{
				Kind:       kind,
				StatusCode: http.StatusBadRequest,
				Body:       []byte(`{"type":"error","error":{"type":"invalid_request_error","message":"upstream_safeguard_refused"}}`),
			})

			mark := GetOpsCyberPolicy(c)
			require.NotNil(t, mark, "kind=%s must mark safeguard triggered", kind)
			require.Equal(t, ContentModerationActionClaudeSafeguard, mark.Action)
			require.Equal(t, claudeSafeguardClientMessage, c.GetString(OpsUpstreamErrorMessageKey),
				"kind=%s must rewrite internal Ops upstream error message consistently", kind)
			require.NotContains(t, c.GetString(OpsUpstreamErrorMessageKey), "upstream_safeguard_refused")
		})
	}
}
