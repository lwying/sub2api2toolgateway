//go:build unit

package service

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestToolGatewayAccountTestSendsConversationHeaderAndReadToolDeclaration(t *testing.T) {
	account := &Account{
		ID:          1,
		Name:        "us-node-01/cell-00-env-hardened",
		Platform:    PlatformAnthropic,
		Type:        AccountTypeAPIKey,
		Status:      StatusActive,
		Schedulable: true,
		Concurrency: 1,
		Credentials: map[string]any{
			"api_key":  "agw-cell-secret-token",
			"base_url": "https://tool-gateway.example.com",
		},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"cell_id":           "cell-01",
			"node_id":           "us-node-01",
		},
	}
	repo := &systemOnePolicyAccountRepo{account: account}

	var capturedHeader http.Header
	var capturedBody map[string]any
	upstream := &systemOneHTTPUpstream{do: func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodGet && req.URL.Path == "/v1/models" {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"data":[{"id":"claude-sonnet-5-5"}]}`)),
			}, nil
		}
		capturedHeader = req.Header.Clone()
		raw, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		_ = json.Unmarshal(raw, &capturedBody)

		// Enforce exact AGW Gateway conversation header + turn_intake tool declaration contract
		if len(req.Header.Values("X-Claude-Code-Session-Id")) != 1 || strings.TrimSpace(req.Header.Get("X-Claude-Code-Session-Id")) == "" {
			return &http.Response{
				StatusCode: http.StatusBadRequest,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body: io.NopCloser(strings.NewReader(
					`{"error":{"message":"An explicit conversation identifier is required; no API-key session fallback","type":"invalid_request_error"},"type":"error"}`,
				)),
			}, nil
		}
		tools, _ := capturedBody["tools"].([]any)
		if len(tools) == 0 {
			return &http.Response{
				StatusCode: http.StatusBadRequest,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body: io.NopCloser(strings.NewReader(
					`{"error":{"message":"side_request_unsupported: requests that declare no tools are not served by this gateway","type":"invalid_request_error"},"type":"error"}`,
				)),
			}, nil
		}

		sse := strings.Join([]string{
			`event: message_start`,
			`data: {"type":"message_start","message":{"id":"msg_test","type":"message","role":"assistant","content":[],"model":"claude-sonnet-5-5"}}`,
			``,
			`event: content_block_start`,
			`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
			``,
			`event: content_block_delta`,
			`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Tool Gateway Cell OK"}}`,
			``,
			`event: content_block_stop`,
			`data: {"type":"content_block_stop","index":0}`,
			``,
			`event: message_delta`,
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"}}`,
			``,
			`event: message_stop`,
			`data: {"type":"message_stop"}`,
			``,
		}, "\n")
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
			Body:       io.NopCloser(strings.NewReader(sse)),
		}, nil
	}}

	svc := &AccountTestService{
		accountRepo:  repo,
		httpUpstream: upstream,
		cfg:          &config.Config{},
	}
	gin.SetMode(gin.TestMode)
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/1/test", nil)

	err := svc.TestAccountConnection(c, 1, "claude-sonnet-5-5", "", AccountTestModeDefault)
	require.NoError(t, err)

	text, errMsg := parseTestSSEOutput(rec.Body.String())
	require.Empty(t, errMsg)
	require.Contains(t, text, "Tool Gateway Cell OK")
	require.NotEmpty(t, capturedHeader.Get("X-Claude-Code-Session-Id"))
	require.Equal(t, "Bearer agw-cell-secret-token", capturedHeader.Get("Authorization"))
}
