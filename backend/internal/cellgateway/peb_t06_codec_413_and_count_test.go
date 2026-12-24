//go:build unit

package cellgateway

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/domain"
	"github.com/stretchr/testify/require"
)

func TestPEBT06_SanitizeClientError_413RequestTooLargePassthrough(t *testing.T) {
	rawCellBody := []byte(`{"type":"error","error":{"type":"request_too_large","message":"upstream_request_too_large (agw internal trace)"}}`)
	status, errType, msg, body, shouldRetry := SanitizeClientError(http.StatusRequestEntityTooLarge, rawCellBody)
	require.Equal(t, http.StatusRequestEntityTooLarge, status)
	require.Equal(t, "request_too_large", errType)
	require.Equal(t, "Request exceeds maximum allowed size", msg)
	require.Equal(t, "false", shouldRetry)
	require.NotContains(t, string(body), "agw")

	rec := httptest.NewRecorder()
	srcHeaders := http.Header{
		SegmentOutcomeHeader: []string{"refused_before_start"},
		"X-Request-Id":       []string{"req_413_seam"},
	}
	WriteClientError(rec, http.StatusRequestEntityTooLarge, srcHeaders, rawCellBody, false, nil)
	require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code)
	require.Equal(t, "false", rec.Header().Get("X-Should-Retry"))
	require.Empty(t, rec.Header().Get(SegmentOutcomeHeader))
	require.JSONEq(t, `{"type":"error","error":{"type":"request_too_large","message":"Request exceeds maximum allowed size"}}`, rec.Body.String())
}

func TestPEBT06_TurnstileCountTokens_Desktop21353LoginCell404FallsBackTo200(t *testing.T) {
	const desktop21353Payload = `{
		"model":"claude-opus-5-5[1m]",
		"thinking":{"type":"adaptive"},
		"output_config":{"effort":"high"},
		"tool_choice":{"type":"auto"},
		"context_management":{"edits":[{"type":"clear_tool_uses_20250919"}]},
		"metadata":{"user_id":"user_desktop_21353"},
		"system":[{"type":"text","text":"You are Claude Desktop.","cache_control":{"type":"ephemeral"}}],
		"tools":[
			{"type":"web_search_20250305","name":"web_search","max_uses":8},
			{"name":"read_file","description":"Read file","input_schema":{"type":"object","properties":{"path":{"type":"string"}}}}
		],
		"messages":[{"role":"user","content":"Open context popover"}]
	}`

	var cellHits int
	loginCell := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cellHits++
		require.Equal(t, "/v1/messages/count_tokens", r.URL.Path)
		w.Header().Set(SegmentOutcomeHeader, "refused_before_start")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"type":"error","error":{"type":"not_found_error","message":"Route unavailable"}}`))
	}))
	defer loginCell.Close()

	mem := NewMemCellLedgerAdapter()
	gid := mem.PutGroup(MemGroup{Name: "tg-count-21353", Description: "[non-prod]", Platform: domain.PlatformAnthropic})
	accID := mem.PutAccount(CellAccount{
		Name:        "node-1/cell-login-01",
		Platform:    domain.PlatformAnthropic,
		Type:        AccountTypeAPIKey,
		Status:      StatusActive,
		Schedulable: true,
		Concurrency: 4,
		GroupIDs:    []int64{gid},
		Credentials: map[string]any{
			"base_url": "https://cell.node.example",
			"api_key":  "cell-secret-key",
		},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"node_id":           "node-1",
			"cell_id":           "cell-login-01",
			"auth_mode":         "login",
		},
	})
	_, err := mem.AdmitCell(context.Background(), accID)
	require.NoError(t, err)

	gw := New(&config.Config{}, mem, NewHTTPTransport())

	rec := httptest.NewRecorder()
	hdr := make(http.Header)
	hdr.Set("Content-Type", "application/json")
	hdr.Set("Anthropic-Version", "2023-06-01")
	hdr.Set("Anthropic-Beta", "claude-code-20250219,context-1m-2025-08-07")
	hdr.Set(ClaudeCodeSessionHeader, "550e8400-e29b-41d4-a716-446655440000")

	handled, receipt, err := gw.HandleSegment(context.Background(), SegmentRequest{
		GroupID:   &gid,
		UserID:    1001,
		Path:      "/v1/messages/count_tokens",
		RawQuery:  "beta=true",
		Header:    hdr,
		Body:      []byte(desktop21353Payload),
		Model:     "claude-opus-5-5[1m]",
		CountOnly: true,
		Response:  rec,
		Hooks: SegmentHooks{
			DoIngress: func(_ context.Context, _ *CellAccount, req *http.Request) (*http.Response, error) {
				targetURL, parseErr := url.Parse(loginCell.URL)
				require.NoError(t, parseErr)
				req.URL.Scheme = targetURL.Scheme
				req.URL.Host = targetURL.Host
				return loginCell.Client().Do(req)
			},
			EstimateCountTokens: func(body []byte) (int, error) {
				require.JSONEq(t, desktop21353Payload, string(body))
				return 184, nil
			},
		},
	})
	require.NoError(t, err)
	require.True(t, handled)
	require.Nil(t, receipt)
	require.Equal(t, 0, cellHits, "subscription login Cell count_tokens must short-circuit locally without hitting Node Ingress")
	require.Equal(t, http.StatusOK, rec.Code)
	require.Empty(t, rec.Header().Get(SegmentOutcomeHeader))

	var out struct {
		InputTokens int `json:"input_tokens"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &out))
	require.Equal(t, 184, out.InputTokens)
}
