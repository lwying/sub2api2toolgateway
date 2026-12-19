//go:build unit

package service

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestToolGatewayHoldLifecycleOnErrorsAndAbortedStreams(t *testing.T) {
	const (
		mainBody      = `{"model":"claude-sonnet-5-5","stream":true,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hi"}]}`
		sideBody      = `{"model":"claude-sonnet-5-5","stream":true,"tools":[],"messages":[{"role":"user","content":"summarize"}]}`
		webSearchBody = `{"model":"claude-sonnet-5","stream":true,"tools":[{"type":"web_search_20250305","name":"web_search"}],"tool_choice":{"type":"tool","name":"web_search"},"messages":[{"role":"user","content":[{"type":"text","text":"search"}]}]}`
		abortedSSE    = "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_err\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude-sonnet-5-5\",\"content\":[],\"stop_reason\":null,\"stop_sequence\":null,\"usage\":{\"input_tokens\":0,\"output_tokens\":0}}}\n\nevent: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"api_error\",\"message\":\"turn_interrupted\"}}\n\n"
	)

	cases := []struct {
		name               string
		fresh              bool
		side               bool
		seedActiveParent   bool
		headers            map[string]string
		body               string
		status             int
		respHdr            http.Header
		respBody           string
		stream             bool
		wantFailover       bool
		wantCellAHold      bool
		wantCellAProv      bool
		wantCellAPosts     int
		wantSessionBoundTo int64
	}{
		{
			name:          "stateless side request releases hold after 2xx SSE error",
			fresh:         true,
			side:          true,
			body:          sideBody,
			status:        http.StatusOK,
			respHdr:       http.Header{"Content-Type": {"text/event-stream"}},
			respBody:      abortedSSE,
			stream:        true,
			wantCellAHold: false,
		},
		{
			name:          "stateless side request releases hold after accepted non-2xx error",
			fresh:         true,
			side:          true,
			body:          sideBody,
			status:        http.StatusConflict,
			respHdr:       http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"accepted"}},
			respBody:      `{"type":"error","error":{"type":"invalid_request_error","message":"turn_interrupted"}}`,
			wantCellAHold: false,
		},
		{
			name:          "stateless side request releases hold after accepted terminal non-2xx error",
			fresh:         true,
			side:          true,
			body:          sideBody,
			status:        http.StatusServiceUnavailable,
			respHdr:       http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"accepted"}, "X-AGW-Turn-Terminal": {"true"}},
			respBody:      `{"type":"error","error":{"type":"api_error","message":"upstream_server_error"}}`,
			wantCellAHold: false,
		},
		{
			name:               "bound auxiliary non-2xx accepted error retains parent hold without leaking post",
			fresh:              false,
			seedActiveParent:   true,
			headers:            map[string]string{"X-Claude-Code-Request-Class": "auxiliary"},
			body:               webSearchBody,
			status:             http.StatusConflict,
			respHdr:            http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"accepted"}},
			respBody:           `{"type":"error","error":{"type":"invalid_request_error","message":"turn_interrupted"}}`,
			wantCellAHold:      true,
			wantCellAPosts:     0,
			wantSessionBoundTo: 911,
		},
		{
			name:               "bound subscope terminal non-2xx error retains parent hold and clears post",
			fresh:              false,
			seedActiveParent:   true,
			headers:            map[string]string{"X-Claude-Code-Agent-Id": "agent-1"},
			body:               mainBody,
			status:             http.StatusServiceUnavailable,
			respHdr:            http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"accepted"}, "X-AGW-Turn-Terminal": {"true"}},
			respBody:           `{"type":"error","error":{"type":"api_error","message":"upstream_server_error"}}`,
			wantCellAHold:      true,
			wantCellAPosts:     0,
			wantSessionBoundTo: 911,
		},
		{
			name:               "bound subagent SSE error retains parent hold without leaking post",
			fresh:              false,
			seedActiveParent:   true,
			headers:            map[string]string{"X-Claude-Code-Agent-Id": "agent-1"},
			body:               mainBody,
			status:             http.StatusOK,
			respHdr:            http.Header{"Content-Type": {"text/event-stream"}},
			respBody:           abortedSSE,
			stream:             true,
			wantCellAHold:      true,
			wantCellAPosts:     0,
			wantSessionBoundTo: 911,
		},
		{
			name:               "bound main turn SSE error releases hold cleanly",
			fresh:              false,
			body:               mainBody,
			status:             http.StatusOK,
			respHdr:            http.Header{"Content-Type": {"text/event-stream"}},
			respBody:           abortedSSE,
			stream:             true,
			wantCellAHold:      false,
			wantCellAPosts:     0,
			wantSessionBoundTo: 911,
		},
		{
			name:           "main turn non-2xx with unknown outcome preserves hold on hot path even if Turn-Terminal set",
			fresh:          true,
			body:           mainBody,
			status:         http.StatusServiceUnavailable,
			respHdr:        http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"unknown"}, "X-AGW-Turn-Terminal": {"true"}},
			respBody:       `{"type":"error","error":{"type":"api_error","message":"commit_unknown"}}`,
			wantCellAHold:  true,
			wantCellAProv:  true,
			wantCellAPosts: 1,
		},
		{
			name:               "main turn non-2xx with missing outcome preserves hold on hot path even if Turn-Terminal set",
			fresh:              false,
			body:               mainBody,
			status:             http.StatusServiceUnavailable,
			respHdr:            http.Header{"Content-Type": {"application/json"}, "X-AGW-Turn-Terminal": {"true"}},
			respBody:           `{"type":"error","error":{"type":"api_error","message":"upstream_server_error"}}`,
			wantCellAHold:      true,
			wantCellAPosts:     1,
			wantSessionBoundTo: 911,
		},
		{
			name:               "Case 3: non-terminal accepted 409 session_busy retains hold and retires post fence",
			fresh:              false,
			body:               mainBody,
			status:             http.StatusConflict,
			respHdr:            http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"accepted"}},
			respBody:           `{"type":"error","error":{"type":"invalid_request_error","message":"session_busy"}}`,
			wantCellAHold:      true,
			wantCellAPosts:     0,
			wantSessionBoundTo: 911,
		},
		{
			name:               "Case 3: older Cell without Turn-Terminal retains hold and retires post fence",
			fresh:              true,
			body:               mainBody,
			status:             http.StatusTooManyRequests,
			respHdr:            http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"accepted"}},
			respBody:           `{"type":"error","error":{"type":"rate_limit_error","message":"limited"}}`,
			wantCellAHold:      true,
			wantCellAPosts:     0,
			wantSessionBoundTo: 911,
		},
		{
			name:               "Case 2a: fresh first-turn retryable 503 terminal error releases provisional hold and fails over",
			fresh:              true,
			body:               mainBody,
			status:             http.StatusServiceUnavailable,
			respHdr:            http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"accepted"}, "X-AGW-Turn-Terminal": {"true"}},
			respBody:           `{"type":"error","error":{"type":"api_error","message":"upstream_server_error"}}`,
			wantFailover:       true,
			wantCellAHold:      false,
			wantSessionBoundTo: 912,
		},
		{
			name:               "Case 2a: fresh first-turn retryable 429 terminal error releases provisional hold and fails over",
			fresh:              true,
			body:               mainBody,
			status:             http.StatusTooManyRequests,
			respHdr:            http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"accepted"}, "X-AGW-Turn-Terminal": {"true"}},
			respBody:           `{"type":"error","error":{"type":"rate_limit_error","message":"upstream_rate_limited"}}`,
			wantFailover:       true,
			wantCellAHold:      false,
			wantSessionBoundTo: 912,
		},
		{
			name:               "Case 2a: fresh first-turn 404 model_not_found terminal error releases provisional hold and fails over",
			fresh:              true,
			body:               mainBody,
			status:             http.StatusNotFound,
			respHdr:            http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"accepted"}, "X-AGW-Turn-Terminal": {"true"}},
			respBody:           `{"type":"error","error":{"type":"not_found_error","message":"model_not_found"}}`,
			wantFailover:       true,
			wantCellAHold:      false,
			wantSessionBoundTo: 912,
		},
		{
			name:          "Case 2a: fresh first-turn non-retryable 400 invalid_request_error releases hold without failover or dead pin",
			fresh:         true,
			body:          mainBody,
			status:        http.StatusBadRequest,
			respHdr:       http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"accepted"}, "X-AGW-Turn-Terminal": {"true"}},
			respBody:      `{"type":"error","error":{"type":"invalid_request_error","message":"bad request"}}`,
			wantFailover:  false,
			wantCellAHold: false,
		},
		{
			name:               "Case 2b: bound main turn terminal 503 keeps sticky binding and immediately releases run_holds",
			fresh:              false,
			body:               mainBody,
			status:             http.StatusServiceUnavailable,
			respHdr:            http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"accepted"}, "X-AGW-Turn-Terminal": {"true"}},
			respBody:           `{"type":"error","error":{"type":"api_error","message":"upstream_server_error"}}`,
			wantCellAHold:      false,
			wantSessionBoundTo: 911,
		},
		{
			name:               "Case 2b: bound main turn terminal 404 model_not_found keeps sticky binding and releases run_holds",
			fresh:              false,
			body:               mainBody,
			status:             http.StatusNotFound,
			respHdr:            http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"accepted"}, "X-AGW-Turn-Terminal": {"true"}},
			respBody:           `{"type":"error","error":{"type":"not_found_error","message":"model_not_found"}}`,
			wantCellAHold:      false,
			wantSessionBoundTo: 911,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			const groupID int64 = 2
			const userID int64 = 2
			const sessID = "hold-leak-session"

			cellA := newAnthropicAPIKeyAccountForTest()
			cellA.ID = 911
			cellA.Priority = 1
			cellA.Schedulable = true
			cellA.Credentials["api_key"] = "cell-a-key"
			cellA.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "cell-02", "auth_mode": "env", "max_scopes": 4, "max_main_sessions": 4}
			cellA.AccountGroups = []AccountGroup{{AccountID: 911, GroupID: groupID}}

			cellB := newAnthropicAPIKeyAccountForTest()
			cellB.ID = 912
			cellB.Priority = 2
			cellB.Schedulable = true
			cellB.Credentials["api_key"] = "cell-b-key"
			cellB.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "cell-03", "auth_mode": "env", "max_scopes": 4, "max_main_sessions": 4}
			cellB.AccountGroups = []AccountGroup{{AccountID: 912, GroupID: groupID}}

			grp := &Group{ID: groupID, Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true}
			ledger := newServiceTestMemLedger(t, grp, cellA, cellB)
			if !tc.fresh {
				if tc.seedActiveParent {
					ledger.SeedActiveParentHold(groupID, userID, sessID, cellA.ID, false)
				} else {
					ledger.SeedSessionBinding(groupID, userID, sessID, cellA.ID)
				}
			}

			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
			c.Request.Header.Set(claudeCodeSessionHeader, sessID)
			// Forged client headers must never be forwarded to Cells.
			c.Request.Header.Set("X-AGW-Segment-Outcome", "refused_before_start")
			c.Request.Header.Set("X-AGW-Turn-Terminal", "true")
			for k, v := range tc.headers {
				c.Request.Header.Set(k, v)
			}

			var seenKeys []string
			var firstReq *http.Request
			svc := &GatewayService{
				cfg: &config.Config{},
				httpUpstream: funcHTTPUpstream{fn: func(req *http.Request) (*http.Response, error) {
					if firstReq == nil {
						firstReq = req
					}
					k := req.Header.Get("X-Api-Key")
					seenKeys = append(seenKeys, k)
					if k == "cell-a-key" {
						hdr := make(http.Header)
						for hk, vals := range tc.respHdr {
							for _, v := range vals {
								hdr.Add(hk, v)
							}
						}
						return &http.Response{
							StatusCode: tc.status,
							Header:     hdr,
							Body:       io.NopCloser(strings.NewReader(tc.respBody)),
						}, nil
					}
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"accepted"}},
						Body:       io.NopCloser(strings.NewReader(`{"id":"msg_b","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)),
					}, nil
				}},
			}
			wireServiceTestTurnstile(svc, ledger, cellA, cellB)

			key := &APIKey{ID: 1, UserID: userID, GroupID: new(groupID), Group: grp}
			handled, _, _, _ := runServiceTurnstile(context.Background(), svc, c, key, []byte(tc.body), "claude-sonnet-5-5", tc.stream, false, 1)
			require.True(t, handled)
			require.NotNil(t, firstReq)
			require.Empty(t, firstReq.Header.Get("X-AGW-Segment-Outcome"))
			require.Empty(t, firstReq.Header.Get("X-AGW-Turn-Terminal"))
			require.Empty(t, rec.Header().Get("X-AGW-Segment-Outcome"))
			require.Empty(t, rec.Header().Get("X-AGW-Turn-Terminal"))

			if tc.wantFailover {
				require.Equal(t, []string{"cell-a-key", "cell-b-key"}, seenKeys)
				require.Equal(t, http.StatusOK, rec.Code)
			} else {
				require.Equal(t, []string{"cell-a-key"}, seenKeys)
			}

			exists, provisional, _, _, _, _ := ledger.InspectHoldView(cellA.ID, sessID)
			require.Equal(t, tc.wantCellAHold, exists)
			if tc.wantCellAHold {
				require.Equal(t, tc.wantCellAProv, provisional)
			}
			require.Equal(t, tc.wantCellAPosts, ledger.CountSessionPosts(cellA.ID, sessID))

			boundID, hasBind := ledger.InspectBinding(groupID, sessID)
			if tc.wantSessionBoundTo > 0 {
				require.True(t, hasBind)
				require.Equal(t, tc.wantSessionBoundTo, boundID)
			} else {
				require.False(t, hasBind)
			}
		})
	}
}
