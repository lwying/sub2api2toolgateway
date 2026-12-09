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

func TestToolGatewayBoundHeaderlessAuxiliaryAndWebSearchClassification(t *testing.T) {
	webSearchBody := `{"model":"claude-sonnet-5","stream":true,"system":[{"type":"text","text":"You are a web search assistant."}],"messages":[{"role":"user","content":[{"type":"text","text":"Perform a web search for the query: Anthropic stock price"}]}],"tools":[{"type":"web_search_20250305","name":"web_search","max_uses":8}],"tool_choice":{"type":"auto"}}`
	webFetchBody := `{"model":"claude-sonnet-5","stream":true,"system":[{"type":"text","text":"Summarize web page."}],"messages":[{"role":"user","content":"Web page content... Is there any news about Anthropic IPO?"}]}`
	modelCheckBody := `{"model":"claude-sonnet-5-5","stream":false,"max_tokens":1,"tools":[],"messages":[{"role":"user","content":"quota"}]}`
	multiTurnToollessBody := `{"model":"claude-sonnet-5","stream":false,"tools":[],"messages":[{"role":"user","content":"hi"},{"role":"assistant","content":"hello"},{"role":"user","content":"title?"}]}`
	localToolMainBody := `{"model":"claude-sonnet-5","stream":true,"messages":[{"role":"user","content":"read main.go"}],"tools":[{"name":"Read","input_schema":{"type":"object"}}]}`

	cases := []struct {
		name           string
		body           string
		inClassHeader  string
		agentHeader    string
		fresh          bool
		wantClassHdr   string
		wantRetained   int
		wantFinished   int
	}{
		{
			name:         "bound headerless native web_search gets auxiliary class and retains main hold",
			body:         webSearchBody,
			wantClassHdr: "auxiliary",
			wantRetained: 1,
		},
		{
			name:         "bound headerless WebFetch summarize gets auxiliary class and retains main hold",
			body:         webFetchBody,
			wantClassHdr: "auxiliary",
			wantRetained: 1,
		},
		{
			name:         "bound headerless model switch check gets auxiliary class and retains main hold",
			body:         modelCheckBody,
			wantClassHdr: "auxiliary",
			wantRetained: 1,
		},
		{
			name:         "bound multi-turn toolless side request keeps header absent",
			body:         multiTurnToollessBody,
			wantClassHdr: "",
			wantRetained: 1,
		},
		{
			name:         "bound main request with local tools keeps header absent",
			body:         localToolMainBody,
			wantClassHdr: "",
			wantFinished: 1,
		},
		{
			name:          "explicit main class is never overwritten",
			body:          webFetchBody,
			inClassHeader: "main",
			wantClassHdr:  "main",
			wantRetained:  1,
		},
		{
			name:         "subagent request does not get auxiliary class",
			body:         webFetchBody,
			agentHeader:  "agent-1",
			wantClassHdr: "",
			wantRetained: 1,
		},
		{
			name:         "fresh unbound session request does not get auxiliary class",
			body:         modelCheckBody,
			fresh:        true,
			wantClassHdr: "",
			wantFinished: 1,
		},
		{
			name:         "auxiliary payload with extra message field or non-object cache_control does not infer auxiliary",
			body:         `{"model":"claude-sonnet-5","max_tokens":16,"messages":[{"role":"user","extra":true,"content":[{"type":"text","text":"ping","cache_control":"ephemeral"}]}]}`,
			wantClassHdr: "",
			wantRetained: 1,
		},
		{
			name:         "bound headerless native WebSearch with forced tool_choice web_search (Sonnet 5) gets auxiliary class and retains hold",
			body:         `{"model":"claude-sonnet-5","max_tokens":16000,"stream":true,"thinking":{"type":"disabled"},"system":[{"type":"text","text":"You run a web search for another Claude model."}],"tools":[{"type":"web_search_20250305","name":"web_search","max_uses":8}],"tool_choice":{"type":"tool","name":"web_search"},"messages":[{"role":"user","content":[{"type":"text","text":"Perform a web search for the query: Anthropic IPO"}]}]}`,
			wantClassHdr: "auxiliary",
			wantRetained: 1,
		},
		{
			name:         "bound headerless native WebSearch with forced non-web_search tool_choice does not infer auxiliary",
			body:         `{"model":"claude-sonnet-5","max_tokens":16000,"stream":true,"system":[{"type":"text","text":"You run a web search for another Claude model."}],"tools":[{"type":"web_search_20250305","name":"web_search","max_uses":8}],"tool_choice":{"type":"tool","name":"Bash"},"messages":[{"role":"user","content":[{"type":"text","text":"Perform a web search for the query: Anthropic IPO"}]}]}`,
			wantClassHdr: "",
			wantFinished: 1,
		},
		{
			name:         "native web search with tool_result block does not infer auxiliary",
			body:         `{"model":"claude-sonnet-5","max_tokens":128,"tools":[{"type":"web_search_20250305","name":"web_search"}],"tool_choice":{"type":"auto"},"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok"}]}]}`,
			wantClassHdr: "",
			wantFinished: 1,
		},
	}

	t.Run("leading empty duplicate X-Claude-Code-Agent-Id does not bypass subagent guard", func(t *testing.T) {
		h := http.Header{}
		h.Add("X-Claude-Code-Agent-Id", "")
		h.Add("X-Claude-Code-Agent-Id", "agent-dup-1")
		route := &CellRoute{post: CellPost{Key: CellSessionKey{ID: "sess-bound-1"}, New: false}}
		require.False(t, shouldInferCellAuxiliaryClass(h, []byte(modelCheckBody), route))
	})

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			acct := newAnthropicAPIKeyAccountForTest()
			acct.ID = 911
			acct.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "cell-02"}

			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
			c.Request.Header.Set(claudeCodeSessionHeader, "sess-bound-1")
			if tc.inClassHeader != "" {
				c.Request.Header.Set("X-Claude-Code-Request-Class", tc.inClassHeader)
			}
			if tc.agentHeader != "" {
				c.Request.Header.Set("X-Claude-Code-Agent-Id", tc.agentHeader)
			}

			pins := &boundCellPinStoreStub{}
			upstream := &anthropicHTTPUpstreamRecorder{
				resp: &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"type":"message","stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)),
				},
			}
			svc := &GatewayService{cfg: &config.Config{}, cellPins: pins, httpUpstream: upstream}
			p := &ParsedRequest{
				Model:  "claude-sonnet-5",
				Stream: false,
				Body:   NewRequestBodyRef([]byte(tc.body)),
				CellRoute: &CellRoute{post: CellPost{
					Key:         CellSessionKey{ID: "sess-bound-1"},
					Account:     acct.ID,
					Target:      cellTarget(acct),
					New:         tc.fresh,
					SideRequest: tc.fresh,
				}},
			}

			_, err := svc.Forward(ctx, c, acct, p)
			require.NoError(t, err)
			require.NotNil(t, upstream.lastReq)
			require.Equal(t, tc.wantClassHdr, upstream.lastReq.Header.Get("X-Claude-Code-Request-Class"))
			require.Equal(t, tc.wantRetained, pins.retained)
			require.Len(t, pins.finished, tc.wantFinished)
		})
	}
}
