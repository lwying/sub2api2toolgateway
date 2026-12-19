package service

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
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
		name          string
		body          string
		inClassHeader string
		agentHeader   string
		fresh         bool
		wantClassHdr  string
		wantRetained  int
		wantFinished  int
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
		{
			name:         "bound headerless 2.1.345 sonnet-5-5 stop_sequences classifier with segmented empty block and null tools infers auxiliary and retains hold",
			body:         `{"model":"claude-sonnet-5-5","max_tokens":2112,"stream":false,"stop_sequences":["</block>"],"tools":null,"system":[{"type":"text","text":"You are a security monitor for autonomous AI coding agents. Respond with <block>yes</block> or <block>no</block>."}],"messages":[{"role":"user","content":[{"type":"text","text":"   "},{"type":"text","text":"<transcript>user: ls</transcript>"}]}]}`,
			wantClassHdr: "auxiliary",
			wantRetained: 1,
		},
		{
			name:         "bound headerless 2.1.345 sonnet-5-5 stop_sequences classifier with assistant block prefill infers auxiliary and retains hold",
			body:         `{"model":"claude-sonnet-5-5","max_tokens":2112,"stop_sequences":["</block>"],"tools":null,"system":"You are a safety classifier. Output <block>no</block> or <block>yes</block>.","messages":[{"role":"user","content":[{"type":"text","text":""},{"type":"text","text":"<transcript>tool: Bash ls</transcript>"}]},{"role":"assistant","content":"<block>"}]}`,
			wantClassHdr: "auxiliary",
			wantRetained: 1,
		},
		{
			name:         "bound headerless 2.1.345 sonnet-5-5 stop_sequences classifier with assistant thinking text-block prefill infers auxiliary and retains hold",
			body:         `{"model":"claude-sonnet-5-5","max_tokens":2112,"stream":false,"stop_sequences":["</block>"],"tools":[],"system":[{"type":"text","text":"Safety classifier"}],"messages":[{"role":"user","content":"<transcript>tool: Bash pwd</transcript>"},{"role":"assistant","content":[{"type":"text","text":" <thinking>\n"}]}]}`,
			wantClassHdr: "auxiliary",
			wantRetained: 1,
		},
		{
			name:         "bound headerless 2.1.345 stopless Stage 2 security monitor with segmented transcript, null tools, and severity prefill infers auxiliary and retains hold",
			body:         `{"model":"claude-sonnet-5","max_tokens":10240,"stream":false,"tools":null,"system":[{"type":"text","text":"You are a security monitor for autonomous AI coding agents."},{"type":"text","text":"Emit <severity>low</severity>."}],"messages":[{"role":"user","content":[{"type":"text","text":""},{"type":"text","text":"<transcript>tool: Bash echo ok</transcript>"}]},{"role":"assistant","content":"<severity>"}]}`,
			wantClassHdr: "auxiliary",
			wantRetained: 1,
		},
		{
			name:         "bound headerless 2.1.345 stopless security monitor with block format and empty stop_sequences infers auxiliary and retains hold",
			body:         `{"model":"claude-sonnet-5","max_tokens":64,"stop_sequences":[],"system":"You are a security monitor for autonomous AI coding agents. Return <block>no</block>.","messages":[{"role":"user","content":[{"type":"text","text":"\t"},{"type":"text","text":"<transcript>tool: Read README.md</transcript>"}]}]}`,
			wantClassHdr: "auxiliary",
			wantRetained: 1,
		},
		{
			name:         "bound headerless 2.1.345 severity stop_sequence classifier with severity prefill infers auxiliary and retains hold",
			body:         `{"model":"claude-sonnet-5-5","max_tokens":512,"stop_sequences":["</severity>"],"system":"Classify severity.","messages":[{"role":"user","content":"<transcript>tool: Bash git status</transcript>"},{"role":"assistant","content":"<severity>"}]}`,
			wantClassHdr: "auxiliary",
			wantRetained: 1,
		},
		{
			name:         "bound headerless 2.1.345 multi-user [user,user] stopless sonnet-5 classifier infers auxiliary",
			body:         `{"model":"claude-sonnet-5","max_tokens":64,"thinking":{"type":"disabled"},"system":[{"type":"text","text":"x-anthropic-billing-header: cc_version=2.1.345;"},{"type":"text","text":"You are a security monitor for autonomous AI coding agents. Output <severity>N</severity>.","cache_control":{"type":"ephemeral"}}],"messages":[{"role":"user","content":[{"type":"text","text":"cached project rules prefix","cache_control":{"type":"ephemeral"}}]},{"role":"user","content":[{"type":"text","text":"Evaluate:"},{"type":"text","text":"<transcript>"},{"type":"text","text":"Bash: echo ${VAR}","cache_control":{"type":"ephemeral"}},{"type":"text","text":"</transcript>"}]}]}`,
			wantClassHdr: "auxiliary",
			wantRetained: 1,
		},
		{
			name:         "bound headerless 2.1.345 multi-user [user,user] stopless sonnet-5-5 classifier infers auxiliary",
			body:         `{"model":"claude-sonnet-5-5","max_tokens":2112,"system":[{"type":"text","text":"You are a security monitor for autonomous AI coding agents. Output <severity>N</severity>."}],"messages":[{"role":"user","content":[{"type":"text","text":"cached prefix","cache_control":{"type":"ephemeral"}}]},{"role":"user","content":[{"type":"text","text":"<transcript>Bash: echo ${VAR}</transcript>"}]}]}`,
			wantClassHdr: "auxiliary",
			wantRetained: 1,
		},
		{
			name:         "bound headerless 2.1.345 multi-user [user,user] stop_sequences </block> classifier infers auxiliary",
			body:         `{"model":"claude-sonnet-5-5","max_tokens":2112,"stop_sequences":["</block>"],"system":[{"type":"text","text":"You are a security monitor for autonomous AI coding agents. Output <block>yes</block> or <block>no</block>."}],"messages":[{"role":"user","content":[{"type":"text","text":"cached prefix","cache_control":{"type":"ephemeral"}}]},{"role":"user","content":[{"type":"text","text":"<transcript>Bash: echo ${VAR}</transcript>"}]}]}`,
			wantClassHdr: "auxiliary",
			wantRetained: 1,
		},
		{
			name:         "bound headerless 2.1.345 multi-user [user,user,assistant] XML prefill classifier infers auxiliary",
			body:         `{"model":"claude-sonnet-5-5","max_tokens":2112,"stop_sequences":["</block>"],"system":"Safety classifier","messages":[{"role":"user","content":"cached prefix"},{"role":"user","content":"<transcript>Bash: echo ${VAR}</transcript>"},{"role":"assistant","content":"<block>"}]}`,
			wantClassHdr: "auxiliary",
			wantRetained: 1,
		},
		{
			name:         "bound headerless 2.1.345 classifier at max 8 messages (7 user + assistant prefill) infers auxiliary",
			body:         `{"model":"claude-sonnet-5-5","max_tokens":2112,"stop_sequences":["</severity>"],"system":"Safety classifier","messages":[{"role":"user","content":"u1"},{"role":"user","content":"u2"},{"role":"user","content":"u3"},{"role":"user","content":"u4"},{"role":"user","content":"u5"},{"role":"user","content":"u6"},{"role":"user","content":"<transcript>u7</transcript>"},{"role":"assistant","content":"<severity>"}]}`,
			wantClassHdr: "auxiliary",
			wantRetained: 1,
		},
		{
			name:         "unbound fresh session does not infer auxiliary for 2.1.345 classifier",
			body:         `{"model":"claude-sonnet-5-5","max_tokens":2112,"stop_sequences":["</block>"],"system":"Safety classifier","messages":[{"role":"user","content":[{"type":"text","text":""},{"type":"text","text":"<transcript>tool: Bash ls</transcript>"}]}]}`,
			fresh:        true,
			wantClassHdr: "",
			wantFinished: 1,
		},
		{
			name:          "explicit main class is never overwritten on 2.1.345 classifier",
			body:          `{"model":"claude-sonnet-5-5","max_tokens":2112,"stop_sequences":["</block>"],"tools":null,"system":"Safety classifier","messages":[{"role":"user","content":"<transcript>tool: Bash ls</transcript>"},{"role":"assistant","content":"<block>"}]}`,
			inClassHeader: "main",
			wantClassHdr:  "main",
			wantRetained:  1,
		},
		{
			name:         "multi-turn non-classifier toolless side request with security monitor system keeps header absent",
			body:         `{"model":"claude-sonnet-5","stream":false,"tools":[],"system":"You are a security monitor for autonomous AI coding agents. <severity>","messages":[{"role":"user","content":"hi"},{"role":"assistant","content":"hello"},{"role":"user","content":"title?"}]}`,
			wantClassHdr: "",
			wantRetained: 1,
		},
		{
			name:         "non-classifier assistant prefill Sure: does not infer auxiliary even with classifier stop_sequences",
			body:         `{"model":"claude-sonnet-5-5","max_tokens":2112,"stop_sequences":["</block>"],"tools":null,"system":"Safety classifier","messages":[{"role":"user","content":"<transcript>tool: Bash ls</transcript>"},{"role":"assistant","content":"Sure:"}]}`,
			wantClassHdr: "",
			wantRetained: 1,
		},
		{
			name:         "assistant XML prefill without classifier anchor does not infer auxiliary",
			body:         `{"model":"claude-sonnet-5-5","max_tokens":2112,"tools":[],"system":"You are a helpful assistant.","messages":[{"role":"user","content":"say block"},{"role":"assistant","content":"<block>"}]}`,
			wantClassHdr: "",
			wantRetained: 1,
		},
		{
			name:         "all-empty segmented user content array does not infer auxiliary",
			body:         `{"model":"claude-sonnet-5-5","max_tokens":2112,"stop_sequences":["</block>"],"tools":null,"system":"Safety classifier","messages":[{"role":"user","content":[{"type":"text","text":""},{"type":"text","text":"  \n\t "}]}]}`,
			wantClassHdr: "",
			wantRetained: 1,
		},
		{
			name:         "classifier-shaped request with non-empty non-search tools does not infer auxiliary and does not retain hold",
			body:         `{"model":"claude-sonnet-5-5","max_tokens":2112,"stop_sequences":["</block>"],"tools":[{"name":"Read","input_schema":{"type":"object"}}],"system":"Safety classifier","messages":[{"role":"user","content":"<transcript>tool: Read main.go</transcript>"},{"role":"assistant","content":"<block>"}]}`,
			wantClassHdr: "",
			wantFinished: 1,
		},
		{
			name:         "streaming two-message classifier payload does not infer auxiliary",
			body:         `{"model":"claude-sonnet-5-5","max_tokens":2112,"stream":true,"stop_sequences":["</block>"],"tools":null,"system":"Safety classifier","messages":[{"role":"user","content":"<transcript>tool: Bash ls</transcript>"},{"role":"assistant","content":"<block>"}]}`,
			wantClassHdr: "",
			wantRetained: 1,
		},
		{
			name:         "ambiguous top-level stop_sequences key does not infer auxiliary",
			body:         `{"model":"claude-sonnet-5-5","max_tokens":2112,"stop_sequences":["</block>"],"Stop_Sequences":["other"],"tools":[],"system":"Safety classifier","messages":[{"role":"user","content":"<transcript>tool: Bash ls</transcript>"},{"role":"assistant","content":"<block>"}]}`,
			wantClassHdr: "",
			wantRetained: 1,
		},
		{
			name:         "assistant prefill containing tool_use block does not infer auxiliary and does not retain hold",
			body:         `{"model":"claude-sonnet-5-5","max_tokens":2112,"stop_sequences":["</block>"],"tools":null,"system":"Safety classifier","messages":[{"role":"user","content":"<transcript>tool: Bash ls</transcript>"},{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"Bash","input":{}}]}]}`,
			wantClassHdr: "",
			wantFinished: 1,
		},
		{
			name:         "non-final assistant XML prefill [user,assistant,user] does not infer auxiliary",
			body:         `{"model":"claude-sonnet-5-5","max_tokens":2112,"stop_sequences":["</block>"],"system":"Safety classifier","messages":[{"role":"user","content":"u1"},{"role":"assistant","content":"<block>"},{"role":"user","content":"u2"}]}`,
			wantClassHdr: "",
			wantRetained: 1,
		},
		{
			name:         "multi-user with non-XML assistant prefill Sure: does not infer auxiliary",
			body:         `{"model":"claude-sonnet-5-5","max_tokens":2112,"stop_sequences":["</block>"],"system":"Safety classifier","messages":[{"role":"user","content":"u1"},{"role":"user","content":"u2"},{"role":"assistant","content":"Sure:"}]}`,
			wantClassHdr: "",
			wantRetained: 1,
		},
		{
			name:         "classifier exceeding max 8 messages (9 user turns) does not infer auxiliary",
			body:         `{"model":"claude-sonnet-5-5","max_tokens":2112,"stop_sequences":["</block>"],"system":"Safety classifier","messages":[{"role":"user","content":"u1"},{"role":"user","content":"u2"},{"role":"user","content":"u3"},{"role":"user","content":"u4"},{"role":"user","content":"u5"},{"role":"user","content":"u6"},{"role":"user","content":"u7"},{"role":"user","content":"u8"},{"role":"user","content":"u9"}]}`,
			wantClassHdr: "",
			wantRetained: 1,
		},
		{
			name:         "unanchored [user,user] without classifier stops or monitor prompt does not infer auxiliary",
			body:         `{"model":"claude-sonnet-5-5","stream":false,"tools":[],"system":"You are a helpful assistant.","messages":[{"role":"user","content":"one"},{"role":"user","content":"two"}]}`,
			wantClassHdr: "",
			wantRetained: 1,
		},
		{
			name:         "multi-user classifier with an all-empty second user message does not infer auxiliary",
			body:         `{"model":"claude-sonnet-5-5","max_tokens":2112,"stop_sequences":["</block>"],"system":"Safety classifier","messages":[{"role":"user","content":"u1"},{"role":"user","content":[{"type":"text","text":""},{"type":"text","text":"   "}]}]}`,
			wantClassHdr: "",
			wantRetained: 1,
		},
	}

	t.Run("isCellSubScopeRequest covers bound 2.1.345 auto classifier and rejects non-search tools", func(t *testing.T) {
		classifierBody := []byte(`{"model":"claude-sonnet-5-5","max_tokens":2112,"stop_sequences":["</block>"],"tools":null,"system":"Safety classifier","messages":[{"role":"user","content":[{"type":"text","text":""},{"type":"text","text":"<transcript>tool: Bash ls</transcript>"}]},{"role":"assistant","content":"<block>"}]}`)
		require.True(t, cellgateway.IsToollessSideRequest(classifierBody))
		require.True(t, cellgateway.IsSubScopePayload(http.Header{}, classifierBody))
		require.True(t, cellgateway.ShouldInferAuxiliaryClass(http.Header{}, classifierBody, false, false, false))
		require.False(t, cellgateway.ShouldInferAuxiliaryClass(http.Header{}, classifierBody, true, false, false))

		withToolsBody := []byte(`{"model":"claude-sonnet-5-5","max_tokens":2112,"stop_sequences":["</block>"],"tools":[{"name":"Read","input_schema":{"type":"object"}}],"system":"Safety classifier","messages":[{"role":"user","content":"<transcript>tool: Read a.go</transcript>"},{"role":"assistant","content":"<block>"}]}`)
		require.False(t, cellgateway.IsToollessSideRequest(withToolsBody))
		require.False(t, cellgateway.IsSubScopePayload(http.Header{}, withToolsBody))
	})

	t.Run("leading empty duplicate X-Claude-Code-Agent-Id does not bypass subagent guard", func(t *testing.T) {
		h := http.Header{}
		h.Add("X-Claude-Code-Agent-Id", "")
		h.Add("X-Claude-Code-Agent-Id", "agent-dup-1")
		require.False(t, cellgateway.ShouldInferAuxiliaryClass(h, []byte(modelCheckBody), false, false, false))
	})

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			const groupID int64 = 910
			acct := newAnthropicAPIKeyAccountForTest()
			acct.ID = 911
			acct.Schedulable = true
			acct.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "cell-02", "auth_mode": "env"}
			acct.AccountGroups = []AccountGroup{{AccountID: acct.ID, GroupID: groupID}}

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

			ledger := newServiceTestMemLedger(t, &Group{ID: groupID, Platform: PlatformAnthropic}, acct)
			if !tc.fresh {
				ledger.SeedActiveParentHold(groupID, 1, "sess-bound-1", acct.ID, false)
			}
			upstream := &anthropicHTTPUpstreamRecorder{
				resp: &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"type":"message","stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)),
				},
			}
			svc := &GatewayService{cfg: &config.Config{}, httpUpstream: upstream}
			wireServiceTestTurnstile(svc, ledger, acct)

			key := &APIKey{ID: 1, UserID: 1, GroupID: new(groupID)}
			handled, _, _, err := runServiceTurnstile(ctx, svc, c, key, []byte(tc.body), "claude-sonnet-5", false, false, 0)
			require.True(t, handled)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			require.NotNil(t, upstream.lastReq)
			require.Equal(t, tc.wantClassHdr, upstream.lastReq.Header.Get("X-Claude-Code-Request-Class"))
			require.Equal(t, tc.wantRetained, ledger.TotalActiveHolds())
			require.Equal(t, 1-tc.wantFinished, ledger.TotalActiveHolds())
			require.Zero(t, ledger.TotalActivePosts())
		})
	}
}
