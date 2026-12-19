//go:build unit

package service

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

// Regression test for Bug 1a:
// A bound session with zero active parent run receives a toolless side request
// (e.g., conversation title/summary). SelectAndLease creates a fresh hold for
// that side request; when it finishes with 200 OK + end_turn, the hold MUST be
// released instead of leaked via Retain. Conversely, a side request joining an
// already active parent hold (CreatedHold=false) must preserve the parent hold via Retain.
func TestCellBoundToollessSideRequestReleasesSelfCreatedHold(t *testing.T) {
	gin.SetMode(gin.TestMode)
	groupID := int64(2)
	grp := &Group{ID: groupID, Name: "group-env-test", Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true}
	acc := &Account{
		ID:          8,
		Name:        "node-test-01/cell-env-01",
		Platform:    PlatformAnthropic,
		Type:        AccountTypeAPIKey,
		Status:      StatusActive,
		Schedulable: true,
		Concurrency: 4,
		Credentials: map[string]any{"base_url": "https://node.example", "api_key": "cell-key-8"},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"cell_id":           "cell-02",
			"auth_mode":         "env",
			"node_schedulable":  true,
			"max_scopes":        9,
			"max_main_sessions": 4,
			"upstream_health":   map[string]any{"state": "available"},
		},
		AccountGroups: []AccountGroup{{AccountID: 8, GroupID: groupID}},
	}

	sseBody := strings.Join([]string{
		`event: message_start`,
		`data: {"type":"message_start","message":{"id":"msg_title","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":10,"output_tokens":1}}}`,
		``,
		`event: message_delta`,
		`data: {"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":5}}`,
		``,
		`event: message_stop`,
		`data: {"type":"message_stop"}`,
		``,
		``,
	}, "\n")

	ledger := newServiceTestMemLedger(t, grp, acc)
	// Bound idle session (30d binding present, zero active run_holds).
	ledger.SeedSessionBinding(groupID, 2, "sess-synth-0001", 8)

	svc := &GatewayService{
		cfg:                testConfig(),
		accountRepo:        &mockAccountRepoForPlatform{accounts: []Account{*acc}, accountsByID: map[int64]*Account{8: acc}},
		concurrencyService: NewConcurrencyService(newTrackingCellConcurrencyCache()),
		httpUpstream: funcHTTPUpstream{fn: func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       io.NopCloser(strings.NewReader(sseBody)),
			}, nil
		}},
	}
	wireServiceTestTurnstile(svc, ledger, acc)

	ctx := context.WithValue(context.Background(), ctxkey.ForcePlatform, PlatformAnthropic)
	ctx = context.WithValue(ctx, ctxkey.Group, grp)
	body := []byte(`{"model":"claude-sonnet-5-5","stream":true,"messages":[{"role":"user","content":"Generate a short title"}]}`)
	key := &APIKey{ID: 1, GroupID: &groupID, UserID: 2, Group: grp}

	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	c.Request.Header = http.Header{claudeCodeSessionHeader: {"sess-synth-0001"}}

	handled, _, _, err := runServiceTurnstile(ctx, svc, c, key, body, "claude-sonnet-5-5", true, false, 0)
	require.True(t, handled)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, 0, ledger.TotalActiveHolds(), "bound toolless side request that created its own hold must release it on completion")
	require.Equal(t, 0, ledger.TotalActivePosts())

	// Conversely, when a parent run already holds the session, a joined side request (CreatedHold=false) MUST retain the parent hold.
	ledger.SeedActiveParentHold(groupID, 2, "sess-synth-0001", 8, false)
	rec2 := httptest.NewRecorder()
	c2, _ := gin.CreateTestContext(rec2)
	c2.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	c2.Request.Header = http.Header{claudeCodeSessionHeader: {"sess-synth-0001"}}

	handled, _, _, err = runServiceTurnstile(ctx, svc, c2, key, body, "claude-sonnet-5-5", true, false, 0)
	require.True(t, handled)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, rec2.Code)
	require.Equal(t, 1, ledger.TotalActiveHolds(), "side request joining an active parent hold must preserve the parent hold")
	exists, provisional, _, _, terminalSeen, _ := ledger.InspectHoldView(8, "sess-synth-0001")
	require.True(t, exists)
	require.False(t, provisional)
	require.False(t, terminalSeen)
	require.Equal(t, 0, ledger.TotalActivePosts())
}

// Regression test for Bug 2a & 2b:
//  1. Fresh session hitting preferred affinity Cell #10 which returns 404 model_not_found
//     (with X-AGW-Turn-Terminal: true) must fail over immediately to sibling #8.
//  2. Subsequent brand-new requests for that missing model must skip #10 (short per-model
//     cooldown) and route directly to #8 even though #10 has higher tenant soft affinity.
func TestCellModelNotFoundFreshTurnFailsOverAndCoolsDownModel(t *testing.T) {
	gin.SetMode(gin.TestMode)
	groupID := int64(2)
	grp := &Group{ID: groupID, Name: "group-env-test", Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true}
	makeEnvCell := func(id int64, name, cellID string) *Account {
		return &Account{
			ID:          id,
			Name:        name,
			Platform:    PlatformAnthropic,
			Type:        AccountTypeAPIKey,
			Status:      StatusActive,
			Schedulable: true,
			Concurrency: 3,
			Credentials: map[string]any{"base_url": "https://node.example", "api_key": fmt.Sprintf("cell-key-%d", id)},
			Extra: map[string]any{
				"tool_gateway_mode": true,
				"cell_id":           cellID,
				"auth_mode":         "env",
				"node_schedulable":  true,
				"max_scopes":        9,
				"max_main_sessions": 3,
				"upstream_health":   map[string]any{"state": "available"},
			},
			AccountGroups: []AccountGroup{{AccountID: id, GroupID: groupID}},
		}
	}
	c8 := makeEnvCell(8, "node-test-01/cell-env-01", "cell-02")
	c10 := makeEnvCell(10, "node-test-01/cell-env-02", "cell-03")
	ledger := newServiceTestMemLedger(t, grp, c8, c10)
	// Seed tenant soft affinity toward Cell #10 for user 2.
	ledger.SeedSessionBinding(groupID, 2, "prior-affinity-c10", 10)

	var seenKeys []string
	var haikuSSEMode bool
	svc := &GatewayService{
		cfg:                testConfig(),
		accountRepo:        &mockAccountRepoForPlatform{accounts: []Account{*c8, *c10}, accountsByID: map[int64]*Account{8: c8, 10: c10}},
		concurrencyService: NewConcurrencyService(newTrackingCellConcurrencyCache()),
		httpUpstream: funcHTTPUpstream{fn: func(req *http.Request) (*http.Response, error) {
			k := req.Header.Get("X-Api-Key")
			seenKeys = append(seenKeys, k)
			if k == "cell-key-10" && haikuSSEMode {
				sseNotFound := strings.Join([]string{
					`event: message_start`,
					`data: {"type":"message_start","message":{"id":"msg_err","type":"message","role":"assistant","model":"claude-haiku-4-5-20251001","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":0,"output_tokens":0}}}`,
					``,
					`event: error`,
					`data: {"type":"error","error":{"type":"not_found_error","message":"model_not_found"}}`,
					``,
					``,
				}, "\n")
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
					Body:       io.NopCloser(strings.NewReader(sseNotFound)),
				}, nil
			}
			if k == "cell-key-10" && strings.Contains(seenKeys[len(seenKeys)-1], "10") && len(seenKeys) == 1 && !haikuSSEMode {
				// handled per-step below
			}
			return nil, nil
		}},
	}

	var mode string
	svc.httpUpstream = funcHTTPUpstream{fn: func(req *http.Request) (*http.Response, error) {
		k := req.Header.Get("X-Api-Key")
		seenKeys = append(seenKeys, k)
		if k == "cell-key-10" && mode == "sonnet_404_on_10" {
			notFoundHdr := http.Header{}
			notFoundHdr.Set("Content-Type", "application/json")
			notFoundHdr.Set("X-AGW-Segment-Outcome", "accepted")
			notFoundHdr.Set("X-AGW-Turn-Terminal", "true")
			return &http.Response{
				StatusCode: http.StatusNotFound,
				Header:     notFoundHdr,
				Body:       io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"not_found_error","message":"model_not_found"}}`)),
			}, nil
		}
		if k == "cell-key-10" && mode == "haiku_sse_404_on_10" {
			sseNotFound := strings.Join([]string{
				`event: message_start`,
				`data: {"type":"message_start","message":{"id":"msg_err","type":"message","role":"assistant","model":"claude-haiku-4-5-20251001","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":0,"output_tokens":0}}}`,
				``,
				`event: error`,
				`data: {"type":"error","error":{"type":"not_found_error","message":"model_not_found"}}`,
				``,
				``,
			}, "\n")
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       io.NopCloser(strings.NewReader(sseNotFound)),
			}, nil
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"application/json"}, "X-AGW-Segment-Outcome": []string{"accepted"}},
			Body:       io.NopCloser(strings.NewReader(`{"id":"msg_ok","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)),
		}, nil
	}}
	wireServiceTestTurnstile(svc, ledger, c8, c10)

	ctx := context.WithValue(context.Background(), ctxkey.ForcePlatform, PlatformAnthropic)
	ctx = context.WithValue(ctx, ctxkey.Group, grp)
	key := &APIKey{ID: 1, GroupID: &groupID, UserID: 2, Group: grp}
	body := []byte(`{"model":"claude-sonnet-5-5","stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"在"}]}`)

	run := func(sess, model string, stream bool) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		c.Request.Header = http.Header{claudeCodeSessionHeader: {sess}}
		handled, _, _, _ := runServiceTurnstile(ctx, svc, c, key, body, model, stream, false, 1)
		require.True(t, handled)
		return rec
	}

	// 1. Fresh first-turn 404 model_not_found on affinity cell #10 fails over immediately to #8.
	seenKeys = nil
	mode = "sonnet_404_on_10"
	rec1 := run("fresh-sess-404-failover", "claude-sonnet-5-5", false)
	require.Equal(t, http.StatusOK, rec1.Code, rec1.Body.String())
	require.Equal(t, []string{"cell-key-10", "cell-key-8"}, seenKeys)

	// 2. Subsequent brand-new request for the same missing model skips cooled-down #10 and picks #8 directly.
	seenKeys = nil
	rec2 := run("fresh-sess-after-404", "claude-sonnet-5-5", false)
	require.Equal(t, http.StatusOK, rec2.Code)
	require.Equal(t, []string{"cell-key-8"}, seenKeys, "subsequent request for missing model must skip cooled-down #10 and pick #8 directly")

	// 3. Another model on #10 is NOT blocked by claude-sonnet-5-5's per-model cooldown (restore #10 as most recent affinity).
	ledger.SeedSessionBinding(groupID, 2, "refresh-c10-affinity", 10)
	seenKeys = nil
	mode = "ok"
	rec3 := run("fresh-sess-other-model", "claude-opus-4-6", false)
	require.Equal(t, http.StatusOK, rec3.Code)
	require.Equal(t, []string{"cell-key-10"}, seenKeys, "other models on #10 must remain eligible")

	// 4. SSE 200 OK -> event: error (not_found_error / model_not_found) also triggers per-model cooldown.
	seenKeys = nil
	mode = "haiku_sse_404_on_10"
	_ = run("fresh-sess-haiku-sse", "claude-haiku-4-5-20251001", true)
	require.Equal(t, []string{"cell-key-10"}, seenKeys)

	seenKeys = nil
	mode = "ok"
	rec4 := run("fresh-sess-haiku-after-sse", "claude-haiku-4-5-20251001", false)
	require.Equal(t, http.StatusOK, rec4.Code)
	require.Equal(t, []string{"cell-key-8"}, seenKeys, "SSE model_not_found must also cool down #10 for that model and route next request to #8")
}
