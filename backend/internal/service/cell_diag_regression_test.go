//go:build unit

package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type holdTrackingCellPins struct {
	mu          sync.Mutex
	bound       map[string]int64
	holds       map[string]CellPost
	finishCalls int
	retainCalls int
	affinity    map[string][]int64
}

func newHoldTrackingCellPins() *holdTrackingCellPins {
	return &holdTrackingCellPins{
		bound:    map[string]int64{},
		holds:    map[string]CellPost{},
		affinity: map[string][]int64{},
	}
}

func (p *holdTrackingCellPins) Admitted(context.Context, int64, [32]byte) (bool, error) {
	return true, nil
}
func (p *holdTrackingCellPins) Begin(_ context.Context, post *CellPost, bound bool) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, exists := p.holds[post.Key.ID]; !exists {
		post.CreatedHold = true
		p.holds[post.Key.ID] = *post
	} else {
		post.CreatedHold = false
	}
	return nil
}
func (p *holdTrackingCellPins) Accept(_ context.Context, post CellPost) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.bound[post.Key.ID] = post.Account
	return nil
}
func (p *holdTrackingCellPins) Finish(_ context.Context, post CellPost, _ bool) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.finishCalls++
	delete(p.holds, post.Key.ID)
	return nil
}
func (p *holdTrackingCellPins) ToolWait(context.Context, CellPost) error { return nil }
func (p *holdTrackingCellPins) Retain(_ context.Context, _ CellPost) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.retainCalls++
	return nil
}

type diagWaiter struct{}

func (diagWaiter) First(context.Context) (bool, error) { return true, nil }
func (diagWaiter) Wait(context.Context) error          { return nil }
func (diagWaiter) Close()                              {}

func (p *holdTrackingCellPins) Join(context.Context, int64, int) (CellWaiter, error) {
	return diagWaiter{}, nil
}
func (p *holdTrackingCellPins) Wake(context.Context, int64) error { return nil }
func (p *holdTrackingCellPins) Lookup(_ context.Context, k CellSessionKey) (int64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.bound[k.ID], nil
}
func (p *holdTrackingCellPins) GroupMode(context.Context, int64, string) (CellGroupMode, error) {
	return CellGroupDedicated, nil
}
func (p *holdTrackingCellPins) CellIDs(context.Context, int64) ([]int64, error) { return nil, nil }
func (p *holdTrackingCellPins) Prune(context.Context) error                     { return nil }
func (p *holdTrackingCellPins) TenantAffinityCells(_ context.Context, groupID, userID int64) ([]int64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]int64(nil), p.affinity[fmt.Sprintf("%d:%d", groupID, userID)]...), nil
}

// Regression test for Bug 1a:
// A bound session with zero active parent run receives a toolless side request
// (e.g., conversation title/summary). Begin creates a fresh hold for that side
// request; when it finishes with 200 OK + end_turn, the hold MUST be released
// instead of leaked via Retain. Conversely, a side request joining an already
// active parent hold (CreatedHold=false) must preserve the parent hold via Retain.
func TestCellBoundToollessSideRequestReleasesSelfCreatedHold(t *testing.T) {
	gin.SetMode(gin.TestMode)
	groupID := int64(2)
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
			"node_schedulable":  true,
			"max_scopes":        9,
			"max_main_sessions": 4,
			"upstream_health":   map[string]any{"state": "available"},
		},
		AccountGroups: []AccountGroup{{AccountID: 8, GroupID: groupID}},
	}
	pins := newHoldTrackingCellPins()
	pins.bound["sess-synth-0001"] = 8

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
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		Body:       io.NopCloser(strings.NewReader(sseBody)),
	}
	svc := &GatewayService{
		cfg:                testConfig(),
		accountRepo:        &mockAccountRepoForPlatform{accounts: []Account{*acc}, accountsByID: map[int64]*Account{8: acc}},
		concurrencyService: NewConcurrencyService(newTrackingCellConcurrencyCache()),
		cellPins:           pins,
		httpUpstream:       &anthropicHTTPUpstreamRecorder{resp: resp},
	}

	ctx := context.WithValue(context.Background(), ctxkey.ForcePlatform, PlatformAnthropic)
	ctx = context.WithValue(ctx, ctxkey.Group, &Group{ID: groupID, Name: "group-env-test", Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true})
	body := []byte(`{"model":"claude-sonnet-5-5","stream":true,"messages":[{"role":"user","content":"Generate a short title"}]}`)
	h := http.Header{claudeCodeSessionHeader: {"sess-synth-0001"}}

	route, err := svc.RouteCell(ctx, &APIKey{GroupID: &groupID, UserID: 2}, h, body, "", "claude-sonnet-5-5", false)
	require.NoError(t, err)
	defer svc.CloseCellRoute(ctx, route)

	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	c.Request.Header = h.Clone()

	_, err = svc.Forward(ctx, c, acc, &ParsedRequest{
		Model:     "claude-sonnet-5-5",
		Stream:    true,
		Body:      NewRequestBodyRef(body),
		CellRoute: route,
	})
	require.NoError(t, err)

	pins.mu.Lock()
	remainingHolds := len(pins.holds)
	finishCalls := pins.finishCalls
	retainCalls := pins.retainCalls
	pins.mu.Unlock()
	require.Equal(t, 0, remainingHolds, "bound toolless side request that created its own hold must release it on completion (finish=%d retain=%d)", finishCalls, retainCalls)

	// Conversely, when a parent run already holds the session, a joined side request (CreatedHold=false) MUST retain the parent hold.
	pins.mu.Lock()
	pins.holds["sess-synth-0001"] = CellPost{Key: CellSessionKey{Group: groupID, User: 2, ID: "sess-synth-0001"}, Account: 8, Fence: "parent-fence", CreatedHold: true}
	pins.mu.Unlock()
	svc.httpUpstream = &anthropicHTTPUpstreamRecorder{resp: &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		Body:       io.NopCloser(strings.NewReader(sseBody)),
	}}
	routeJoined, err := svc.RouteCell(ctx, &APIKey{GroupID: &groupID, UserID: 2}, h, body, "", "claude-sonnet-5-5", false)
	require.NoError(t, err)
	require.False(t, routeJoined.post.CreatedHold, "side request joining an existing parent hold must have CreatedHold=false")
	defer svc.CloseCellRoute(ctx, routeJoined)
	rec2 := httptest.NewRecorder()
	c2, _ := gin.CreateTestContext(rec2)
	c2.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	c2.Request.Header = h.Clone()
	_, err = svc.Forward(ctx, c2, acc, &ParsedRequest{Model: "claude-sonnet-5-5", Stream: true, Body: NewRequestBodyRef(body), CellRoute: routeJoined})
	require.NoError(t, err)
	pins.mu.Lock()
	remainingAfterJoin := len(pins.holds)
	retainAfterJoin := pins.retainCalls
	pins.mu.Unlock()
	require.Equal(t, 1, remainingAfterJoin, "side request joining an active parent hold must preserve the parent hold")
	require.Equal(t, 1, retainAfterJoin, "joined side request must call Retain")
}

// Regression test for Bug 2a & 2b:
//  1. Fresh session hitting preferred affinity Cell #10 which returns 404 model_not_found
//     (with X-AGW-Turn-Terminal: true) must fail over immediately to sibling #8.
//  2. Subsequent brand-new requests for that missing model must skip #10 (short per-model
//     cooldown) and route directly to #8 even though #10 has higher tenant soft affinity.
func TestCellModelNotFoundFreshTurnFailsOverAndCoolsDownModel(t *testing.T) {
	gin.SetMode(gin.TestMode)
	groupID := int64(2)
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
	pins := newHoldTrackingCellPins()
	pins.affinity[fmt.Sprintf("%d:%d", groupID, 2)] = []int64{10}

	notFoundHdr := http.Header{}
	notFoundHdr.Set("Content-Type", "application/json")
	notFoundHdr.Set(agwSegmentOutcomeHeader, "accepted")
	notFoundHdr.Set(agwTurnTerminalHeader, "true")
	notFoundResp := &http.Response{
		StatusCode: http.StatusNotFound,
		Header:     notFoundHdr,
		Body:       io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"not_found_error","message":"model_not_found"}}`)),
	}
	grp := &Group{ID: groupID, Name: "group-env-test", Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true}
	svc := &GatewayService{
		cfg:                testConfig(),
		accountRepo:        &mockAccountRepoForPlatform{accounts: []Account{*c8, *c10}, accountsByID: map[int64]*Account{8: c8, 10: c10}},
		concurrencyService: NewConcurrencyService(newTrackingCellConcurrencyCache()),
		cellPins:           pins,
		httpUpstream:       &anthropicHTTPUpstreamRecorder{resp: notFoundResp},
	}

	ctx := context.WithValue(context.Background(), ctxkey.ForcePlatform, PlatformAnthropic)
	ctx = context.WithValue(ctx, ctxkey.Group, grp)
	body := []byte(`{"model":"claude-sonnet-5-5","stream":true,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"在"}]}`)
	h1 := http.Header{claudeCodeSessionHeader: {"fresh-sess-404-failover"}}

	route1, err := svc.RouteCell(ctx, &APIKey{GroupID: &groupID, UserID: 2}, h1, body, "", "claude-sonnet-5-5", false)
	require.NoError(t, err)
	require.Equal(t, int64(10), route1.post.Account, "first attempt picks affinity cell #10")

	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	c.Request.Header = h1.Clone()

	_, fwdErr := svc.Forward(ctx, c, c10, &ParsedRequest{
		Model:     "claude-sonnet-5-5",
		Stream:    true,
		Body:      NewRequestBodyRef(body),
		CellRoute: route1,
	})
	svc.CloseCellRoute(ctx, route1)

	var failover *UpstreamFailoverError
	require.True(t, errors.As(fwdErr, &failover) && failover.CellFirstPostRefused,
		"fresh first-turn 404 model_not_found must trigger CellFirstPostRefused failover, got err=%v", fwdErr)

	// Subsequent brand-new request for the same missing model must skip #10 via per-model cooldown and pick #8 directly.
	h2 := http.Header{claudeCodeSessionHeader: {"fresh-sess-after-404"}}
	route2, err := svc.RouteCell(ctx, &APIKey{GroupID: &groupID, UserID: 2}, h2, body, "", "claude-sonnet-5-5", false)
	require.NoError(t, err)
	defer svc.CloseCellRoute(ctx, route2)
	require.Equal(t, int64(8), route2.post.Account, "subsequent request for missing model must skip cooled-down #10 and pick #8 directly")

	// Meanwhile, another model on #10 is NOT blocked by claude-sonnet-5-5's per-model cooldown.
	h3 := http.Header{claudeCodeSessionHeader: {"fresh-sess-other-model"}}
	route3, err := svc.RouteCell(ctx, &APIKey{GroupID: &groupID, UserID: 2}, h3, body, "", "claude-opus-4-6", false)
	require.NoError(t, err)
	defer svc.CloseCellRoute(ctx, route3)
	require.Equal(t, int64(10), route3.post.Account, "other models on #10 must remain eligible")

	// Also verify SSE 200 OK -> event: error (not_found_error / model_not_found) triggers per-model cooldown.
	sseNotFound := strings.Join([]string{
		`event: message_start`,
		`data: {"type":"message_start","message":{"id":"msg_err","type":"message","role":"assistant","model":"claude-haiku-4-5-20251001","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":0,"output_tokens":0}}}`,
		``,
		`event: error`,
		`data: {"type":"error","error":{"type":"not_found_error","message":"model_not_found"}}`,
		``,
		``,
	}, "\n")
	svc.httpUpstream = &anthropicHTTPUpstreamRecorder{resp: &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		Body:       io.NopCloser(strings.NewReader(sseNotFound)),
	}}
	hHaiku1 := http.Header{claudeCodeSessionHeader: {"fresh-sess-haiku-sse"}}
	rHaiku1, err := svc.RouteCell(ctx, &APIKey{GroupID: &groupID, UserID: 2}, hHaiku1, body, "", "claude-haiku-4-5-20251001", false)
	require.NoError(t, err)
	require.Equal(t, int64(10), rHaiku1.post.Account)
	recH := httptest.NewRecorder()
	cH, _ := gin.CreateTestContext(recH)
	cH.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	cH.Request.Header = hHaiku1.Clone()
	_, _ = svc.Forward(ctx, cH, c10, &ParsedRequest{Model: "claude-haiku-4-5-20251001", Stream: true, Body: NewRequestBodyRef(body), CellRoute: rHaiku1})
	svc.CloseCellRoute(ctx, rHaiku1)

	hHaiku2 := http.Header{claudeCodeSessionHeader: {"fresh-sess-haiku-after-sse"}}
	rHaiku2, err := svc.RouteCell(ctx, &APIKey{GroupID: &groupID, UserID: 2}, hHaiku2, body, "", "claude-haiku-4-5-20251001", false)
	require.NoError(t, err)
	defer svc.CloseCellRoute(ctx, rHaiku2)
	require.Equal(t, int64(8), rHaiku2.post.Account, "SSE model_not_found must also cool down #10 for that model and route next request to #8")
}
