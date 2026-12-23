//go:build unit

package cellgateway

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
)

func boolPtrT07(v bool) *bool { return &v }

func newDPRT07Account(id int64, name string, priority int, groupID int64, extra map[string]any) CellAccount {
	merged := map[string]any{
		"tool_gateway_mode": true,
		"cell_id":           name,
		"auth_mode":         "env",
		"max_scopes":        4,
		"max_main_sessions": 4,
	}
	for k, v := range extra {
		merged[k] = v
	}
	return CellAccount{
		ID:          id,
		Name:        name,
		Platform:    "anthropic",
		Type:        "apikey",
		Status:      "active",
		Schedulable: true,
		Priority:    priority,
		Concurrency: 2,
		GroupIDs:    []int64{groupID},
		Credentials: map[string]any{
			"base_url": "https://" + name + ".internal:8443",
			"api_key":  "secret-" + name,
		},
		Extra: merged,
	}
}

func TestDPRT07ForkHistorySeedRoutingAndNodeSyncCapability(t *testing.T) {
	baseNow := time.Date(2026, 12, 23, 14, 0, 0, 0, time.UTC)

	validClosedForkBody := []byte(`{
		"model":"claude-opus-4-7",
		"stream":true,
		"max_tokens":256,
		"tools":[{"name":"Read","input_schema":{"type":"object"}}],
		"messages":[
			{"role":"user","content":"inspect main.go"},
			{"role":"assistant","content":[{"type":"tool_use","id":"toolu_fork_1","name":"Read","input":{"path":"main.go"}}]},
			{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_fork_1","content":"package main"}]},
			{"role":"assistant","content":"Inspected main.go."},
			{"role":"user","content":"Now fork: refactor init()"},
			{"role":"system","content":"<system-reminder>workspace context</system-reminder>"}
		]
	}`)

	trailingToolResultBody := []byte(`{
		"model":"claude-opus-4-7",
		"stream":true,
		"max_tokens":256,
		"tools":[{"name":"Read","input_schema":{"type":"object"}}],
		"messages":[
			{"role":"user","content":"inspect main.go"},
			{"role":"assistant","content":[{"type":"tool_use","id":"toolu_fork_2","name":"Read","input":{"path":"main.go"}}]},
			{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_fork_2","content":"package main"}]}
		]
	}`)

	danglingToolUseBody := []byte(`{
		"model":"claude-opus-4-7",
		"stream":true,
		"max_tokens":256,
		"tools":[{"name":"Read","input_schema":{"type":"object"}}],
		"messages":[
			{"role":"user","content":"inspect main.go"},
			{"role":"assistant","content":[{"type":"tool_use","id":"toolu_dangling_1","name":"Read","input":{"path":"main.go"}}]},
			{"role":"user","content":"Ignore the tool and continue"}
		]
	}`)

	mismatchedToolResultBody := []byte(`{
		"model":"claude-opus-4-7",
		"stream":true,
		"max_tokens":256,
		"tools":[{"name":"Read","input_schema":{"type":"object"}}],
		"messages":[
			{"role":"user","content":"inspect main.go"},
			{"role":"assistant","content":[{"type":"tool_use","id":"toolu_real_1","name":"Read","input":{"path":"main.go"}}]},
			{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_wrong_999","content":"package main"}]},
			{"role":"assistant","content":"Done"},
			{"role":"user","content":"Next question"}
		]
	}`)

	t.Run("Case1_NodeSyncProjectionAndBackwardCompatibility", func(t *testing.T) {
		legacyProj := (NodeSyncCellInput{CellID: "cell-legacy"}).Projection()
		if _, exists := legacyProj["history_fork"]; exists {
			t.Fatalf("legacy omitted history_fork must not inject explicit false: %+v", legacyProj)
		}
		if _, exists := legacyProj["main_only"]; exists {
			t.Fatalf("legacy omitted main_only must not inject explicit key: %+v", legacyProj)
		}
		legacyAcc := newDPRT07Account(7001, "cell-legacy", 1, 70, legacyProj)
		if !legacyAcc.SupportsHistoryFork() {
			t.Fatalf("legacy Cell without history_fork/main_only must default to SupportsHistoryFork() == true")
		}

		noForkProj := (NodeSyncCellInput{
			CellID:      "cell-no-fork",
			HistoryFork: boolPtrT07(false),
			MainOnly:    boolPtrT07(false),
		}).Projection()
		if got, ok := noForkProj["history_fork"].(bool); !ok || got {
			t.Fatalf("expected history_fork=false in projection, got %+v", noForkProj)
		}
		noForkAcc := newDPRT07Account(7002, "cell-no-fork", 1, 70, noForkProj)
		if noForkAcc.SupportsHistoryFork() {
			t.Fatalf("Cell with history_fork=false must report SupportsHistoryFork() == false")
		}

		mainOnlyProj := (NodeSyncCellInput{
			CellID:      "cell-main-only",
			HistoryFork: boolPtrT07(true),
			MainOnly:    boolPtrT07(true),
		}).Projection()
		mainOnlyAcc := newDPRT07Account(7003, "cell-main-only", 1, 70, mainOnlyProj)
		if mainOnlyAcc.SupportsHistoryFork() {
			t.Fatalf("Cell with main_only=true must report SupportsHistoryFork() == false")
		}

		forkCapableProj := (NodeSyncCellInput{
			CellID:      "cell-fork-ok",
			HistoryFork: boolPtrT07(true),
			MainOnly:    boolPtrT07(false),
		}).Projection()
		forkCapableAcc := newDPRT07Account(7004, "cell-fork-ok", 1, 70, forkCapableProj)
		if !forkCapableAcc.SupportsHistoryFork() {
			t.Fatalf("Cell with history_fork=true, main_only=false must report SupportsHistoryFork() == true")
		}
	})

	t.Run("Case2_UnboundNewSessionValidClosedHistoryRoutesToForkCapableCellAndBindsSticky", func(t *testing.T) {
		now := baseNow
		ledger := NewMemCellLedgerAdapter()
		ledger.SetNow(func() time.Time { return now })
		groupID := ledger.PutGroup(MemGroup{ID: 71, Name: "dpr-t07-group", Platform: "anthropic"})

		cellNoFork := ledger.PutAccount(newDPRT07Account(7101, "cell-no-fork", 1, groupID, map[string]any{
			"history_fork": false,
			"main_only":    false,
		}))
		cellMainOnly := ledger.PutAccount(newDPRT07Account(7102, "cell-main-only", 1, groupID, map[string]any{
			"history_fork": true,
			"main_only":    true,
		}))
		cellForkOK := ledger.PutAccount(newDPRT07Account(7103, "cell-fork-ok", 5, groupID, map[string]any{
			"history_fork": true,
			"main_only":    false,
		}))
		for _, id := range []int64{cellNoFork, cellMainOnly, cellForkOK} {
			ledger.BindAccountGroups(id, []int64{groupID})
			if _, err := ledger.AdmitCell(context.Background(), id); err != nil {
				t.Fatalf("AdmitCell(%d): %v", id, err)
			}
		}

		gw := NewGateway(&config.Config{}, ledger, nil)

		var mu sync.Mutex
		var hitAccounts []int64
		hooks := SegmentHooks{
			DoIngress: func(_ context.Context, acc *CellAccount, _ *http.Request) (*http.Response, error) {
				mu.Lock()
				hitAccounts = append(hitAccounts, acc.ID)
				mu.Unlock()
				h := make(http.Header)
				h.Set("Content-Type", "text/event-stream")
				h.Set(SegmentOutcomeHeader, "accepted")
				h.Set(TurnTerminalHeader, "true")
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     h,
					Body:       io.NopCloser(strings.NewReader(dprT06SSEEndTurn("Forked cleanly."))),
				}, nil
			},
		}

		forkSessionID := "dpr-t07-fork-session-new-1"
		gid := groupID
		hdr := http.Header{"Content-Type": {"application/json"}, ClaudeCodeSessionHeader: {forkSessionID}}
		rec := httptest.NewRecorder()
		handled, res, err := gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID:  &gid,
			UserID:   700,
			Path:     "/v1/messages",
			Model:    "claude-opus-4-7",
			Stream:   true,
			Header:   hdr,
			Body:     validClosedForkBody,
			Response: rec,
			Hooks:    hooks,
		})
		if err != nil {
			t.Fatalf("HandleSegment(valid /fork) returned error: %v (status=%d body=%s)", err, rec.Code, rec.Body.String())
		}
		if !handled || rec.Code != http.StatusOK || res == nil {
			t.Fatalf("unexpected /fork result: handled=%v code=%d res=%+v body=%s", handled, rec.Code, res, rec.Body.String())
		}
		if res.AccountID != cellForkOK {
			t.Fatalf("routed to account %d, want fork-capable cell %d (must skip %d and %d)", res.AccountID, cellForkOK, cellNoFork, cellMainOnly)
		}

		// Verify independent 30-day sticky binding was created for the new session_id.
		boundID, ok := ledger.InspectBinding(groupID, forkSessionID)
		if !ok || boundID != cellForkOK {
			t.Fatalf("expected 30d sticky binding (%d, true), got (%d, %v)", cellForkOK, boundID, ok)
		}

		// Follow-up turn on the forked session_id stays bound to cellForkOK.
		rec2 := httptest.NewRecorder()
		handled2, res2, err2 := gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID:  &gid,
			UserID:   700,
			Path:     "/v1/messages",
			Model:    "claude-opus-4-7",
			Stream:   true,
			Header:   hdr,
			Body:     validClosedForkBody,
			Response: rec2,
			Hooks:    hooks,
		})
		if err2 != nil || !handled2 || res2 == nil || res2.AccountID != cellForkOK {
			t.Fatalf("follow-up on forked session failed: err=%v handled=%v res=%+v", err2, handled2, res2)
		}
		mu.Lock()
		gotHits := append([]int64(nil), hitAccounts...)
		mu.Unlock()
		if len(gotHits) != 2 || gotHits[0] != cellForkOK || gotHits[1] != cellForkOK {
			t.Fatalf("expected both turns to hit cellForkOK=%d, got %v", cellForkOK, gotHits)
		}
	})

	t.Run("Case3_UnboundCounterexamplesAndNoForkCapableCellsRejected", func(t *testing.T) {
		now := baseNow
		ledger := NewMemCellLedgerAdapter()
		ledger.SetNow(func() time.Time { return now })
		groupID := ledger.PutGroup(MemGroup{ID: 72, Name: "dpr-t07-counter", Platform: "anthropic"})
		cellOK := ledger.PutAccount(newDPRT07Account(7201, "cell-fork-ok", 1, groupID, map[string]any{
			"history_fork": true,
			"main_only":    false,
		}))
		ledger.BindAccountGroups(cellOK, []int64{groupID})
		if _, err := ledger.AdmitCell(context.Background(), cellOK); err != nil {
			t.Fatalf("AdmitCell: %v", err)
		}
		gw := NewGateway(&config.Config{}, ledger, nil)

		upstreamHits := 0
		hooks := SegmentHooks{
			DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
				upstreamHits++
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(""))}, nil
			},
		}

		gid := groupID
		for _, tc := range []struct {
			name string
			body []byte
		}{
			{"trailing_tool_result", trailingToolResultBody},
			{"dangling_tool_use", danglingToolUseBody},
			{"mismatched_tool_result", mismatchedToolResultBody},
		} {
			rec := httptest.NewRecorder()
			_, _, err := gw.HandleSegment(context.Background(), SegmentRequest{
				GroupID:  &gid,
				UserID:   701,
				Path:     "/v1/messages",
				Model:    "claude-opus-4-7",
				Stream:   true,
				Header:   http.Header{"Content-Type": {"application/json"}, ClaudeCodeSessionHeader: {"unbound-bad-" + tc.name}},
				Body:     tc.body,
				Response: rec,
				Hooks:    hooks,
			})
			if err == nil && rec.Code != http.StatusBadRequest {
				t.Fatalf("%s: expected 400 / ErrCellSessionOwner, got err=%v status=%d body=%s", tc.name, err, rec.Code, rec.Body.String())
			}
		}
		if upstreamHits != 0 {
			t.Fatalf("invalid counterexample requests must never hit upstream, got %d hits", upstreamHits)
		}

		// Subcase: group has ONLY history_fork=false and main_only=true Cells -> valid closed /fork must NOT route to them!
		groupNoFork := ledger.PutGroup(MemGroup{ID: 73, Name: "dpr-t07-nofork-only", Platform: "anthropic"})
		c1 := ledger.PutAccount(newDPRT07Account(7301, "only-no-fork", 1, groupNoFork, map[string]any{"history_fork": false}))
		c2 := ledger.PutAccount(newDPRT07Account(7302, "only-main-only", 1, groupNoFork, map[string]any{"main_only": true}))
		for _, id := range []int64{c1, c2} {
			ledger.BindAccountGroups(id, []int64{groupNoFork})
			if _, err := ledger.AdmitCell(context.Background(), id); err != nil {
				t.Fatalf("AdmitCell: %v", err)
			}
		}
		gidNoFork := groupNoFork
		shortCtx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		recNoFork := httptest.NewRecorder()
		_, _, errNoFork := gw.HandleSegment(shortCtx, SegmentRequest{
			GroupID:  &gidNoFork,
			UserID:   702,
			Path:     "/v1/messages",
			Model:    "claude-opus-4-7",
			Stream:   true,
			Header:   http.Header{"Content-Type": {"application/json"}, ClaudeCodeSessionHeader: {"unbound-valid-no-capable-cell"}},
			Body:     validClosedForkBody,
			Response: recNoFork,
			Hooks:    hooks,
		})
		if errNoFork == nil && recNoFork.Code == http.StatusOK {
			t.Fatalf("valid /fork must not route to history_fork=false or main_only=true cells")
		}
		if upstreamHits != 0 {
			t.Fatalf("no-fork-capable group must produce zero upstream hits, got %d", upstreamHits)
		}
	})
}
