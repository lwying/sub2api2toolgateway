//go:build unit

package cellgateway

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/domain"
	"github.com/stretchr/testify/require"
)

func makeQuotaWindow(kind, scope string, util float64, observedAt, resetsAt time.Time) map[string]any {
	w := map[string]any{
		"kind":        kind,
		"utilization": util,
		"freshness":   "fresh",
		"observed_at": observedAt.UTC().Format(time.RFC3339Nano),
	}
	if scope != "" {
		w["scope"] = scope
	}
	if !resetsAt.IsZero() {
		w["resets_at"] = resetsAt.UTC().Format(time.RFC3339Nano)
	}
	return w
}

func setQuotaWindows(acc *CellAccount, windows ...map[string]any) {
	if acc.Extra == nil {
		acc.Extra = map[string]any{}
	}
	list := make([]any, 0, len(windows))
	for _, w := range windows {
		list = append(list, w)
	}
	acc.Extra["quota_snapshot"] = map[string]any{"windows": list}
}

func TestQENT03_TwoTierQuotaHardCap_BoundIntercepts429_ToolResultZeroPenetration(t *testing.T) {
	baseNow := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	resetAt := baseNow.Add(2 * time.Hour)

	var gid int64 = 9930
	const (
		userID         int64 = 99300
		userTurnBody         = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"run tool"}]}`
		compactionBody       = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"messages":[{"role":"user","content":"Your task is to create a detailed summary of the conversation so far, paying close attention to the user's explicit requests and your previous actions."}]}`
		suggestionBody       = `{"model":"claude-sonnet-5-5","max_tokens":64,"stream":false,"messages":[{"role":"user","content":"[SUGGESTION MODE: Suggest what the user might naturally type next into Claude Code.]"}]}`
		toolResultBody       = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"run tool"},{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"file content"}]}]}`
	)

	var clockMu sync.Mutex
	curNow := baseNow
	getNow := func() time.Time { clockMu.Lock(); defer clockMu.Unlock(); return curNow }
	setNow := func(ts time.Time) { clockMu.Lock(); curNow = ts; clockMu.Unlock() }

	ledger := NewMemCellLedgerAdapter()
	ledger.SetNow(getNow)
	ledger.PutGroup(MemGroup{ID: gid, Name: "tg-qen-t03", Platform: domain.PlatformAnthropic})

	accA := newQENT01CellAccount(99301, "cell-a", "key-a", gid)
	accA.Credentials["account_scheduling_threshold"] = 95
	setQuotaWindows(&accA, makeQuotaWindow("five_hour", "", 88.0, baseNow, resetAt))

	accB := newQENT01CellAccount(99302, "cell-b", "key-b", gid)
	setQuotaWindows(&accB, makeQuotaWindow("five_hour", "", 20.0, baseNow, resetAt))

	for _, acc := range []CellAccount{accA, accB} {
		ledger.PutAccount(acc)
		ledger.BindAccountGroups(acc.ID, []int64{gid})
		_, err := ledger.AdmitCell(context.Background(), acc.ID)
		require.NoError(t, err)
	}
	gw := NewGateway(&config.Config{}, ledger, nil)

	dispatch := func(sessionID, model, body string, extraHdr map[string]string, reply func(*CellAccount) (*http.Response, error)) (*httptest.ResponseRecorder, bool, error) {
		w := httptest.NewRecorder()
		hdr := makeQENT01Header(
			"Content-Type", "application/json",
			"Anthropic-Version", "2023-06-01",
			ClaudeCodeSessionHeader, sessionID,
		)
		for k, v := range extraHdr {
			hdr.Set(k, v)
		}
		handled, _, err := gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID:            &gid,
			UserID:             userID,
			Path:               "/v1/messages",
			Model:              model,
			Stream:             false,
			Header:             hdr,
			Body:               []byte(body),
			Response:           w,
			MaxAccountSwitches: 3,
			Hooks: SegmentHooks{
				DoIngress: func(_ context.Context, acc *CellAccount, _ *http.Request) (*http.Response, error) {
					return reply(acc)
				},
			},
		})
		return w, handled, err
	}

	// Pin session on Cell A while utilization is 50% (below 85%).
	setQuotaWindows(&accA, makeQuotaWindow("five_hour", "", 50.0, baseNow, resetAt))
	ledger.PutAccount(accA)
	const pinnedSID = "sess-pinned-a"
	wPin, handled, err := dispatch(pinnedSID, "claude-sonnet-5-5", userTurnBody, nil, func(acc *CellAccount) (*http.Response, error) {
		// Force Cell A by temporarily marking Cell B unschedulable during initial pin.
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     makeQENT01Header("Content-Type", "application/json", SegmentOutcomeHeader, "accepted"),
			Body:       io.NopCloser(strings.NewReader(`{"id":"msg_t1","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"tool_use","id":"toolu_1","name":"Read","input":{}}],"stop_reason":"tool_use","usage":{"input_tokens":10,"output_tokens":5}}`)),
		}, nil
	})
	_ = wPin
	require.NoError(t, err)
	require.True(t, handled)
	boundID, err := ledger.LookupSession(context.Background(), SessionKey{Group: gid, User: userID, ID: pinnedSID})
	require.NoError(t, err)
	if boundID != accA.ID {
		// Re-pin specifically to accA by disabling accB during pin.
		accBOff := accB
		accBOff.Schedulable = false
		ledger.PutAccount(accBOff)
		pinnedSID2 := "sess-pinned-a-exact"
		wPin2, _, err2 := dispatch(pinnedSID2, "claude-sonnet-5-5", userTurnBody, nil, func(acc *CellAccount) (*http.Response, error) {
			require.Equal(t, accA.ID, acc.ID)
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     makeQENT01Header("Content-Type", "application/json", SegmentOutcomeHeader, "accepted"),
				Body:       io.NopCloser(strings.NewReader(`{"id":"msg_t1","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"tool_use","id":"toolu_1","name":"Read","input":{}}],"stop_reason":"tool_use","usage":{"input_tokens":10,"output_tokens":5}}`)),
			}, nil
		})
		require.NoError(t, err2)
		require.Equal(t, http.StatusOK, wPin2.Code)
		ledger.PutAccount(accB)
		// Run tests against pinnedSID2 below.
		boundID = accA.ID
		// Also create a second bound session on accA with no active tool_wait for new-turn/compaction checks.
		_ = boundID
	}

	// Deterministic exact setup: pin two sessions on Cell A (one idle, one active tool_wait).
	accBOff := accB
	accBOff.Schedulable = false
	ledger.PutAccount(accBOff)

	const sidIdle = "sess-a-idle"
	const sidToolWait = "sess-a-toolwait"
	wIdle, _, err := dispatch(sidIdle, "claude-sonnet-5-5", userTurnBody, nil, func(acc *CellAccount) (*http.Response, error) {
		require.Equal(t, accA.ID, acc.ID)
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     makeQENT01Header("Content-Type", "application/json", SegmentOutcomeHeader, "accepted", TurnTerminalHeader, "true"),
			Body:       io.NopCloser(strings.NewReader(`{"id":"msg_idle","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"done"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":5}}`)),
		}, nil
	})
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, wIdle.Code)

	wTW, _, err := dispatch(sidToolWait, "claude-sonnet-5-5", userTurnBody, nil, func(acc *CellAccount) (*http.Response, error) {
		require.Equal(t, accA.ID, acc.ID)
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     makeQENT01Header("Content-Type", "application/json", SegmentOutcomeHeader, "accepted"),
			Body:       io.NopCloser(strings.NewReader(`{"id":"msg_tw","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"tool_use","id":"toolu_1","name":"Read","input":{}}],"stop_reason":"tool_use","usage":{"input_tokens":5,"output_tokens":5}}`)),
		}, nil
	})
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, wTW.Code)

	// Re-enable Cell B.
	ledger.PutAccount(accB)

	// Tier 1: 85% <= util (88%) < 95% -> new session avoids Cell A (routes to Cell B),
	// bound idle turn & compaction STILL succeed on Cell A!
	setQuotaWindows(&accA, makeQuotaWindow("five_hour", "", 88.0, baseNow, resetAt))
	ledger.PutAccount(accA)

	var freshPicked int64
	wFresh88, _, err := dispatch("sess-fresh-88", "claude-sonnet-5-5", userTurnBody, nil, func(acc *CellAccount) (*http.Response, error) {
		freshPicked = acc.ID
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     makeQENT01Header("Content-Type", "application/json", SegmentOutcomeHeader, "accepted", TurnTerminalHeader, "true"),
			Body:       io.NopCloser(strings.NewReader(`{"id":"msg_f88","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)),
		}, nil
	})
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, wFresh88.Code)
	require.Equal(t, accB.ID, freshPicked, "88% sticky-only must steer fresh session away from Cell A")

	wComp88, _, err := dispatch(sidIdle, "claude-sonnet-5-5", compactionBody, nil, func(acc *CellAccount) (*http.Response, error) {
		require.Equal(t, accA.ID, acc.ID)
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     makeQENT01Header("Content-Type", "application/json", SegmentOutcomeHeader, "accepted", TurnTerminalHeader, "true"),
			Body:       io.NopCloser(strings.NewReader(`{"id":"msg_c88","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"summary"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)),
		}, nil
	})
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, wComp88.Code, "88% (<95%) must still allow bound compaction")

	// Tier 2: util reaches 95% -> hard cap!
	setQuotaWindows(&accA, makeQuotaWindow("five_hour", "", 95.0, baseNow, resetAt))
	ledger.PutAccount(accA)

	// 2a. Fresh session routes to healthy Cell B.
	var freshPicked95 int64
	wFresh95, _, err := dispatch("sess-fresh-95", "claude-sonnet-5-5", userTurnBody, nil, func(acc *CellAccount) (*http.Response, error) {
		freshPicked95 = acc.ID
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     makeQENT01Header("Content-Type", "application/json", SegmentOutcomeHeader, "accepted", TurnTerminalHeader, "true"),
			Body:       io.NopCloser(strings.NewReader(`{"id":"msg_f95","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)),
		}, nil
	})
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, wFresh95.Code)
	require.Equal(t, accB.ID, freshPicked95)

	// 2b. Bound new turn, compaction, suggestion, and child subagent ALL return 429 + Retry-After + unified English!
	blockedCases := []struct {
		name string
		body string
		hdr  map[string]string
	}{
		{"bound_new_turn", userTurnBody, nil},
		{"bound_compaction", compactionBody, nil},
		{"bound_suggestion", suggestionBody, nil},
		{"bound_child_subagent", userTurnBody, map[string]string{"X-Claude-Code-Agent-Id": "sub-1", "X-Claude-Code-Parent-Agent-Id": "main"}},
	}
	for _, bc := range blockedCases {
		t.Run("95pct_blocks_"+bc.name, func(t *testing.T) {
			w, _, _ := dispatch(sidIdle, "claude-sonnet-5-5", bc.body, bc.hdr, func(_ *CellAccount) (*http.Response, error) {
				t.Fatalf("%s must be hard-capped before reaching Cell A", bc.name)
				return nil, nil
			})
			require.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
			require.NotEmpty(t, w.Header().Get("Retry-After"))
			require.JSONEq(t, `{"type":"error","error":{"type":"rate_limit_error","message":"`+ClientRateLimitMessage+`"}}`, w.Body.String())
		})
	}

	// 2c. SQD-01 supersedes QEN-01: confirmed in-flight tool_result continuation is STRICTLY
	// rejected with 429 at 95% (zero DoIngress, hold & binding preserved intact).
	wPen, _, _ := dispatch(sidToolWait, "claude-sonnet-5-5", toolResultBody, nil, func(_ *CellAccount) (*http.Response, error) {
		t.Fatal("in-flight tool_result must NOT penetrate 95% hard cap under SQD-01")
		return nil, nil
	})
	require.Equal(t, http.StatusTooManyRequests, wPen.Code, "in-flight tool_result must return 429 at 95% hard cap")
	require.NotEmpty(t, wPen.Header().Get("Retry-After"))
	require.JSONEq(t, `{"type":"error","error":{"type":"rate_limit_error","message":"`+ClientRateLimitMessage+`"}}`, wPen.Body.String())
	holdExists, holdProv, _, _, holdTerminal, holdTW := ledger.InspectHoldView(accA.ID, sidToolWait)
	require.True(t, holdExists, "active run_hold must remain intact after local 429 rejection")
	require.False(t, holdProv)
	require.False(t, holdTerminal)
	require.True(t, holdTW, "tool_wait must remain true after local 429 rejection")
	pinnedID, boundOK := ledger.InspectBinding(gid, sidToolWait)
	require.True(t, boundOK)
	require.Equal(t, accA.ID, pinnedID)

	// 2d. Jitter window [resets_at, resets_at + jitter) keeps positive Retry-After using resets_at.Add(jitter)!
	jitter := StickyResetJitter(StickySeed(accA.ID, accA.Extra))
	setNow(resetAt.Add(10 * time.Second))
	wJitter, _, _ := dispatch(sidIdle, "claude-sonnet-5-5", userTurnBody, nil, func(_ *CellAccount) (*http.Response, error) {
		t.Fatal("must stay blocked during reset jitter hold without post-reset observation")
		return nil, nil
	})
	require.Equal(t, http.StatusTooManyRequests, wJitter.Code, wJitter.Body.String())
	raStr := wJitter.Header().Get("Retry-After")
	require.NotEmpty(t, raStr, "Retry-After must stay positive during [resets_at, resets_at+jitter) hold")
	raSec, convErr := strconv.Atoi(raStr)
	require.NoError(t, convErr)
	require.Greater(t, raSec, 0)
	require.LessOrEqual(t, raSec, int(jitter.Seconds()))

	// 2e. Advancing clock past resets_at + jitter auto-recovers bound session!
	setNow(resetAt.Add(jitter + time.Second))
	wRecovered, _, err := dispatch(sidIdle, "claude-sonnet-5-5", userTurnBody, nil, func(acc *CellAccount) (*http.Response, error) {
		require.Equal(t, accA.ID, acc.ID)
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     makeQENT01Header("Content-Type", "application/json", SegmentOutcomeHeader, "accepted", TurnTerminalHeader, "true"),
			Body:       io.NopCloser(strings.NewReader(`{"id":"msg_rec","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"recovered"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)),
		}, nil
	})
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, wRecovered.Code)

	// 2f. Raising account_scheduling_threshold to 100 immediately restores BOTH bound idle & in-flight tool_result at 96%!
	setNow(baseNow)
	setQuotaWindows(&accA, makeQuotaWindow("five_hour", "", 96.0, baseNow, resetAt))
	accA.Credentials["account_scheduling_threshold"] = 100
	ledger.PutAccount(accA)
	wOverride, _, err := dispatch(sidIdle, "claude-sonnet-5-5", userTurnBody, nil, func(acc *CellAccount) (*http.Response, error) {
		require.Equal(t, accA.ID, acc.ID)
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     makeQENT01Header("Content-Type", "application/json", SegmentOutcomeHeader, "accepted", TurnTerminalHeader, "true"),
			Body:       io.NopCloser(strings.NewReader(`{"id":"msg_100","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)),
		}, nil
	})
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, wOverride.Code)

	wTWRecovered, _, err := dispatch(sidToolWait, "claude-sonnet-5-5", toolResultBody, nil, func(acc *CellAccount) (*http.Response, error) {
		require.Equal(t, accA.ID, acc.ID)
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     makeQENT01Header("Content-Type", "application/json", SegmentOutcomeHeader, "accepted", TurnTerminalHeader, "true"),
			Body:       io.NopCloser(strings.NewReader(`{"id":"msg_settled_100","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"settled"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":5}}`)),
		}, nil
	})
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, wTWRecovered.Code, "raising threshold to 100 must immediately unblock in-flight tool_result")
	holdAfter, _, _, _, _, _ := ledger.InspectHoldView(accA.ID, sidToolWait)
	require.False(t, holdAfter, "in-flight tool_wait hold must settle cleanly after recovery")
}

func TestQENT03_ModelWeekly_Fable_Mapping_CompositeScope_Overage_And_LegacyJSONImmunity(t *testing.T) {
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	resetAt := now.Add(3 * time.Hour)

	acc := newQENT01CellAccount(99311, "cell-scope", "key-scope", 9931)
	acc.Credentials["model_mapping"] = map[string]any{
		"claude-alias-fable": "claude-fable-5-2",
	}

	// Platform threshold fallback (95%) + composite scope "sonnet/surface:web" + "fable" + pure "surface:web" + "overage".
	setQuotaWindows(&acc,
		makeQuotaWindow("five_hour", "", 40.0, now, resetAt),
		makeQuotaWindow("model_weekly", "sonnet/surface:web", 96.0, now, resetAt),
		makeQuotaWindow("model_weekly", "fable", 95.0, now, resetAt),
		makeQuotaWindow("model_weekly", "surface:web", 99.0, now, resetAt),
		makeQuotaWindow("overage", "", 99.0, now, resetAt),
	)

	// Sonnet blocked by composite "sonnet/surface:web" via platform threshold 95.
	st, until := acc.HardCooldownDetailWithThreshold("claude-sonnet-5-5", now, 95)
	require.Equal(t, "rate_limited", st)
	require.Equal(t, resetAt, until)

	// Fable direct AND via model_mapping alias blocked by "fable".
	stFable, _ := acc.HardCooldownDetailWithThreshold("claude-fable-5-2", now, 95)
	require.Equal(t, "rate_limited", stFable)
	stAlias, _ := acc.HardCooldownDetailWithThreshold("claude-alias-fable", now, 95)
	require.Equal(t, "rate_limited", stAlias)

	// Opus NOT blocked by sonnet/fable/surface:web/overage!
	stOpus, _ := acc.HardCooldownDetailWithThreshold("claude-opus-5-6", now, 95)
	require.Empty(t, stOpus, "opus must not be blocked by sonnet/fable/pure-surface:web/overage windows")

	// Per-account override (98) overrides platform (95) -> 96% sonnet is now unblocked!
	acc.Credentials["account_scheduling_threshold"] = 98
	stOverridden, _ := acc.HardCooldownDetailWithThreshold("claude-sonnet-5-5", now, 95)
	require.Empty(t, stOverridden)

	// Legacy JSON TempUnschedulableReason ("source":"account_scheduling_threshold") is immune in admitsPost!
	future := now.Add(time.Hour)
	acc.TempUnschedulableUntil = &future
	acc.TempUnschedulableReason = `{"source":"account_scheduling_threshold","platform":"anthropic","threshold_percent":95}`
	require.True(t, acc.admitsPost(CellPost{Model: "claude-opus-5-6"}, now, false), "legacy threshold TempUnschedulableReason must not hard-reject in admitsPost")

	// Non-threshold ops TempUnschedulableReason MUST still reject in admitsPost!
	acc.TempUnschedulableReason = `{"source":"manual_ops","error_message":"maintenance"}`
	require.False(t, acc.admitsPost(CellPost{Model: "claude-opus-5-6"}, now, false))

	// QuotaExceeded MUST still reject in admitsPost!
	acc.TempUnschedulableUntil = nil
	acc.TempUnschedulableReason = ""
	acc.QuotaExceeded = true
	require.False(t, acc.admitsPost(CellPost{Model: "claude-opus-5-6"}, now, false))
}

func TestQENT03_BeginLeaseContract_FreshReturnsErrCellUnavailable_BoundReturnsCooldownError(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	resetAt := now.Add(time.Hour)
	const gid int64 = 9932

	ledger := NewMemCellLedgerAdapter()
	ledger.SetNow(func() time.Time { return now })
	ledger.PutGroup(MemGroup{ID: gid, Name: "tg-begin", Platform: domain.PlatformAnthropic})
	ledger.SetPlatformSchedulingThreshold(domain.PlatformAnthropic, 95)

	acc := newQENT01CellAccount(99321, "cell-begin", "key-begin", gid)
	setQuotaWindows(&acc, makeQuotaWindow("five_hour", "", 50.0, now, resetAt))
	ledger.PutAccount(acc)
	ledger.BindAccountGroups(acc.ID, []int64{gid})
	_, err := ledger.AdmitCell(ctx, acc.ID)
	require.NoError(t, err)
	target := acc.TargetDigest()

	// Pin session first.
	const sid = "sess-begin-bound"
	err = ledger.SelectAndLease(ctx, LeaseRequest{
		Post:  CellPost{Key: SessionKey{Group: gid, User: 1, ID: sid}, Account: acc.ID, Target: target, Model: "claude-sonnet-5-5"},
		Bound: false,
	}, func(c context.Context, seg *ProvisionalSegment) (LeaseDisposition, error) {
		disp := seg.MarkDispatched()
		accSeg, aErr := disp.Accept(c)
		require.NoError(t, aErr)
		return accSeg.CompleteTurnTerminal(c)
	})
	require.NoError(t, err)

	// Push utilization to 96% (platform threshold 95% backfilled by MemCellLedgerAdapter when post.PlatformSchedulingThreshold==0).
	setQuotaWindows(&acc, makeQuotaWindow("five_hour", "", 96.0, now, resetAt))
	ledger.PutAccount(acc)

	// 1. Fresh session (!bound) racing into Begin MUST return ErrCellUnavailable (NOT *CooldownError).
	freshErr := ledger.SelectAndLease(ctx, LeaseRequest{
		Post:  CellPost{Key: SessionKey{Group: gid, User: 1, ID: "sess-fresh-race"}, Account: acc.ID, Target: target, Model: "claude-sonnet-5-5"},
		Bound: false,
	}, func(_ context.Context, seg *ProvisionalSegment) (LeaseDisposition, error) {
		return seg.AbortBeforeSend(), nil
	})
	require.ErrorIs(t, freshErr, ErrCellUnavailable)
	var freshCD *CooldownError
	require.False(t, errors.As(freshErr, &freshCD), "fresh (!bound) Begin must never return *CooldownError")

	// 2. Bound session hitting 96% in Begin MUST return *CooldownError{State: "rate_limited", Until: resetAt}.
	boundErr := ledger.SelectAndLease(ctx, LeaseRequest{
		Post:  CellPost{Key: SessionKey{Group: gid, User: 1, ID: sid}, Account: acc.ID, Target: target, Model: "claude-sonnet-5-5"},
		Bound: true,
	}, func(_ context.Context, seg *ProvisionalSegment) (LeaseDisposition, error) {
		return seg.AbortBeforeSend(), nil
	})
	var boundCD *CooldownError
	require.ErrorAs(t, boundErr, &boundCD)
	require.Equal(t, "rate_limited", boundCD.State)
	require.Equal(t, resetAt, boundCD.Until)

	// 3. Bound session hitting non-cooldown maintenance (Schedulable=false) MUST return ErrCellUnavailable (NOT *CooldownError).
	accMaint := acc
	accMaint.Schedulable = false
	ledger.PutAccount(accMaint)
	maintErr := ledger.SelectAndLease(ctx, LeaseRequest{
		Post:  CellPost{Key: SessionKey{Group: gid, User: 1, ID: sid}, Account: acc.ID, Target: target, Model: "claude-sonnet-5-5"},
		Bound: true,
	}, func(_ context.Context, seg *ProvisionalSegment) (LeaseDisposition, error) {
		return seg.AbortBeforeSend(), nil
	})
	require.ErrorIs(t, maintErr, ErrCellUnavailable)
	var maintCD *CooldownError
	require.False(t, errors.As(maintErr, &maintCD), "non-cooldown maintenance must never return *CooldownError")
}
