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

func makeStatusQuotaWindow(kind, scope, status string, util *float64, observedAt, resetsAt time.Time) map[string]any {
	w := map[string]any{
		"kind":        kind,
		"freshness":   "fresh",
		"observed_at": observedAt.UTC().Format(time.RFC3339Nano),
	}
	if scope != "" {
		w["scope"] = scope
	}
	if status != "" {
		w["status"] = status
	}
	if util != nil {
		w["utilization"] = *util
	}
	if !resetsAt.IsZero() {
		w["resets_at"] = resetsAt.UTC().Format(time.RFC3339Nano)
	}
	return w
}

func sqdOKResponse(msgID string) *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     makeQENT01Header("Content-Type", "application/json", SegmentOutcomeHeader, "accepted", TurnTerminalHeader, "true"),
		Body:       io.NopCloser(strings.NewReader(`{"id":"` + msgID + `","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)),
	}
}

func TestSQDT01_RejectedWindowStatusFloor100(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	resetAt := now.Add(90 * time.Minute)
	subUtil := 72.0

	for _, tc := range []struct {
		name string
		win  map[string]any
	}{
		{
			name: "rejected_without_utilization",
			win:  makeStatusQuotaWindow("five_hour", "", "rejected", nil, now, resetAt),
		},
		{
			name: "rejected_with_sub_100_utilization",
			win:  makeStatusQuotaWindow("five_hour", "", "rejected", &subUtil, now, resetAt),
		},
		{
			name: "rejected_seven_day_without_utilization",
			win:  makeStatusQuotaWindow("seven_day", "", "rejected", nil, now, resetAt),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			extra := map[string]any{
				"cell_id":        "cell-rej",
				"quota_snapshot": map[string]any{"windows": []any{tc.win}},
			}
			cands := ScanSchedulingThresholdWindows(101, extra, []string{"sonnet"}, now)
			require.Len(t, cands, 1)
			require.Equal(t, 100.0, cands[0].UsedPercent)
			require.Equal(t, resetAt, cands[0].Until)

			active, until := EvaluateSchedulingThresholdCooldown(101, nil, extra, []string{"sonnet"}, now, 95)
			require.True(t, active)
			require.Equal(t, resetAt, until)

			require.True(t, EvaluateStickyWindows(extra, "cell-rej", now, DefaultStickyPolicy(), false),
				"rejected window must enforce 100.0 floor in EvaluateStickyWindows")

			// During [resets_at, resets_at + jitter) hold, rejected window remains active with positive deadline.
			jitter := StickyResetJitter("cell-rej")
			inJitter := resetAt.Add(10 * time.Second)
			activeJitter, untilJitter := EvaluateSchedulingThresholdCooldown(101, nil, extra, []string{"sonnet"}, inJitter, 95)
			require.True(t, activeJitter)
			require.Equal(t, resetAt.Add(jitter), untilJitter)
			require.True(t, EvaluateStickyWindows(extra, "cell-rej", inJitter, DefaultStickyPolicy(), false))

			// Past resets_at + jitter, clears cleanly.
			afterJitter := resetAt.Add(jitter + time.Second)
			activeAfter, _ := EvaluateSchedulingThresholdCooldown(101, nil, extra, []string{"sonnet"}, afterJitter, 95)
			require.False(t, activeAfter)
			require.False(t, EvaluateStickyWindows(extra, "cell-rej", afterJitter, DefaultStickyPolicy(), false))
		})
	}
}

func TestSQDT01_StrictZeroPenetration95PercentMatrix(t *testing.T) {
	baseNow := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	resetAt := baseNow.Add(45 * time.Minute)
	var gid int64 = 9951
	const userID int64 = 99510

	const (
		userTurnBody       = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"run tool"}]}`
		toolResultBody     = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"run tool"},{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok"}]}]}`
		autoClassifierBody = `{"model":"claude-sonnet-5-5","max_tokens":16,"stream":false,"messages":[{"role":"user","content":"Classify whether this tool call is safe."}]}`
		compactionBody     = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"messages":[{"role":"user","content":"Your task is to create a detailed summary of the conversation so far, paying close attention to the user's explicit requests and your previous actions."}]}`
		suggestionBody     = `{"model":"claude-sonnet-5-5","max_tokens":64,"stream":false,"messages":[{"role":"user","content":"[SUGGESTION MODE: Suggest what the user might naturally type next into Claude Code.]"}]}`
		btwBody            = `{"model":"claude-sonnet-5-5","max_tokens":64,"stream":false,"messages":[{"role":"user","content":"quick side question"}]}`
		subagentContBody   = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"subagent task"},{"role":"assistant","content":"working"},{"role":"user","content":"continue"}]}`
		countTokensBody    = `{"model":"claude-sonnet-5-5","messages":[{"role":"user","content":"count me"}]}`
	)

	var clockMu sync.Mutex
	curNow := baseNow
	getNow := func() time.Time { clockMu.Lock(); defer clockMu.Unlock(); return curNow }
	setNow := func(ts time.Time) { clockMu.Lock(); curNow = ts; clockMu.Unlock() }

	ledger := NewMemCellLedgerAdapter()
	ledger.SetNow(getNow)
	ledger.PutGroup(MemGroup{ID: gid, Name: "tg-sqd-01-matrix", Platform: domain.PlatformAnthropic})

	accA := newQENT01CellAccount(99511, "cell-a", "key-a", gid)
	accA.Credentials["intercept_warmup_requests"] = true
	setQuotaWindows(&accA, makeQuotaWindow("five_hour", "", 95.0, baseNow, resetAt))
	ledger.PutAccount(accA)
	ledger.BindAccountGroups(accA.ID, []int64{gid})
	_, err := ledger.AdmitCell(context.Background(), accA.ID)
	require.NoError(t, err)

	const sidTW = "sess-sqd-tw"
	ledger.SeedActiveParentHold(gid, userID, sidTW, accA.ID, true)
	const sidIdle = "sess-sqd-idle"
	ledger.SeedSessionBinding(gid, userID, sidIdle, accA.ID)

	gw := NewGateway(&config.Config{}, ledger, nil)

	// Verify platform threshold fallback (95%) works when account override is unset.
	runReq := func(sid, subpath string, countOnly bool, model, body string, extraHdr map[string]string, platformThresh int) (*httptest.ResponseRecorder, int64, []string, int) {
		w := httptest.NewRecorder()
		hdr := makeQENT01Header(
			"Content-Type", "application/json",
			"Anthropic-Version", "2023-06-01",
			ClaudeCodeSessionHeader, sid,
		)
		for k, v := range extraHdr {
			hdr.Set(k, v)
		}
		var selectedID int64
		var limitedReasons []string
		var ingressCalls int
		path := "/v1/messages"
		if countOnly {
			path = "/v1/messages/count_tokens"
		} else if subpath != "" {
			path = "/v1/messages" + subpath
		}
		handled, _, _ := gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID:   &gid,
			UserID:    userID,
			Path:      path,
			Subpath:   subpath,
			CountOnly: countOnly,
			Model:     model,
			Header:    hdr,
			Body:      []byte(body),
			Response:  w,
			Hooks: SegmentHooks{
				PlatformSchedulingThreshold: func(context.Context) int { return platformThresh },
				OnAccountSelected: func(acc *CellAccount) {
					if acc != nil {
						selectedID = acc.ID
					}
				},
				OnClientBusinessLimited: func(reason string) {
					limitedReasons = append(limitedReasons, reason)
				},
				TryInterceptWarmup: func(_ *CellAccount) bool {
					t.Fatal("TryInterceptWarmup must NOT fire before SchedulingThresholdDetail")
					return true
				},
				EstimateCountTokens: func(_ []byte) (int, error) {
					t.Fatal("EstimateCountTokens must NOT short-circuit before SchedulingThresholdDetail")
					return 42, nil
				},
				DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
					ingressCalls++
					return sqdOKResponse("unexpected"), nil
				},
			},
		})
		require.True(t, handled)
		return w, selectedID, limitedReasons, ingressCalls
	}

	matrix := []struct {
		name      string
		sid       string
		subpath   string
		countOnly bool
		body      string
		hdr       map[string]string
	}{
		{"tool_result_active_tool_wait", sidTW, "", false, toolResultBody, nil},
		{"bound_new_user_turn", sidIdle, "", false, userTurnBody, nil},
		{"auto_mode_classifier", sidIdle, "", false, autoClassifierBody, map[string]string{"X-Claude-Code-Request-Class": "auxiliary"}},
		{"compaction", sidIdle, "", false, compactionBody, nil},
		{"suggestion_mode", sidIdle, "", false, suggestionBody, nil},
		{"btw_side_query", sidIdle, "", false, btwBody, map[string]string{"Anthropic-Beta": "claude-code-side-query-2026-09-29"}},
		{"brand_new_child_subagent", sidIdle, "", false, userTurnBody, map[string]string{"X-Claude-Code-Agent-Id": "sub-new-1"}},
		{"continuation_child_subagent", sidIdle, "", false, subagentContBody, map[string]string{"X-Claude-Code-Agent-Id": "sub-cont-1"}},
		{"messages_subpath", sidIdle, "/batches", false, userTurnBody, nil},
		{"warmup_probe", sidIdle, "", false, userTurnBody, nil},
		{"count_tokens", sidIdle, "", true, countTokensBody, nil},
	}

	for _, tc := range matrix {
		t.Run("platform_95_"+tc.name, func(t *testing.T) {
			w, selectedID, reasons, ingressCalls := runReq(tc.sid, tc.subpath, tc.countOnly, "claude-sonnet-5-5", tc.body, tc.hdr, 95)
			require.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
			require.Zero(t, ingressCalls, "must dispatch zero requests to Node Ingress")
			require.Equal(t, accA.ID, selectedID, "must attribute account_id on local 429 rejection")
			require.Equal(t, []string{"account_scheduling_threshold"}, reasons)
			raSec, convErr := strconv.Atoi(w.Header().Get("Retry-After"))
			require.NoError(t, convErr)
			require.Greater(t, raSec, 0)
			require.JSONEq(t, `{"type":"error","error":{"type":"rate_limit_error","message":"`+ClientRateLimitMessage+`"}}`, w.Body.String())
		})
	}

	// Verify rejected status window with omitted numeric utilization triggers 429 on active tool_result too.
	setQuotaWindows(&accA, makeStatusQuotaWindow("seven_day", "", "rejected", nil, baseNow, resetAt))
	ledger.PutAccount(accA)
	wRej, selRej, reasonsRej, ingressRej := runReq(sidTW, "", false, "claude-sonnet-5-5", toolResultBody, nil, 95)
	require.Equal(t, http.StatusTooManyRequests, wRej.Code)
	require.Zero(t, ingressRej)
	require.Equal(t, accA.ID, selRej)
	require.Equal(t, []string{"account_scheduling_threshold"}, reasonsRej)

	// Verify model_weekly family window triggers 429 on matching model's active tool_result.
	setQuotaWindows(&accA,
		makeQuotaWindow("five_hour", "", 40.0, baseNow, resetAt),
		makeQuotaWindow("model_weekly", "sonnet", 95.0, baseNow, resetAt),
	)
	ledger.PutAccount(accA)
	wMW, selMW, reasonsMW, ingressMW := runReq(sidTW, "", false, "claude-sonnet-5-5", toolResultBody, nil, 95)
	require.Equal(t, http.StatusTooManyRequests, wMW.Code)
	require.Zero(t, ingressMW)
	require.Equal(t, accA.ID, selMW)
	require.Equal(t, []string{"account_scheduling_threshold"}, reasonsMW)

	// Verify zero TempUnschedulableUntil written and hold + binding remain intact.
	storedAcc, err := ledger.GetAccount(context.Background(), accA.ID)
	require.NoError(t, err)
	require.Nil(t, storedAcc.TempUnschedulableUntil)
	exists, prov, _, _, term, tw := ledger.InspectHoldView(accA.ID, sidTW)
	require.True(t, exists)
	require.False(t, prov)
	require.False(t, term)
	require.True(t, tw)

	// Advance past resets_at + jitter -> in-flight tool_result immediately succeeds and settles hold!
	jitter := StickyResetJitter(StickySeed(accA.ID, accA.Extra))
	setNow(resetAt.Add(jitter + time.Second))
	wRec := httptest.NewRecorder()
	hdr := makeQENT01Header("Content-Type", "application/json", "Anthropic-Version", "2023-06-01", ClaudeCodeSessionHeader, sidTW)
	handled, _, err := gw.HandleSegment(context.Background(), SegmentRequest{
		GroupID:  &gid,
		UserID:   userID,
		Path:     "/v1/messages",
		Model:    "claude-sonnet-5-5",
		Header:   hdr,
		Body:     []byte(toolResultBody),
		Response: wRec,
		Hooks: SegmentHooks{
			PlatformSchedulingThreshold: func(context.Context) int { return 95 },
			DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
				return sqdOKResponse("msg_rec_tw"), nil
			},
		},
	})
	require.True(t, handled)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, wRec.Code)
	existsAfter, _, _, _, _, _ := ledger.InspectHoldView(accA.ID, sidTW)
	require.False(t, existsAfter)
}

func TestSQDT01_BoundOrdering_Maintenance503Priority_TransientOverloadPenetration_EarlyAttribution(t *testing.T) {
	now := time.Date(2026, 12, 25, 11, 0, 0, 0, time.UTC)
	resetAt := now.Add(time.Hour)
	var gid int64 = 9952
	const userID int64 = 99520
	const (
		userTurnBody   = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hi"}]}`
		toolResultBody = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hi"},{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok"}]}]}`
	)

	t.Run("disabled_and_unadmitted_at_96pct_return_503_with_account_attribution", func(t *testing.T) {
		ledger := NewMemCellLedgerAdapter()
		ledger.SetNow(func() time.Time { return now })
		ledger.PutGroup(MemGroup{ID: gid, Name: "tg-maint", Platform: domain.PlatformAnthropic})

		accDisabled := newQENT01CellAccount(99521, "cell-disabled", "key-dis", gid)
		accDisabled.Schedulable = false
		accDisabled.Credentials["account_scheduling_threshold"] = 95
		setQuotaWindows(&accDisabled, makeQuotaWindow("five_hour", "", 96.0, now, resetAt))
		ledger.PutAccount(accDisabled)
		ledger.BindAccountGroups(accDisabled.ID, []int64{gid})
		_, err := ledger.AdmitCell(context.Background(), accDisabled.ID)
		require.NoError(t, err)
		ledger.SeedSessionBinding(gid, userID, "sess-dis", accDisabled.ID)

		accUnadmitted := newQENT01CellAccount(99522, "cell-unadm", "key-unadm", gid)
		accUnadmitted.Credentials["account_scheduling_threshold"] = 95
		setQuotaWindows(&accUnadmitted, makeQuotaWindow("five_hour", "", 96.0, now, resetAt))
		ledger.PutAccount(accUnadmitted)
		ledger.BindAccountGroups(accUnadmitted.ID, []int64{gid})
		// Intentionally NOT admitted!
		ledger.SeedSessionBinding(gid, userID, "sess-unadm", accUnadmitted.ID)

		gw := NewGateway(&config.Config{}, ledger, nil)
		for _, tc := range []struct {
			name string
			sid  string
			want int64
		}{
			{"disabled", "sess-dis", accDisabled.ID},
			{"unadmitted", "sess-unadm", accUnadmitted.ID},
		} {
			t.Run(tc.name, func(t *testing.T) {
				w := httptest.NewRecorder()
				var selectedID int64
				var limited []string
				hdr := makeQENT01Header("Content-Type", "application/json", "Anthropic-Version", "2023-06-01", ClaudeCodeSessionHeader, tc.sid)
				handled, _, _ := gw.HandleSegment(context.Background(), SegmentRequest{
					GroupID:  &gid,
					UserID:   userID,
					Path:     "/v1/messages",
					Model:    "claude-sonnet-5-5",
					Header:   hdr,
					Body:     []byte(userTurnBody),
					Response: w,
					Hooks: SegmentHooks{
						OnAccountSelected:       func(acc *CellAccount) { selectedID = acc.ID },
						OnClientBusinessLimited: func(reason string) { limited = append(limited, reason) },
					},
				})
				require.True(t, handled)
				require.Equal(t, http.StatusServiceUnavailable, w.Code, "maintenance/unadmitted must return 503 even at 96%%")
				require.Equal(t, tc.want, selectedID, "early account attribution must still fire on 503")
				require.Empty(t, limited)
			})
		}
	})

	t.Run("transient_529_overloaded_without_threshold_allows_inflight_tool_result_penetration", func(t *testing.T) {
		ledger := NewMemCellLedgerAdapter()
		ledger.SetNow(func() time.Time { return now })
		ledger.PutGroup(MemGroup{ID: gid, Name: "tg-overloaded", Platform: domain.PlatformAnthropic})

		acc := newQENT01CellAccount(99523, "cell-ov", "key-ov", gid)
		acc.Credentials["account_scheduling_threshold"] = 95
		ovUntil := now.Add(2 * time.Minute)
		acc.OverloadUntil = &ovUntil
		setQuotaWindows(&acc, makeQuotaWindow("five_hour", "", 50.0, now, resetAt))
		ledger.PutAccount(acc)
		ledger.BindAccountGroups(acc.ID, []int64{gid})
		_, err := ledger.AdmitCell(context.Background(), acc.ID)
		require.NoError(t, err)
		ledger.SeedActiveParentHold(gid, userID, "sess-ov-tw", acc.ID, true)
		ledger.SeedSessionBinding(gid, userID, "sess-ov-idle", acc.ID)

		gw := NewGateway(&config.Config{}, ledger, nil)

		// Idle bound turn gets 529 with early account attribution and no threshold business-limit tag.
		wIdle := httptest.NewRecorder()
		var selIdle int64
		var limIdle []string
		hdrIdle := makeQENT01Header("Content-Type", "application/json", "Anthropic-Version", "2023-06-01", ClaudeCodeSessionHeader, "sess-ov-idle")
		_, _, _ = gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID:  &gid,
			UserID:   userID,
			Path:     "/v1/messages",
			Model:    "claude-sonnet-5-5",
			Header:   hdrIdle,
			Body:     []byte(userTurnBody),
			Response: wIdle,
			Hooks: SegmentHooks{
				OnAccountSelected:       func(a *CellAccount) { selIdle = a.ID },
				OnClientBusinessLimited: func(r string) { limIdle = append(limIdle, r) },
			},
		})
		require.Equal(t, 529, wIdle.Code)
		require.Equal(t, acc.ID, selIdle)
		require.Empty(t, limIdle)

		// Confirmed active tool_wait tool_result PENETRATES transient 529 overload when threshold not breached!
		wTW := httptest.NewRecorder()
		hdrTW := makeQENT01Header("Content-Type", "application/json", "Anthropic-Version", "2023-06-01", ClaudeCodeSessionHeader, "sess-ov-tw")
		_, _, err = gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID:  &gid,
			UserID:   userID,
			Path:     "/v1/messages",
			Model:    "claude-sonnet-5-5",
			Header:   hdrTW,
			Body:     []byte(toolResultBody),
			Response: wTW,
			Hooks: SegmentHooks{
				DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
					return sqdOKResponse("msg_ov_settled"), nil
				},
			},
		})
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, wTW.Code)
		exists, _, _, _, _, _ := ledger.InspectHoldView(acc.ID, "sess-ov-tw")
		require.False(t, exists)
	})
}

func TestSQDT01_FreshAllCandidatesCapped429Fallback_AndGuardrails(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	var gid int64 = 9953
	const userID int64 = 99530
	const (
		userTurnBody    = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"new chat"}]}`
		forkBody        = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"turn 1"},{"role":"assistant","content":[{"type":"text","text":"reply 1"}]},{"role":"user","content":"fork turn 2"}]}`
		suggestionBody  = `{"model":"claude-sonnet-5-5","max_tokens":64,"stream":false,"messages":[{"role":"user","content":"[SUGGESTION MODE: Suggest what the user might naturally type next into Claude Code.]"}]}`
		countTokensBody = `{"model":"claude-sonnet-5-5","messages":[{"role":"user","content":"count"}]}`
	)

	t.Run("all_threshold_capped_returns_429_for_fresh_fork_stateless_and_count_tokens_with_earliest_retry_after", func(t *testing.T) {
		ledger := NewMemCellLedgerAdapter()
		ledger.SetNow(func() time.Time { return now })
		ledger.PutGroup(MemGroup{ID: gid, Name: "tg-all-capped", Platform: domain.PlatformAnthropic})

		acc1 := newQENT01CellAccount(99531, "cell-1", "key-1", gid)
		acc1.Credentials["account_scheduling_threshold"] = 95
		setQuotaWindows(&acc1, makeQuotaWindow("five_hour", "", 96.0, now, now.Add(200*time.Second)))

		acc2 := newQENT01CellAccount(99532, "cell-2", "key-2", gid)
		acc2.Credentials["account_scheduling_threshold"] = 95
		setQuotaWindows(&acc2, makeQuotaWindow("five_hour", "", 97.0, now, now.Add(75*time.Second)))

		for _, a := range []CellAccount{acc1, acc2} {
			ledger.PutAccount(a)
			ledger.BindAccountGroups(a.ID, []int64{gid})
			_, err := ledger.AdmitCell(context.Background(), a.ID)
			require.NoError(t, err)
		}
		gw := NewGateway(&config.Config{}, ledger, nil)

		cases := []struct {
			name      string
			sid       string
			countOnly bool
			body      string
		}{
			{"fresh_session", "sess-new-1", false, userTurnBody},
			{"fresh_fork", "sess-fork-1", false, forkBody},
			{"stateless_side", "", false, suggestionBody},
			{"unbound_count_tokens", "sess-ct-1", true, countTokensBody},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				w := httptest.NewRecorder()
				hdr := makeQENT01Header("Content-Type", "application/json", "Anthropic-Version", "2023-06-01")
				if tc.sid != "" {
					hdr.Set(ClaudeCodeSessionHeader, tc.sid)
				}
				var selectedID int64
				var reasons []string
				path := "/v1/messages"
				if tc.countOnly {
					path = "/v1/messages/count_tokens"
				}
				handled, _, _ := gw.HandleSegment(context.Background(), SegmentRequest{
					GroupID:   &gid,
					UserID:    userID,
					Path:      path,
					CountOnly: tc.countOnly,
					Model:     "claude-sonnet-5-5",
					Header:    hdr,
					Body:      []byte(tc.body),
					Response:  w,
					Hooks: SegmentHooks{
						OnAccountSelected:       func(a *CellAccount) { selectedID = a.ID },
						OnClientBusinessLimited: func(r string) { reasons = append(reasons, r) },
					},
				})
				require.True(t, handled)
				require.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
				require.Equal(t, "75", w.Header().Get("Retry-After"), "must use earliest positive recovery deadline")
				require.Equal(t, acc1.ID, selectedID, "must attribute first verified capped candidate")
				require.Equal(t, []string{"account_scheduling_threshold"}, reasons)
			})
		}
	})

	t.Run("sql_prefiltered_rate_limit_and_overload_fallback_via_fleet_snapshot", func(t *testing.T) {
		ledger := NewMemCellLedgerAdapter()
		ledger.SetNow(func() time.Time { return now })
		ledger.PutGroup(MemGroup{ID: gid, Name: "tg-sql-filter", Platform: domain.PlatformAnthropic})

		accRL := newQENT01CellAccount(99533, "cell-rl", "key-rl", gid)
		rlUntil := now.Add(90 * time.Second)
		accRL.RateLimitResetAt = &rlUntil
		ledger.PutAccount(accRL)
		ledger.BindAccountGroups(accRL.ID, []int64{gid})
		_, err := ledger.AdmitCell(context.Background(), accRL.ID)
		require.NoError(t, err)

		gw := NewGateway(&config.Config{}, ledger, nil)

		// Simulate SQL ListSchedulableAccounts pre-filtering out RateLimitResetAt > now (empty slice, ok=true).
		wRL := httptest.NewRecorder()
		var selRL int64
		var reasonsRL []string
		hdr := makeQENT01Header("Content-Type", "application/json", "Anthropic-Version", "2023-06-01", ClaudeCodeSessionHeader, "sess-sql-rl")
		_, _, _ = gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID:  &gid,
			UserID:   userID,
			Path:     "/v1/messages",
			Model:    "claude-sonnet-5-5",
			Header:   hdr,
			Body:     []byte(userTurnBody),
			Response: wRL,
			Hooks: SegmentHooks{
				ListCandidateAccounts:   func(context.Context, int64, string) ([]CellAccount, bool, error) { return []CellAccount{}, true, nil },
				OnAccountSelected:       func(a *CellAccount) { selRL = a.ID },
				OnClientBusinessLimited: func(r string) { reasonsRL = append(reasonsRL, r) },
			},
		})
		require.Equal(t, http.StatusTooManyRequests, wRL.Code, wRL.Body.String())
		require.Equal(t, "90", wRL.Header().Get("Retry-After"))
		require.Equal(t, accRL.ID, selRL)
		require.Empty(t, reasonsRL, "upstream rate_limit_reset_at without threshold breach must not set account_scheduling_threshold")

		// Solely overloaded -> 529.
		accRL.RateLimitResetAt = nil
		ovUntil := now.Add(45 * time.Second)
		accRL.OverloadUntil = &ovUntil
		ledger.PutAccount(accRL)

		wOV := httptest.NewRecorder()
		var selOV int64
		hdrOV := makeQENT01Header("Content-Type", "application/json", "Anthropic-Version", "2023-06-01", ClaudeCodeSessionHeader, "sess-sql-ov")
		_, _, _ = gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID:  &gid,
			UserID:   userID,
			Path:     "/v1/messages",
			Model:    "claude-sonnet-5-5",
			Header:   hdrOV,
			Body:     []byte(userTurnBody),
			Response: wOV,
			Hooks: SegmentHooks{
				ListCandidateAccounts: func(context.Context, int64, string) ([]CellAccount, bool, error) { return []CellAccount{}, true, nil },
				OnAccountSelected:     func(a *CellAccount) { selOV = a.ID },
			},
		})
		require.Equal(t, 529, wOV.Code, wOV.Body.String())
		require.Equal(t, "45", wOV.Header().Get("Retry-After"))
		require.Equal(t, accRL.ID, selOV)
	})

	t.Run("guardrails_pure_sticky_88_main_only_fork_and_prior_failover_keep_expected_status", func(t *testing.T) {
		// 1. Pure 88% Sticky-only (below 95%, no cooldown) -> fresh session MUST stay 503.
		ledger := NewMemCellLedgerAdapter()
		ledger.SetNow(func() time.Time { return now })
		ledger.PutGroup(MemGroup{ID: gid, Name: "tg-guard", Platform: domain.PlatformAnthropic})
		acc := newQENT01CellAccount(99534, "cell-sticky88", "key-s88", gid)
		acc.Credentials["account_scheduling_threshold"] = 95
		setQuotaWindows(&acc, makeQuotaWindow("five_hour", "", 88.0, now, now.Add(time.Hour)))
		ledger.PutAccount(acc)
		ledger.BindAccountGroups(acc.ID, []int64{gid})
		_, err := ledger.AdmitCell(context.Background(), acc.ID)
		require.NoError(t, err)

		gw := NewGateway(&config.Config{}, ledger, nil)
		w88 := httptest.NewRecorder()
		hdr := makeQENT01Header("Content-Type", "application/json", "Anthropic-Version", "2023-06-01", ClaudeCodeSessionHeader, "sess-s88")
		_, _, _ = gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID: &gid, UserID: userID, Path: "/v1/messages", Model: "claude-sonnet-5-5",
			Header: hdr, Body: []byte(userTurnBody), Response: w88,
		})
		require.Equal(t, http.StatusServiceUnavailable, w88.Code, "pure 88%% sticky-only without threshold/cooldown must return 503")

		// 2. main_only Cell at 96% receiving /fork -> MUST stay 503 (HistoryForkSeed check preserved).
		acc.Extra["main_only"] = true
		setQuotaWindows(&acc, makeQuotaWindow("five_hour", "", 96.0, now, now.Add(time.Hour)))
		ledger.PutAccount(acc)
		wFork := httptest.NewRecorder()
		hdrFork := makeQENT01Header("Content-Type", "application/json", "Anthropic-Version", "2023-06-01", ClaudeCodeSessionHeader, "sess-fork-mainonly")
		_, _, _ = gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID: &gid, UserID: userID, Path: "/v1/messages", Model: "claude-sonnet-5-5",
			Header: hdrFork, Body: []byte(forkBody), Response: wFork,
		})
		require.Equal(t, http.StatusServiceUnavailable, wFork.Code, "main_only Cell at 96%% must still return 503 for /fork")

		// 3. Prior post-send failover (len(excluded) > 0) preserves lastFailover response (529), NOT overwritten by 429 from capped sibling!
		ledger2 := NewMemCellLedgerAdapter()
		ledger2.SetNow(func() time.Time { return now })
		ledger2.PutGroup(MemGroup{ID: gid, Name: "tg-failover", Platform: domain.PlatformAnthropic})
		accFail := newQENT01CellAccount(99535, "cell-fail", "key-fail", gid)
		accFail.Priority = 1
		setQuotaWindows(&accFail, makeQuotaWindow("five_hour", "", 20.0, now, now.Add(time.Hour)))
		accCapped := newQENT01CellAccount(99536, "cell-cap", "key-cap", gid)
		accCapped.Priority = 2
		accCapped.Credentials["account_scheduling_threshold"] = 95
		setQuotaWindows(&accCapped, makeQuotaWindow("five_hour", "", 96.0, now, now.Add(time.Hour)))
		for _, a := range []CellAccount{accFail, accCapped} {
			ledger2.PutAccount(a)
			ledger2.BindAccountGroups(a.ID, []int64{gid})
			_, err := ledger2.AdmitCell(context.Background(), a.ID)
			require.NoError(t, err)
		}
		gw2 := NewGateway(&config.Config{}, ledger2, nil)
		wFO := httptest.NewRecorder()
		var lastSelected int64
		hdrFO := makeQENT01Header("Content-Type", "application/json", "Anthropic-Version", "2023-06-01", ClaudeCodeSessionHeader, "sess-fo-1")
		_, _, _ = gw2.HandleSegment(context.Background(), SegmentRequest{
			GroupID: &gid, UserID: userID, Path: "/v1/messages", Model: "claude-sonnet-5-5",
			Header: hdrFO, Body: []byte(userTurnBody), Response: wFO, MaxAccountSwitches: 2,
			Hooks: SegmentHooks{
				OnAccountSelected: func(a *CellAccount) { lastSelected = a.ID },
				DoIngress: func(_ context.Context, a *CellAccount, _ *http.Request) (*http.Response, error) {
					require.Equal(t, accFail.ID, a.ID)
					return &http.Response{
						StatusCode: 529,
						Header:     makeQENT01Header("Content-Type", "application/json", SegmentOutcomeHeader, "refused_before_start"),
						Body:       io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"overloaded_error","message":"overloaded"}}`)),
					}, nil
				},
			},
		})
		require.Equal(t, 529, wFO.Code, "prior failover must preserve 529 lastFailover instead of overwriting with sibling 429")
		require.Equal(t, accFail.ID, lastSelected, "prior failover must preserve original account attribution")
	})

	t.Run("sql_prefiltered_rate_limited_model_mapped_to_retired_returns_not_429", func(t *testing.T) {
		ledger := NewMemCellLedgerAdapter()
		ledger.SetNow(func() time.Time { return now })
		ledger.PutGroup(MemGroup{ID: gid, Name: "tg-retired-map", Platform: domain.PlatformAnthropic})

		accRet := newQENT01CellAccount(99537, "cell-ret", "key-ret", gid)
		rlUntil := now.Add(90 * time.Second)
		accRet.RateLimitResetAt = &rlUntil
		accRet.Credentials["model_mapping"] = map[string]any{
			"claude-sonnet-5-5": "claude-sonnet-4-6",
		}
		ledger.PutAccount(accRet)
		ledger.BindAccountGroups(accRet.ID, []int64{gid})
		_, err := ledger.AdmitCell(context.Background(), accRet.ID)
		require.NoError(t, err)

		gw := NewGateway(&config.Config{}, ledger, nil)
		w := httptest.NewRecorder()
		var selectedID int64
		hdr := makeQENT01Header("Content-Type", "application/json", "Anthropic-Version", "2023-06-01", ClaudeCodeSessionHeader, "sess-retired-rl")
		handled, _, _ := gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID:  &gid,
			UserID:   userID,
			Path:     "/v1/messages",
			Model:    "claude-sonnet-5-5",
			Header:   hdr,
			Body:     []byte(userTurnBody),
			Response: w,
			Hooks: SegmentHooks{
				ListCandidateAccounts: func(context.Context, int64, string) ([]CellAccount, bool, error) { return []CellAccount{}, true, nil },
				OnAccountSelected:     func(a *CellAccount) { selectedID = a.ID },
			},
		})
		require.True(t, handled)
		require.NotEqual(t, http.StatusTooManyRequests, w.Code, "SQL-prefiltered Cell mapping to retired model must not return 429")
		require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
		require.Zero(t, selectedID)
	})

	t.Run("upstream_health_missing_or_unparsable_until_emits_positive_retry_after", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			health     map[string]any
			wantStatus int
		}{
			{
				name:       "rate_limited_missing_until",
				health:     map[string]any{"state": "rate_limited"},
				wantStatus: http.StatusTooManyRequests,
			},
			{
				name:       "rate_limited_unparsable_until",
				health:     map[string]any{"state": "rate_limited", "until": "not-a-timestamp"},
				wantStatus: http.StatusTooManyRequests,
			},
			{
				name:       "overloaded_missing_until",
				health:     map[string]any{"state": "overloaded"},
				wantStatus: 529,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ledger := NewMemCellLedgerAdapter()
				ledger.SetNow(func() time.Time { return now })
				ledger.PutGroup(MemGroup{ID: gid, Name: "tg-missing-until", Platform: domain.PlatformAnthropic})

				acc := newQENT01CellAccount(99538, "cell-no-until", "key-no-until", gid)
				acc.Extra["upstream_health"] = tc.health
				ledger.PutAccount(acc)
				ledger.BindAccountGroups(acc.ID, []int64{gid})
				_, err := ledger.AdmitCell(context.Background(), acc.ID)
				require.NoError(t, err)

				gw := NewGateway(&config.Config{}, ledger, nil)
				w := httptest.NewRecorder()
				var selectedID int64
				hdr := makeQENT01Header("Content-Type", "application/json", "Anthropic-Version", "2023-06-01", ClaudeCodeSessionHeader, "sess-"+tc.name)
				handled, _, _ := gw.HandleSegment(context.Background(), SegmentRequest{
					GroupID:  &gid,
					UserID:   userID,
					Path:     "/v1/messages",
					Model:    "claude-sonnet-5-5",
					Header:   hdr,
					Body:     []byte(userTurnBody),
					Response: w,
					Hooks: SegmentHooks{
						OnAccountSelected: func(a *CellAccount) { selectedID = a.ID },
					},
				})
				require.True(t, handled)
				require.Equal(t, tc.wantStatus, w.Code, w.Body.String())
				require.Equal(t, acc.ID, selectedID)
				raSec, convErr := strconv.Atoi(w.Header().Get("Retry-After"))
				require.NoError(t, convErr, "Retry-After header must be present and positive, got %q", w.Header().Get("Retry-After"))
				require.Greater(t, raSec, 0)
			})
		}
	})
}

func TestSQDT01_StickyOnly85To94_BrandNewSubagentGate(t *testing.T) {
	now := time.Date(2026, 12, 25, 13, 0, 0, 0, time.UTC)
	resetAt := now.Add(120 * time.Second)
	var gid int64 = 9954
	const userID int64 = 99540

	const (
		userTurnBody       = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"run task"}]}`
		subagentContBody   = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"sub task"},{"role":"assistant","content":"working"},{"role":"user","content":"next step"}]}`
		subagentToolResult = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"sub task"},{"role":"assistant","content":[{"type":"tool_use","id":"toolu_s1","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_s1","content":"data"}]}]}`
		autoClassifierBody = `{"model":"claude-sonnet-5-5","max_tokens":16,"stream":false,"messages":[{"role":"user","content":"Classify tool safety."}]}`
		compactionBody     = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"messages":[{"role":"user","content":"Your task is to create a detailed summary of the conversation so far, paying close attention to the user's explicit requests and your previous actions."}]}`
		suggestionBody     = `{"model":"claude-sonnet-5-5","max_tokens":64,"stream":false,"messages":[{"role":"user","content":"[SUGGESTION MODE: Suggest what the user might naturally type next into Claude Code.]"}]}`
		btwBody            = `{"model":"claude-sonnet-5-5","max_tokens":64,"stream":false,"messages":[{"role":"user","content":"btw question"}]}`
		countTokensBody    = `{"model":"claude-sonnet-5-5","messages":[{"role":"user","content":"count"}]}`
	)

	ledger := NewMemCellLedgerAdapter()
	ledger.SetNow(func() time.Time { return now })
	ledger.PutGroup(MemGroup{ID: gid, Name: "tg-sticky-sub", Platform: domain.PlatformAnthropic})

	acc := newQENT01CellAccount(99541, "cell-sticky", "key-sticky", gid)
	acc.Credentials["account_scheduling_threshold"] = 95
	setQuotaWindows(&acc, makeQuotaWindow("five_hour", "", 88.0, now, resetAt))
	ledger.PutAccount(acc)
	ledger.BindAccountGroups(acc.ID, []int64{gid})
	_, err := ledger.AdmitCell(context.Background(), acc.ID)
	require.NoError(t, err)

	const sid = "sess-sticky-main"
	ledger.SeedSessionBinding(gid, userID, sid, acc.ID)

	gw := NewGateway(&config.Config{}, ledger, nil)

	// 1. Brand-new child subagent on 88% Sticky-only Cell -> locally rejected 429 + sticky_only_new_scope!
	t.Run("blocks_brand_new_child_subagent_at_88pct", func(t *testing.T) {
		w := httptest.NewRecorder()
		var selectedID int64
		var reasons []string
		var ingressCalls int
		hdr := makeQENT01Header(
			"Content-Type", "application/json",
			"Anthropic-Version", "2023-06-01",
			ClaudeCodeSessionHeader, sid,
			"X-Claude-Code-Agent-Id", "sub-new-88",
		)
		handled, _, _ := gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID:  &gid,
			UserID:   userID,
			Path:     "/v1/messages",
			Model:    "claude-sonnet-5-5",
			Header:   hdr,
			Body:     []byte(userTurnBody),
			Response: w,
			Hooks: SegmentHooks{
				OnAccountSelected:       func(a *CellAccount) { selectedID = a.ID },
				OnClientBusinessLimited: func(r string) { reasons = append(reasons, r) },
				DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
					ingressCalls++
					return sqdOKResponse("unexpected"), nil
				},
			},
		})
		require.True(t, handled)
		require.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
		require.Zero(t, ingressCalls)
		require.Equal(t, acc.ID, selectedID)
		require.Equal(t, []string{"sticky_only_new_scope"}, reasons)
		require.Equal(t, "120", w.Header().Get("Retry-After"))
		require.JSONEq(t, `{"type":"error","error":{"type":"rate_limit_error","message":"`+ClientRateLimitMessage+`"}}`, w.Body.String())
	})

	// 2. Also blocked when physical upstream_health.sticky_only == true even if quota_snapshot is below 85% (fresh physical veto).
	t.Run("blocks_brand_new_child_subagent_on_physical_upstream_health_sticky_only", func(t *testing.T) {
		accPhys := acc
		accPhys.Extra = cloneJSONMap(acc.Extra)
		accPhys.Extra["upstream_health"] = map[string]any{
			"state":       "available",
			"sticky_only": true,
			"updated_at":  now.Add(10 * time.Second).Format(time.RFC3339Nano),
		}
		setQuotaWindows(&accPhys, makeQuotaWindow("five_hour", "", 70.0, now, resetAt))
		ledger.PutAccount(accPhys)
		t.Cleanup(func() { ledger.PutAccount(acc) })

		w := httptest.NewRecorder()
		var reasons []string
		hdr := makeQENT01Header(
			"Content-Type", "application/json",
			"Anthropic-Version", "2023-06-01",
			ClaudeCodeSessionHeader, sid,
			"X-Claude-Code-Agent-Id", "sub-phys-veto",
		)
		_, _, _ = gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID:  &gid,
			UserID:   userID,
			Path:     "/v1/messages",
			Model:    "claude-sonnet-5-5",
			Header:   hdr,
			Body:     []byte(userTurnBody),
			Response: w,
			Hooks: SegmentHooks{
				OnClientBusinessLimited: func(r string) { reasons = append(reasons, r) },
				DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
					t.Fatal("must block on physical upstream_health.sticky_only veto")
					return nil, nil
				},
			},
		})
		require.Equal(t, http.StatusTooManyRequests, w.Code)
		require.Equal(t, []string{"sticky_only_new_scope"}, reasons)
		raSec, convErr := strconv.Atoi(w.Header().Get("Retry-After"))
		require.NoError(t, convErr)
		require.Greater(t, raSec, 0)
	})

	// 3. Allowed requests on the same 88% Sticky-only pinned Cell MUST ALL SUCCEED (200 OK).
	allowedCases := []struct {
		name      string
		subpath   string
		countOnly bool
		body      string
		hdr       map[string]string
	}{
		{"subagent_continuation", "", false, subagentContBody, map[string]string{"X-Claude-Code-Agent-Id": "sub-existing"}},
		{"subagent_tool_result", "", false, subagentToolResult, map[string]string{"X-Claude-Code-Agent-Id": "sub-existing"}},
		{"fork_branch_header", "", false, userTurnBody, map[string]string{"X-AGW-Branch": "branch-1"}},
		{"main_turn", "", false, userTurnBody, nil},
		{"auto_mode_classifier", "", false, autoClassifierBody, map[string]string{"X-Claude-Code-Request-Class": "auxiliary"}},
		{"compaction", "", false, compactionBody, nil},
		{"suggestion_mode", "", false, suggestionBody, nil},
		{"btw_side_query", "", false, btwBody, map[string]string{"Anthropic-Beta": "claude-code-side-query-2026-09-29"}},
		{"count_tokens_with_agent_id", "", true, countTokensBody, map[string]string{"X-Claude-Code-Agent-Id": "sub-new-ct"}},
		{"subpath_with_agent_id", "/batches", false, userTurnBody, map[string]string{"X-Claude-Code-Agent-Id": "sub-new-subpath"}},
	}

	for _, tc := range allowedCases {
		t.Run("allows_"+tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			hdr := makeQENT01Header(
				"Content-Type", "application/json",
				"Anthropic-Version", "2023-06-01",
				ClaudeCodeSessionHeader, sid,
			)
			for k, v := range tc.hdr {
				hdr.Set(k, v)
			}
			path := "/v1/messages"
			if tc.countOnly {
				path = "/v1/messages/count_tokens"
			} else if tc.subpath != "" {
				path = "/v1/messages" + tc.subpath
			}
			var reasons []string
			handled, _, err := gw.HandleSegment(context.Background(), SegmentRequest{
				GroupID:   &gid,
				UserID:    userID,
				Path:      path,
				Subpath:   tc.subpath,
				CountOnly: tc.countOnly,
				Model:     "claude-sonnet-5-5",
				Header:    hdr,
				Body:      []byte(tc.body),
				Response:  w,
				Hooks: SegmentHooks{
					OnClientBusinessLimited: func(r string) { reasons = append(reasons, r) },
					EstimateCountTokens: func(_ []byte) (int, error) {
						return 123, nil
					},
					DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
						return sqdOKResponse("msg_" + tc.name), nil
					},
				},
			})
			require.True(t, handled)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, w.Code, "expected 200 OK for %s, got %d: %s", tc.name, w.Code, w.Body.String())
			require.Empty(t, reasons)
		})
	}
}

func TestSQDT01_MemLedgerBeginLease_ZeroPenetrationOnToolResult(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 25, 14, 0, 0, 0, time.UTC)
	resetAt := now.Add(time.Hour)
	const gid int64 = 9955

	ledger := NewMemCellLedgerAdapter()
	ledger.SetNow(func() time.Time { return now })
	ledger.PutGroup(MemGroup{ID: gid, Name: "tg-mem-begin", Platform: domain.PlatformAnthropic})
	ledger.SetPlatformSchedulingThreshold(domain.PlatformAnthropic, 95)

	acc := newQENT01CellAccount(99551, "cell-mem", "key-mem", gid)
	setQuotaWindows(&acc, makeQuotaWindow("five_hour", "", 96.0, now, resetAt))
	ledger.PutAccount(acc)
	ledger.BindAccountGroups(acc.ID, []int64{gid})
	_, err := ledger.AdmitCell(ctx, acc.ID)
	require.NoError(t, err)

	const sid = "sess-mem-tw"
	ledger.SeedActiveParentHold(gid, 1, sid, acc.ID, true)
	target := acc.TargetDigest()

	// Bound tool_result on active tool_wait hold MUST return *CooldownError{State:"rate_limited", Until: resetAt}.
	err = ledger.SelectAndLease(ctx, LeaseRequest{
		Post:  CellPost{Key: SessionKey{Group: gid, User: 1, ID: sid}, Account: acc.ID, Target: target, Model: "claude-sonnet-5-5", ToolResult: true},
		Bound: true,
	}, func(_ context.Context, seg *ProvisionalSegment) (LeaseDisposition, error) {
		t.Fatal("beginLease must NOT admit tool_result when scheduling threshold is breached")
		return seg.AbortBeforeSend(), nil
	})
	var cdErr *CooldownError
	require.ErrorAs(t, err, &cdErr)
	require.Equal(t, "rate_limited", cdErr.State)
	require.Equal(t, resetAt, cdErr.Until)

	// Fresh (!bound) race MUST still return ErrCellUnavailable (NOT *CooldownError).
	freshErr := ledger.SelectAndLease(ctx, LeaseRequest{
		Post:  CellPost{Key: SessionKey{Group: gid, User: 1, ID: "sess-mem-fresh"}, Account: acc.ID, Target: target, Model: "claude-sonnet-5-5"},
		Bound: false,
	}, func(_ context.Context, seg *ProvisionalSegment) (LeaseDisposition, error) {
		return seg.AbortBeforeSend(), nil
	})
	require.ErrorIs(t, freshErr, ErrCellUnavailable)
	var freshCD *CooldownError
	require.False(t, errors.As(freshErr, &freshCD))

	// CellAccount.Admits with PenetratesHardCooldown=true MUST return false when scheduling threshold is breached!
	require.False(t, acc.Admits(CellPost{
		Model:                       "claude-sonnet-5-5",
		ToolResult:                  true,
		PenetratesHardCooldown:      true,
		PlatformSchedulingThreshold: 95,
	}, now, false))
}
