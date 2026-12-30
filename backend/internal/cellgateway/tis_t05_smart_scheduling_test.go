//go:build unit

package cellgateway

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/domain"
	"github.com/stretchr/testify/require"
)

type tisT05TrackingLedger struct {
	*MemCellLedgerAdapter
	mu              sync.Mutex
	leaseAttemptsBy map[int64]int
}

func newTIST05TrackingLedger(getNow func() time.Time) *tisT05TrackingLedger {
	base := NewMemCellLedgerAdapter()
	if getNow != nil {
		base.SetNow(getNow)
	}
	return &tisT05TrackingLedger{
		MemCellLedgerAdapter: base,
		leaseAttemptsBy:      make(map[int64]int),
	}
}

func (l *tisT05TrackingLedger) SelectAndLease(
	ctx context.Context,
	req LeaseRequest,
	fn func(ctx context.Context, seg *ProvisionalSegment) (LeaseDisposition, error),
) error {
	l.mu.Lock()
	l.leaseAttemptsBy[req.Post.Account]++
	l.mu.Unlock()
	return l.MemCellLedgerAdapter.SelectAndLease(ctx, req, fn)
}

func (l *tisT05TrackingLedger) LeaseAttempts(accountID int64) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.leaseAttemptsBy[accountID]
}

func (l *tisT05TrackingLedger) ResetLeaseAttempts() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.leaseAttemptsBy = make(map[int64]int)
}

func makeTIST05LoginCell(
	id int64,
	cellID string,
	gid int64,
	priority int,
	tier string,
	maxMain int,
	windows ...map[string]any,
) CellAccount {
	acc := newQENT01CellAccount(id, cellID, "key-"+cellID, gid)
	acc.Priority = priority
	acc.Concurrency = maxMain
	acc.Extra["auth_mode"] = "login"
	acc.Extra["max_scopes"] = max(maxMain, 4)
	acc.Extra["max_main_sessions"] = maxMain
	if tier != "" {
		acc.Extra["subscription_tier"] = tier
	}
	if len(windows) > 0 {
		setQuotaWindows(&acc, windows...)
	}
	return acc
}

func tisT05OKResponse(msgID, model string, toolUse bool) *http.Response {
	if model == "" {
		model = "claude-sonnet-5-5"
	}
	var body string
	hdr := makeQENT01Header(
		"Content-Type", "application/json",
		SegmentOutcomeHeader, "accepted",
		"X-AGW-Internal-Leak", "must-strip",
	)
	if toolUse {
		hdr.Set(TurnTerminalHeader, "false")
		body = fmt.Sprintf(`{"id":"%s","type":"message","role":"assistant","model":"%s","content":[{"type":"tool_use","id":"toolu_1","name":"Read","input":{"path":"a.go"}}],"stop_reason":"tool_use","usage":{"input_tokens":10,"output_tokens":5}}`, msgID, model)
	} else {
		hdr.Set(TurnTerminalHeader, "true")
		body = fmt.Sprintf(`{"id":"%s","type":"message","role":"assistant","model":"%s","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":10,"output_tokens":5}}`, msgID, model)
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     hdr,
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

func sendTIST05Segment(
	t *testing.T,
	gw *Gateway,
	gid int64,
	userID int64,
	sessionID string,
	model string,
	body string,
	extraHdr map[string]string,
	hooks SegmentHooks,
) (*httptest.ResponseRecorder, int64) {
	t.Helper()
	if model == "" {
		model = "claude-sonnet-5-5"
	}
	if body == "" {
		body = fmt.Sprintf(`{"model":"%s","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hello"}]}`, model)
	}
	w := httptest.NewRecorder()
	hdr := makeQENT01Header(
		"Content-Type", "application/json",
		"Anthropic-Version", "2023-06-01",
		ClaudeCodeSessionHeader, sessionID,
	)
	for k, v := range extraHdr {
		hdr.Set(k, v)
	}
	var selectedID int64
	origSelected := hooks.OnAccountSelected
	hooks.OnAccountSelected = func(acc *CellAccount) {
		if acc != nil {
			selectedID = acc.ID
		}
		if origSelected != nil {
			origSelected(acc)
		}
	}
	if hooks.DoIngress == nil {
		hooks.DoIngress = func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
			return tisT05OKResponse("msg-"+sessionID, model, false), nil
		}
	}
	handled, _, _ := gw.HandleSegment(context.Background(), SegmentRequest{
		GroupID:  &gid,
		UserID:   userID,
		Path:     "/v1/messages",
		Model:    model,
		Header:   hdr,
		Body:     []byte(body),
		Response: w,
		Hooks:    hooks,
	})
	require.True(t, handled)
	return w, selectedID
}

// Scenario 1: Mixed-tier heavy/light split within same Priority.
func TestTIST05_S1_MixedTierHeavyLightSplit(t *testing.T) {
	now := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	reset5h := now.Add(3 * time.Hour)
	var gid int64 = 5001

	ledger := newTIST05TrackingLedger(func() time.Time { return now })
	ledger.PutGroup(MemGroup{ID: gid, Name: "tg-tis05-mixed", Platform: domain.PlatformAnthropic})

	pro := makeTIST05LoginCell(101, "pro-1", gid, 1, SubscriptionTierPro, 2,
		makeQuotaWindow("five_hour", "", 10.0, now, reset5h))
	max5 := makeTIST05LoginCell(102, "max5-1", gid, 1, SubscriptionTierMax5x, 3,
		makeQuotaWindow("five_hour", "", 15.0, now, reset5h))
	max20 := makeTIST05LoginCell(103, "max20-1", gid, 1, SubscriptionTierMax20x, 4,
		makeQuotaWindow("five_hour", "", 20.0, now, reset5h))

	for _, acc := range []CellAccount{pro, max5, max20} {
		ledger.PutAccount(acc)
		ledger.BindAccountGroups(acc.ID, []int64{gid})
		_, err := ledger.AdmitCell(context.Background(), acc.ID)
		require.NoError(t, err)
	}

	gw := NewGateway(&config.Config{}, ledger, nil)

	// Heavy user must pick Max 20x despite 20% > 10% (Pro) and 20% > 15% (Max 5x).
	wHeavy, pickedHeavy := sendTIST05Segment(t, gw, gid, 7001, "sess-heavy-1", "", "", nil, SegmentHooks{
		ResolveUserIntensity: func(_ context.Context, _ int64) string { return "heavy" },
	})
	require.Equal(t, http.StatusOK, wHeavy.Code)
	require.Equal(t, int64(103), pickedHeavy, "heavy user must select Max 20x (103) over Max 5x (102) and Pro (101)")

	// Light user must pick Pro (101).
	wLight, pickedLight := sendTIST05Segment(t, gw, gid, 7002, "sess-light-1", "", "", nil, SegmentHooks{
		ResolveUserIntensity: func(_ context.Context, _ int64) string { return "light" },
	})
	require.Equal(t, http.StatusOK, wLight.Code)
	require.Equal(t, int64(101), pickedLight, "light user must select Pro (101)")
}

// Scenario 2: Pure-Pro heavy anti-burnout yield vs light warm affinity & >6h expiry.
func TestTIST05_S2_PureProHeavyYieldVsLightWarmAffinityAnd6hExpiry(t *testing.T) {
	baseNow := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	var clockMu sync.Mutex
	curNow := baseNow
	getNow := func() time.Time { clockMu.Lock(); defer clockMu.Unlock(); return curNow }
	setNow := func(ts time.Time) { clockMu.Lock(); curNow = ts; clockMu.Unlock() }

	var gid int64 = 5002
	reset5h := baseNow.Add(4 * time.Hour)

	t.Run("heavy_user_yields_on_tool_wait_and_on_30pct_util", func(t *testing.T) {
		setNow(baseNow)
		ledger := newTIST05TrackingLedger(getNow)
		ledger.PutGroup(MemGroup{ID: gid, Name: "tg-tis05-pro-heavy", Platform: domain.PlatformAnthropic})
		for i := int64(1); i <= 5; i++ {
			acc := makeTIST05LoginCell(200+i, fmt.Sprintf("pro-%d", i), gid, 1, SubscriptionTierPro, 2,
				makeQuotaWindow("five_hour", "", 0.0, baseNow, reset5h))
			ledger.PutAccount(acc)
			ledger.BindAccountGroups(acc.ID, []int64{gid})
			_, err := ledger.AdmitCell(context.Background(), acc.ID)
			require.NoError(t, err)
		}
		gw := NewGateway(&config.Config{}, ledger, nil)

		// First session lands on some Pro-X and enters tool_wait (ActiveHolds=1).
		w1, firstPro := sendTIST05Segment(t, gw, gid, 7101, "sess-h-1", "", "", nil, SegmentHooks{
			ResolveUserIntensity: func(_ context.Context, _ int64) string { return "heavy" },
			DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
				return tisT05OKResponse("msg-h1", "claude-sonnet-5-5", true), nil
			},
		})
		require.Equal(t, http.StatusOK, w1.Code)
		require.NotZero(t, firstPro)

		// Second new session immediately while firstPro has ActiveHolds=1 -> MUST yield to an idle sibling Pro!
		w2, secondPro := sendTIST05Segment(t, gw, gid, 7101, "sess-h-2", "", "", nil, SegmentHooks{
			ResolveUserIntensity: func(_ context.Context, _ int64) string { return "heavy" },
		})
		require.Equal(t, http.StatusOK, w2.Code)
		require.NotEqual(t, firstPro, secondPro, "heavy user must yield off Pro with active tool_wait hold to idle sibling")

		// Now test 5h=30% with ActiveHolds=0: seed heavy user affinity on 201 with 5h=30%, others 0%.
		ledger2 := newTIST05TrackingLedger(getNow)
		ledger2.PutGroup(MemGroup{ID: gid, Name: "tg-tis05-pro-heavy-30", Platform: domain.PlatformAnthropic})
		for i := int64(1); i <= 5; i++ {
			util := 0.0
			if i == 1 {
				util = 30.0
			}
			acc := makeTIST05LoginCell(200+i, fmt.Sprintf("pro-%d", i), gid, 1, SubscriptionTierPro, 2,
				makeQuotaWindow("five_hour", "", util, baseNow, reset5h))
			ledger2.PutAccount(acc)
			ledger2.BindAccountGroups(acc.ID, []int64{gid})
			_, err := ledger2.AdmitCell(context.Background(), acc.ID)
			require.NoError(t, err)
		}
		ledger2.SeedSessionBinding(gid, 7102, "sess-h30-prior", 201)
		gw2 := NewGateway(&config.Config{}, ledger2, nil)

		w3, picked := sendTIST05Segment(t, gw2, gid, 7102, "sess-h30-new", "", "", nil, SegmentHooks{
			ResolveUserIntensity: func(_ context.Context, _ int64) string { return "heavy" },
		})
		require.Equal(t, http.StatusOK, w3.Code)
		require.NotEqual(t, int64(201), picked, "heavy user must yield off Pro-1 at 30% (>=25%) to 0% idle sibling")
	})

	t.Run("light_user_honors_warm_affinity_at_40pct_within_6h_and_expires_after_7h", func(t *testing.T) {
		setNow(baseNow)
		ledger := newTIST05TrackingLedger(getNow)
		ledger.PutGroup(MemGroup{ID: gid, Name: "tg-tis05-pro-light", Platform: domain.PlatformAnthropic})
		futureReset := baseNow.Add(12 * time.Hour)
		for i := int64(1); i <= 5; i++ {
			util := 0.0
			if i == 1 {
				util = 40.0
			}
			acc := makeTIST05LoginCell(210+i, fmt.Sprintf("pro-l-%d", i), gid, 1, SubscriptionTierPro, 2,
				makeQuotaWindow("five_hour", "", util, baseNow, futureReset))
			ledger.PutAccount(acc)
			ledger.BindAccountGroups(acc.ID, []int64{gid})
			_, err := ledger.AdmitCell(context.Background(), acc.ID)
			require.NoError(t, err)
		}
		ledger.SeedSessionBinding(gid, 7103, "sess-l-prior", 211)
		gw := NewGateway(&config.Config{}, ledger, nil)

		// Within 6h (1h later): light user at 40% (< 70%) MUST keep warm affinity on Pro-1 (211).
		setNow(baseNow.Add(1 * time.Hour))
		wWarm, pickedWarm := sendTIST05Segment(t, gw, gid, 7103, "sess-l-warm", "", "", nil, SegmentHooks{
			ResolveUserIntensity: func(_ context.Context, _ int64) string { return "light" },
		})
		require.Equal(t, http.StatusOK, wWarm.Code)
		require.Equal(t, int64(211), pickedWarm, "light user within 6h at 40% must retain warm affinity on Pro-1 (211)")

		// Advance clock 7h past the last warm activity (baseNow + 8h > 6h since baseNow + 1h):
		// Warm affinity expires -> must choose a 0% sibling instead of 40% Pro-1 (211)!
		setNow(baseNow.Add(8 * time.Hour))
		// Refresh quota observation timestamp on 211 so its 40% reading is fresh at baseNow+8h.
		acc211, err := ledger.GetAccount(context.Background(), 211)
		require.NoError(t, err)
		setQuotaWindows(acc211, makeQuotaWindow("five_hour", "", 40.0, getNow(), baseNow.Add(12*time.Hour)))
		ledger.PutAccount(*acc211)

		wStale, pickedStale := sendTIST05Segment(t, gw, gid, 7103, "sess-l-stale", "", "", nil, SegmentHooks{
			ResolveUserIntensity: func(_ context.Context, _ int64) string { return "light" },
		})
		require.Equal(t, http.StatusOK, wStale.Code)
		require.NotEqual(t, int64(211), pickedStale, "after >6h inactivity warm affinity must expire and pick a 0% sibling")
	})
}

// Scenario 3: Dual window (7d + model_weekly + mapped model) and <75% vs >=75% weekly reset relief.
func TestTIST05_S3_DualWindowSevenDayModelWeeklyAndResetRelief(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	reset5h := now.Add(3 * time.Hour)
	reset7dFar := now.Add(150 * time.Hour)
	reset7dNear := now.Add(6 * time.Hour)
	var gid int64 = 5003

	t.Run("seven_day_82pct_loses_to_15pct_at_equal_5h", func(t *testing.T) {
		ledger := newTIST05TrackingLedger(func() time.Time { return now })
		ledger.PutGroup(MemGroup{ID: gid, Name: "tg-tis05-7d", Platform: domain.PlatformAnthropic})
		cellA := makeTIST05LoginCell(301, "cell-a", gid, 1, SubscriptionTierMax5x, 3,
			makeQuotaWindow("five_hour", "", 10.0, now, reset5h),
			makeQuotaWindow("seven_day", "", 82.0, now, reset7dFar),
		)
		cellB := makeTIST05LoginCell(302, "cell-b", gid, 1, SubscriptionTierMax5x, 3,
			makeQuotaWindow("five_hour", "", 10.0, now, reset5h),
			makeQuotaWindow("seven_day", "", 15.0, now, reset7dFar),
		)
		for _, acc := range []CellAccount{cellA, cellB} {
			ledger.PutAccount(acc)
			ledger.BindAccountGroups(acc.ID, []int64{gid})
			_, err := ledger.AdmitCell(context.Background(), acc.ID)
			require.NoError(t, err)
		}
		gw := NewGateway(&config.Config{}, ledger, nil)
		w, picked := sendTIST05Segment(t, gw, gid, 7201, "sess-7d", "claude-sonnet-5-5", "", nil, SegmentHooks{})
		require.Equal(t, http.StatusOK, w.Code)
		require.Equal(t, int64(302), picked, "Cell-B (7d=15%) must beat Cell-A (7d=82%) at equal 5h=10%")
	})

	t.Run("model_weekly_opus_82pct_and_mapped_model_family_avoided", func(t *testing.T) {
		ledger := newTIST05TrackingLedger(func() time.Time { return now })
		ledger.PutGroup(MemGroup{ID: gid, Name: "tg-tis05-mw", Platform: domain.PlatformAnthropic})
		cellA := makeTIST05LoginCell(303, "cell-a-mw", gid, 1, SubscriptionTierMax5x, 3,
			makeQuotaWindow("five_hour", "", 10.0, now, reset5h),
			makeQuotaWindow("seven_day", "", 15.0, now, reset7dFar),
			makeQuotaWindow("model_weekly", "opus", 82.0, now, reset7dFar),
		)
		cellB := makeTIST05LoginCell(304, "cell-b-mw", gid, 1, SubscriptionTierMax5x, 3,
			makeQuotaWindow("five_hour", "", 10.0, now, reset5h),
			makeQuotaWindow("seven_day", "", 15.0, now, reset7dFar),
			makeQuotaWindow("model_weekly", "opus", 15.0, now, reset7dFar),
		)
		for _, acc := range []CellAccount{cellA, cellB} {
			ledger.PutAccount(acc)
			ledger.BindAccountGroups(acc.ID, []int64{gid})
			_, err := ledger.AdmitCell(context.Background(), acc.ID)
			require.NoError(t, err)
		}
		gw := NewGateway(&config.Config{}, ledger, nil)
		w, picked := sendTIST05Segment(t, gw, gid, 7202, "sess-mw-opus", "claude-opus-5-6", "", nil, SegmentHooks{})
		require.Equal(t, http.StatusOK, w.Code)
		require.Equal(t, int64(304), picked, "Cell-B (opus model_weekly=15%) must beat Cell-A (opus model_weekly=82%)")
	})

	t.Run("weekly_reset_relief_prefers_6h_expiring_at_40pct_and_forbids_relief_at_78pct", func(t *testing.T) {
		ledger := newTIST05TrackingLedger(func() time.Time { return now })
		ledger.PutGroup(MemGroup{ID: gid, Name: "tg-tis05-relief", Platform: domain.PlatformAnthropic})
		// Cell-C: 5h=10%, 7d=40%, resets in 6h -> gets relief (~6.75%) -> 0.85*(33.25)=28.26 (bucket 5)
		cellC := makeTIST05LoginCell(305, "cell-c-near", gid, 1, SubscriptionTierPro, 2,
			makeQuotaWindow("five_hour", "", 10.0, now, reset5h),
			makeQuotaWindow("seven_day", "", 40.0, now, reset7dNear),
		)
		// Cell-D: 5h=10%, 7d=40%, resets in 150h -> tiny relief (~0.75%) -> 0.85*(39.25)=33.36 (bucket 6)
		cellD := makeTIST05LoginCell(306, "cell-d-far", gid, 1, SubscriptionTierPro, 2,
			makeQuotaWindow("five_hour", "", 10.0, now, reset5h),
			makeQuotaWindow("seven_day", "", 40.0, now, reset7dFar),
		)
		for _, acc := range []CellAccount{cellD, cellC} {
			ledger.PutAccount(acc)
			ledger.BindAccountGroups(acc.ID, []int64{gid})
			_, err := ledger.AdmitCell(context.Background(), acc.ID)
			require.NoError(t, err)
		}
		gw := NewGateway(&config.Config{}, ledger, nil)
		w, picked := sendTIST05Segment(t, gw, gid, 7203, "sess-relief-ok", "", "", nil, SegmentHooks{})
		require.Equal(t, http.StatusOK, w.Code)
		require.Equal(t, int64(305), picked, "Cell-C (7d=40%, resets in 6h) must win via weekly reset relief over Cell-D (150h)")

		// High weekly >= 75%: Cell-C2 has 7d=78% (resets in 6h -> relief MUST be 0, baseUtil=78.0),
		// Cell-D2 has 7d=70% (resets in 150h -> 0.85*70 = ~59.5). Cell-D2 MUST win!
		ledgerHigh := newTIST05TrackingLedger(func() time.Time { return now })
		ledgerHigh.PutGroup(MemGroup{ID: gid, Name: "tg-tis05-norelief", Platform: domain.PlatformAnthropic})
		cellC2 := makeTIST05LoginCell(307, "cell-c2-high", gid, 1, SubscriptionTierPro, 2,
			makeQuotaWindow("five_hour", "", 10.0, now, reset5h),
			makeQuotaWindow("seven_day", "", 78.0, now, reset7dNear),
		)
		cellD2 := makeTIST05LoginCell(308, "cell-d2-lower", gid, 1, SubscriptionTierPro, 2,
			makeQuotaWindow("five_hour", "", 10.0, now, reset5h),
			makeQuotaWindow("seven_day", "", 70.0, now, reset7dFar),
		)
		for _, acc := range []CellAccount{cellC2, cellD2} {
			ledgerHigh.PutAccount(acc)
			ledgerHigh.BindAccountGroups(acc.ID, []int64{gid})
			_, err := ledgerHigh.AdmitCell(context.Background(), acc.ID)
			require.NoError(t, err)
		}
		gwHigh := NewGateway(&config.Config{}, ledgerHigh, nil)
		wHigh, pickedHigh := sendTIST05Segment(t, gwHigh, gid, 7204, "sess-norelief", "", "", nil, SegmentHooks{})
		require.Equal(t, http.StatusOK, wHigh.Code)
		require.Equal(t, int64(308), pickedHigh, "Cell-C2 at 7d=78% (>=75%) must get relief=0 and lose to Cell-D2 at 7d=70%")
	})
}

// Scenario 4: 5-minute terminal_seen short-fence TotalHolds avoidance (zero Begin collisions on Cell-A).
func TestTIST05_S4_TerminalSeenShortFenceTotalHoldsAvoidance(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	reset5h := now.Add(3 * time.Hour)
	var gid int64 = 5004

	ledger := newTIST05TrackingLedger(func() time.Time { return now })
	ledger.PutGroup(MemGroup{ID: gid, Name: "tg-tis05-shortfence", Platform: domain.PlatformAnthropic})

	// Give Cell-A lower 5h utilization (0%) and warm affinity, while Cell-B is at 20%,
	// so WITHOUT TotalHolds physicallyFull detection, Cell-A would definitely be tried first!
	cellA := makeTIST05LoginCell(401, "cell-a-sf", gid, 1, SubscriptionTierPro, 2,
		makeQuotaWindow("five_hour", "", 0.0, now, reset5h))
	cellB := makeTIST05LoginCell(402, "cell-b-sf", gid, 1, SubscriptionTierPro, 2,
		makeQuotaWindow("five_hour", "", 20.0, now, reset5h))
	for _, acc := range []CellAccount{cellA, cellB} {
		ledger.PutAccount(acc)
		ledger.BindAccountGroups(acc.ID, []int64{gid})
		_, err := ledger.AdmitCell(context.Background(), acc.ID)
		require.NoError(t, err)
	}

	// Create 2 unexpired terminal_seen=true short fences on Cell-A via SelectAndLease -> MarkTerminalKeepPost.
	for i := 1; i <= 2; i++ {
		err := ledger.SelectAndLease(context.Background(), LeaseRequest{
			Post: CellPost{
				Key:     SessionKey{Group: gid, User: 7300 + int64(i), ID: fmt.Sprintf("sf-sess-%d", i)},
				Account: 401,
				Target:  cellA.TargetDigest(),
				Fence:   NewFenceUUID(),
				Model:   "claude-sonnet-5-5",
			},
			Bound: false,
		}, func(ctx context.Context, seg *ProvisionalSegment) (LeaseDisposition, error) {
			active, aErr := seg.MarkDispatched().Accept(ctx)
			require.NoError(t, aErr)
			return active.MarkDisconnectFenced(ctx)
		})
		require.NoError(t, err)
	}
	// Also give user 7399 warm affinity to Cell-A so it proves physicallyFull beats warmAffinity!
	ledger.SeedSessionBinding(gid, 7399, "sf-user-prior", 401)
	ledger.ResetLeaseAttempts()

	snap, err := ledger.SnapshotFleet(context.Background(), FleetSnapshotRequest{GroupID: gid, UserID: 7399})
	require.NoError(t, err)
	require.Equal(t, 0, snap.Activity[401].ActiveHolds, "terminal_seen holds must not count as ActiveHolds")
	require.Equal(t, 2, snap.Activity[401].TotalHolds, "terminal_seen short fences must count toward TotalHolds")
	require.Equal(t, 0, snap.Activity[402].TotalHolds)

	gw := NewGateway(&config.Config{}, ledger, nil)
	w, picked := sendTIST05Segment(t, gw, gid, 7399, "sess-sf-new", "", "", nil, SegmentHooks{
		ResolveUserIntensity: func(_ context.Context, _ int64) string { return "light" },
	})
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, int64(402), picked, "must select open Cell-B (402)")
	require.Zero(t, ledger.LeaseAttempts(401), "must NOT collide with physically full Cell-A (401) Begin lock")
	require.Equal(t, 1, ledger.LeaseAttempts(402), "must hit Cell-B (402) on the very first SelectAndLease attempt")
}

// Scenario 5: Tier-aware unoverridden default Sticky-only thresholds, explicit override precedence,
// env immunity, and SQD-01 new-subagent 429 sticky_only_new_scope parity.
func TestTIST05_S5_TierAwareDefaultStickyOnlyAndOverridePrecedence(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	reset5h := now.Add(2 * time.Hour)
	const subagentNewBody = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"subagent first turn"}]}`

	checkAdmission := func(t *testing.T, tier string, util float64, extraOverrides map[string]any, groupPolicy *StickyPolicy) (int, int64) {
		t.Helper()
		var gid int64 = 5005
		ledger := newTIST05TrackingLedger(func() time.Time { return now })
		ledger.PutGroup(MemGroup{ID: gid, Name: "tg-tis05-sticky", Platform: domain.PlatformAnthropic})
		acc := makeTIST05LoginCell(501, "cell-sticky", gid, 1, tier, 4,
			makeQuotaWindow("five_hour", "", util, now, reset5h))
		for k, v := range extraOverrides {
			acc.Extra[k] = v
		}
		ledger.PutAccount(acc)
		ledger.BindAccountGroups(acc.ID, []int64{gid})
		_, err := ledger.AdmitCell(context.Background(), acc.ID)
		require.NoError(t, err)

		gw := NewGateway(&config.Config{}, ledger, nil)
		w, picked := sendTIST05Segment(t, gw, gid, 7401, "sess-sticky-"+tier, "", "", nil, SegmentHooks{
			GroupStickyPolicy: func(context.Context, int64) *StickyPolicy { return groupPolicy },
		})
		return w.Code, picked
	}

	// Unoverridden defaults:
	// Pro: 86% rejected (default 85/75)
	code, _ := checkAdmission(t, SubscriptionTierPro, 86.0, nil, nil)
	require.Equal(t, http.StatusServiceUnavailable, code, "Pro at 86% must reject new session under default 85%")

	// Max 5x: 88% admitted, 91% rejected (default 90/82)
	code, picked := checkAdmission(t, SubscriptionTierMax5x, 88.0, nil, nil)
	require.Equal(t, http.StatusOK, code, "Max 5x at 88% must admit new session under default 90%")
	require.Equal(t, int64(501), picked)
	code, _ = checkAdmission(t, SubscriptionTierMax5x, 91.0, nil, nil)
	require.Equal(t, http.StatusServiceUnavailable, code, "Max 5x at 91% must reject new session under default 90%")

	// Max 20x: 91% admitted, 94% rejected (default 93/88)
	code, picked = checkAdmission(t, SubscriptionTierMax20x, 91.0, nil, nil)
	require.Equal(t, http.StatusOK, code, "Max 20x at 91% must admit new session under default 93%")
	require.Equal(t, int64(501), picked)
	code, _ = checkAdmission(t, SubscriptionTierMax20x, 94.0, nil, nil)
	require.Equal(t, http.StatusServiceUnavailable, code, "Max 20x at 94% must reject new session under default 93%")

	// Explicit group override 85/75 strictly overrides Max 20x default -> 86% rejected!
	code, _ = checkAdmission(t, SubscriptionTierMax20x, 86.0, nil, &StickyPolicy{EnterPercent: 85, ExitPercent: 75})
	require.Equal(t, http.StatusServiceUnavailable, code, "Group override 85/75 must reject Max 20x at 86%")

	// Explicit admin override 85/75 strictly overrides Max 20x default -> 86% rejected!
	code, _ = checkAdmission(t, SubscriptionTierMax20x, 86.0, map[string]any{
		StickyOverrideSourceExtraKey: StickyOverrideSourceAdmin,
		AdminStickyEnterExtraKey:     85.0,
		AdminStickyExitExtraKey:      75.0,
	}, nil)
	require.Equal(t, http.StatusServiceUnavailable, code, "Admin override 85/75 must reject Max 20x at 86%")

	// Explicit node override 85/75 strictly overrides Max 20x default -> 86% rejected!
	code, _ = checkAdmission(t, SubscriptionTierMax20x, 86.0, map[string]any{
		NodeStickyEnterExtraKey: 85.0,
		NodeStickyExitExtraKey:  75.0,
	}, nil)
	require.Equal(t, http.StatusServiceUnavailable, code, "Node override 85/75 must reject Max 20x at 86%")

	// SQD-01 new-subagent 429 sticky_only_new_scope parity on Max 20x:
	// At 86%: NOT sticky-only yet -> new subagent passes (200 OK).
	// At 93%: enters sticky-only -> new subagent returns 429 sticky_only_new_scope locally!
	t.Run("max_20x_sqd01_new_subagent_gate_follows_93pct_threshold", func(t *testing.T) {
		var gid int64 = 5006
		ledger := newTIST05TrackingLedger(func() time.Time { return now })
		ledger.PutGroup(MemGroup{ID: gid, Name: "tg-tis05-sqd", Platform: domain.PlatformAnthropic})
		acc := makeTIST05LoginCell(502, "max20-sqd", gid, 1, SubscriptionTierMax20x, 4,
			makeQuotaWindow("five_hour", "", 86.0, now, reset5h))
		ledger.PutAccount(acc)
		ledger.BindAccountGroups(acc.ID, []int64{gid})
		_, err := ledger.AdmitCell(context.Background(), acc.ID)
		require.NoError(t, err)
		ledger.SeedActiveParentHold(gid, 7402, "sess-parent-max20", 502, true)
		gw := NewGateway(&config.Config{}, ledger, nil)

		var limitedReasons []string
		subHdr := map[string]string{"X-Claude-Code-Agent-Id": "subagent-1"}
		w86, _ := sendTIST05Segment(t, gw, gid, 7402, "sess-parent-max20", "claude-sonnet-5-5", subagentNewBody, subHdr, SegmentHooks{
			OnClientBusinessLimited: func(reason string) { limitedReasons = append(limitedReasons, reason) },
		})
		require.Equal(t, http.StatusOK, w86.Code, "Max 20x at 86% is below 93% sticky threshold so new subagent must pass")
		require.Empty(t, limitedReasons)

		// Raise utilization to 93.0%: new subagent must be locally rejected with 429 sticky_only_new_scope!
		setQuotaWindows(&acc, makeQuotaWindow("five_hour", "", 93.0, now, reset5h))
		ledger.PutAccount(acc)
		var ingressCalls int
		w93, _ := sendTIST05Segment(t, gw, gid, 7402, "sess-parent-max20", "claude-sonnet-5-5", subagentNewBody, subHdr, SegmentHooks{
			OnClientBusinessLimited: func(reason string) { limitedReasons = append(limitedReasons, reason) },
			DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
				ingressCalls++
				return tisT05OKResponse("unexpected", "claude-sonnet-5-5", false), nil
			},
		})
		require.Equal(t, http.StatusTooManyRequests, w93.Code, "Max 20x at 93% must return 429 sticky_only_new_scope for new subagent")
		require.Contains(t, limitedReasons, "sticky_only_new_scope")
		require.Zero(t, ingressCalls, "429 sticky_only_new_scope must not dispatch upstream")

		// Raise utilization to 95.0% with platform scheduling threshold 95: SQD-01 zero-penetration 429 holds even on bound tool_result!
		setQuotaWindows(&acc, makeQuotaWindow("five_hour", "", 95.0, now, reset5h))
		ledger.PutAccount(acc)
		limitedReasons = nil
		const toolResultBody = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hello"},{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok"}]}]}`
		w95, _ := sendTIST05Segment(t, gw, gid, 7402, "sess-parent-max20", "claude-sonnet-5-5", toolResultBody, nil, SegmentHooks{
			PlatformSchedulingThreshold: func(context.Context) int { return 95 },
			OnClientBusinessLimited:     func(reason string) { limitedReasons = append(limitedReasons, reason) },
			DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
				ingressCalls++
				return tisT05OKResponse("unexpected-95", "claude-sonnet-5-5", false), nil
			},
		})
		require.Equal(t, http.StatusTooManyRequests, w95.Code, "SQD-01 95% threshold must strictly reject Max 20x bound tool_result with 429")
		require.Contains(t, limitedReasons, "account_scheduling_threshold")
		require.Zero(t, ingressCalls)
	})

	// Env cells must NOT receive login-tier sticky defaults.
	require.Equal(t, DefaultStickyPolicy(), ResolvePhysicalNodeStickyPolicy(map[string]any{
		"auth_mode":         "env",
		"subscription_tier": SubscriptionTierMax20x,
	}))
	require.Equal(t, 0.0, PhysicalCellStickyFloorEnter(map[string]any{
		"auth_mode":         "env",
		"subscription_tier": SubscriptionTierMax20x,
	}))
	require.Equal(t, DefaultStickyPolicy(), ResolvePhysicalNodeStickyPolicy(map[string]any{
		"subscription_tier": SubscriptionTierMax20x, // unset auth_mode must NOT get login tier defaults
	}))
}

// Scenario 6: ADR-0008 bound session_id immutability + zero ResolveUserIntensity calls on bound hot path.
func TestTIST05_S6_BoundSessionImmutabilityAndZeroIntensityCalls(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	reset5h := now.Add(3 * time.Hour)
	var gid int64 = 5007

	ledger := newTIST05TrackingLedger(func() time.Time { return now })
	ledger.PutGroup(MemGroup{ID: gid, Name: "tg-tis05-bound", Platform: domain.PlatformAnthropic})
	pro1 := makeTIST05LoginCell(601, "pro-1", gid, 1, SubscriptionTierPro, 2,
		makeQuotaWindow("five_hour", "", 10.0, now, reset5h))
	ledger.PutAccount(pro1)
	ledger.BindAccountGroups(pro1.ID, []int64{gid})
	_, err := ledger.AdmitCell(context.Background(), pro1.ID)
	require.NoError(t, err)

	gw := NewGateway(&config.Config{}, ledger, nil)
	var intensityCalls atomic.Int32
	curIntensity := "light"

	hooks := func(toolUse bool) SegmentHooks {
		return SegmentHooks{
			ResolveUserIntensity: func(_ context.Context, _ int64) string {
				intensityCalls.Add(1)
				return curIntensity
			},
			DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
				return tisT05OKResponse("msg-bound", "claude-sonnet-5-5", toolUse), nil
			},
		}
	}

	// Turn 1 (fresh session, light user) binds to Pro-1 (601) and enters tool_wait.
	w1, picked1 := sendTIST05Segment(t, gw, gid, 7501, "sess-pinned-1", "", "", nil, hooks(true))
	require.Equal(t, http.StatusOK, w1.Code)
	require.Equal(t, int64(601), picked1)
	require.Equal(t, int32(1), intensityCalls.Load(), "fresh session candidate ordering must call ResolveUserIntensity once")

	// User becomes heavy, Pro-1 jumps to 80%, and an idle 0% Max 20x is added to the pool!
	curIntensity = "heavy"
	setQuotaWindows(&pro1, makeQuotaWindow("five_hour", "", 80.0, now, reset5h))
	ledger.PutAccount(pro1)

	max20 := makeTIST05LoginCell(602, "max20-idle", gid, 1, SubscriptionTierMax20x, 4,
		makeQuotaWindow("five_hour", "", 0.0, now, reset5h))
	ledger.PutAccount(max20)
	ledger.BindAccountGroups(max20.ID, []int64{gid})
	_, err = ledger.AdmitCell(context.Background(), max20.ID)
	require.NoError(t, err)

	intensityCalls.Store(0)

	// 1. Bound tool_result continuation -> MUST stay on Pro-1 (601) with 0 ResolveUserIntensity calls!
	const toolResultBody = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hello"},{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok"}]}]}`
	wTR, pickedTR := sendTIST05Segment(t, gw, gid, 7501, "sess-pinned-1", "", toolResultBody, nil, hooks(false))
	require.Equal(t, http.StatusOK, wTR.Code)
	require.Equal(t, int64(601), pickedTR, "bound tool_result must remain pinned to Pro-1")

	// 2. Bound follow-up user turn -> MUST stay on Pro-1 (601) with 0 ResolveUserIntensity calls!
	const followUpBody = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hello"},{"role":"assistant","content":"ok"},{"role":"user","content":"next question"}]}`
	wNext, pickedNext := sendTIST05Segment(t, gw, gid, 7501, "sess-pinned-1", "", followUpBody, nil, hooks(true))
	require.Equal(t, http.StatusOK, wNext.Code)
	require.Equal(t, int64(601), pickedNext, "bound follow-up turn must remain pinned to Pro-1")

	// 3. Bound subagent continuation -> MUST stay on Pro-1 (601) with 0 ResolveUserIntensity calls!
	const subagentContBody = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"subagent task"},{"role":"assistant","content":"working"},{"role":"user","content":"continue"}]}`
	wSub, pickedSub := sendTIST05Segment(t, gw, gid, 7501, "sess-pinned-1", "", subagentContBody, map[string]string{"X-Claude-Code-Agent-Id": "subagent-cont"}, hooks(false))
	require.Equal(t, http.StatusOK, wSub.Code)
	require.Equal(t, int64(601), pickedSub, "bound subagent continuation must remain pinned to Pro-1")

	require.Zero(t, intensityCalls.Load(), "ADR-0008 bound session hot path MUST make ZERO calls to ResolveUserIntensity")
}

// Scenario 7: Cross-Priority primary/standby strict ordering preserved.
func TestTIST05_S7_CrossPriorityStrictOrderPreserved(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	reset5h := now.Add(3 * time.Hour)
	var gid int64 = 5008

	ledger := newTIST05TrackingLedger(func() time.Time { return now })
	ledger.PutGroup(MemGroup{ID: gid, Name: "tg-tis05-prio", Platform: domain.PlatformAnthropic})

	proP1 := makeTIST05LoginCell(701, "pro-p1", gid, 1, SubscriptionTierPro, 2,
		makeQuotaWindow("five_hour", "", 30.0, now, reset5h))
	max20P2 := makeTIST05LoginCell(702, "max20-p2", gid, 2, SubscriptionTierMax20x, 4,
		makeQuotaWindow("five_hour", "", 0.0, now, reset5h))
	// Insert Priority=2 first to prove strict Priority sorting.
	for _, acc := range []CellAccount{max20P2, proP1} {
		ledger.PutAccount(acc)
		ledger.BindAccountGroups(acc.ID, []int64{gid})
		_, err := ledger.AdmitCell(context.Background(), acc.ID)
		require.NoError(t, err)
	}

	gw := NewGateway(&config.Config{}, ledger, nil)
	w, picked := sendTIST05Segment(t, gw, gid, 7601, "sess-prio-heavy", "", "", nil, SegmentHooks{
		ResolveUserIntensity: func(_ context.Context, _ int64) string { return "heavy" },
	})
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, int64(701), picked, "Priority=1 healthy Pro (30%) MUST beat Priority=2 idle Max 20x (0%) even for heavy user")
}

// Scenario 8: Deterministic 5-minute hash dispersion on empty 0% pool + zero outbound internal header leakage.
func TestTIST05_S8_FiveMinHashDispersionAndZeroOutboundLeakage(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	reset5h := now.Add(3 * time.Hour)
	var gid int64 = 5009

	pickedByUser := make(map[int64]int)
	for u := int64(1); u <= 24; u++ {
		// Fresh empty 0% pool per user so every user faces an identical all-0% pool.
		ledger := newTIST05TrackingLedger(func() time.Time { return now })
		ledger.PutGroup(MemGroup{ID: gid, Name: "tg-tis05-hash", Platform: domain.PlatformAnthropic})
		for id := int64(801); id <= 804; id++ {
			acc := makeTIST05LoginCell(id, fmt.Sprintf("pro-%d", id), gid, 1, SubscriptionTierPro, 2,
				makeQuotaWindow("five_hour", "", 0.0, now, reset5h))
			ledger.PutAccount(acc)
			ledger.BindAccountGroups(acc.ID, []int64{gid})
			_, err := ledger.AdmitCell(context.Background(), acc.ID)
			require.NoError(t, err)
		}
		gw := NewGateway(&config.Config{}, ledger, nil)
		w, picked := sendTIST05Segment(t, gw, gid, 8000+u, fmt.Sprintf("sess-hash-%d", u), "", "", nil, SegmentHooks{
			ResolveUserIntensity: func(_ context.Context, _ int64) string { return "medium" },
		})
		require.Equal(t, http.StatusOK, w.Code)
		pickedByUser[picked]++

		// Verify zero outbound X-AGW-*, subscription tier, or user intensity headers leak to client!
		for k, vals := range w.Header() {
			lk := strings.ToLower(k)
			require.False(t, strings.HasPrefix(lk, "x-agw-"), "must strip outbound internal header %s", k)
			require.NotContains(t, lk, "tier", "must not leak tier header %s", k)
			require.NotContains(t, lk, "intensity", "must not leak intensity header %s", k)
			for _, v := range vals {
				lv := strings.ToLower(v)
				require.NotContains(t, lv, "max_20x")
				require.NotContains(t, lv, "max_5x")
				require.NotContains(t, lv, "must-strip")
			}
		}
	}

	// Across 24 distinct users on 4 identical 0% Cells, at least 3 distinct Cells must be chosen
	// (old accountID ASC code puts 24/24 on 801).
	require.GreaterOrEqual(t, len(pickedByUser), 3, "5-min hash must disperse users across 0%% Cells instead of piling onto lowest ID, got %v", pickedByUser)
	require.Less(t, pickedByUser[801], 20, "lowest accountID must not monopolize empty pool, got %v", pickedByUser)
}

// Additional TIS-T05 edge cases: mapped model weekly, rejected 100% floor,
// self-user 2h subtraction in otherDistinctUsers, and tier x intensity warm affinity matrix.
func TestTIST05_EdgeCases_MappedModelWeeklyRejectedFloorAndSelfUserSubtraction(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	reset5h := now.Add(3 * time.Hour)
	reset7d := now.Add(120 * time.Hour)

	t.Run("mapped_model_resolves_target_family_model_weekly_and_rejected_enforces_100_floor", func(t *testing.T) {
		var gid int64 = 5010
		ledger := newTIST05TrackingLedger(func() time.Time { return now })
		ledger.PutGroup(MemGroup{ID: gid, Name: "tg-tis05-mapped", Platform: domain.PlatformAnthropic})

		// Cell-A maps claude-sonnet-5-6 -> claude-opus-5-6, and its opus model_weekly is rejected (no numeric util -> 100% floor)!
		cellA := makeTIST05LoginCell(901, "cell-a-map", gid, 1, SubscriptionTierMax5x, 3,
			makeQuotaWindow("five_hour", "", 10.0, now, reset5h),
			makeQuotaWindow("seven_day", "", 10.0, now, reset7d),
			makeStatusQuotaWindow("model_weekly", "opus", "rejected", nil, now, reset7d),
		)
		cellA.Credentials["model_mapping"] = map[string]any{
			"claude-sonnet-5-6": "claude-opus-5-6",
		}
		// Cell-B maps claude-sonnet-5-6 -> claude-sonnet-5-6, sonnet model_weekly=15%.
		cellB := makeTIST05LoginCell(902, "cell-b-map", gid, 1, SubscriptionTierMax5x, 3,
			makeQuotaWindow("five_hour", "", 10.0, now, reset5h),
			makeQuotaWindow("seven_day", "", 10.0, now, reset7d),
			makeQuotaWindow("model_weekly", "sonnet", 15.0, now, reset7d),
		)
		cellB.Credentials["model_mapping"] = map[string]any{
			"claude-sonnet-5-6": "claude-sonnet-5-6",
		}
		require.Equal(t, 100.0, cellA.ModelWeeklyUtilization("claude-sonnet-5-6", now))
		require.Equal(t, 15.0, cellB.ModelWeeklyUtilization("claude-sonnet-5-6", now))

		for _, acc := range []CellAccount{cellA, cellB} {
			ledger.PutAccount(acc)
			ledger.BindAccountGroups(acc.ID, []int64{gid})
			_, err := ledger.AdmitCell(context.Background(), acc.ID)
			require.NoError(t, err)
		}
		gw := NewGateway(&config.Config{}, ledger, nil)
		w, picked := sendTIST05Segment(t, gw, gid, 7901, "sess-mapped-mw", "claude-sonnet-5-6", "", nil, SegmentHooks{})
		require.Equal(t, http.StatusOK, w.Code)
		require.Equal(t, int64(902), picked, "mapped claude-sonnet-5-6->claude-opus-5-6 must see rejected opus model_weekly (100%) and route to Cell-B")
	})

	t.Run("self_recent_2h_activity_is_subtracted_from_otherDistinctUsers", func(t *testing.T) {
		// Heavy user has warm affinity on Pro-A (at 25% -> yields warm affinity because >= 25%).
		// Pro-A has Recent2hDistinctUsers=1 (ONLY this user itself -> otherDistinctUsers=0).
		// Pro-B is ALSO at 25% (same pressureBucket) and has Recent2hDistinctUsers=1 (a DIFFERENT user -> otherDistinctUsers=1).
		// Because self-user is subtracted, Pro-A has otherDistinctUsers=0 and MUST beat Pro-B (otherDistinctUsers=1)!
		var gid int64 = 5011
		proA := makeTIST05LoginCell(911, "pro-self", gid, 1, SubscriptionTierPro, 2,
			makeQuotaWindow("five_hour", "", 25.0, now, reset5h))
		proB := makeTIST05LoginCell(912, "pro-other", gid, 1, SubscriptionTierPro, 2,
			makeQuotaWindow("five_hour", "", 25.0, now, reset5h))

		ordered, meta := OrderCandidatesWithOptions([]CellAccount{proB, proA}, CandidateOrderOptions{
			UserID:        8801,
			UserIntensity: UserIntensityHeavy,
			WarmAffinity: []WarmAffinityEntry{
				{AccountID: 911, HasActiveUserHold: false, LastSeenAt: now.Add(-30 * time.Minute), Rank: 0},
			},
			Activity: map[int64]ActivitySnapshot{
				911: {ActiveHolds: 0, TotalHolds: 0, Recent2hDistinctUsers: 1},
				912: {ActiveHolds: 0, TotalHolds: 0, Recent2hDistinctUsers: 1},
			},
			Now: now,
		})
		require.Len(t, ordered, 2)
		require.False(t, meta[911].WarmAffinityHonored, "heavy user on Pro at 25% must yield warm affinity")
		require.Equal(t, int64(911), ordered[0].ID, "subtracting self from Recent2hDistinctUsers makes Pro-A otherDistinctUsers=0 beating Pro-B otherDistinctUsers=1")
	})

	t.Run("shouldHonorWarmAffinity_full_tier_intensity_boundaries", func(t *testing.T) {
		// physicallyFull always false
		require.False(t, shouldHonorWarmAffinity(SubscriptionTierMax20x, UserIntensityLight, true, 0, 0, false, false))

		// Pro: heavy
		require.True(t, shouldHonorWarmAffinity(SubscriptionTierPro, UserIntensityHeavy, false, 0, 24.9, true, true))
		require.False(t, shouldHonorWarmAffinity(SubscriptionTierPro, UserIntensityHeavy, false, 0, 25.0, true, true))
		require.False(t, shouldHonorWarmAffinity(SubscriptionTierPro, UserIntensityHeavy, false, 1, 10.0, false, true))
		require.True(t, shouldHonorWarmAffinity(SubscriptionTierPro, UserIntensityHeavy, false, 1, 60.0, false, false), "sole non-full admissible Pro retains heavy warm affinity")

		// Pro: medium
		require.True(t, shouldHonorWarmAffinity(SubscriptionTierPro, UserIntensityMedium, false, 0, 49.9, true, true))
		require.False(t, shouldHonorWarmAffinity(SubscriptionTierPro, UserIntensityMedium, false, 0, 50.0, false, true))
		require.False(t, shouldHonorWarmAffinity(SubscriptionTierPro, UserIntensityMedium, false, 1, 30.0, true, true))
		require.True(t, shouldHonorWarmAffinity(SubscriptionTierPro, UserIntensityMedium, false, 1, 30.0, false, true))

		// Pro: light
		require.True(t, shouldHonorWarmAffinity(SubscriptionTierPro, UserIntensityLight, false, 1, 69.9, true, true))
		require.False(t, shouldHonorWarmAffinity(SubscriptionTierPro, UserIntensityLight, false, 0, 70.0, true, true))

		// Max 5x: heavy < 60, medium < 65, light < 75
		require.True(t, shouldHonorWarmAffinity(SubscriptionTierMax5x, UserIntensityHeavy, false, 2, 59.9, true, true))
		require.False(t, shouldHonorWarmAffinity(SubscriptionTierMax5x, UserIntensityHeavy, false, 0, 60.0, true, true))
		require.True(t, shouldHonorWarmAffinity(SubscriptionTierMax5x, UserIntensityMedium, false, 2, 64.9, true, true))
		require.False(t, shouldHonorWarmAffinity(SubscriptionTierMax5x, UserIntensityMedium, false, 0, 65.0, true, true))
		require.True(t, shouldHonorWarmAffinity(SubscriptionTierMax5x, UserIntensityLight, false, 2, 74.9, true, true))
		require.False(t, shouldHonorWarmAffinity(SubscriptionTierMax5x, UserIntensityLight, false, 0, 75.0, true, true))

		// Max 20x: heavy < 75, medium < 75, light < 80
		require.True(t, shouldHonorWarmAffinity(SubscriptionTierMax20x, UserIntensityHeavy, false, 3, 74.9, true, true))
		require.False(t, shouldHonorWarmAffinity(SubscriptionTierMax20x, UserIntensityHeavy, false, 0, 75.0, true, true))
		require.True(t, shouldHonorWarmAffinity(SubscriptionTierMax20x, UserIntensityMedium, false, 3, 74.9, true, true))
		require.False(t, shouldHonorWarmAffinity(SubscriptionTierMax20x, UserIntensityMedium, false, 0, 75.0, true, true))
		require.True(t, shouldHonorWarmAffinity(SubscriptionTierMax20x, UserIntensityLight, false, 3, 79.9, true, true))
		require.False(t, shouldHonorWarmAffinity(SubscriptionTierMax20x, UserIntensityLight, false, 0, 80.0, true, true))
	})
}

// R2-F1: Legacy rolling-upgrade login Cell (subscription_type="max", no subscription_tier,
// no extra["max_main_sessions"], Concurrency=4) must resolve to max_20x (93%/88%) across
// Turnstile, MemCellLedgerAdapter latches, and SQD-01 new-subagent gate.
func TestTIST05_R2_F1_LegacyMaxConcurrency4StickyParity(t *testing.T) {
	now := time.Date(2026, 12, 30, 14, 0, 0, 0, time.UTC)
	reset5h := now.Add(2 * time.Hour)
	const subagentNewBody = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"subagent first turn"}]}`

	makeLegacyMax4 := func(id int64, gid int64, util float64) CellAccount {
		acc := newQENT01CellAccount(id, "legacy-max-4", "key-legacy-max-4", gid)
		acc.Priority = 1
		acc.Concurrency = 4
		acc.Extra = map[string]any{
			"tool_gateway_mode": true,
			"cell_id":           "legacy-max-4",
			"auth_mode":         "login",
			"subscription_type": "max",
			"max_scopes":        9,
			// Intentionally NO subscription_tier and NO max_main_sessions:
			// relies on Concurrency=4 fallback -> max_20x (93%/88%).
		}
		setQuotaWindows(&acc, makeQuotaWindow("five_hour", "", util, now, reset5h))
		return acc
	}

	var gid int64 = 5101
	ledger := newTIST05TrackingLedger(func() time.Time { return now })
	ledger.PutGroup(MemGroup{ID: gid, Name: "tg-tis05-r2-f1", Platform: domain.PlatformAnthropic})
	acc := makeLegacyMax4(51011, gid, 91.0)
	require.Equal(t, SubscriptionTierMax20x, acc.EffectiveSubscriptionTier())
	ledger.PutAccount(acc)
	ledger.BindAccountGroups(acc.ID, []int64{gid})
	_, err := ledger.AdmitCell(context.Background(), acc.ID)
	require.NoError(t, err)

	// Push quota snapshot via UpdateCellProjection to refresh sticky_only_active and group sticky latch.
	require.NoError(t, ledger.UpdateCellProjection(context.Background(), &acc, map[string]any{
		"quota_snapshot": acc.Extra["quota_snapshot"],
	}, "nodeadm", "op-r2-f1-91"))

	latched91, err := ledger.IsGroupStickyLatched(context.Background(), acc.ID, gid)
	require.NoError(t, err)
	require.False(t, latched91, "legacy max Concurrency=4 at 91% must NOT latch under max_20x 93% default")
	stored91, err := ledger.GetAccount(context.Background(), acc.ID)
	require.NoError(t, err)
	require.Nil(t, stored91.Extra["sticky_only_active"], "legacy max Concurrency=4 at 91% must NOT set sticky_only_active")

	gw := NewGateway(&config.Config{}, ledger, nil)
	// At 91%: fresh session MUST be admitted (200 OK).
	wFresh91, picked := sendTIST05Segment(t, gw, gid, 9101, "sess-r2-f1-91", "", "", nil, SegmentHooks{})
	require.Equal(t, http.StatusOK, wFresh91.Code, "legacy max Concurrency=4 at 91% must admit new session under 93% default")
	require.Equal(t, acc.ID, picked)

	// At 91%: bound new subagent MUST also pass (not yet sticky-only).
	ledger.SeedActiveParentHold(gid, 9101, "sess-r2-f1-parent", acc.ID, true)
	wSub91, _ := sendTIST05Segment(t, gw, gid, 9101, "sess-r2-f1-parent", "claude-sonnet-5-5", subagentNewBody, map[string]string{"X-Claude-Code-Agent-Id": "sub-91"}, SegmentHooks{})
	require.Equal(t, http.StatusOK, wSub91.Code, "legacy max Concurrency=4 at 91% must allow new subagent")

	// Raise to 93.0%: MUST latch, reject fresh session (503), and reject new subagent with 429 sticky_only_new_scope.
	acc93 := makeLegacyMax4(51011, gid, 93.0)
	require.NoError(t, ledger.UpdateCellProjection(context.Background(), stored91, map[string]any{
		"quota_snapshot": acc93.Extra["quota_snapshot"],
	}, "nodeadm", "op-r2-f1-93"))

	latched93, err := ledger.IsGroupStickyLatched(context.Background(), acc.ID, gid)
	require.NoError(t, err)
	require.True(t, latched93, "legacy max Concurrency=4 at 93% must latch under max_20x 93% default")

	wFresh93, _ := sendTIST05Segment(t, gw, gid, 9102, "sess-r2-f1-93", "", "", nil, SegmentHooks{})
	require.Equal(t, http.StatusServiceUnavailable, wFresh93.Code, "legacy max Concurrency=4 at 93% must reject new session")

	var limitedReasons []string
	wSub93, _ := sendTIST05Segment(t, gw, gid, 9101, "sess-r2-f1-parent", "claude-sonnet-5-5", subagentNewBody, map[string]string{"X-Claude-Code-Agent-Id": "sub-93"}, SegmentHooks{
		OnClientBusinessLimited: func(reason string) { limitedReasons = append(limitedReasons, reason) },
	})
	require.Equal(t, http.StatusTooManyRequests, wSub93.Code, "legacy max Concurrency=4 at 93% must return 429 sticky_only_new_scope")
	require.Contains(t, limitedReasons, "sticky_only_new_scope")
}

// R2-F2: Explicit Node / Admin EnterPercent overrides without explicit ExitPercent
// must derive exit via defaultStickyExitForEnter(enter) rather than leaking 82%/88%.
func TestTIST05_R2_F2_ExplicitEnterOverrideDoesNotLeakTierDefaultExit(t *testing.T) {
	// Max 20x node enter=89, exit=nil -> {89, 75} (NOT {89, 88}!)
	max20Node89 := map[string]any{
		"auth_mode":             "login",
		"subscription_tier":     SubscriptionTierMax20x,
		NodeStickyEnterExtraKey: 89.0,
	}
	require.Equal(t, StickyPolicy{EnterPercent: 89.0, ExitPercent: 75.0}, ResolvePhysicalNodeStickyPolicy(max20Node89))
	require.Equal(t, StickyPolicy{EnterPercent: 89.0, ExitPercent: 75.0}, ResolveIntrinsicStickyPolicy(max20Node89))
	require.Equal(t, StickyPolicy{EnterPercent: 89.0, ExitPercent: 75.0}, ResolveTrafficGroupStickyPolicy(max20Node89, nil))

	// Max 20x node enter=92, exit=nil -> {92, 75}
	max20Node92 := map[string]any{
		"auth_mode":             "login",
		"subscription_tier":     SubscriptionTierMax20x,
		NodeStickyEnterExtraKey: 92.0,
	}
	require.Equal(t, StickyPolicy{EnterPercent: 92.0, ExitPercent: 75.0}, ResolvePhysicalNodeStickyPolicy(max20Node92))

	// Max 20x admin enter=89, exit=nil (no node override) -> {89, 75} (NOT {89, 88}!)
	max20Admin89 := map[string]any{
		"auth_mode":                  "login",
		"subscription_tier":          SubscriptionTierMax20x,
		StickyOverrideSourceExtraKey: StickyOverrideSourceAdmin,
		AdminStickyEnterExtraKey:     89.0,
	}
	require.Equal(t, StickyPolicy{EnterPercent: 89.0, ExitPercent: 75.0}, ResolveIntrinsicStickyPolicy(max20Admin89))
	require.Equal(t, StickyPolicy{EnterPercent: 89.0, ExitPercent: 75.0}, ResolveTrafficGroupStickyPolicy(max20Admin89, nil))

	// Max 5x node enter=87, exit=nil -> {87, 75} (NOT {87, 82}!)
	max5Node87 := map[string]any{
		"auth_mode":             "login",
		"subscription_tier":     SubscriptionTierMax5x,
		NodeStickyEnterExtraKey: 87.0,
	}
	require.Equal(t, StickyPolicy{EnterPercent: 87.0, ExitPercent: 75.0}, ResolvePhysicalNodeStickyPolicy(max5Node87))

	// Max 5x admin enter=87, exit=nil -> {87, 75} (NOT {87, 82}!)
	max5Admin87 := map[string]any{
		"auth_mode":                  "login",
		"subscription_tier":          SubscriptionTierMax5x,
		StickyOverrideSourceExtraKey: StickyOverrideSourceAdmin,
		AdminStickyEnterExtraKey:     87.0,
	}
	require.Equal(t, StickyPolicy{EnterPercent: 87.0, ExitPercent: 75.0}, ResolveIntrinsicStickyPolicy(max5Admin87))
	require.Equal(t, StickyPolicy{EnterPercent: 87.0, ExitPercent: 75.0}, ResolveTrafficGroupStickyPolicy(max5Admin87, nil))

	// Explicit node exit=80 is still inherited when admin only overrides enter=89 (valid exit < 89).
	max20NodeExplicitExitAdminEnter := map[string]any{
		"auth_mode":                  "login",
		"subscription_tier":          SubscriptionTierMax20x,
		NodeStickyEnterExtraKey:      92.0,
		NodeStickyExitExtraKey:       80.0,
		StickyOverrideSourceExtraKey: StickyOverrideSourceAdmin,
		AdminStickyEnterExtraKey:     89.0,
	}
	require.Equal(t, StickyPolicy{EnterPercent: 89.0, ExitPercent: 80.0}, ResolveIntrinsicStickyPolicy(max20NodeExplicitExitAdminEnter))
	require.Equal(t, StickyPolicy{EnterPercent: 89.0, ExitPercent: 80.0}, ResolveTrafficGroupStickyPolicy(max20NodeExplicitExitAdminEnter, nil))
}

// R2-F3: Cross-family / wildcard model_mapping must check model_weekly for BOTH raw
// requestedModel family AND ResolveMappedModelNormalized target family.
func TestTIST05_R2_F3_CrossFamilyModelMappingChecksRawRequestedModelWeekly(t *testing.T) {
	now := time.Date(2026, 12, 30, 14, 0, 0, 0, time.UTC)
	reset5h := now.Add(3 * time.Hour)
	reset7d := now.Add(120 * time.Hour)
	var gid int64 = 5103

	ledger := newTIST05TrackingLedger(func() time.Time { return now })
	ledger.PutGroup(MemGroup{ID: gid, Name: "tg-tis05-r2-f3", Platform: domain.PlatformAnthropic})

	// Cell-A has cross-family wildcard mapping claude-* -> claude-sonnet-5-5,
	// sonnet model_weekly=10%, BUT opus model_weekly=82% (or rejected -> 100%).
	cellA := makeTIST05LoginCell(51031, "cell-a-crossfam", gid, 1, SubscriptionTierMax5x, 3,
		makeQuotaWindow("five_hour", "", 10.0, now, reset5h),
		makeQuotaWindow("seven_day", "", 10.0, now, reset7d),
		makeQuotaWindow("model_weekly", "sonnet", 10.0, now, reset7d),
		makeQuotaWindow("model_weekly", "opus", 82.0, now, reset7d),
	)
	cellA.Credentials["model_mapping"] = map[string]any{
		"claude-*": "claude-sonnet-5-5",
	}

	cellB := makeTIST05LoginCell(51032, "cell-b-crossfam", gid, 1, SubscriptionTierMax5x, 3,
		makeQuotaWindow("five_hour", "", 10.0, now, reset5h),
		makeQuotaWindow("seven_day", "", 10.0, now, reset7d),
		makeQuotaWindow("model_weekly", "sonnet", 10.0, now, reset7d),
		makeQuotaWindow("model_weekly", "opus", 15.0, now, reset7d),
	)
	cellB.Credentials["model_mapping"] = map[string]any{
		"claude-*": "claude-sonnet-5-5",
	}

	require.Equal(t, 82.0, cellA.ModelWeeklyUtilization("claude-opus-5-6", now),
		"cross-family model_mapping must still inspect raw requestedModel opus model_weekly")
	require.Equal(t, 15.0, cellB.ModelWeeklyUtilization("claude-opus-5-6", now))

	for _, acc := range []CellAccount{cellA, cellB} {
		ledger.PutAccount(acc)
		ledger.BindAccountGroups(acc.ID, []int64{gid})
		_, err := ledger.AdmitCell(context.Background(), acc.ID)
		require.NoError(t, err)
	}
	gw := NewGateway(&config.Config{}, ledger, nil)
	w, picked := sendTIST05Segment(t, gw, gid, 9103, "sess-r2-f3", "claude-opus-5-6", "", nil, SegmentHooks{})
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, int64(51032), picked, "Cell-B (opus=15%) must beat Cell-A (opus=82%) even under claude-*->sonnet mapping")

	// Also verify status=="rejected" on raw opus family enforces 100.0% floor under cross-family mapping.
	cellRej := makeTIST05LoginCell(51033, "cell-rej-crossfam", gid, 1, SubscriptionTierMax5x, 3,
		makeQuotaWindow("five_hour", "", 10.0, now, reset5h),
		makeQuotaWindow("model_weekly", "sonnet", 5.0, now, reset7d),
		makeStatusQuotaWindow("model_weekly", "opus", "rejected", nil, now, reset7d),
	)
	cellRej.Credentials["model_mapping"] = map[string]any{"claude-*": "claude-sonnet-5-5"}
	require.Equal(t, 100.0, cellRej.ModelWeeklyUtilization("claude-opus-5-6", now))
}

// R2-F4: env Cells must obey physicallyFull short-fence demotion (and populate meta.PhysicallyFull),
// and mixed-Priority env + login groups must preserve env affinity (including WarmAffinity fallback).
func TestTIST05_R2_F4_EnvPhysicallyFullDemotionAndMixedPriorityEnvAffinity(t *testing.T) {
	now := time.Date(2026, 12, 30, 14, 0, 0, 0, time.UTC)
	reset5h := now.Add(3 * time.Hour)

	makeEnvCell := func(id int64, cellID string, gid int64, prio, maxMain int) CellAccount {
		acc := newQENT01CellAccount(id, cellID, "key-"+cellID, gid)
		acc.Priority = prio
		acc.Concurrency = maxMain
		acc.Extra["auth_mode"] = "env"
		acc.Extra["max_scopes"] = max(maxMain, 4)
		acc.Extra["max_main_sessions"] = maxMain
		return acc
	}

	t.Run("physically_full_env_cell_demoted_behind_open_env_and_login_siblings_with_zero_begin_collisions", func(t *testing.T) {
		var gid int64 = 5104
		ledger := newTIST05TrackingLedger(func() time.Time { return now })
		ledger.PutGroup(MemGroup{ID: gid, Name: "tg-tis05-r2-f4-envfull", Platform: domain.PlatformAnthropic})

		envFull := makeEnvCell(51041, "env-full", gid, 1, 2)
		envOpen := makeEnvCell(51042, "env-open", gid, 1, 2)
		loginOpen := makeTIST05LoginCell(51043, "login-open", gid, 1, SubscriptionTierPro, 2,
			makeQuotaWindow("five_hour", "", 10.0, now, reset5h))

		// Direct ordering check: envFull (at index 0 with warm affinity) must sort AFTER both envOpen and loginOpen!
		ordered, meta := OrderCandidatesWithOptions([]CellAccount{envFull, envOpen, loginOpen}, CandidateOrderOptions{
			UserID: 9104,
			WarmAffinity: []WarmAffinityEntry{
				{AccountID: envFull.ID, LastSeenAt: now.Add(-10 * time.Minute), Rank: 0},
			},
			Activity: map[int64]ActivitySnapshot{
				envFull.ID:   {ActiveHolds: 0, TotalHolds: 2},
				envOpen.ID:   {ActiveHolds: 0, TotalHolds: 0},
				loginOpen.ID: {ActiveHolds: 0, TotalHolds: 0},
			},
			Now: now,
		})
		require.Len(t, ordered, 3)
		require.True(t, meta[envFull.ID].PhysicallyFull, "meta[envFull].PhysicallyFull must be true")
		require.False(t, meta[envOpen.ID].PhysicallyFull)
		require.Equal(t, envFull.ID, ordered[2].ID, "physicallyFull env Cell must sort strictly after open env and login siblings")

		// Seam S1 Turnstile check on pure env pool with 2 terminal_seen short fences on envFull:
		for _, acc := range []CellAccount{envFull, envOpen} {
			ledger.PutAccount(acc)
			ledger.BindAccountGroups(acc.ID, []int64{gid})
			_, err := ledger.AdmitCell(context.Background(), acc.ID)
			require.NoError(t, err)
		}
		for i := 1; i <= 2; i++ {
			err := ledger.SelectAndLease(context.Background(), LeaseRequest{
				Post: CellPost{
					Key:     SessionKey{Group: gid, User: 9200 + int64(i), ID: fmt.Sprintf("env-sf-%d", i)},
					Account: envFull.ID,
					Target:  envFull.TargetDigest(),
					Fence:   NewFenceUUID(),
					Model:   "claude-sonnet-5-5",
				},
				Bound: false,
			}, func(ctx context.Context, seg *ProvisionalSegment) (LeaseDisposition, error) {
				active, aErr := seg.MarkDispatched().Accept(ctx)
				require.NoError(t, aErr)
				return active.MarkDisconnectFenced(ctx)
			})
			require.NoError(t, err)
		}
		ledger.SeedSessionBinding(gid, 9105, "env-prior", envFull.ID)
		ledger.ResetLeaseAttempts()

		gw := NewGateway(&config.Config{}, ledger, nil)
		w, picked := sendTIST05Segment(t, gw, gid, 9105, "env-new-sess", "", "", nil, SegmentHooks{})
		require.Equal(t, http.StatusOK, w.Code)
		require.Equal(t, envOpen.ID, picked, "must select open env Cell instead of full env Cell")
		require.Zero(t, ledger.LeaseAttempts(envFull.ID), "must not collide with physicallyFull env Cell Begin lock")
		require.Equal(t, 1, ledger.LeaseAttempts(envOpen.ID))
	})

	t.Run("mixed_priority_env_primary_with_login_standby_preserves_env_affinity_and_warm_fallback", func(t *testing.T) {
		var gid int64 = 5105
		env1 := makeEnvCell(51051, "env-p1-a", gid, 1, 2)
		env2 := makeEnvCell(51052, "env-p1-b", gid, 1, 2)
		loginStandby := makeTIST05LoginCell(51053, "login-p2", gid, 2, SubscriptionTierPro, 2,
			makeQuotaWindow("five_hour", "", 0.0, now, reset5h))

		// Case A: PreferredIDs populated.
		orderedA, _ := OrderCandidatesWithOptions([]CellAccount{env1, env2, loginStandby}, CandidateOrderOptions{
			UserID:       9106,
			PreferredIDs: []int64{env2.ID},
			Now:          now,
		})
		require.Equal(t, []int64{env2.ID, env1.ID, loginStandby.ID}, []int64{orderedA[0].ID, orderedA[1].ID, orderedA[2].ID},
			"Priority=1 env affinity must be preserved even when Priority=2 contains a login Cell")

		// Case B: PreferredIDs empty, falling back to WarmAffinity.
		orderedB, _ := OrderCandidatesWithOptions([]CellAccount{env1, env2, loginStandby}, CandidateOrderOptions{
			UserID: 9106,
			WarmAffinity: []WarmAffinityEntry{
				{AccountID: env2.ID, LastSeenAt: now.Add(-30 * time.Minute), Rank: 0},
			},
			Now: now,
		})
		require.Equal(t, []int64{env2.ID, env1.ID, loginStandby.ID}, []int64{orderedB[0].ID, orderedB[1].ID, orderedB[2].ID},
			"empty PreferredIDs must fall back to WarmAffinity for env affinity ordering")
	})
}
