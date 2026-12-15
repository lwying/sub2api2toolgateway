//go:build unit

package service

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/stretchr/testify/require"
)

func TestNormalizeCellSubjectHash(t *testing.T) {
	validLower := strings.Repeat("a1", 32)
	validUpper := strings.Repeat("A1", 32)
	require.Equal(t, validLower, NormalizeCellSubjectHash("  "+validUpper+"  "))
	require.Equal(t, validLower, NormalizeCellSubjectHash(validLower))
	for _, invalid := range []string{
		"",
		"   ",
		strings.Repeat("a", 63),
		strings.Repeat("a", 65),
		strings.Repeat("g", 64),
		"sha256:" + strings.Repeat("a", 57),
	} {
		require.Empty(t, NormalizeCellSubjectHash(invalid), "input=%q", invalid)
	}
}

func TestIsToolGatewayProductionGroup(t *testing.T) {
	for _, tc := range []struct {
		name, desc string
		wantProd   bool
	}{
		{"toolgateway-login-prod", "", true},
		{"claude-login", "US production pool", true},
		{"default", "", true},
		{"contest-prod", "contest group should not false-match test", true},
		{"toolgateway-login-test", "", false},
		{"us-staging-login", "", false},
		{"dev_cells", "", false},
		{"sandbox-cells", "", false},
		{"non-prod-login", "", false},
		{"qa-pool", "", false},
		{"prod-like", "Temporary [non-prod] validation", false},
		{"prod-like", "allow_non_residential_test", false},
	} {
		require.Equal(t, tc.wantProd, IsToolGatewayProductionGroup(tc.name, tc.desc), "name=%q desc=%q", tc.name, tc.desc)
	}
}

func TestCellStickyResetJitterDeterministicAndBounded(t *testing.T) {
	seen := make(map[time.Duration]struct{})
	for i := 0; i < 64; i++ {
		seed := fmt.Sprintf("cell-%02d", i)
		d1 := CellStickyResetJitter(seed)
		d2 := CellStickyResetJitter(seed)
		require.Equal(t, d1, d2, "jitter must be deterministic for seed %s", seed)
		require.GreaterOrEqual(t, d1, CellStickyResetJitterMin)
		require.LessOrEqual(t, d1, CellStickyResetJitterMax)
		seen[d1] = struct{}{}
	}
	require.Greater(t, len(seen), 10, "jitter should spread across seeds")
}

func TestCellStickyOnlyConfigurableThresholdHysteresisAndResetJitter(t *testing.T) {
	baseNow := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	futureReset := baseNow.Add(2 * time.Hour).Format(time.RFC3339Nano)
	obs := baseNow.Add(-time.Minute).Format(time.RFC3339Nano)

	makeCell := func(cellID string, util float64, freshness, resetsAt string, wasSticky bool, extraOverrides map[string]any) *Account {
		a := lifecycleTestAccount()
		a.Extra["cell_id"] = cellID
		a.Extra["upstream_health"] = map[string]any{"state": "available", "sticky_only": wasSticky}
		a.Extra["quota_snapshot"] = map[string]any{
			"windows": []any{
				map[string]any{
					"kind":        "five_hour",
					"utilization": util,
					"freshness":   freshness,
					"observed_at": obs,
					"resets_at":   resetsAt,
				},
			},
		}
		for k, v := range extraOverrides {
			a.Extra[k] = v
		}
		return a
	}

	t.Run("default 85/75 threshold and hysteresis", func(t *testing.T) {
		require.False(t, makeCell("cell-01", 84.9, "fresh", futureReset, false, nil).CellStickyOnly(baseNow, nil))
		require.True(t, makeCell("cell-01", 85.0, "fresh", futureReset, false, nil).CellStickyOnly(baseNow, nil))
		// Hysteresis: stays sticky at 78% and 75.0%, clears at 74.9% only when fresh.
		require.True(t, makeCell("cell-01", 78.0, "fresh", futureReset, true, nil).CellStickyOnly(baseNow, nil))
		require.True(t, makeCell("cell-01", 75.0, "fresh", futureReset, true, nil).CellStickyOnly(baseNow, nil))
		require.False(t, makeCell("cell-01", 74.9, "fresh", futureReset, true, nil).CellStickyOnly(baseNow, nil))
		require.True(t, makeCell("cell-01", 70.0, "stale", futureReset, true, nil).CellStickyOnly(baseNow, nil))
	})

	t.Run("per-group and per-account configurable threshold (80%-85%)", func(t *testing.T) {
		groupPolicy80 := &CellStickyPolicy{EnterPercent: 80.0, ExitPercent: 75.0}
		a := makeCell("cell-02", 82.0, "fresh", futureReset, false, nil)
		require.False(t, a.CellStickyOnly(baseNow, nil), "default 85% allows 82%")
		require.True(t, a.CellStickyOnly(baseNow, groupPolicy80), "group 80% enters sticky_only at 82%")
		// Bound existing sessions still penetrate sticky_only.
		require.False(t, a.CellAdmits(CellPost{New: true, StickyPolicy: groupPolicy80}, baseNow))
		require.True(t, a.CellAdmits(CellPost{New: false, StickyPolicy: groupPolicy80}, baseNow))

		// Account override takes precedence over group policy.
		a.Extra["sticky_only_enter_percent"] = 84.0
		require.False(t, a.CellStickyOnly(baseNow, groupPolicy80), "account override 84% overrides group 80%")
	})

	t.Run("group policy parsed from setting service and group description", func(t *testing.T) {
		repo := newMockSettingRepo()
		repo.data[SettingKeyToolGatewayGroupStickyPolicies] = `{"42":{"enter_percent":80,"exit_percent":75},"default":{"enter_percent":83,"exit_percent":75}}`
		settingSvc := NewSettingService(repo, &config.Config{})
		p42 := settingSvc.GetToolGatewayGroupStickyPolicy(context.Background(), 42)
		require.NotNil(t, p42)
		require.Equal(t, 80.0, p42.EnterPercent)
		require.Equal(t, 75.0, p42.ExitPercent)

		pOther := settingSvc.GetToolGatewayGroupStickyPolicy(context.Background(), 99)
		require.NotNil(t, pOther)
		require.Equal(t, 83.0, pOther.EnterPercent)

		parsed := ParseCellStickyPolicyFromGroupDescription("Production login pool [sticky_only:81/75]")
		require.NotNil(t, parsed)
		require.Equal(t, 81.0, parsed.EnterPercent)
		require.Equal(t, 75.0, parsed.ExitPercent)
	})

	t.Run("resets_at deterministic 60s-300s jittered release window", func(t *testing.T) {
		resetTime := baseNow.Add(10 * time.Minute)
		a := makeCell("cell-jitter-01", 88.0, "fresh", resetTime.Format(time.RFC3339Nano), true, nil)
		jitter := CellStickyResetJitter("cell-jitter-01")
		require.GreaterOrEqual(t, jitter, 60*time.Second)
		require.LessOrEqual(t, jitter, 300*time.Second)

		// Before resets_at -> sticky.
		require.True(t, a.CellStickyOnly(resetTime.Add(-time.Second), nil))
		// At resets_at + 0s -> still held in jittered release window.
		require.True(t, a.CellStickyOnly(resetTime, nil))
		// At resets_at + jitter - 1s -> still held.
		require.True(t, a.CellStickyOnly(resetTime.Add(jitter-time.Second), nil))
		// At resets_at + jitter -> reopens new-session admission!
		require.False(t, a.CellStickyOnly(resetTime.Add(jitter), nil))
		require.True(t, a.CellAdmits(CellPost{New: true}, resetTime.Add(jitter)))

		// A fresh post-reset observation immediately reopens even inside the jitter window.
		windows := a.Extra["quota_snapshot"].(map[string]any)["windows"].([]any)
		windows[0].(map[string]any)["observed_at"] = resetTime.Add(5 * time.Second).Format(time.RFC3339Nano)
		windows[0].(map[string]any)["utilization"] = 4.0
		require.False(t, a.CellStickyOnly(resetTime.Add(10*time.Second), nil))
	})

	t.Run("dual windows keep sticky if seven_day remains above threshold and ignore model_weekly", func(t *testing.T) {
		resetTime := baseNow.Add(-10 * time.Minute) // well past jitter
		a := lifecycleTestAccount()
		a.Extra["cell_id"] = "cell-dual"
		a.Extra["quota_snapshot"] = map[string]any{
			"windows": []any{
				map[string]any{"kind": "five_hour", "utilization": 90.0, "freshness": "fresh", "observed_at": resetTime.Add(-time.Hour).Format(time.RFC3339Nano), "resets_at": resetTime.Format(time.RFC3339Nano)},
				map[string]any{"kind": "seven_day", "utilization": 86.0, "freshness": "fresh", "observed_at": obs, "resets_at": futureReset},
			},
		}
		require.True(t, a.CellStickyOnly(baseNow, nil))

		a.Extra["quota_snapshot"] = map[string]any{
			"windows": []any{
				map[string]any{"kind": "five_hour", "utilization": 20.0, "freshness": "fresh", "observed_at": obs, "resets_at": futureReset},
				map[string]any{"kind": "model_weekly", "utilization": 99.0, "freshness": "fresh", "observed_at": obs, "resets_at": futureReset},
			},
		}
		require.False(t, a.CellStickyOnly(baseNow, nil))
	})
}

type affinityTestPins struct {
	cellRouteTestPins
	mu          sync.Mutex
	affinity    map[string][]int64
	affinityErr error
	beginErr    func(CellPost) error
}

func (p *affinityTestPins) TenantAffinityCells(_ context.Context, groupID, userID int64) ([]int64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.affinityErr != nil {
		return nil, p.affinityErr
	}
	return append([]int64(nil), p.affinity[fmt.Sprintf("%d:%d", groupID, userID)]...), nil
}

func (p *affinityTestPins) Begin(ctx context.Context, post *CellPost, bound bool) error {
	if p.beginErr != nil {
		if err := p.beginErr(*post); err != nil {
			return err
		}
	}
	return p.cellRouteTestPins.Begin(ctx, post, bound)
}

func TestRouteCellNewCellTenantSoftAffinityAndGuardrails(t *testing.T) {
	groupID := int64(920)
	makeCellAccount := func(id int64, cellID string, extra map[string]any) *Account {
		a := newAnthropicAPIKeyAccountForTest()
		a.ID = id
		a.Status = StatusActive
		a.Schedulable = true
		a.Concurrency = 3
		a.Extra = map[string]any{
			"tool_gateway_mode": true,
			"cell_id":           cellID,
			"auth_mode":         "login",
			"max_scopes":        3,
			"max_main_sessions": 3,
		}
		for k, v := range extra {
			a.Extra[k] = v
		}
		a.AccountGroups = []AccountGroup{{AccountID: a.ID, GroupID: groupID}}
		return a
	}

	buildSvc := func(accounts []*Account, pins *affinityTestPins, group *Group) (*GatewayService, context.Context) {
		rows := make([]Account, 0, len(accounts))
		byID := make(map[int64]*Account, len(accounts))
		for _, a := range accounts {
			rows = append(rows, *a)
			byID[a.ID] = a
		}
		svc := &GatewayService{
			cfg: testConfig(),
			accountRepo: &mockAccountRepoForPlatform{
				accounts:     rows,
				accountsByID: byID,
			},
			concurrencyService: NewConcurrencyService(newTrackingCellConcurrencyCache()),
			cellPins:           pins,
		}
		ctx := context.WithValue(context.Background(), ctxkey.ForcePlatform, PlatformAnthropic)
		if group != nil {
			ctx = context.WithValue(ctx, ctxkey.Group, group)
		}
		return svc, ctx
	}

	newBody := []byte(`{"messages":[{"role":"user","content":"second conversation"}]}`)

	t.Run("prefers healthy non-sticky cell with existing (group_id, user_id) affinity", func(t *testing.T) {
		c1 := makeCellAccount(101, "cell-01", nil)
		c2 := makeCellAccount(102, "cell-02", nil)
		pins := &affinityTestPins{
			affinity: map[string][]int64{fmt.Sprintf("%d:%d", groupID, 7): {102}},
		}
		svc, ctx := buildSvc([]*Account{c1, c2}, pins, &Group{ID: groupID, Name: "toolgateway-login-prod", Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true})
		h := http.Header{claudeCodeSessionHeader: {"user7-session-2"}}
		route, err := svc.RouteCell(ctx, &APIKey{GroupID: &groupID, UserID: 7}, h, newBody, "", "claude-sonnet-5-5", false)
		require.NoError(t, err)
		defer svc.CloseCellRoute(ctx, route)
		require.Equal(t, int64(102), route.post.Account, "same (group_id, user_id) should prefer cell-02")

		// Different user has no affinity for cell-02 and gets default order cell-01.
		hOther := http.Header{claudeCodeSessionHeader: {"user8-session-1"}}
		routeOther, err := svc.RouteCell(ctx, &APIKey{GroupID: &groupID, UserID: 8}, hOther, newBody, "", "claude-sonnet-5-5", false)
		require.NoError(t, err)
		defer svc.CloseCellRoute(ctx, routeOther)
		require.Equal(t, int64(101), routeOther.post.Account)
	})

	t.Run("never violates Sticky-only under group threshold", func(t *testing.T) {
		futureReset := time.Now().Add(2 * time.Hour).Format(time.RFC3339Nano)
		obs := time.Now().Add(-time.Minute).Format(time.RFC3339Nano)
		c1 := makeCellAccount(101, "cell-01", nil)
		c2 := makeCellAccount(102, "cell-02", map[string]any{
			"quota_snapshot": map[string]any{
				"windows": []any{
					map[string]any{"kind": "five_hour", "utilization": 82.0, "freshness": "fresh", "observed_at": obs, "resets_at": futureReset},
				},
			},
		})
		pins := &affinityTestPins{
			affinity: map[string][]int64{fmt.Sprintf("%d:%d", groupID, 7): {102}},
		}
		prodGroup := &Group{
			ID: groupID, Name: "toolgateway-login-prod", Description: "[sticky_only:80/75]",
			Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true,
		}
		svc, ctx := buildSvc([]*Account{c1, c2}, pins, prodGroup)
		h := http.Header{claudeCodeSessionHeader: {"user7-sticky-fallback"}}
		route, err := svc.RouteCell(ctx, &APIKey{GroupID: &groupID, UserID: 7}, h, newBody, "", "claude-sonnet-5-5", false)
		require.NoError(t, err)
		defer svc.CloseCellRoute(ctx, route)
		require.Equal(t, int64(101), route.post.Account, "must skip Sticky-only preferred cell-02 and select healthy cell-01")
	})

	t.Run("never violates max_main_sessions when preferred cell returns ErrCellBusy", func(t *testing.T) {
		c1 := makeCellAccount(101, "cell-01", nil)
		c2 := makeCellAccount(102, "cell-02", nil)
		pins := &affinityTestPins{
			affinity: map[string][]int64{fmt.Sprintf("%d:%d", groupID, 7): {102}},
			beginErr: func(post CellPost) error {
				if post.Account == 102 {
					return ErrCellBusy
				}
				return nil
			},
		}
		svc, ctx := buildSvc([]*Account{c1, c2}, pins, &Group{ID: groupID, Name: "toolgateway-login-prod", Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true})
		h := http.Header{claudeCodeSessionHeader: {"user7-busy-fallback"}}
		route, err := svc.RouteCell(ctx, &APIKey{GroupID: &groupID, UserID: 7}, h, newBody, "", "claude-sonnet-5-5", false)
		require.NoError(t, err)
		defer svc.CloseCellRoute(ctx, route)
		require.Equal(t, int64(101), route.post.Account, "must fall through to cell-01 when cell-02 is at max_main_sessions")
	})

	t.Run("affinity lookup error degrades gracefully", func(t *testing.T) {
		c1 := makeCellAccount(101, "cell-01", nil)
		pins := &affinityTestPins{affinityErr: errors.New("transient db timeout")}
		svc, ctx := buildSvc([]*Account{c1}, pins, &Group{ID: groupID, Name: "toolgateway-login-prod", Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true})
		h := http.Header{claudeCodeSessionHeader: {"user7-err-fallback"}}
		route, err := svc.RouteCell(ctx, &APIKey{GroupID: &groupID, UserID: 7}, h, newBody, "", "claude-sonnet-5-5", false)
		require.NoError(t, err)
		defer svc.CloseCellRoute(ctx, route)
		require.Equal(t, int64(101), route.post.Account)
	})

	t.Run("production group rejects non_residential_test login cell while test group admits it", func(t *testing.T) {
		testCell := makeCellAccount(201, "cell-test", map[string]any{"non_residential_test": true})
		pins := &affinityTestPins{}

		svcProd, ctxProd := buildSvc([]*Account{testCell}, pins, &Group{ID: groupID, Name: "toolgateway-login-prod", Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true})
		h := http.Header{claudeCodeSessionHeader: {"prod-reject-test-slot"}}
		_, err := svcProd.RouteCell(ctxProd, &APIKey{GroupID: &groupID, UserID: 9}, h, newBody, "", "claude-sonnet-5-5", false)
		require.ErrorIs(t, err, ErrCellUnavailable)

		svcTest, ctxTest := buildSvc([]*Account{testCell}, pins, &Group{ID: groupID, Name: "toolgateway-login-test", Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true})
		route, err := svcTest.RouteCell(ctxTest, &APIKey{GroupID: &groupID, UserID: 9}, h, newBody, "", "claude-sonnet-5-5", false)
		require.NoError(t, err)
		defer svcTest.CloseCellRoute(ctxTest, route)
		require.Equal(t, int64(201), route.post.Account)
	})
}

func TestSyncToolGatewayCellsValidatesStickyThresholdsAndProjectsNonResidentialTest(t *testing.T) {
	repo := &captureSyncRepository{}
	s := &adminServiceImpl{
		accountRepo: repo,
		groupRepo:   &toolGatewaySyncGroupRepo{groups: map[int64]*Group{7: {ID: 7, Name: "toolgateway-login-prod", Platform: PlatformAnthropic}}},
	}
	enter82, exit75 := 82.0, 75.0
	nonRes := true
	valid := ToolGatewaySyncInput{
		SchemaVersion:          1,
		NodeID:                 "node-1",
		IngressBaseURL:         "https://node.example",
		TargetGroupID:          7,
		StickyOnlyEnterPercent: &enter82,
		StickyOnlyExitPercent:  &exit75,
		Cells: []ToolGatewaySyncCellInput{{
			CellID:             "cell-01",
			NonResidentialTest: &nonRes,
			SubjectHash:        new(strings.Repeat("AB", 32)),
		}},
	}
	_, err := s.SyncToolGatewayCells(t.Context(), &valid)
	require.NoError(t, err)
	require.NotNil(t, repo.batch)
	proj := repo.batch.Cells[0].Projection()
	require.Equal(t, true, proj["non_residential_test"])
	require.Equal(t, 82.0, proj["sticky_only_enter_percent"])
	require.Equal(t, 75.0, proj["sticky_only_exit_percent"])
	require.Equal(t, strings.Repeat("ab", 32), proj["subject_hash"])

	for _, badEnter := range []float64{79.9, 85.1} {
		v := valid
		v.StickyOnlyEnterPercent = &badEnter
		v.Cells = []ToolGatewaySyncCellInput{{CellID: "cell-01"}}
		_, err := s.SyncToolGatewayCells(t.Context(), &v)
		require.Error(t, err)
		require.Equal(t, "INVALID_CELL_STICKY_THRESHOLD", infraerrors.Reason(err))
	}
	badExit := 82.0
	v := valid
	v.StickyOnlyExitPercent = &badExit
	v.Cells = []ToolGatewaySyncCellInput{{CellID: "cell-01"}}
	_, err = s.SyncToolGatewayCells(t.Context(), &v)
	require.Error(t, err)
	require.Equal(t, "INVALID_CELL_STICKY_THRESHOLD", infraerrors.Reason(err))
}

type subjectConflictAdminRepoStub struct {
	AccountRepository
	accounts       map[int64]*Account
	hasDuplicate   bool
	clearErr       error
	clearedIDs     []int64
	callOrder      []string
	setSchedCalled bool
}

func (r *subjectConflictAdminRepoStub) GetByID(_ context.Context, id int64) (*Account, error) {
	a, ok := r.accounts[id]
	if !ok {
		return nil, ErrAccountNotFound
	}
	cp := *a
	return &cp, nil
}

func (r *subjectConflictAdminRepoStub) SetSchedulable(_ context.Context, id int64, sched bool) error {
	r.setSchedCalled = true
	r.callOrder = append(r.callOrder, "set_schedulable")
	if a, ok := r.accounts[id]; ok {
		a.Schedulable = sched
	}
	return nil
}

func (r *subjectConflictAdminRepoStub) HasActiveDuplicateCellSubject(_ context.Context, _ int64, _, _, _ string) (bool, error) {
	return r.hasDuplicate, nil
}

func (r *subjectConflictAdminRepoStub) ClearCellDuplicateSubjectConflict(_ context.Context, id int64) error {
	r.callOrder = append(r.callOrder, "clear_conflict")
	if r.clearErr != nil {
		return r.clearErr
	}
	r.clearedIDs = append(r.clearedIDs, id)
	if a, ok := r.accounts[id]; ok {
		delete(a.Extra, "duplicate_subject_conflict")
	}
	return nil
}

func TestSetAccountSchedulableEnforcesDuplicateSubjectAndNonResidentialGates(t *testing.T) {
	hash := strings.Repeat("c", 64)

	t.Run("blocks enabling duplicate active subject_hash", func(t *testing.T) {
		a := lifecycleTestAccount()
		a.ID = 301
		a.Schedulable = false
		a.Extra["node_id"] = "node-b"
		a.Extra["subject_hash"] = hash
		a.Extra["duplicate_subject_conflict"] = true
		repo := &subjectConflictAdminRepoStub{accounts: map[int64]*Account{301: a}, hasDuplicate: true}
		svc := &adminServiceImpl{accountRepo: repo}
		_, err := svc.SetAccountSchedulable(t.Context(), 301, true)
		require.Error(t, err)
		require.Equal(t, http.StatusConflict, infraerrors.Code(err))
		require.Equal(t, "DUPLICATE_SUBJECT_FINGERPRINT", infraerrors.Reason(err))
		require.False(t, repo.setSchedCalled)
	})

	t.Run("allows enabling once duplicate resolved and clears conflict marker", func(t *testing.T) {
		a := lifecycleTestAccount()
		a.ID = 302
		a.Schedulable = false
		a.Extra["node_id"] = "node-b"
		a.Extra["subject_hash"] = hash
		a.Extra["duplicate_subject_conflict"] = true
		repo := &subjectConflictAdminRepoStub{accounts: map[int64]*Account{302: a}, hasDuplicate: false}
		svc := &adminServiceImpl{accountRepo: repo}
		updated, err := svc.SetAccountSchedulable(t.Context(), 302, true)
		require.NoError(t, err)
		require.True(t, updated.Schedulable)
		require.Equal(t, []int64{302}, repo.clearedIDs)
		require.Equal(t, []string{"clear_conflict", "set_schedulable"}, repo.callOrder, "must clear conflict marker before SetSchedulable to avoid stale Redis snapshot race")
	})

	t.Run("propagates error when clearing conflict marker fails during re-enable", func(t *testing.T) {
		a := lifecycleTestAccount()
		a.ID = 304
		a.Schedulable = false
		a.Extra["node_id"] = "node-b"
		a.Extra["subject_hash"] = hash
		a.Extra["duplicate_subject_conflict"] = true
		repo := &subjectConflictAdminRepoStub{
			accounts:     map[int64]*Account{304: a},
			hasDuplicate: false,
			clearErr:     errors.New("db write failed"),
		}
		svc := &adminServiceImpl{accountRepo: repo}
		_, err := svc.SetAccountSchedulable(t.Context(), 304, true)
		require.ErrorContains(t, err, "db write failed")
		require.False(t, repo.setSchedCalled, "must not enable schedulable when clearing conflict flag fails")
	})

	t.Run("blocks enabling non_residential_test login cell in production group", func(t *testing.T) {
		a := lifecycleTestAccount()
		a.ID = 303
		a.Schedulable = false
		a.Extra["non_residential_test"] = true
		a.Groups = []*Group{{ID: 1, Name: "toolgateway-login-prod"}}
		repo := &subjectConflictAdminRepoStub{accounts: map[int64]*Account{303: a}}
		svc := &adminServiceImpl{accountRepo: repo}
		_, err := svc.SetAccountSchedulable(t.Context(), 303, true)
		require.Error(t, err)
		require.Equal(t, "NON_RESIDENTIAL_TEST_IN_PROD_GROUP", infraerrors.Reason(err))
		require.False(t, repo.setSchedCalled)
	})
}
