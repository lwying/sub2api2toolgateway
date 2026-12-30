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
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

const (
	cellRecentEcosystemTTL        = 2 * time.Hour
	cellRecentEcosystemMaxEntries = 4096
)

type cellEcosystemTracker struct {
	mu      sync.RWMutex
	entries map[int64]CellRecentEcosystem
}

func (t *cellEcosystemTracker) Get(accountID int64, now time.Time) (CellRecentEcosystem, bool) {
	if t == nil || accountID <= 0 {
		return CellRecentEcosystem{}, false
	}
	t.mu.RLock()
	entry, ok := t.entries[accountID]
	t.mu.RUnlock()
	if !ok {
		return CellRecentEcosystem{}, false
	}
	if !entry.LastActiveAt.IsZero() && now.Sub(entry.LastActiveAt) > cellRecentEcosystemTTL {
		return CellRecentEcosystem{}, false
	}
	return entry, true
}

func (t *cellEcosystemTracker) Record(accountID int64, eco CellClientEcosystem, now time.Time) {
	if t == nil || accountID <= 0 {
		return
	}
	eco.OS = normalizeCellClientOS(string(eco.OS))
	switch strings.ToLower(strings.TrimSpace(string(eco.Surface))) {
	case "desktop":
		eco.Surface = CellClientSurfaceDesktop
	case "cli":
		eco.Surface = CellClientSurfaceCLI
	default:
		eco.Surface = CellClientSurfaceAPI
	}
	if eco.OS == CellClientOSUnknown && eco.Surface == CellClientSurfaceAPI {
		return
	}
	if now.IsZero() {
		now = time.Now()
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.entries == nil {
		t.entries = make(map[int64]CellRecentEcosystem)
	}
	next := CellRecentEcosystem{
		LastClientOS:      eco.OS,
		LastClientSurface: eco.Surface,
		LastActiveAt:      now,
	}
	if existing, ok := t.entries[accountID]; ok && now.Sub(existing.LastActiveAt) <= cellRecentEcosystemTTL {
		if next.LastClientOS == CellClientOSUnknown && existing.LastClientOS != CellClientOSUnknown {
			next.LastClientOS = existing.LastClientOS
		}
	} else if len(t.entries) >= cellRecentEcosystemMaxEntries {
		for id, entry := range t.entries {
			if now.Sub(entry.LastActiveAt) > cellRecentEcosystemTTL {
				delete(t.entries, id)
			}
		}
		if len(t.entries) >= cellRecentEcosystemMaxEntries {
			var oldestID int64
			var oldestAt time.Time
			first := true
			for id, entry := range t.entries {
				if first || entry.LastActiveAt.Before(oldestAt) {
					oldestID = id
					oldestAt = entry.LastActiveAt
					first = false
				}
			}
			if !first {
				delete(t.entries, oldestID)
			}
		}
	}
	t.entries[accountID] = next
}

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

		// Explicit admin account override (stamped sticky_only_override_source="admin") takes precedence over group policy.
		a.Extra["sticky_only_enter_percent"] = 84.0
		a.Extra["sticky_only_override_source"] = "admin"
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

type policyTestLedger struct {
	*cellgateway.MemCellLedgerAdapter
	mu          sync.Mutex
	affinity    map[string][]int64
	activity    map[int64]cellgateway.ActivitySnapshot
	snapshotErr error
	leaseErr    func(cellgateway.CellPost) error
}

func (l *policyTestLedger) SnapshotFleet(ctx context.Context, req cellgateway.FleetSnapshotRequest) (*cellgateway.FleetSnapshot, error) {
	l.mu.Lock()
	sErr := l.snapshotErr
	l.mu.Unlock()
	if sErr != nil {
		return nil, sErr
	}
	snap, err := l.MemCellLedgerAdapter.SnapshotFleet(ctx, req)
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.affinity != nil {
		if ids, ok := l.affinity[fmt.Sprintf("%d:%d", req.GroupID, req.UserID)]; ok {
			snap.TenantAffinity = append([]int64(nil), ids...)
		}
	}
	if l.activity != nil {
		for id, act := range l.activity {
			snap.Activity[id] = act
		}
	}
	return snap, nil
}

func (l *policyTestLedger) SelectAndLease(
	ctx context.Context,
	req cellgateway.LeaseRequest,
	fn func(ctx context.Context, seg *cellgateway.ProvisionalSegment) (cellgateway.LeaseDisposition, error),
) error {
	l.mu.Lock()
	errFn := l.leaseErr
	l.mu.Unlock()
	if errFn != nil {
		if err := errFn(req.Post); err != nil {
			return err
		}
	}
	return l.MemCellLedgerAdapter.SelectAndLease(ctx, req, fn)
}

func routePolicyTestRequest(t *testing.T, ctx context.Context, svc *GatewayService, key *APIKey, hdr http.Header, body []byte, model string) (int64, int) {
	t.Helper()
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	if hdr != nil {
		c.Request.Header = hdr.Clone()
	}
	handled, _, selected, _ := runServiceTurnstile(ctx, svc, c, key, body, model, false, false, 0)
	require.True(t, handled)
	if selected == nil {
		return 0, rec.Code
	}
	return selected.ID, rec.Code
}

func TestRouteCellNewCellTenantSoftAffinityAndGuardrails(t *testing.T) {
	groupID := int64(920)
	makeCellAccount := func(id int64, cellID string, extra map[string]any) *Account {
		a := newAnthropicAPIKeyAccountForTest()
		a.ID = id
		a.Status = StatusActive
		a.Schedulable = true
		a.Concurrency = 3
		a.Credentials["api_key"] = fmt.Sprintf("key-%s", cellID)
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

	buildSvc := func(accounts []*Account, cfgLedger func(*policyTestLedger), group *Group) (*GatewayService, context.Context) {
		rows := make([]Account, 0, len(accounts))
		byID := make(map[int64]*Account, len(accounts))
		for _, a := range accounts {
			rows = append(rows, *a)
			byID[a.ID] = a
		}
		// Admit into a non-prod base group in memory when testing host-level production rejection of non_residential_test.
		ledgerGroup := group
		if group != nil && IsToolGatewayProductionGroup(group.Name, group.Description) {
			for _, a := range accounts {
				if a.IsCellNonResidentialTestLogin() {
					cp := *group
					cp.Name = "toolgateway-login-test"
					ledgerGroup = &cp
					break
				}
			}
		}
		base := newServiceTestMemLedger(t, ledgerGroup, accounts...)
		wrapped := &policyTestLedger{MemCellLedgerAdapter: base}
		if cfgLedger != nil {
			cfgLedger(wrapped)
		}
		svc := &GatewayService{
			cfg: testConfig(),
			accountRepo: &mockAccountRepoForPlatform{
				accounts:     rows,
				accountsByID: byID,
			},
			concurrencyService: NewConcurrencyService(newTrackingCellConcurrencyCache()),
			httpUpstream: funcHTTPUpstream{fn: func(*http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"accepted"}},
					Body:       io.NopCloser(strings.NewReader(`{"id":"msg_ok","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)),
				}, nil
			}},
		}
		wireServiceTestTurnstile(svc, wrapped, accounts...)
		ctx := context.WithValue(context.Background(), ctxkey.ForcePlatform, PlatformAnthropic)
		if group != nil {
			ctx = context.WithValue(ctx, ctxkey.Group, group)
		}
		return svc, ctx
	}

	newBody := []byte(`{"model":"claude-sonnet-5-5","tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"second conversation"}]}`)

	t.Run("prefers healthy non-sticky cell with existing (group_id, user_id) affinity", func(t *testing.T) {
		c1 := makeCellAccount(101, "cell-01", nil)
		c2 := makeCellAccount(102, "cell-02", nil)
		grp := &Group{ID: groupID, Name: "toolgateway-login-prod", Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true}
		svc, ctx := buildSvc([]*Account{c1, c2}, func(l *policyTestLedger) {
			l.SeedSessionBinding(groupID, 7, "user7-prior", 102)
		}, grp)
		picked, code := routePolicyTestRequest(t, ctx, svc, &APIKey{GroupID: &groupID, UserID: 7, Group: grp}, http.Header{claudeCodeSessionHeader: {"user7-session-2"}}, newBody, "claude-sonnet-5-5")
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, int64(102), picked, "same (group_id, user_id) should prefer cell-02")

		// Different user has no affinity for cell-02 and gets pure-idle cell-01.
		pickedOther, codeOther := routePolicyTestRequest(t, ctx, svc, &APIKey{GroupID: &groupID, UserID: 8, Group: grp}, http.Header{claudeCodeSessionHeader: {"user8-session-1"}}, newBody, "claude-sonnet-5-5")
		require.Equal(t, http.StatusOK, codeOther)
		require.Equal(t, int64(101), pickedOther)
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
		prodGroup := &Group{
			ID: groupID, Name: "toolgateway-login-prod", Description: "[sticky_only:80/75]",
			Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true,
		}
		svc, ctx := buildSvc([]*Account{c1, c2}, func(l *policyTestLedger) {
			l.SeedSessionBinding(groupID, 7, "user7-prior", 102)
		}, prodGroup)
		picked, code := routePolicyTestRequest(t, ctx, svc, &APIKey{GroupID: &groupID, UserID: 7, Group: prodGroup}, http.Header{claudeCodeSessionHeader: {"user7-sticky-fallback"}}, newBody, "claude-sonnet-5-5")
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, int64(101), picked, "must skip Sticky-only preferred cell-02 and select healthy cell-01")
	})

	t.Run("never violates max_main_sessions when preferred cell returns ErrCellBusy", func(t *testing.T) {
		c1 := makeCellAccount(101, "cell-01", nil)
		c2 := makeCellAccount(102, "cell-02", nil)
		grp := &Group{ID: groupID, Name: "toolgateway-login-prod", Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true}
		svc, ctx := buildSvc([]*Account{c1, c2}, func(l *policyTestLedger) {
			l.SeedSessionBinding(groupID, 7, "user7-prior", 102)
			l.leaseErr = func(post cellgateway.CellPost) error {
				if post.Account == 102 {
					return ErrCellBusy
				}
				return nil
			}
		}, grp)
		picked, code := routePolicyTestRequest(t, ctx, svc, &APIKey{GroupID: &groupID, UserID: 7, Group: grp}, http.Header{claudeCodeSessionHeader: {"user7-busy-fallback"}}, newBody, "claude-sonnet-5-5")
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, int64(101), picked, "must fall through to cell-01 when cell-02 is at max_main_sessions")
	})

	t.Run("snapshot lookup error degrades gracefully to host candidate list", func(t *testing.T) {
		c1 := makeCellAccount(101, "cell-01", nil)
		grp := &Group{ID: groupID, Name: "toolgateway-login-prod", Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true}
		svc, ctx := buildSvc([]*Account{c1}, func(l *policyTestLedger) {
			l.snapshotErr = errors.New("transient db timeout")
		}, grp)
		picked, code := routePolicyTestRequest(t, ctx, svc, &APIKey{GroupID: &groupID, UserID: 7, Group: grp}, http.Header{claudeCodeSessionHeader: {"user7-err-fallback"}}, newBody, "claude-sonnet-5-5")
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, int64(101), picked)
	})

	t.Run("production group rejects non_residential_test login cell while test group admits it", func(t *testing.T) {
		testCell := makeCellAccount(201, "cell-test", map[string]any{"non_residential_test": true})
		prodGrp := &Group{ID: groupID, Name: "toolgateway-login-prod", Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true}
		svcProd, ctxProd := buildSvc([]*Account{testCell}, nil, prodGrp)
		pickedProd, codeProd := routePolicyTestRequest(t, ctxProd, svcProd, &APIKey{GroupID: &groupID, UserID: 9, Group: prodGrp}, http.Header{claudeCodeSessionHeader: {"prod-reject-test-slot"}}, newBody, "claude-sonnet-5-5")
		require.Equal(t, http.StatusServiceUnavailable, codeProd)
		require.Zero(t, pickedProd)

		testGrp := &Group{ID: groupID, Name: "toolgateway-login-test", Platform: PlatformAnthropic, Status: StatusActive, Hydrated: true}
		svcTest, ctxTest := buildSvc([]*Account{testCell}, nil, testGrp)
		pickedTest, codeTest := routePolicyTestRequest(t, ctxTest, svcTest, &APIKey{GroupID: &groupID, UserID: 9, Group: testGrp}, http.Header{claudeCodeSessionHeader: {"test-admit-slot"}}, newBody, "claude-sonnet-5-5")
		require.Equal(t, http.StatusOK, codeTest)
		require.Equal(t, int64(201), pickedTest)
	})
}

func TestRouteCellBehavioralAntiCorrelationScheduling(t *testing.T) {
	groupID := int64(925)
	prodGroup := &Group{
		ID:       groupID,
		Name:     "toolgateway-login-prod",
		Platform: PlatformAnthropic,
		Status:   StatusActive,
		Hydrated: true,
	}

	makeLoginCell := func(id int64, priority int, cellID string, extra map[string]any) *Account {
		a := newAnthropicAPIKeyAccountForTest()
		a.ID = id
		a.Priority = priority
		a.Status = StatusActive
		a.Schedulable = true
		a.Concurrency = 3
		a.Credentials["api_key"] = fmt.Sprintf("key-%s", cellID)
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

	buildSvc := func(accounts []*Account, cfgLedger func(*policyTestLedger)) (*GatewayService, *policyTestLedger, context.Context) {
		rows := make([]Account, 0, len(accounts))
		byID := make(map[int64]*Account, len(accounts))
		for _, a := range accounts {
			rows = append(rows, *a)
			byID[a.ID] = a
		}
		base := newServiceTestMemLedger(t, prodGroup, accounts...)
		wrapped := &policyTestLedger{MemCellLedgerAdapter: base}
		if cfgLedger != nil {
			cfgLedger(wrapped)
		}
		svc := &GatewayService{
			cfg: testConfig(),
			accountRepo: &mockAccountRepoForPlatform{
				accounts:     rows,
				accountsByID: byID,
			},
			concurrencyService: NewConcurrencyService(newTrackingCellConcurrencyCache()),
			httpUpstream: funcHTTPUpstream{fn: func(*http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"application/json"}, "X-AGW-Segment-Outcome": {"accepted"}},
					Body:       io.NopCloser(strings.NewReader(`{"id":"msg_ok","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)),
				}, nil
			}},
		}
		wireServiceTestTurnstile(svc, wrapped, accounts...)
		ctx := context.WithValue(context.Background(), ctxkey.ForcePlatform, PlatformAnthropic)
		ctx = context.WithValue(ctx, ctxkey.Group, prodGroup)
		return svc, wrapped, ctx
	}

	winDesktopBody := []byte(`{"model":"claude-sonnet-5-5","system":[{"type":"text","text":"# Environment\n - Primary working directory: C:\\Users\\alice\\project\n - Platform: win32"}],"tools":[{"name":"mcp__ccd_turn__update_plan","input_schema":{"type":"object"}},{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hello windows desktop"}]}`)
	macCLIBody := []byte(`{"model":"claude-sonnet-5-5","tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"<system-reminder>\nPrimary working directory: /Users/bob/repo\n</system-reminder>\nhello mac cli"}]}`)
	macDesktopBody := []byte(`{"model":"claude-sonnet-5-5","system":"# Environment\n - Primary working directory: /Users/carol/app\n - Platform: darwin","tools":[{"name":"mcp__ccd_turn__update_plan","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hello mac desktop"}]}`)
	plainBody := []byte(`{"model":"claude-sonnet-5-5","tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hello"}]}`)

	t.Run("pure idle cell wins for brand new user while returning user sticks to own cell", func(t *testing.T) {
		cellA := makeLoginCell(101, 1, "cell-a", nil)
		cellB := makeLoginCell(102, 1, "cell-b", nil)
		svc, _, ctx := buildSvc([]*Account{cellA, cellB}, func(l *policyTestLedger) {
			l.SeedSessionBinding(groupID, 1, "user1-prior", 101)
		})

		// Brand-new User 2 gets pure-idle Cell B (Tier 0) instead of occupied Cell A (Tier 1).
		pickedNew, code := routePolicyTestRequest(t, ctx, svc, &APIKey{GroupID: &groupID, UserID: 2, Group: prodGroup}, http.Header{claudeCodeSessionHeader: {"user2-new-sess"}}, plainBody, "claude-sonnet-5-5")
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, int64(102), pickedNew, "new user must route to unoccupied pure-idle Cell B")

		// Returning User 1 opening a second session stays on Cell A (Key 2 tenant affinity > Key 3 idle tier).
		pickedRet, code := routePolicyTestRequest(t, ctx, svc, &APIKey{GroupID: &groupID, UserID: 1, Group: prodGroup}, http.Header{claudeCodeSessionHeader: {"user1-second-sess"}}, plainBody, "claude-sonnet-5-5")
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, int64(101), pickedRet, "returning user must stay on own Cell A and not steal idle Cell B")
	})

	t.Run("idle tier separates zero-hold recent from active-hold cells", func(t *testing.T) {
		cellBusy := makeLoginCell(101, 1, "cell-busy", nil)
		cellRecentIdle := makeLoginCell(102, 1, "cell-recent-idle", nil)
		svc, _, ctx := buildSvc([]*Account{cellBusy, cellRecentIdle}, func(l *policyTestLedger) {
			l.activity = map[int64]cellgateway.ActivitySnapshot{
				101: {ActiveHolds: 1, Recent2hDistinctUsers: 1},
				102: {ActiveHolds: 0, Recent2hDistinctUsers: 2},
			}
		})
		picked, code := routePolicyTestRequest(t, ctx, svc, &APIKey{GroupID: &groupID, UserID: 30, Group: prodGroup}, http.Header{claudeCodeSessionHeader: {"sess-tier1-vs-tier2"}}, plainBody, "claude-sonnet-5-5")
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, int64(102), picked, "Tier 1 (ActiveHolds==0) must beat Tier 2 (ActiveHolds>0)")
	})

	t.Run("ecosystem affinity matches OS and surface with graceful cross-OS fallback", func(t *testing.T) {
		cellWin := makeLoginCell(101, 1, "cell-win", nil)
		cellMac := makeLoginCell(102, 1, "cell-mac", nil)
		svc, ledger, ctx := buildSvc([]*Account{cellWin, cellMac}, func(l *policyTestLedger) {
			l.SeedSessionBinding(groupID, 11, "u11-prior", 101)
			l.SeedSessionBinding(groupID, 12, "u12-prior", 102)
		})

		// Seed Cell 101 with windows+desktop and Cell 102 with macos+cli via real Turnstile calls.
		pWin, code := routePolicyTestRequest(t, ctx, svc, &APIKey{GroupID: &groupID, UserID: 11, Group: prodGroup}, http.Header{claudeCodeSessionHeader: {"seed-win"}, "User-Agent": {"claude-cli/2.1.76 (external, claude-desktop)"}}, winDesktopBody, "claude-sonnet-5-5")
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, int64(101), pWin)

		pMac, code := routePolicyTestRequest(t, ctx, svc, &APIKey{GroupID: &groupID, UserID: 12, Group: prodGroup}, http.Header{claudeCodeSessionHeader: {"seed-mac"}, "User-Agent": {"claude-cli/2.1.76 (external, cli)"}}, macCLIBody, "claude-sonnet-5-5")
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, int64(102), pMac)

		// New macOS desktop user (no affinity) prefers same-OS Cell 102 (Match 1) over cross-OS Cell 101 (Match 3).
		rMac, code := routePolicyTestRequest(t, ctx, svc, &APIKey{GroupID: &groupID, UserID: 21, Group: prodGroup}, http.Header{claudeCodeSessionHeader: {"new-mac-desktop"}}, macDesktopBody, "claude-sonnet-5-5")
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, int64(102), rMac, "macOS request must prefer macOS Cell 102 over Windows Cell 101")

		// New Windows desktop user prefers exact-match Cell 101 (Match 0) over macOS Cell 102 (Match 3).
		rWin, code := routePolicyTestRequest(t, ctx, svc, &APIKey{GroupID: &groupID, UserID: 22, Group: prodGroup}, http.Header{claudeCodeSessionHeader: {"new-win-desktop"}}, winDesktopBody, "claude-sonnet-5-5")
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, int64(101), rWin, "Windows desktop request must prefer Windows desktop Cell 101")

		// When Cell 102 is busy (ErrCellBusy), macOS request gracefully falls back to Cell 101 without rejection.
		ledger.mu.Lock()
		ledger.leaseErr = func(post cellgateway.CellPost) error {
			if post.Account == 102 {
				return ErrCellBusy
			}
			return nil
		}
		ledger.mu.Unlock()
		rFallback, code := routePolicyTestRequest(t, ctx, svc, &APIKey{GroupID: &groupID, UserID: 23, Group: prodGroup}, http.Header{claudeCodeSessionHeader: {"mac-fallback"}, "User-Agent": {"claude-cli/2.1.76 (external, cli)"}}, macCLIBody, "claude-sonnet-5-5")
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, int64(101), rFallback, "full-load macOS request must gracefully fall back to Windows Cell 101")
	})

	t.Run("lowest five_hour utilization wins within same idle and ecosystem tier", func(t *testing.T) {
		futureReset := time.Now().Add(2 * time.Hour).Format(time.RFC3339Nano)
		obs := time.Now().Add(-time.Minute).Format(time.RFC3339Nano)
		cellHigh := makeLoginCell(101, 1, "cell-high-util", map[string]any{
			"quota_snapshot": map[string]any{
				"windows": []any{
					map[string]any{"kind": "five_hour", "utilization": 62.0, "freshness": "fresh", "observed_at": obs, "resets_at": futureReset},
				},
			},
		})
		cellLow := makeLoginCell(102, 1, "cell-low-util", map[string]any{
			"quota_snapshot": map[string]any{
				"windows": []any{
					map[string]any{"kind": "five_hour", "utilization": 15.0, "freshness": "fresh", "observed_at": obs, "resets_at": futureReset},
				},
			},
		})
		svc, _, ctx := buildSvc([]*Account{cellHigh, cellLow}, func(l *policyTestLedger) {
			l.SeedSessionBinding(groupID, 100, "u100-s", 101)
			l.SeedSessionBinding(groupID, 101, "u101-s", 102)
		})
		picked, code := routePolicyTestRequest(t, ctx, svc, &APIKey{GroupID: &groupID, UserID: 40, Group: prodGroup}, http.Header{claudeCodeSessionHeader: {"sess-low-util"}}, plainBody, "claude-sonnet-5-5")
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, int64(102), picked, "lower 5h utilization (15%) must beat higher 5h utilization (62%)")
	})

	t.Run("cross-Priority primary tier is strictly preserved over pure-idle standby tier", func(t *testing.T) {
		futureReset := time.Now().Add(2 * time.Hour).Format(time.RFC3339Nano)
		obs := time.Now().Add(-time.Minute).Format(time.RFC3339Nano)
		cellPrimary := makeLoginCell(101, 1, "cell-primary", map[string]any{
			"quota_snapshot": map[string]any{
				"windows": []any{
					map[string]any{"kind": "five_hour", "utilization": 55.0, "freshness": "fresh", "observed_at": obs, "resets_at": futureReset},
				},
			},
		})
		cellStandby := makeLoginCell(102, 10, "cell-standby", map[string]any{
			"quota_snapshot": map[string]any{
				"windows": []any{
					map[string]any{"kind": "five_hour", "utilization": 0.0, "freshness": "fresh", "observed_at": obs, "resets_at": futureReset},
				},
			},
		})
		// Deliberately pass standby first in slice to verify Priority sorting is strict.
		svc, _, ctx := buildSvc([]*Account{cellStandby, cellPrimary}, func(l *policyTestLedger) {
			l.activity = map[int64]cellgateway.ActivitySnapshot{
				101: {ActiveHolds: 1, Recent2hDistinctUsers: 3},
				102: {ActiveHolds: 0, Recent2hDistinctUsers: 0},
			}
		})
		picked, code := routePolicyTestRequest(t, ctx, svc, &APIKey{GroupID: &groupID, UserID: 50, Group: prodGroup}, http.Header{claudeCodeSessionHeader: {"sess-primary-first"}}, plainBody, "claude-sonnet-5-5")
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, int64(101), picked, "healthy Priority=1 primary must never be skipped for idle Priority=10 standby")

		// Once Priority=1 enters Sticky-only (>= 85%), Priority=10 standby is automatically used.
		cellPrimary.Extra["quota_snapshot"] = map[string]any{
			"windows": []any{
				map[string]any{"kind": "five_hour", "utilization": 86.0, "freshness": "fresh", "observed_at": obs, "resets_at": futureReset},
			},
		}
		svcSticky, _, ctxSticky := buildSvc([]*Account{cellStandby, cellPrimary}, func(l *policyTestLedger) {
			l.activity = map[int64]cellgateway.ActivitySnapshot{
				101: {ActiveHolds: 1, Recent2hDistinctUsers: 3},
				102: {ActiveHolds: 0, Recent2hDistinctUsers: 0},
			}
		})
		pickedStandby, code := routePolicyTestRequest(t, ctxSticky, svcSticky, &APIKey{GroupID: &groupID, UserID: 51, Group: prodGroup}, http.Header{claudeCodeSessionHeader: {"sess-standby-activate"}}, plainBody, "claude-sonnet-5-5")
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, int64(102), pickedStandby, "Priority=10 standby must activate when Priority=1 enters Sticky-only")
	})

	t.Run("preserves bound session_id hard pin and env mode scheduling order", func(t *testing.T) {
		cellEnv1 := makeLoginCell(201, 1, "cell-env-1", map[string]any{
			"auth_mode": "env",
			"quota_snapshot": map[string]any{
				"windows": []any{
					map[string]any{"kind": "five_hour", "utilization": 70.0},
				},
			},
		})
		cellEnv2 := makeLoginCell(202, 1, "cell-env-2", map[string]any{
			"auth_mode": "env",
		})
		svc, _, ctx := buildSvc([]*Account{cellEnv1, cellEnv2}, func(l *policyTestLedger) {
			l.SeedSessionBinding(groupID, 60, "hard-pinned-sess", 202)
			l.activity = map[int64]cellgateway.ActivitySnapshot{
				201: {ActiveHolds: 1, Recent2hDistinctUsers: 3},
				202: {ActiveHolds: 0, Recent2hDistinctUsers: 0},
			}
		})

		// Existing session_id hard pin always routes to bound Cell 202.
		pickedPinned, code := routePolicyTestRequest(t, ctx, svc, &APIKey{GroupID: &groupID, UserID: 60, Group: prodGroup}, http.Header{claudeCodeSessionHeader: {"hard-pinned-sess"}}, plainBody, "claude-sonnet-5-5")
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, int64(202), pickedPinned)

		// Env mode cells preserve their original ordering (cellEnv1 first, not reordered by login idle/5h comparator).
		pickedEnv, code := routePolicyTestRequest(t, ctx, svc, &APIKey{GroupID: &groupID, UserID: 61, Group: prodGroup}, http.Header{claudeCodeSessionHeader: {"env-new-sess"}}, plainBody, "claude-sonnet-5-5")
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, int64(201), pickedEnv, "env mode cells must preserve existing scheduling order")
	})

	t.Run("snapshot error degrades gracefully", func(t *testing.T) {
		cellA := makeLoginCell(101, 1, "cell-a", nil)
		cellB := makeLoginCell(102, 1, "cell-b", nil)
		svc, _, ctx := buildSvc([]*Account{cellA, cellB}, func(l *policyTestLedger) {
			l.snapshotErr = errors.New("db timeout")
		})
		picked, code := routePolicyTestRequest(t, ctx, svc, &APIKey{GroupID: &groupID, UserID: 70, Group: prodGroup}, http.Header{claudeCodeSessionHeader: {"sess-act-err"}}, plainBody, "claude-sonnet-5-5")
		require.Equal(t, http.StatusOK, code)
		require.Contains(t, []int64{101, 102}, picked)
	})

	t.Run("exact OS+Surface beats same-OS different-surface beats cross-OS, and Key 6 tie-breaks deterministically", func(t *testing.T) {
		cellWinCLI := makeLoginCell(101, 1, "cell-win-cli", nil)
		cellWinDesk := makeLoginCell(102, 1, "cell-win-desk", nil)
		cellLinuxCLI := makeLoginCell(103, 1, "cell-linux-cli", nil)
		svc, _, ctx := buildSvc([]*Account{cellWinCLI, cellWinDesk, cellLinuxCLI}, func(l *policyTestLedger) {
			l.SeedSessionBinding(groupID, 81, "u81-s", 101)
			l.SeedSessionBinding(groupID, 82, "u82-s", 102)
			l.SeedSessionBinding(groupID, 83, "u83-s", 103)
		})

		winCLIBody := []byte(`{"model":"claude-sonnet-5-5","tools":[{"name":"Read","input_schema":{"type":"object"}}],"client_workspace":{"os":"win32","cwd":"D:\\repo"},"messages":[{"role":"user","content":"win cli"}]}`)
		linuxCLIBody := []byte(`{"model":"claude-sonnet-5-5","tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"<system-reminder>\nPrimary working directory: /home/dev/svc\n</system-reminder>\nlinux cli"}]}`)

		_, code := routePolicyTestRequest(t, ctx, svc, &APIKey{GroupID: &groupID, UserID: 81, Group: prodGroup}, http.Header{claudeCodeSessionHeader: {"seed-wc"}, "User-Agent": {"claude-cli/2.1.76 (external, cli)"}}, winCLIBody, "claude-sonnet-5-5")
		require.Equal(t, http.StatusOK, code)
		_, code = routePolicyTestRequest(t, ctx, svc, &APIKey{GroupID: &groupID, UserID: 82, Group: prodGroup}, http.Header{claudeCodeSessionHeader: {"seed-wd"}, "User-Agent": {"claude-cli/2.1.76 (external, claude-desktop)"}}, winDesktopBody, "claude-sonnet-5-5")
		require.Equal(t, http.StatusOK, code)
		_, code = routePolicyTestRequest(t, ctx, svc, &APIKey{GroupID: &groupID, UserID: 83, Group: prodGroup}, http.Header{claudeCodeSessionHeader: {"seed-lc"}, "User-Agent": {"claude-cli/2.1.76 (external, cli)"}}, linuxCLIBody, "claude-sonnet-5-5")
		require.Equal(t, http.StatusOK, code)

		// Windows Desktop request prefers exact match (102) over same-OS diff-surface (101) over Linux (103).
		rPick, code := routePolicyTestRequest(t, ctx, svc, &APIKey{GroupID: &groupID, UserID: 90, Group: prodGroup}, http.Header{claudeCodeSessionHeader: {"pick-win-desk"}}, winDesktopBody, "claude-sonnet-5-5")
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, int64(102), rPick, "exact windows+desktop must beat windows+cli")

		// Key 6 tie-break: same idle tier, same ecosystem (none), same 5h util -> fewer Recent2hDistinctUsers -> fewer ActiveHolds -> lower Account.ID.
		cellManyUsers := makeLoginCell(201, 1, "cell-many", nil)
		cellFewUsersMoreHolds := makeLoginCell(202, 1, "cell-more-holds", nil)
		cellFewUsersLessHolds := makeLoginCell(203, 1, "cell-less-holds", nil)
		svcTie, _, ctxTie := buildSvc([]*Account{cellManyUsers, cellFewUsersMoreHolds, cellFewUsersLessHolds}, func(l *policyTestLedger) {
			l.activity = map[int64]cellgateway.ActivitySnapshot{
				201: {ActiveHolds: 1, Recent2hDistinctUsers: 4},
				202: {ActiveHolds: 2, Recent2hDistinctUsers: 1},
				203: {ActiveHolds: 1, Recent2hDistinctUsers: 1},
			}
		})
		rTie, code := routePolicyTestRequest(t, ctxTie, svcTie, &APIKey{GroupID: &groupID, UserID: 91, Group: prodGroup}, http.Header{claudeCodeSessionHeader: {"pick-key6"}}, plainBody, "claude-sonnet-5-5")
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, int64(203), rTie, "Key 6 must prefer fewer Recent2hDistinctUsers then fewer ActiveHolds")
	})

	t.Run("expired five_hour window resets to 0.0 and ecosystem tracker is bounded and concurrency-safe", func(t *testing.T) {
		now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
		pastReset := now.Add(-10 * time.Minute).Format(time.RFC3339Nano)
		preResetObs := now.Add(-1 * time.Hour).Format(time.RFC3339Nano)
		postResetObs := now.Add(-2 * time.Minute).Format(time.RFC3339Nano)

		expiredCell := makeLoginCell(301, 1, "cell-expired", map[string]any{
			"quota_snapshot": map[string]any{
				"windows": []any{
					map[string]any{"kind": "five_hour", "utilization": 78.0, "observed_at": preResetObs, "resets_at": pastReset},
				},
			},
		})
		require.Equal(t, 0.0, expiredCell.CellFiveHourUtilization(now), "pre-reset expired five_hour window must evaluate to 0.0")

		refreshedCell := makeLoginCell(302, 1, "cell-refreshed", map[string]any{
			"quota_snapshot": map[string]any{
				"windows": []any{
					map[string]any{"kind": "five_hour", "utilization": 12.5, "observed_at": postResetObs, "resets_at": pastReset},
				},
			},
		})
		require.Equal(t, 12.5, refreshedCell.CellFiveHourUtilization(now))

		// Concurrency + non-clobbering + TTL expiry test on tracker.
		var tracker cellEcosystemTracker
		tracker.Record(401, CellClientEcosystem{OS: CellClientOSWindows, Surface: CellClientSurfaceDesktop}, now)
		// Generic unknown+api request must not erase known windows+desktop.
		tracker.Record(401, CellClientEcosystem{OS: CellClientOSUnknown, Surface: CellClientSurfaceAPI}, now.Add(time.Minute))
		got, ok := tracker.Get(401, now.Add(2*time.Minute))
		require.True(t, ok)
		require.Equal(t, CellClientOSWindows, got.LastClientOS)
		require.Equal(t, CellClientSurfaceDesktop, got.LastClientSurface)
		// After 2h TTL, entry expires cleanly.
		_, ok = tracker.Get(401, now.Add(cellRecentEcosystemTTL+time.Second))
		require.False(t, ok)

		var wg sync.WaitGroup
		for g := range 8 {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				for i := range 64 {
					id := int64(1000 + worker*64 + i)
					tracker.Record(id, CellClientEcosystem{OS: CellClientOSLinux, Surface: CellClientSurfaceCLI}, now)
					_, _ = tracker.Get(id, now)
				}
			}(g)
		}
		wg.Wait()
	})
}

func TestSyncToolGatewayCellsValidatesStickyThresholdsAndProjectsNonResidentialTest(t *testing.T) {
	s, ledger := newTestSyncAdminService(t)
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
			APIKey:             "agw_key_01",
			NonResidentialTest: &nonRes,
			SubjectHash:        new(strings.Repeat("AB", 32)),
		}},
	}
	res, err := s.SyncToolGatewayCells(t.Context(), &valid)
	require.NoError(t, err)
	require.Len(t, res.Items, 1)
	acc, err := ledger.GetAccount(t.Context(), res.Items[0].AccountID)
	require.NoError(t, err)
	require.Equal(t, true, acc.Extra["non_residential_test"])
	require.Equal(t, 82.0, acc.Extra["node_sticky_only_enter_percent"])
	require.Equal(t, 75.0, acc.Extra["node_sticky_only_exit_percent"])
	_, hasAdminEnter := acc.Extra["sticky_only_enter_percent"]
	require.False(t, hasAdminEnter)
	require.Equal(t, strings.Repeat("ab", 32), acc.Extra["subject_hash"])

	for _, badEnter := range []float64{49.9, 100.1, -1.0} {
		v := valid
		v.StickyOnlyEnterPercent = &badEnter
		v.Cells = []ToolGatewaySyncCellInput{{CellID: "cell-01", APIKey: "agw_key_01"}}
		_, err := s.SyncToolGatewayCells(t.Context(), &v)
		require.Error(t, err)
		require.Equal(t, "INVALID_CELL_STICKY_THRESHOLD", infraerrors.Reason(err))
	}
	badExit := 82.0
	v := valid
	v.StickyOnlyExitPercent = &badExit
	v.Cells = []ToolGatewaySyncCellInput{{CellID: "cell-01", APIKey: "agw_key_01"}}
	_, err = s.SyncToolGatewayCells(t.Context(), &v)
	require.Error(t, err)
	require.Equal(t, "INVALID_CELL_STICKY_THRESHOLD", infraerrors.Reason(err))

	// Disabled enter=0 with non-zero exit must be rejected.
	zero, exit10 := 0.0, 10.0
	vBadDisable := valid
	vBadDisable.StickyOnlyEnterPercent = &zero
	vBadDisable.StickyOnlyExitPercent = &exit10
	vBadDisable.Cells = []ToolGatewaySyncCellInput{{CellID: "cell-01", APIKey: "agw_key_01"}}
	_, err = s.SyncToolGatewayCells(t.Context(), &vBadDisable)
	require.Error(t, err)
	require.Equal(t, "INVALID_CELL_STICKY_THRESHOLD", infraerrors.Reason(err))

	now := time.Now().UTC()
	obs := now.Add(-time.Minute).Format(time.RFC3339Nano)
	futureReset := now.Add(2 * time.Hour).Format(time.RFC3339Nano)
	quotaAt := func(util float64) map[string]any {
		return map[string]any{
			"account_binding_generation": 1,
			"observed_at":                obs,
			"windows": []any{
				map[string]any{
					"kind":        "five_hour",
					"utilization": util,
					"freshness":   "fresh",
					"observed_at": obs,
					"resets_at":   futureReset,
				},
			},
		}
	}

	// Sync 92/80: does NOT latch at 88%, DOES latch at 93%.
	enter92, exit80 := 92.0, 80.0
	v92At88 := ToolGatewaySyncInput{
		SchemaVersion:          1,
		NodeID:                 "node-1",
		IngressBaseURL:         "https://node.example",
		TargetGroupID:          7,
		StickyOnlyEnterPercent: &enter92,
		StickyOnlyExitPercent:  &exit80,
		Cells: []ToolGatewaySyncCellInput{{
			CellID:                   "cell-01",
			APIKey:                   "agw_key_01",
			AccountBindingGeneration: 1,
			Revision:                 10,
			QuotaSnapshot:            quotaAt(88.0),
		}},
	}
	res, err = s.SyncToolGatewayCells(t.Context(), &v92At88)
	require.NoError(t, err)
	acc, err = ledger.GetAccount(t.Context(), res.Items[0].AccountID)
	require.NoError(t, err)
	require.Equal(t, 92.0, acc.Extra["node_sticky_only_enter_percent"])
	require.Equal(t, 80.0, acc.Extra["node_sticky_only_exit_percent"])
	require.False(t, cellgateway.EvaluateIntrinsicStickyOnly(acc.ID, acc.Extra, now))
	_, hasLatch88 := acc.Extra["sticky_only_active"]
	require.False(t, hasLatch88)

	v92At93 := v92At88
	v92At93.Cells = []ToolGatewaySyncCellInput{{
		CellID:                   "cell-01",
		APIKey:                   "agw_key_01",
		AccountBindingGeneration: 1,
		Revision:                 11,
		QuotaSnapshot:            quotaAt(93.0),
	}}
	res, err = s.SyncToolGatewayCells(t.Context(), &v92At93)
	require.NoError(t, err)
	acc, err = ledger.GetAccount(t.Context(), res.Items[0].AccountID)
	require.NoError(t, err)
	require.True(t, cellgateway.EvaluateIntrinsicStickyOnly(acc.ID, acc.Extra, now))
	require.Equal(t, true, acc.Extra["sticky_only_active"])

	// Sync 0/0 (disabled) at 94%: persists explicit 0.0, clears prior sticky_only_active=true, and evaluates false!
	vDisabled := ToolGatewaySyncInput{
		SchemaVersion:          1,
		NodeID:                 "node-1",
		IngressBaseURL:         "https://node.example",
		TargetGroupID:          7,
		StickyOnlyEnterPercent: &zero,
		StickyOnlyExitPercent:  &zero,
		Cells: []ToolGatewaySyncCellInput{{
			CellID:                   "cell-01",
			APIKey:                   "agw_key_01",
			AccountBindingGeneration: 1,
			Revision:                 12,
			QuotaSnapshot:            quotaAt(94.0),
		}},
	}
	res, err = s.SyncToolGatewayCells(t.Context(), &vDisabled)
	require.NoError(t, err)
	acc, err = ledger.GetAccount(t.Context(), res.Items[0].AccountID)
	require.NoError(t, err)
	enterVal, enterExists := acc.Extra["node_sticky_only_enter_percent"]
	exitVal, exitExists := acc.Extra["node_sticky_only_exit_percent"]
	require.True(t, enterExists)
	require.True(t, exitExists)
	require.Equal(t, 0.0, enterVal)
	require.Equal(t, 0.0, exitVal)
	require.False(t, cellgateway.EvaluateIntrinsicStickyOnly(acc.ID, acc.Extra, now))
	_, hasLatchDisabled := acc.Extra["sticky_only_active"]
	require.False(t, hasLatchDisabled, "disabling sticky-only with 0/0 must clear prior sticky_only_active latch")
}

func TestSetAccountSchedulableEnforcesDuplicateSubjectNonResidentialGatesAndSingleSurvivorAutoRecovery(t *testing.T) {
	hash := strings.Repeat("c", 64)

	buildAdmin := func() (*adminServiceImpl, *cellgateway.MemCellLedgerAdapter) {
		ledger := cellgateway.NewMemCellLedgerAdapter()
		ledger.PutGroup(cellgateway.MemGroup{ID: 1, Name: "toolgateway-login-prod", Platform: PlatformAnthropic})
		ledger.PutGroup(cellgateway.MemGroup{ID: 2, Name: "toolgateway-login-test", Platform: PlatformAnthropic})
		svc := &adminServiceImpl{accountRepo: &memBackedAccountRepoStub{ledger: ledger}}
		svc.SetCellGateway(cellgateway.New(&config.Config{}, ledger, nil))
		return svc, ledger
	}

	t.Run("blocks enabling duplicate active subject_hash and auto-recovers sole survivor on disable", func(t *testing.T) {
		svc, ledger := buildAdmin()
		// Active slot A on node-a
		ledger.PutAccount(cellgateway.CellAccount{
			ID:          300,
			Name:        "slot-a",
			Platform:    PlatformAnthropic,
			Type:        AccountTypeAPIKey,
			Status:      StatusActive,
			Schedulable: true,
			GroupIDs:    []int64{1},
			Credentials: map[string]any{"base_url": "https://node-a.example", "api_key": "k-a"},
			Extra: map[string]any{
				"tool_gateway_mode": true,
				"node_id":           "node-a",
				"cell_id":           "cell-01",
				"auth_mode":         "login",
				"node_schedulable":  true,
				"subject_hash":      hash,
			},
		})
		// Conflict-paused slot B on node-b
		ledger.PutAccount(cellgateway.CellAccount{
			ID:          301,
			Name:        "slot-b",
			Platform:    PlatformAnthropic,
			Type:        AccountTypeAPIKey,
			Status:      StatusActive,
			Schedulable: false,
			GroupIDs:    []int64{1},
			Credentials: map[string]any{"base_url": "https://node-b.example", "api_key": "k-b"},
			Extra: map[string]any{
				"tool_gateway_mode":          true,
				"node_id":                    "node-b",
				"cell_id":                    "cell-02",
				"auth_mode":                  "login",
				"node_schedulable":           true,
				"subject_hash":               hash,
				"duplicate_subject_conflict": true,
			},
		})

		_, err := svc.SetAccountSchedulable(t.Context(), 301, true)
		require.Error(t, err)
		require.Equal(t, http.StatusConflict, infraerrors.Code(err))
		require.Equal(t, "DUPLICATE_SUBJECT_FINGERPRINT", infraerrors.Reason(err))

		// Disabling slot A (300) automatically recovers sole surviving conflict-paused slot B (301)!
		disabledA, err := svc.SetAccountSchedulable(t.Context(), 300, false)
		require.NoError(t, err)
		require.False(t, disabledA.Schedulable)

		recoveredB, err := ledger.GetAccount(t.Context(), 301)
		require.NoError(t, err)
		require.True(t, recoveredB.Schedulable, "sole surviving conflict-paused partner must auto-recover when duplicate is disabled")
		require.False(t, cellgateway.ExtraBool(recoveredB.Extra, "duplicate_subject_conflict"))
	})

	t.Run("allows enabling once duplicate resolved and clears conflict marker", func(t *testing.T) {
		svc, ledger := buildAdmin()
		ledger.PutAccount(cellgateway.CellAccount{
			ID:          302,
			Name:        "slot-b",
			Platform:    PlatformAnthropic,
			Type:        AccountTypeAPIKey,
			Status:      StatusActive,
			Schedulable: false,
			GroupIDs:    []int64{1},
			Credentials: map[string]any{"base_url": "https://node-b.example", "api_key": "k-b"},
			Extra: map[string]any{
				"tool_gateway_mode":          true,
				"node_id":                    "node-b",
				"cell_id":                    "cell-02",
				"auth_mode":                  "login",
				"node_schedulable":           true,
				"subject_hash":               hash,
				"duplicate_subject_conflict": true,
			},
		})
		updated, err := svc.SetAccountSchedulable(t.Context(), 302, true)
		require.NoError(t, err)
		require.True(t, updated.Schedulable)
		require.False(t, updated.CellDuplicateSubjectConflict())
	})

	t.Run("blocks enabling non_residential_test login cell in production group", func(t *testing.T) {
		svc, ledger := buildAdmin()
		ledger.PutAccount(cellgateway.CellAccount{
			ID:          303,
			Name:        "slot-nonres",
			Platform:    PlatformAnthropic,
			Type:        AccountTypeAPIKey,
			Status:      StatusActive,
			Schedulable: false,
			GroupIDs:    []int64{1},
			Credentials: map[string]any{"base_url": "https://node-b.example", "api_key": "k-nr"},
			Extra: map[string]any{
				"tool_gateway_mode":    true,
				"node_id":              "node-b",
				"cell_id":              "cell-nr",
				"auth_mode":            "login",
				"non_residential_test": true,
			},
		})
		_, err := svc.SetAccountSchedulable(t.Context(), 303, true)
		require.Error(t, err)
		require.Equal(t, "NON_RESIDENTIAL_TEST_IN_PROD_GROUP", infraerrors.Reason(err))
	})
}

func TestTIST05_R2_F1_ServiceAccountLegacyMaxConcurrency4StickyParity(t *testing.T) {
	now := time.Date(2026, 12, 30, 14, 0, 0, 0, time.UTC)
	obs := now.Add(-time.Minute).Format(time.RFC3339Nano)
	futureReset := now.Add(2 * time.Hour).Format(time.RFC3339Nano)

	makeLegacy := func(util float64) *Account {
		a := newAnthropicAPIKeyAccountForTest()
		a.ID = 701
		a.Concurrency = 4
		a.Extra = map[string]any{
			"tool_gateway_mode": true,
			"cell_id":           "cell-legacy-max4",
			"auth_mode":         "login",
			"subscription_type": "max",
			"quota_snapshot": map[string]any{
				"observed_at": obs,
				"windows": []any{
					map[string]any{"kind": "five_hour", "utilization": util, "freshness": "fresh", "observed_at": obs, "resets_at": futureReset},
				},
			},
		}
		return a
	}

	a91 := makeLegacy(91.0)
	require.Equal(t, cellgateway.SubscriptionTierMax20x, a91.CellEffectiveSubscriptionTier())
	require.Equal(t, CellStickyPolicy{EnterPercent: 93, ExitPercent: 88}, a91.ResolveCellStickyPolicy(nil))
	require.False(t, a91.CellStickyOnly(now, nil))
	state91, _ := a91.CellStateAndReason(now)
	require.Equal(t, "available", state91)

	a93 := makeLegacy(93.0)
	require.True(t, a93.CellStickyOnly(now, nil))
	state93, _ := a93.CellStateAndReason(now)
	require.Equal(t, "sticky_only", state93)
}
