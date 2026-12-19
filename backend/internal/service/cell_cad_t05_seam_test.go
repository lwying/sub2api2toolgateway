//go:build unit

package service

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func (a *Account) applyCellGatewayAccount(ca *cellgateway.CellAccount) {
	if a == nil || ca == nil {
		return
	}
	a.ID = ca.ID
	if ca.Name != "" {
		a.Name = ca.Name
	}
	if ca.Platform != "" {
		a.Platform = ca.Platform
	}
	if ca.Type != "" {
		a.Type = ca.Type
	}
	if ca.Status != "" {
		a.Status = ca.Status
	}
	a.Schedulable = ca.Schedulable
	if ca.Concurrency > 0 {
		a.Concurrency = ca.Concurrency
	}
	if ca.GroupIDs != nil {
		a.GroupIDs = append([]int64(nil), ca.GroupIDs...)
	}
	if ca.Credentials != nil {
		a.Credentials = ca.Credentials
	}
	if ca.Extra != nil {
		a.Extra = ca.Extra
	}
}

func TestStickyOnlyB4_LegacyUnstampedSyncKeyNeverShadowsGroupPolicy(t *testing.T) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	obs := now.Add(-time.Minute).Format(time.RFC3339Nano)
	futureReset := now.Add(2 * time.Hour).Format(time.RFC3339Nano)

	groupPolicy80 := &CellStickyPolicy{EnterPercent: 80.0, ExitPercent: 75.0}

	// Simulate a pre-upgrade Cell account whose accounts.extra has nodeadm-synced
	// sticky_only_enter_percent=85 without sticky_only_override_source="admin".
	a := lifecycleTestAccount()
	a.Extra["cell_id"] = "cell-legacy-sync"
	a.Extra["sticky_only_enter_percent"] = 85.0
	a.Extra["sticky_only_exit_percent"] = 75.0
	a.Extra["upstream_health"] = map[string]any{"state": "available", "sticky_only": false}
	a.Extra["quota_snapshot"] = map[string]any{
		"windows": []any{
			map[string]any{
				"kind":        "five_hour",
				"utilization": 82.0,
				"freshness":   "fresh",
				"observed_at": obs,
				"resets_at":   futureReset,
			},
		},
	}

	// Query 1 (intrinsic lifecycle projection): uses node baseline 85/75 -> not sticky at 82%.
	require.False(t, a.CellStickyOnly(now, nil), "intrinsic projection should use 85% baseline")

	// Query 2 (traffic-group admission): group 80/75 MUST win over unstamped legacy 85/75!
	require.True(t, a.CellStickyOnly(now, groupPolicy80), "legacy unstamped sticky_only_* must never shadow group 80/75 policy")
	require.False(t, a.CellAdmits(CellPost{New: true, StickyPolicy: groupPolicy80}, now))

	// Explicit admin override (stamped sticky_only_override_source="admin") DOES override group 80/75.
	a.Extra["sticky_only_enter_percent"] = 84.0
	a.Extra["sticky_only_override_source"] = "admin"
	require.False(t, a.CellStickyOnly(now, groupPolicy80), "stamped admin override 84% overrides group 80% at 82% util")
}

func TestStickyOnlyB4_GroupLooserThanPhysicalNodeClampsToPhysicalFloor(t *testing.T) {
	parsedDesc := ParseCellStickyPolicyFromGroupDescription("Loose group [sticky_only:90/80]")
	require.NotNil(t, parsedDesc, "group sticky policy 90/80 must parse so it can be clamped to physical Cell floor")
	require.Equal(t, 90.0, parsedDesc.EnterPercent)
	require.Equal(t, 80.0, parsedDesc.ExitPercent)

	repo := newMockSettingRepo()
	repo.data[SettingKeyToolGatewayGroupStickyPolicies] = `{"77":{"enter_percent":90,"exit_percent":80}}`
	settingSvc := NewSettingService(repo, &config.Config{})
	p77 := settingSvc.GetToolGatewayGroupStickyPolicy(context.Background(), 77)
	require.NotNil(t, p77)
	require.Equal(t, 90.0, p77.EnterPercent)
	require.Equal(t, 80.0, p77.ExitPercent)

	a := lifecycleTestAccount()
	a.Extra["auth_mode"] = "login"
	a.Extra["node_sticky_only_enter_percent"] = 85.0
	a.Extra["node_sticky_only_exit_percent"] = 75.0

	// Physical node is (85, 75); group (90, 80) clamps to effectiveEnter=min(90,85)=85, effectiveExit=min(80,84)=80!
	eff := a.ResolveCellStickyPolicy(parsedDesc)
	require.Equal(t, 85.0, eff.EnterPercent)
	require.Equal(t, 80.0, eff.ExitPercent)
}

func TestStickyOnlyB4_ResetJitterDoesNotLockNonStickyAccountWithoutUtilization(t *testing.T) {
	resetTime := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	inJitter := resetTime.Add(30 * time.Second) // jitter is in [60s, 300s]

	makeNoUtilCell := func(wasSticky bool) *Account {
		a := lifecycleTestAccount()
		a.Extra["cell_id"] = "cell-no-util"
		a.Extra["upstream_health"] = map[string]any{"state": "available", "sticky_only": wasSticky}
		a.Extra["quota_snapshot"] = map[string]any{
			"windows": []any{
				map[string]any{
					"kind":        "five_hour",
					"freshness":   "stale",
					"observed_at": resetTime.Add(-10 * time.Minute).Format(time.RFC3339Nano),
					"resets_at":   resetTime.Format(time.RFC3339Nano),
				},
			},
		}
		return a
	}

	require.False(t, makeNoUtilCell(false).CellStickyOnly(inJitter, nil), "non-sticky Cell without utilization must NOT be locked into sticky mode during reset jitter")
	require.True(t, makeNoUtilCell(true).CellStickyOnly(inJitter, nil), "previously sticky Cell without utilization must remain held during reset jitter")
}

func TestSyncProjection_WritesNodeStickyKeysNotAdminOverrideKeys(t *testing.T) {
	enter82, exit75 := 82.0, 75.0
	withSticky := ToolGatewaySyncCellInput{
		CellID:                 "cell-01",
		StickyOnlyEnterPercent: &enter82,
		StickyOnlyExitPercent:  &exit75,
	}
	proj := withSticky.Projection()
	require.Equal(t, 82.0, proj["node_sticky_only_enter_percent"])
	require.Equal(t, 75.0, proj["node_sticky_only_exit_percent"])
	_, hasAdminEnter := proj["sticky_only_enter_percent"]
	_, hasAdminExit := proj["sticky_only_exit_percent"]
	require.False(t, hasAdminEnter, "node sync must never overwrite admin sticky_only_enter_percent")
	require.False(t, hasAdminExit, "node sync must never overwrite admin sticky_only_exit_percent")

	withoutSticky := ToolGatewaySyncCellInput{CellID: "cell-01"}
	projCleared := withoutSticky.Projection()
	valEnter, existsEnter := projCleared["node_sticky_only_enter_percent"]
	valExit, existsExit := projCleared["node_sticky_only_exit_percent"]
	require.True(t, existsEnter && valEnter == nil, "omitted node sticky enter must set nil in patch to clear stale value")
	require.True(t, existsExit && valExit == nil, "omitted node sticky exit must set nil in patch to clear stale value")
}

func TestAdminAccountWritesStampStickyOverrideSourceAdmin(t *testing.T) {
	repo := &longContextBillingRepoStub{}
	admin := &adminServiceImpl{accountRepo: repo}

	created, err := admin.CreateAccount(context.Background(), &CreateAccountInput{
		Name:                 "cell-admin-override",
		Platform:             PlatformAnthropic,
		Type:                 AccountTypeAPIKey,
		Credentials:          map[string]any{"base_url": "https://node.example", "api_key": "agw_key"},
		Extra:                map[string]any{"tool_gateway_mode": true, "cell_id": "cell-01", "sticky_only_enter_percent": 82.0, "node_sticky_only_enter_percent": 85.0},
		SkipDefaultGroupBind: true,
	})
	require.NoError(t, err)
	require.Equal(t, "admin", created.Extra["sticky_only_override_source"])
	_, hasForgedNodeKey := created.Extra["node_sticky_only_enter_percent"]
	require.False(t, hasForgedNodeKey, "admin create must strip managed node_sticky_only_* keys")

	// Simulate node sync having populated node_sticky_only_enter_percent=85.0 on stored account.
	repo.account.Extra["node_sticky_only_enter_percent"] = 85.0

	// UpdateAccount clearing admin override removes sticky_only_override_source while preserving node_sticky_only_enter_percent!
	updated, err := admin.UpdateAccount(context.Background(), created.ID, &UpdateAccountInput{
		Extra: map[string]any{},
	})
	require.NoError(t, err)
	_, hasSourceAfterClear := updated.Extra["sticky_only_override_source"]
	require.False(t, hasSourceAfterClear)
	require.Equal(t, 85.0, updated.Extra["node_sticky_only_enter_percent"])

	// UpdateAccountExtra setting sticky_only_enter_percent stamps sticky_only_override_source="admin".
	var capturedExtraPatch map[string]any
	extraRepo := &extraUpdateAccountRepoStub{
		onUpdateExtra: func(_ int64, updates map[string]any) {
			capturedExtraPatch = updates
		},
	}
	adminExtra := &adminServiceImpl{accountRepo: extraRepo}
	require.NoError(t, adminExtra.UpdateAccountExtra(context.Background(), created.ID, map[string]any{
		"sticky_only_enter_percent":      81.0,
		"node_sticky_only_enter_percent": 85.0,
	}))
	require.Equal(t, "admin", capturedExtraPatch["sticky_only_override_source"])
	_, hasManagedInPatch := capturedExtraPatch["node_sticky_only_enter_percent"]
	require.False(t, hasManagedInPatch)
}

type bulkStickyAccountRepoStub struct {
	AccountRepository
	accounts map[int64]*Account
}

func (r *bulkStickyAccountRepoStub) GetByID(_ context.Context, id int64) (*Account, error) {
	acc, ok := r.accounts[id]
	if !ok {
		return nil, ErrAccountNotFound
	}
	cp := *acc
	cp.Extra = mergeMap(nil, acc.Extra)
	return &cp, nil
}

func (r *bulkStickyAccountRepoStub) GetByIDs(_ context.Context, ids []int64) ([]*Account, error) {
	out := make([]*Account, 0, len(ids))
	for _, id := range ids {
		if acc, ok := r.accounts[id]; ok {
			cp := *acc
			cp.Extra = mergeMap(nil, acc.Extra)
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (r *bulkStickyAccountRepoStub) UpdateExtra(_ context.Context, id int64, updates map[string]any) error {
	acc, ok := r.accounts[id]
	if !ok {
		return ErrAccountNotFound
	}
	if acc.Extra == nil {
		acc.Extra = make(map[string]any)
	}
	for k, v := range updates {
		if v == nil {
			delete(acc.Extra, k)
		} else {
			acc.Extra[k] = v
		}
	}
	return nil
}

func (r *bulkStickyAccountRepoStub) BulkUpdate(_ context.Context, ids []int64, updates AccountBulkUpdate) (int64, error) {
	var count int64
	for _, id := range ids {
		acc, ok := r.accounts[id]
		if !ok {
			continue
		}
		if acc.Extra == nil {
			acc.Extra = make(map[string]any)
		}
		for k, v := range updates.Extra {
			if v == nil {
				delete(acc.Extra, k)
			} else {
				acc.Extra[k] = v
			}
		}
		count++
	}
	return count, nil
}

func TestAdminAccountExtraAndBulkUpdateStripSpoofedOverrideSourceAndHandlePartialClears(t *testing.T) {
	repo := &bulkStickyAccountRepoStub{
		accounts: map[int64]*Account{
			1: {
				ID:       1,
				Platform: PlatformAnthropic,
				Type:     AccountTypeAPIKey,
				Extra: map[string]any{
					"tool_gateway_mode":           true,
					"cell_id":                     "cell-01",
					"sticky_only_enter_percent":   82.0,
					"sticky_only_exit_percent":    72.0,
					"sticky_only_override_source": "admin",
				},
			},
			2: {
				ID:       2,
				Platform: PlatformAnthropic,
				Type:     AccountTypeAPIKey,
				Extra: map[string]any{
					"tool_gateway_mode":           true,
					"cell_id":                     "cell-02",
					"sticky_only_exit_percent":    72.0,
					"sticky_only_override_source": "admin",
				},
			},
			3: {
				ID:       3,
				Platform: PlatformAnthropic,
				Type:     AccountTypeAPIKey,
				Extra: map[string]any{
					"tool_gateway_mode":         true,
					"cell_id":                   "cell-03",
					"sticky_only_enter_percent": 85.0, // legacy unstamped sync key
				},
			},
		},
	}
	admin := &adminServiceImpl{accountRepo: repo}

	// 1. Spoof attempt via UpdateAccountExtra without touching sticky_only_* keys MUST NOT stamp "admin".
	require.NoError(t, admin.UpdateAccountExtra(context.Background(), 3, map[string]any{
		"sticky_only_override_source": "admin",
	}))
	_, spoofedOn3 := repo.accounts[3].Extra["sticky_only_override_source"]
	require.False(t, spoofedOn3, "UpdateAccountExtra must strip standalone sticky_only_override_source spoof")

	// 2. Spoof attempt via BulkUpdateAccounts without touching sticky_only_* keys MUST NOT stamp "admin".
	_, err := admin.BulkUpdateAccounts(context.Background(), &BulkUpdateAccountsInput{
		AccountIDs: []int64{3},
		Extra: map[string]any{
			"sticky_only_override_source": "admin",
		},
	})
	require.NoError(t, err)
	_, spoofedBulkOn3 := repo.accounts[3].Extra["sticky_only_override_source"]
	require.False(t, spoofedBulkOn3, "BulkUpdateAccounts must strip standalone sticky_only_override_source spoof")

	// 3. Partial bulk clear (clearing only sticky_only_exit_percent across accounts [1, 2]):
	// Account 1 still holds admin sticky_only_enter_percent=82.0 -> MUST preserve sticky_only_override_source="admin"!
	// Account 2 has no remaining admin sticky keys -> MUST clear sticky_only_override_source!
	_, err = admin.BulkUpdateAccounts(context.Background(), &BulkUpdateAccountsInput{
		AccountIDs: []int64{1, 2},
		Extra: map[string]any{
			"sticky_only_exit_percent": nil,
		},
	})
	require.NoError(t, err)
	require.Equal(t, 82.0, repo.accounts[1].Extra["sticky_only_enter_percent"])
	_, hasExit1 := repo.accounts[1].Extra["sticky_only_exit_percent"]
	require.False(t, hasExit1)
	require.Equal(t, "admin", repo.accounts[1].Extra["sticky_only_override_source"],
		"bulk partial clear must preserve sticky_only_override_source=admin when another admin sticky key remains")

	_, hasExit2 := repo.accounts[2].Extra["sticky_only_exit_percent"]
	require.False(t, hasExit2)
	_, hasSource2 := repo.accounts[2].Extra["sticky_only_override_source"]
	require.False(t, hasSource2,
		"bulk clear removing the last remaining admin sticky key must clear sticky_only_override_source")
}
