//go:build unit

package service

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/claude"
	gocache "github.com/patrickmn/go-cache"
	"github.com/stretchr/testify/require"
)

func TestToolGatewayAccount_IsModelSupportedBySubscriptionTier(t *testing.T) {
	proCell := &Account{
		ID:       1,
		Platform: PlatformAnthropic,
		Type:     AccountTypeAPIKey,
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"auth_mode":         "login",
			"subscription_type": "pro",
		},
	}
	maxCell := &Account{
		ID:       2,
		Platform: PlatformAnthropic,
		Type:     AccountTypeAPIKey,
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"auth_mode":         "login",
			"subscription_type": "max",
		},
	}
	proExtraUsageCell := &Account{
		ID:       3,
		Platform: PlatformAnthropic,
		Type:     AccountTypeAPIKey,
		Extra: map[string]any{
			"tool_gateway_mode":   true,
			"auth_mode":           "login",
			"subscription_type":   "pro",
			"extra_usage_enabled": true,
		},
	}
	quotaSnapshotMaxCell := &Account{
		ID:       4,
		Platform: PlatformAnthropic,
		Type:     AccountTypeAPIKey,
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"auth_mode":         "login",
			"quota_snapshot":    map[string]any{"subscription_type": "Claude Max"},
		},
	}
	envCell := &Account{
		ID:       5,
		Platform: PlatformAnthropic,
		Type:     AccountTypeAPIKey,
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"auth_mode":         "env",
		},
	}
	mappedProCell := &Account{
		ID:       6,
		Platform: PlatformAnthropic,
		Type:     AccountTypeAPIKey,
		Credentials: map[string]any{
			"model_mapping": map[string]any{
				"claude-mythos-5-2": "claude-mythos-5-2",
			},
		},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"auth_mode":         "login",
			"subscription_type": "pro",
		},
	}
	unprobedLoginCell := &Account{
		ID:       7,
		Platform: PlatformAnthropic,
		Type:     AccountTypeAPIKey,
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"auth_mode":         "login",
		},
	}

	// Pro: admits Pro models + dated snapshots + non-fable short aliases + implicit background Haiku 4.5, rejects Fable / Mythos / retired 4.5
	require.True(t, proCell.IsModelSupported("claude-sonnet-5-5"))
	require.True(t, proCell.IsModelSupported("claude-sonnet-5-5[1m]"))
	require.True(t, proCell.IsModelSupported("claude-sonnet-5-5-20260928"))
	require.True(t, proCell.IsModelSupported("claude-opus-4-6-20260206"))
	require.True(t, proCell.IsModelSupported("sonnet"))
	require.True(t, proCell.IsModelSupported("opus"))
	require.True(t, proCell.IsModelSupported("haiku"))
	require.False(t, proCell.IsModelSupported("fable"))
	require.True(t, proCell.IsModelSupported("claude-haiku-4-5-20251001"))
	require.True(t, proCell.IsModelSupported("claude-haiku-4-5"))
	require.True(t, proCell.IsModelSupported("claude-haiku-4-5[1M]"))
	require.False(t, proCell.IsModelSupported("claude-fable-5-2"))
	require.False(t, proCell.IsModelSupported("claude-fable-5-2-20261109"))
	require.False(t, proCell.IsModelSupported("claude-fable-5-2[1m]"))
	require.False(t, proCell.IsModelSupported("claude-fable-5-1"))
	require.False(t, proCell.IsModelSupported("claude-fable-5"))
	require.False(t, proCell.IsModelSupported("claude-mythos-5-2"))
	require.False(t, proCell.IsModelSupported("claude-opus-4-5-20251101"))
	require.False(t, proCell.IsModelSupported("claude-opus-4-5"))
	require.False(t, proCell.IsModelSupported("claude-sonnet-4-5-20250929"))
	require.False(t, proCell.IsModelSupported("claude-sonnet-4-5"))

	// Unprobed login cell conservatively behaves as Pro
	require.False(t, unprobedLoginCell.IsModelSupported("claude-fable-5-2"))
	require.True(t, unprobedLoginCell.IsModelSupported("claude-opus-5-5"))

	// Max / Team (via quota_snapshot fallback) / Pro+extra_usage_enabled admit Fable (incl. dated/short alias), still reject Mythos & 4.5
	for _, acct := range []*Account{maxCell, proExtraUsageCell, quotaSnapshotMaxCell} {
		require.True(t, acct.IsModelSupported("claude-fable-5-2"))
		require.True(t, acct.IsModelSupported("claude-fable-5-2-20261109"))
		require.True(t, acct.IsModelSupported("claude-fable-5-2[1m]"))
		require.True(t, acct.IsModelSupported("claude-fable-5-1"))
		require.True(t, acct.IsModelSupported("claude-fable-5"))
		require.True(t, acct.IsModelSupported("fable"))
		require.True(t, acct.IsModelSupported("claude-sonnet-5-5-20260928"))
		require.True(t, acct.IsModelSupported("claude-haiku-4-5-20251001"))
		require.False(t, acct.IsModelSupported("claude-mythos-5-2"))
		require.False(t, acct.IsModelSupported("claude-opus-4-5-20251101"))
	}

	// env Cell admits arbitrary models
	require.True(t, envCell.IsModelSupported("claude-mythos-5-2"))
	require.True(t, envCell.IsModelSupported("claude-fable-5-2"))
	require.True(t, envCell.IsModelSupported("custom-model"))

	// Explicit model_mapping always wins over subscription catalog
	require.True(t, mappedProCell.IsModelSupported("claude-mythos-5-2"))
	require.False(t, mappedProCell.IsModelSupported("claude-sonnet-5-5"))
}

func TestGatewayService_ToolGatewayCatalogModelNotFoundCooldownAndCacheInvalidation(t *testing.T) {
	groupID := int64(9701)
	repo := &modelsListAccountRepoStub{
		byGroup: map[int64][]Account{
			groupID: {
				{
					ID:          101,
					Platform:    PlatformAnthropic,
					Type:        AccountTypeAPIKey,
					Status:      StatusActive,
					Schedulable: true,
					Extra: map[string]any{
						"tool_gateway_mode": true,
						"auth_mode":         "login",
						"subscription_type": "pro",
					},
				},
			},
		},
	}

	svc := &GatewayService{
		accountRepo:        repo,
		modelsListCache:    gocache.New(time.Minute, time.Minute),
		modelsListCacheTTL: time.Minute,
	}

	// Warm cache: Pro catalog includes claude-opus-4-6 and excludes claude-fable-5-2.
	initial := svc.GetAvailableModels(context.Background(), &groupID, PlatformAnthropic)
	require.Contains(t, initial, "claude-opus-4-6")
	require.NotContains(t, initial, "claude-fable-5-2")
	require.Equal(t, int64(1), repo.listByGroupCalls.Load())

	// markCellModelNotFound must delegate to cellgateway Turnstile, invalidate modelsListCache immediately, and hide cooled-down model.
	now := time.Now()
	svc.markCellModelNotFound(101, "claude-opus-4-6[1m]", now)
	require.NotNil(t, svc.CellGateway())
	require.True(t, svc.CellGateway().IsModelNotFoundCooledDown(101, "claude-opus-4-6", now))
	afterCooldown := svc.GetAvailableModels(context.Background(), &groupID, PlatformAnthropic)
	require.NotContains(t, afterCooldown, "claude-opus-4-6")
	require.Contains(t, afterCooldown, "claude-sonnet-5-5")
	require.Equal(t, int64(2), repo.listByGroupCalls.Load())

	// Injected Turnstile shares the single authoritative cooldown tracker and invalidates cache via Hooks.OnModelNotFound.
	injected := cellgateway.New(nil, nil, nil)
	svc.SetCellGateway(injected)
	warmed := svc.GetAvailableModels(context.Background(), &groupID, PlatformAnthropic)
	require.Contains(t, warmed, "claude-sonnet-5-5")
	require.Equal(t, int64(2), repo.listByGroupCalls.Load(), "expected cache hit before OnModelNotFound")

	hooks := svc.BuildCellSegmentHooks(nil, nil, CellSegmentCallbacks{}, nil)
	hooks.OnModelNotFound(101, "claude-sonnet-5-5[1m]")
	require.True(t, injected.IsModelNotFoundCooledDown(101, "claude-sonnet-5-5", time.Now()))
	afterHook := svc.GetAvailableModels(context.Background(), &groupID, PlatformAnthropic)
	require.NotContains(t, afterHook, "claude-sonnet-5-5")
	require.Equal(t, int64(3), repo.listByGroupCalls.Load(), "OnModelNotFound must invalidate modelsListCache")
}

type staticAdminGroupRepoForSyncStub struct {
	AdminGroupRepository
	group *Group
}

func (r *staticAdminGroupRepoForSyncStub) GetByIDLite(_ context.Context, _ int64) (*Group, error) {
	return r.group, nil
}

func (r *staticAdminGroupRepoForSyncStub) GetByID(_ context.Context, _ int64) (*Group, error) {
	return r.group, nil
}

type ledgerBackedModelsAccountRepoStub struct {
	AccountRepository
	ledger *cellgateway.MemCellLedgerAdapter
}

func (r *ledgerBackedModelsAccountRepoStub) ListByGroupIDAndPlatform(ctx context.Context, groupID int64, _ string) ([]Account, error) {
	return r.ListSchedulableByGroupID(ctx, groupID)
}

func (r *ledgerBackedModelsAccountRepoStub) ListSchedulableByGroupID(ctx context.Context, groupID int64) ([]Account, error) {
	ids, err := r.ledger.CellIDs(ctx, groupID)
	if err != nil {
		return nil, err
	}
	out := make([]Account, 0, len(ids))
	for _, id := range ids {
		ca, err := r.ledger.GetAccount(ctx, id)
		if err != nil {
			return nil, err
		}
		var a Account
		a.applyCellGatewayAccount(ca)
		out = append(out, a)
	}
	return out, nil
}

func TestSyncToolGatewayCells_ImmediatelyInvalidatesModelsListCache(t *testing.T) {
	groupID := int64(9702)
	ledger := cellgateway.NewMemCellLedgerAdapter()
	ledger.PutGroup(cellgateway.MemGroup{ID: groupID, Name: "toolgateway-login-prod", Platform: PlatformAnthropic})
	ledger.PutAccount(cellgateway.CellAccount{
		ID:          201,
		Name:        "node-1/cell-1",
		Platform:    PlatformAnthropic,
		Type:        AccountTypeAPIKey,
		Status:      StatusActive,
		Schedulable: true,
		GroupIDs:    []int64{groupID},
		Credentials: map[string]any{"base_url": "https://node.example:8443", "api_key": "agw_key"},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"node_id":           "node-1",
			"cell_id":           "cell-1",
			"auth_mode":         "login",
			"subscription_type": "pro",
		},
	})
	gwSvc := &GatewayService{
		accountRepo:        &ledgerBackedModelsAccountRepoStub{ledger: ledger},
		modelsListCache:    gocache.New(time.Minute, time.Minute),
		modelsListCacheTTL: time.Minute,
	}

	// Warm /v1/models cache while account is "pro".
	before := gwSvc.GetAvailableModels(context.Background(), &groupID, PlatformAnthropic)
	require.NotContains(t, before, "claude-fable-5-2")
	require.Contains(t, before, "claude-sonnet-5-5")

	// Construct AdminService through the real ProvideAdminService wire provider.
	cfg := &config.Config{}
	adminSvc := ProvideAdminService(
		cfg, nil,
		&staticAdminGroupRepoForSyncStub{group: &Group{ID: groupID, Platform: PlatformAnthropic}},
		nil,
		nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
		gwSvc,
		ProvideCellGateway(cfg, ledger, nil),
		nil,
		nil,
	)
	syncer, ok := adminSvc.(ToolGatewaySyncService)
	require.True(t, ok)

	maxStr := "max"
	loginStr := "login"
	_, err := syncer.SyncToolGatewayCells(context.Background(), &ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         "node-1",
		IngressBaseURL: "https://node.example:8443",
		TargetGroupID:  groupID,
		SnapshotOnly:   true,
		Cells: []ToolGatewaySyncCellInput{
			{
				CellID:           "cell-1",
				AuthMode:         &loginStr,
				SubscriptionType: &maxStr,
			},
		},
	})
	require.NoError(t, err)

	// Without waiting for cache TTL expiry, GetAvailableModels must immediately show Fable 5.2!
	after := gwSvc.GetAvailableModels(context.Background(), &groupID, PlatformAnthropic)
	require.Contains(t, after, "claude-fable-5-2")
	require.Equal(t, claude.DefaultModelIDs()[0], after[0])
}

type extraUpdateAccountRepoStub struct {
	AccountRepository
	onUpdateExtra func(id int64, updates map[string]any)
}

func (r *extraUpdateAccountRepoStub) UpdateExtra(_ context.Context, id int64, updates map[string]any) error {
	if r.onUpdateExtra != nil {
		r.onUpdateExtra(id, updates)
	}
	return nil
}

func TestUpdateAccountExtra_ImmediatelyInvalidatesModelsListCache(t *testing.T) {
	groupID := int64(9703)
	modelsRepo := &modelsListAccountRepoStub{
		byGroup: map[int64][]Account{
			groupID: {
				{
					ID:          301,
					Platform:    PlatformAnthropic,
					Type:        AccountTypeAPIKey,
					Status:      StatusActive,
					Schedulable: true,
					Extra: map[string]any{
						"tool_gateway_mode": true,
						"auth_mode":         "login",
						"subscription_type": "pro",
					},
				},
			},
		},
	}
	gwSvc := &GatewayService{
		accountRepo:        modelsRepo,
		modelsListCache:    gocache.New(time.Minute, time.Minute),
		modelsListCacheTTL: time.Minute,
	}

	before := gwSvc.GetAvailableModels(context.Background(), &groupID, PlatformAnthropic)
	require.NotContains(t, before, "claude-fable-5-2")

	adminSvc := &adminServiceImpl{
		accountRepo: &extraUpdateAccountRepoStub{
			onUpdateExtra: func(_ int64, updates map[string]any) {
				for k, v := range updates {
					modelsRepo.byGroup[groupID][0].Extra[k] = v
				}
			},
		},
		availableModelsCacheInvalidator: gwSvc,
	}

	require.NoError(t, adminSvc.UpdateAccountExtra(context.Background(), 301, map[string]any{
		"extra_usage_enabled": true,
	}))

	after := gwSvc.GetAvailableModels(context.Background(), &groupID, PlatformAnthropic)
	require.Contains(t, after, "claude-fable-5-2")
}

func TestToolGatewayCatalog_Sonnet46PermanentlyRetired(t *testing.T) {
	groupID := int64(9704)
	proCell := Account{
		ID:          401,
		Platform:    PlatformAnthropic,
		Type:        AccountTypeAPIKey,
		Status:      StatusActive,
		Schedulable: true,
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"auth_mode":         "login",
			"subscription_type": "pro",
		},
	}
	envCell := Account{
		ID:          402,
		Platform:    PlatformAnthropic,
		Type:        AccountTypeAPIKey,
		Status:      StatusActive,
		Schedulable: true,
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"auth_mode":         "env",
		},
	}
	repo := &modelsListAccountRepoStub{
		byGroup: map[int64][]Account{groupID: {proCell}},
	}
	svc := &GatewayService{accountRepo: repo}

	// Across all auth modes, claude-sonnet-4-6 is permanently retired on ToolGateway
	// without any clock cutoff scaffolding.
	models := svc.GetAvailableModels(context.Background(), &groupID, PlatformAnthropic)
	require.NotContains(t, models, "claude-sonnet-4-6")
	require.Contains(t, models, "claude-opus-5-6")
	require.Contains(t, models, "claude-sonnet-5-6")
	require.Len(t, models, 10)
	for _, cell := range []Account{proCell, envCell} {
		require.False(t, cell.IsModelSupported("claude-sonnet-4-6"))
		require.False(t, cell.IsModelSupported("claude-sonnet-4.6"))
		require.False(t, cell.IsModelSupported("claude-sonnet-4-6[1m]"))
		require.False(t, cell.IsModelSupported("claude-sonnet-4-6-20260218"))
		require.True(t, cell.IsModelSupported("claude-sonnet-5-5"))
	}
}

type catalogSchedulingRepoStub struct {
	*modelsListAccountRepoStub
}

func (r *catalogSchedulingRepoStub) ListSchedulableByGroupIDAndPlatforms(ctx context.Context, groupID int64, platforms []string) ([]Account, error) {
	all, err := r.ListSchedulableByGroupID(ctx, groupID)
	if err != nil {
		return nil, err
	}
	allowed := make(map[string]struct{}, len(platforms))
	for _, p := range platforms {
		allowed[p] = struct{}{}
	}
	out := make([]Account, 0, len(all))
	for _, acc := range all {
		if len(allowed) == 0 {
			out = append(out, acc)
			continue
		}
		if _, ok := allowed[acc.Platform]; ok {
			out = append(out, acc)
		}
	}
	return out, nil
}

func TestToolGatewayCatalog_CompositeClaimStrengthAndSelectAccountWithLoadAwareness(t *testing.T) {
	proCell := &Account{
		ID:          501,
		Platform:    PlatformAnthropic,
		Type:        AccountTypeAPIKey,
		Status:      StatusActive,
		Schedulable: true,
		Priority:    1,
		Concurrency: 4,
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"auth_mode":         "login",
			"subscription_type": "pro",
		},
		AccountGroups: []AccountGroup{{AccountID: 501, GroupID: 9705}},
	}
	maxCell := &Account{
		ID:          502,
		Platform:    PlatformAnthropic,
		Type:        AccountTypeAPIKey,
		Status:      StatusActive,
		Schedulable: true,
		Priority:    10,
		Concurrency: 4,
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"auth_mode":         "login",
			"subscription_type": "max",
		},
		AccountGroups: []AccountGroup{{AccountID: 502, GroupID: 9705}},
	}

	require.Equal(t, CompositeClaimNone, CompositeAccountClaimStrength(proCell, "claude-fable-5-2"))
	require.Equal(t, CompositeClaimExplicit, CompositeAccountClaimStrength(maxCell, "claude-fable-5-2"))
	require.Equal(t, CompositeClaimExplicit, CompositeAccountClaimStrength(proCell, "claude-haiku-4-5-20251001"))

	// Ordinary SelectAccountWithLoadAwareness path must also skip Pro for Fable and select Max.
	groupID := int64(9705)
	repo := &catalogSchedulingRepoStub{
		modelsListAccountRepoStub: &modelsListAccountRepoStub{
			byGroup: map[int64][]Account{groupID: {*proCell, *maxCell}},
		},
	}
	svc := &GatewayService{
		accountRepo: repo,
		groupRepo:   &staticAdminGroupRepoForSyncStub{group: &Group{ID: groupID, Platform: PlatformAnthropic, Status: StatusActive}},
	}
	res, err := svc.SelectAccountWithLoadAwareness(context.Background(), &groupID, "", "claude-fable-5-2[1m]", nil, "", 0)
	require.NoError(t, err)
	require.NotNil(t, res)
	require.Equal(t, maxCell.ID, res.Account.ID)

	// Pure Pro group on SelectAccountWithLoadAwareness rejects Fable and admits background Haiku 4.5.
	proOnlyGroupID := int64(9706)
	proOnly := *proCell
	proOnly.AccountGroups = []AccountGroup{{AccountID: 501, GroupID: proOnlyGroupID}}
	repo.byGroup[proOnlyGroupID] = []Account{proOnly}
	svc.groupRepo = &staticAdminGroupRepoForSyncStub{group: &Group{ID: proOnlyGroupID, Platform: PlatformAnthropic, Status: StatusActive}}

	_, err = svc.SelectAccountWithLoadAwareness(context.Background(), &proOnlyGroupID, "", "claude-fable-5-2", nil, "", 0)
	require.Error(t, err)

	haikuRes, err := svc.SelectAccountWithLoadAwareness(context.Background(), &proOnlyGroupID, "", "claude-haiku-4-5-20251001", nil, "", 0)
	require.NoError(t, err)
	require.NotNil(t, haikuRes)
	require.Equal(t, proOnly.ID, haikuRes.Account.ID)
}
