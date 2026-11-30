package service

import (
	"context"
	"maps"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

type toolGatewaySyncAccountRepo struct {
	AccountRepository
	mu                      sync.Mutex
	nextID                  int64
	accounts                map[int64]*Account
	clearTempUnschedulables []int64
}

func newToolGatewaySyncAccountRepo() *toolGatewaySyncAccountRepo {
	return &toolGatewaySyncAccountRepo{
		nextID:   100,
		accounts: make(map[int64]*Account),
	}
}

func cloneTestAccount(src *Account) *Account {
	if src == nil {
		return nil
	}
	cp := *src
	if src.Credentials != nil {
		cp.Credentials = maps.Clone(src.Credentials)
	}
	if src.Extra != nil {
		cp.Extra = maps.Clone(src.Extra)
	}
	if src.GroupIDs != nil {
		cp.GroupIDs = append([]int64(nil), src.GroupIDs...)
	}
	return &cp
}

func (r *toolGatewaySyncAccountRepo) Create(_ context.Context, account *Account) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nextID++
	account.ID = r.nextID
	r.accounts[account.ID] = cloneTestAccount(account)
	return nil
}

func (r *toolGatewaySyncAccountRepo) GetByID(_ context.Context, id int64) (*Account, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	acc, ok := r.accounts[id]
	if !ok {
		return nil, ErrAccountNotFound
	}
	return cloneTestAccount(acc), nil
}

func (r *toolGatewaySyncAccountRepo) Update(_ context.Context, account *Account) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	existing, ok := r.accounts[account.ID]
	if !ok {
		return ErrAccountNotFound
	}
	cp := cloneTestAccount(account)
	if cp.GroupIDs == nil && existing.GroupIDs != nil {
		cp.GroupIDs = append([]int64(nil), existing.GroupIDs...)
	}
	r.accounts[account.ID] = cp
	return nil
}

func (r *toolGatewaySyncAccountRepo) BindGroups(_ context.Context, accountID int64, groupIDs []int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	acc, ok := r.accounts[accountID]
	if !ok {
		return ErrAccountNotFound
	}
	acc.GroupIDs = append([]int64(nil), groupIDs...)
	return nil
}

func (r *toolGatewaySyncAccountRepo) SetSchedulable(_ context.Context, id int64, schedulable bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	acc, ok := r.accounts[id]
	if !ok {
		return ErrAccountNotFound
	}
	acc.Schedulable = schedulable
	return nil
}

func (r *toolGatewaySyncAccountRepo) ClearTempUnschedulable(_ context.Context, id int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.clearTempUnschedulables = append(r.clearTempUnschedulables, id)
	return nil
}

func (r *toolGatewaySyncAccountRepo) FindByExtraField(_ context.Context, key string, value any) ([]Account, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []Account
	for _, acc := range r.accounts {
		if acc.Extra != nil && acc.Extra[key] == value {
			out = append(out, *cloneTestAccount(acc))
		}
	}
	return out, nil
}

func (r *toolGatewaySyncAccountRepo) ListByGroup(_ context.Context, groupID int64) ([]Account, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []Account
	for _, acc := range r.accounts {
		for _, gid := range acc.GroupIDs {
			if gid == groupID {
				out = append(out, *cloneTestAccount(acc))
				break
			}
		}
	}
	return out, nil
}

func (r *toolGatewaySyncAccountRepo) Delete(_ context.Context, id int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.accounts, id)
	return nil
}

func (r *toolGatewaySyncAccountRepo) ListShadowsByParent(_ context.Context, _ int64) ([]*Account, error) {
	return nil, nil
}

type toolGatewaySyncGroupRepo struct {
	GroupRepository
	groups map[int64]*Group
}

func (r *toolGatewaySyncGroupRepo) GetByID(_ context.Context, id int64) (*Group, error) {
	g, ok := r.groups[id]
	if !ok {
		return nil, ErrGroupNotFound
	}
	cp := *g
	return &cp, nil
}

func (r *toolGatewaySyncGroupRepo) GetByIDLite(ctx context.Context, id int64) (*Group, error) {
	return r.GetByID(ctx, id)
}

func TestToolGatewaySyncIdempotentImportAndStatusTransitions(t *testing.T) {
	ctx := context.Background()
	accountRepo := newToolGatewaySyncAccountRepo()
	groupRepo := &toolGatewaySyncGroupRepo{
		groups: map[int64]*Group{
			7: {ID: 7, Name: "claude-cells", Platform: PlatformAnthropic, Status: StatusActive},
			8: {ID: 8, Name: "openai-only", Platform: PlatformOpenAI, Status: StatusActive},
		},
	}
	var svc AdminService = &adminServiceImpl{
		accountRepo: accountRepo,
		groupRepo:   groupRepo,
	}
	syncer, ok := svc.(ToolGatewaySyncService)
	require.True(t, ok, "adminServiceImpl must implement ToolGatewaySyncService")

	bundle := &ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         "us-node-01",
		IngressBaseURL: "https://198.51.100.10:8443/",
		TargetGroupID:  7,
		Cells: []ToolGatewaySyncCellInput{
			{CellID: "cell-01", Name: "us-node-01/cell-01", APIKey: "agw_cell_key_01", Concurrency: 1, Schedulable: boolPtr(true)},
			{CellID: "cell-02", Name: "us-node-01/cell-02", APIKey: "agw_cell_key_02", Concurrency: 0, Schedulable: boolPtr(true)},
			{CellID: "cell-03", Name: "us-node-01/cell-03", APIKey: "agw_cell_key_03", Concurrency: 1, Schedulable: boolPtr(false), Reason: "draining"},
		},
	}

	// 1. First import creates 3 ToolGateway accounts bound to group 7 with normalized concurrency & HTTPS origin.
	res1, err := syncer.SyncToolGatewayCells(ctx, bundle)
	require.NoError(t, err)
	require.Equal(t, 3, res1.Created)
	require.Equal(t, 0, res1.Updated)
	require.Equal(t, 0, res1.Skipped)
	require.Len(t, accountRepo.accounts, 3)

	// 2. Second identical import updates 3 accounts in-place without creating duplicates.
	res2, err := syncer.SyncToolGatewayCells(ctx, bundle)
	require.NoError(t, err)
	require.Equal(t, 0, res2.Created)
	require.Equal(t, 3, res2.Updated)
	require.Equal(t, 0, res2.Skipped)
	require.Len(t, accountRepo.accounts, 3)

	var cell02Before *Account
	for _, acc := range accountRepo.accounts {
		require.True(t, acc.IsToolGateway())
		require.Equal(t, []int64{7}, acc.GroupIDs)
		require.Equal(t, 1, acc.Concurrency)
		require.Equal(t, "https://198.51.100.10:8443", acc.GetCredential("base_url"))
		if acc.Extra["cell_id"] == "cell-02" {
			cell02Before = cloneTestAccount(acc)
			require.True(t, acc.Schedulable)
		}
		if acc.Extra["cell_id"] == "cell-03" {
			require.False(t, acc.Schedulable)
			require.Equal(t, "draining", acc.Extra["sync_reason"])
		}
	}
	require.NotNil(t, cell02Before)
	digestBefore := cellTarget(cell02Before)

	// 3. Status-only sync (api_key omitted) pauses cell-02 on drift/drain, preserves api_key & target_digest,
	// and skips an unregistered cell-04 without failing the batch.
	res3, err := syncer.SyncToolGatewayCells(ctx, &ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         "us-node-01",
		IngressBaseURL: "https://198.51.100.10:8443",
		TargetGroupID:  7,
		Cells: []ToolGatewaySyncCellInput{
			{CellID: "cell-02", Schedulable: boolPtr(false), Reason: "egress_drift"},
			{CellID: "cell-04", Schedulable: boolPtr(true)},
		},
	})
	require.NoError(t, err)
	require.Equal(t, 0, res3.Created)
	require.Equal(t, 1, res3.Updated)
	require.Equal(t, 1, res3.Skipped)
	require.Equal(t, "skipped_unregistered", res3.Items[1].Action)

	cell02Paused, err := accountRepo.GetByID(ctx, cell02Before.ID)
	require.NoError(t, err)
	require.False(t, cell02Paused.Schedulable)
	require.Equal(t, "egress_drift", cell02Paused.Extra["sync_reason"])
	require.Equal(t, "agw_cell_key_02", cell02Paused.GetCredential("api_key"))
	digestPaused := cellTarget(cell02Paused)
	require.Equal(t, digestBefore, digestPaused, "status-only sync must never alter cellTarget digest")

	// 4. Recovery status-only sync flips cell-02 back to schedulable=true and clears temp unschedulable state.
	res4, err := syncer.SyncToolGatewayCells(ctx, &ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         "us-node-01",
		IngressBaseURL: "https://198.51.100.10:8443",
		TargetGroupID:  7,
		Cells: []ToolGatewaySyncCellInput{
			{CellID: "cell-02", Schedulable: boolPtr(true), Reason: "ready"},
		},
	})
	require.NoError(t, err)
	require.Equal(t, 1, res4.Updated)
	cell02Ready, err := accountRepo.GetByID(ctx, cell02Before.ID)
	require.NoError(t, err)
	require.True(t, cell02Ready.Schedulable)
	require.Contains(t, accountRepo.clearTempUnschedulables, cell02Before.ID)
	digestReady := cellTarget(cell02Ready)
	require.Equal(t, digestBefore, digestReady)

	// 5. Explicit key rotation updates credentials.api_key and advances cellTarget digest.
	_, err = syncer.SyncToolGatewayCells(ctx, &ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         "us-node-01",
		IngressBaseURL: "https://198.51.100.10:8443",
		TargetGroupID:  7,
		Cells: []ToolGatewaySyncCellInput{
			{CellID: "cell-02", APIKey: "agw_cell_key_02_rotated", Schedulable: boolPtr(true)},
		},
	})
	require.NoError(t, err)
	cell02Rotated, err := accountRepo.GetByID(ctx, cell02Before.ID)
	require.NoError(t, err)
	require.Equal(t, "agw_cell_key_02_rotated", cell02Rotated.GetCredential("api_key"))
	digestRotated := cellTarget(cell02Rotated)
	require.NotEqual(t, digestBefore, digestRotated)

	// 6. Adopt a legacy manual S3-05 ToolGateway account (no node_id) by (base_url, cell_id),
	// reject alias registration under another node_id, reject keyless origin change, and reject mixed groups.
	manualAcc := &Account{
		Name:        "manual-cell-09",
		Platform:    PlatformAnthropic,
		Type:        AccountTypeAPIKey,
		Status:      StatusActive,
		Schedulable: true,
		Concurrency: 1,
		GroupIDs:    []int64{7},
		Credentials: map[string]any{"base_url": "https://198.51.100.10:8443", "api_key": "agw_manual_09"},
		Extra:       map[string]any{"tool_gateway_mode": true, "cell_id": "cell-09"},
	}
	require.NoError(t, accountRepo.Create(ctx, manualAcc))

	adoptRes, err := syncer.SyncToolGatewayCells(ctx, &ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         "us-node-01",
		IngressBaseURL: "https://198.51.100.10:8443",
		TargetGroupID:  7,
		Cells: []ToolGatewaySyncCellInput{
			{CellID: "cell-09", Schedulable: boolPtr(false), Reason: "stopped"},
		},
	})
	require.NoError(t, err)
	require.Equal(t, 0, adoptRes.Created)
	require.Equal(t, 1, adoptRes.Updated)
	adopted, err := accountRepo.GetByID(ctx, manualAcc.ID)
	require.NoError(t, err)
	require.Equal(t, "us-node-01", adopted.Extra["node_id"])
	require.False(t, adopted.Schedulable)
	require.Equal(t, "agw_manual_09", adopted.GetCredential("api_key"))

	// Alias conflict under a different node_id for same (base_url, cell_id).
	_, err = syncer.SyncToolGatewayCells(ctx, &ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         "us-node-02",
		IngressBaseURL: "https://198.51.100.10:8443",
		TargetGroupID:  7,
		Cells: []ToolGatewaySyncCellInput{
			{CellID: "cell-09", APIKey: "agw_manual_09", Schedulable: boolPtr(true)},
		},
	})
	require.Error(t, err)

	// Keyless origin change must fail closed instead of silently ignoring or breaking target_digest.
	_, err = syncer.SyncToolGatewayCells(ctx, &ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         "us-node-01",
		IngressBaseURL: "https://198.51.100.99:8443",
		TargetGroupID:  7,
		Cells: []ToolGatewaySyncCellInput{
			{CellID: "cell-09", Schedulable: boolPtr(true)},
		},
	})
	require.Error(t, err)

	// Mixed group with an ordinary non-ToolGateway account is rejected.
	groupRepo.groups[9] = &Group{ID: 9, Name: "mixed-anthropic", Platform: PlatformAnthropic, Status: StatusActive}
	require.NoError(t, accountRepo.Create(ctx, &Account{
		Name:     "ordinary-oauth",
		Platform: PlatformAnthropic,
		Type:     AccountTypeOAuth,
		Status:   StatusActive,
		GroupIDs: []int64{9},
	}))
	_, err = syncer.SyncToolGatewayCells(ctx, &ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         "us-node-01",
		IngressBaseURL: "https://198.51.100.10:8443",
		TargetGroupID:  9,
		Cells: []ToolGatewaySyncCellInput{
			{CellID: "cell-10", APIKey: "agw_cell_10", Schedulable: boolPtr(true)},
		},
	})
	require.Error(t, err)

	// 7. Reject invalid schema_version, non-HTTPS URL, non-Anthropic group, and duplicate cell_id in one batch.
	for _, bad := range []*ToolGatewaySyncInput{
		{SchemaVersion: 2, NodeID: "n1", IngressBaseURL: "https://198.51.100.10:8443", TargetGroupID: 7, Cells: []ToolGatewaySyncCellInput{{CellID: "c1", APIKey: "k"}}},
		{SchemaVersion: 1, NodeID: "n1", IngressBaseURL: "http://198.51.100.10:8443", TargetGroupID: 7, Cells: []ToolGatewaySyncCellInput{{CellID: "c1", APIKey: "k"}}},
		{SchemaVersion: 1, NodeID: "n1", IngressBaseURL: "https://198.51.100.10:8443", TargetGroupID: 8, Cells: []ToolGatewaySyncCellInput{{CellID: "c1", APIKey: "k"}}},
		{SchemaVersion: 1, NodeID: "n1", IngressBaseURL: "https://198.51.100.10:8443", TargetGroupID: 7, Cells: []ToolGatewaySyncCellInput{{CellID: "c1", APIKey: "k"}, {CellID: "c1", APIKey: "k2"}}},
	} {
		_, err := syncer.SyncToolGatewayCells(ctx, bad)
		require.Error(t, err)
	}
}
