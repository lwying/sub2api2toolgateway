package service

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/stretchr/testify/require"
)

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

func newTestSyncAdminService(t *testing.T) (*adminServiceImpl, *cellgateway.MemCellLedgerAdapter) {
	t.Helper()
	ledger := cellgateway.NewMemCellLedgerAdapter()
	ledger.PutGroup(cellgateway.MemGroup{ID: 7, Name: "toolgateway-login-prod", Platform: PlatformAnthropic})
	ledger.PutGroup(cellgateway.MemGroup{ID: 8, Name: "openai-prod", Platform: PlatformOpenAI})
	cfg := &config.Config{
		Totp: config.TotpConfig{
			EncryptionKey:           strings.Repeat("42", 32),
			EncryptionKeyConfigured: true,
		},
	}
	svc := &adminServiceImpl{
		groupRepo: &toolGatewaySyncGroupRepo{
			groups: map[int64]*Group{
				7: {ID: 7, Name: "toolgateway-login-prod", Platform: PlatformAnthropic},
				8: {ID: 8, Name: "openai-prod", Platform: PlatformOpenAI},
			},
		},
		cfg: cfg,
	}
	svc.SetCellGateway(cellgateway.New(cfg, ledger, nil))
	return svc, ledger
}

func TestToolGatewaySyncMaxMainSessions(t *testing.T) {
	for _, tc := range []struct {
		name, capacity string
		want           int64
		wantConcur     int
		invalid        bool
	}{
		{"omitted", `"max_scopes":12`, 0, 12, false},
		{"zero", `"max_scopes":12,"max_main_sessions":0`, 0, 12, false},
		{"positive", `"max_scopes":12,"max_main_sessions":2`, 2, 2, false},
		{"upper boundary", `"max_scopes":64,"max_main_sessions":64`, 64, 64, false},
		{"without scopes", `"max_main_sessions":2`, 2, 2, false},
		{"negative", `"max_main_sessions":-1`, 0, 0, true},
		{"above 64", `"max_main_sessions":65`, 0, 0, true},
		{"above scopes", `"max_scopes":2,"max_main_sessions":3`, 0, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, ledger := newTestSyncAdminService(t)
			var cell ToolGatewaySyncCellInput
			require.NoError(t, json.Unmarshal([]byte(`{"cell_id":"cell-01","api_key":"agw_key_1",`+tc.capacity+`}`), &cell))
			input := ToolGatewaySyncInput{
				SchemaVersion:  1,
				NodeID:         "node-one",
				IngressBaseURL: "https://node.example",
				TargetGroupID:  7,
				Cells:          []ToolGatewaySyncCellInput{cell},
			}
			res, err := s.SyncToolGatewayCells(t.Context(), &input)
			if tc.invalid {
				require.Error(t, err)
				require.Equal(t, "INVALID_TOOL_GATEWAY_SYNC", infraerrors.Reason(err))
				ids, _ := ledger.CellIDs(t.Context(), 7)
				require.Empty(t, ids)
				return
			}
			require.NoError(t, err)
			acc, err := ledger.GetAccount(t.Context(), res.Items[0].AccountID)
			require.NoError(t, err)
			require.Equal(t, tc.want, cellgateway.ExtraInt64(acc.Extra, "max_main_sessions"))
			require.Equal(t, tc.wantConcur, acc.Concurrency)
		})
	}
}

func TestToolGatewaySyncValidatesBeforeStorage(t *testing.T) {
	s, ledger := newTestSyncAdminService(t)
	valid := ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         "node-one",
		IngressBaseURL: "https://node.example/",
		TargetGroupID:  7,
		Cells:          []ToolGatewaySyncCellInput{{CellID: "cell-01", APIKey: "fixture", Concurrency: 4, MaxScopes: 12}},
	}
	for _, mutate := range []func(*ToolGatewaySyncInput){
		func(b *ToolGatewaySyncInput) { b.SchemaVersion = 2 },
		func(b *ToolGatewaySyncInput) { b.NodeID = "" },
		func(b *ToolGatewaySyncInput) { b.IngressBaseURL = "http://node.example" },
		func(b *ToolGatewaySyncInput) { b.TargetGroupID = 8 },
		func(b *ToolGatewaySyncInput) { b.Cells = append(b.Cells, b.Cells[0]) },
		func(b *ToolGatewaySyncInput) { b.Cells = nil },
	} {
		v := valid
		mutate(&v)
		_, err := s.SyncToolGatewayCells(t.Context(), &v)
		require.Error(t, err)
		ids, _ := ledger.CellIDs(t.Context(), 7)
		require.Empty(t, ids)
	}

	res, err := s.SyncToolGatewayCells(t.Context(), &valid)
	require.NoError(t, err)
	accID := res.Items[0].AccountID
	acc, err := ledger.GetAccount(t.Context(), accID)
	require.NoError(t, err)
	require.Equal(t, "https://node.example", acc.Credential("base_url"))
	require.NotEmpty(t, acc.Credential("cell_key_ciphertext"))
	require.Equal(t, 12, acc.Concurrency)
	require.Equal(t, int64(12), cellgateway.ExtraInt64(acc.Extra, "max_scopes"))

	withControl := valid
	withControl.ControlBaseURL = "http://node.example"
	withControl.NodeControlToken = "fixture-token"
	_, err = s.SyncToolGatewayCells(t.Context(), &withControl)
	require.ErrorContains(t, err, "invalid control_base_url")

	for _, origin := range []string{"http://127.0.0.1:8080", "http://192.168.1.5:9090", "http://nodeadm:9090"} {
		withControl.ControlBaseURL = origin
		_, err = s.SyncToolGatewayCells(t.Context(), &withControl)
		require.NoError(t, err)
		acc, err = ledger.GetAccount(t.Context(), accID)
		require.NoError(t, err)
		require.Equal(t, origin, acc.Credential("control_base_url"))
	}

	// Partial control config on non-snapshot sync clears control credentials;
	// on snapshot_only sync it omits control credentials without clearing existing ones.
	for _, missingURL := range []bool{false, true} {
		partial := withControl
		partial.SnapshotOnly = false
		if missingURL {
			partial.ControlBaseURL = ""
		} else {
			partial.NodeControlToken = ""
		}
		_, err = s.SyncToolGatewayCells(t.Context(), &partial)
		require.NoError(t, err)
		acc, err = ledger.GetAccount(t.Context(), accID)
		require.NoError(t, err)
		require.Empty(t, acc.Credential("control_base_url"))
		require.Empty(t, acc.Credential("node_control_token"))
	}

	s.cfg.Totp.EncryptionKeyConfigured = false
	_, err = s.SyncToolGatewayCells(t.Context(), &valid)
	require.Error(t, err)
}

type captureCarryoverAttrRepo struct {
	calledGroupSets [][]int64
}

func (r *captureCarryoverAttrRepo) ResolveCarryoverAttribution(_ context.Context, groupIDs []int64, _ int64, _ string, _ time.Time) (*ToolGatewayCarryoverAttribution, error) {
	cp := append([]int64(nil), groupIDs...)
	r.calledGroupSets = append(r.calledGroupSets, cp)
	return nil, ErrCarryoverAttributionNotFound
}

type noopCarryoverBillingRepo struct {
	UsageBillingRepository
}

func (*noopCarryoverBillingRepo) Apply(_ context.Context, _ *UsageBillingCommand) (*UsageBillingApplyResult, error) {
	return &UsageBillingApplyResult{Applied: true}, nil
}

func TestToolGatewaySyncPreservesPerCellGroups(t *testing.T) {
	s, ledger := newTestSyncAdminService(t)
	// Add a second production group (9) and a non-production staging/test group (10).
	ledger.PutGroup(cellgateway.MemGroup{ID: 9, Name: "toolgateway-env-prod", Platform: PlatformAnthropic})
	ledger.PutGroup(cellgateway.MemGroup{ID: 10, Name: "toolgateway-test", Description: "non-prod staging", Platform: PlatformAnthropic})
	gRepo := s.groupRepo.(*toolGatewaySyncGroupRepo)
	gRepo.groups[9] = &Group{ID: 9, Name: "toolgateway-env-prod", Platform: PlatformAnthropic}
	gRepo.groups[10] = &Group{ID: 10, Name: "toolgateway-test", Description: "non-prod staging", Platform: PlatformAnthropic}

	ready := true
	loginMode := "login"
	nonRes := true

	// 1. Register cell-01 into initial group 7.
	res, err := s.SyncToolGatewayCells(t.Context(), &ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         "us-node-01",
		IngressBaseURL: "https://us-node.example",
		TargetGroupID:  7,
		Cells: []ToolGatewaySyncCellInput{{
			CellID:          "cell-01",
			Name:            "us-node-01/us-login-01",
			APIKey:          "agw_key_c1_v1",
			AuthMode:        &loginMode,
			NodeSchedulable: &ready,
			Revision:        1,
		}},
	})
	require.NoError(t, err)
	require.Equal(t, 1, res.Created)
	c1ID := res.Items[0].AccountID

	// 2. Admin moves cell-01 from group 7 to group 9 in sub2api.
	ledger.BindAccountGroups(c1ID, []int64{9})

	// 3. Keyless status sync with node default TargetGroupID=7 MUST succeed (no 409)
	//    and keep cell-01 in group 9.
	res, err = s.SyncToolGatewayCells(t.Context(), &ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         "us-node-01",
		IngressBaseURL: "https://us-node.example",
		TargetGroupID:  7,
		SnapshotOnly:   true,
		Cells: []ToolGatewaySyncCellInput{{
			CellID:          "cell-01",
			NodeSchedulable: &ready,
			Revision:        2,
		}},
	})
	require.NoError(t, err)
	require.Equal(t, 1, res.Updated)
	c1Acc, err := ledger.GetAccount(t.Context(), c1ID)
	require.NoError(t, err)
	require.Equal(t, []int64{9}, c1Acc.GroupIDs)

	// 4. Mixed batch: cell-01 (existing in group 9) rotates its API key AND cell-02 (brand new)
	//    registers with TargetGroupID=7 -> cell-01 stays in group 9; cell-02 gets initial group 7.
	res, err = s.SyncToolGatewayCells(t.Context(), &ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         "us-node-01",
		IngressBaseURL: "https://us-node.example",
		TargetGroupID:  7,
		Cells: []ToolGatewaySyncCellInput{
			{
				CellID:          "cell-01",
				Name:            "us-node-01/us-login-01",
				APIKey:          "agw_key_c1_v2",
				NodeSchedulable: &ready,
				Revision:        3,
			},
			{
				CellID:          "cell-02",
				Name:            "us-node-01/us-login-02",
				APIKey:          "agw_key_c2_v1",
				AuthMode:        &loginMode,
				NodeSchedulable: &ready,
				Revision:        1,
			},
		},
	})
	require.NoError(t, err)
	require.Equal(t, 1, res.Created)
	require.Equal(t, 1, res.Updated)
	c1Acc, err = ledger.GetAccount(t.Context(), c1ID)
	require.NoError(t, err)
	require.Equal(t, []int64{9}, c1Acc.GroupIDs, "key rotation must preserve existing per-cell group")
	c2Acc, err := ledger.GetAccount(t.Context(), res.Items[1].AccountID)
	require.NoError(t, err)
	require.Equal(t, []int64{7}, c2Acc.GroupIDs, "new cell must bind to initial target_group_id")

	// 5. RC-05 non_residential_test evaluates against the cell's ACTUAL groups, not batch.TargetGroupID.
	//    5a. Create non_residential_test cell in prod group 7 -> blocked.
	res, err = s.SyncToolGatewayCells(t.Context(), &ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         "us-node-01",
		IngressBaseURL: "https://us-node.example",
		TargetGroupID:  7,
		Cells: []ToolGatewaySyncCellInput{{
			CellID:             "cell-nonres",
			Name:               "us-node-01/nonres",
			APIKey:             "agw_key_nonres",
			AuthMode:           &loginMode,
			NonResidentialTest: &nonRes,
			NodeSchedulable:    &ready,
			Revision:           1,
		}},
	})
	require.NoError(t, err)
	nonResID := res.Items[0].AccountID
	nonResAcc, err := ledger.GetAccount(t.Context(), nonResID)
	require.NoError(t, err)
	require.True(t, cellgateway.ExtraBool(nonResAcc.Extra, "non_residential_test_blocked"))

	//    5b. Admin moves cell-nonres to non-prod test group 10; next sync still has node default TargetGroupID=7 -> must unblock!
	ledger.BindAccountGroups(nonResID, []int64{10})
	_, err = s.SyncToolGatewayCells(t.Context(), &ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         "us-node-01",
		IngressBaseURL: "https://us-node.example",
		TargetGroupID:  7,
		SnapshotOnly:   true,
		Cells: []ToolGatewaySyncCellInput{{
			CellID:             "cell-nonres",
			AuthMode:           &loginMode,
			NonResidentialTest: &nonRes,
			NodeSchedulable:    &ready,
			Revision:           2,
		}},
	})
	require.NoError(t, err)
	nonResAcc, err = ledger.GetAccount(t.Context(), nonResID)
	require.NoError(t, err)
	require.False(t, cellgateway.ExtraBool(nonResAcc.Extra, "non_residential_test_blocked"), "moving to non-prod group must unblock even when node default group is prod")
	// Admin re-enables schedulability in the non-prod group so 5c genuinely proves true -> false transition!
	_, _, err = ledger.SetCellSchedulable(t.Context(), nonResID, true)
	require.NoError(t, err)
	nonResAcc, err = ledger.GetAccount(t.Context(), nonResID)
	require.NoError(t, err)
	require.True(t, nonResAcc.Schedulable)

	//    5c. Admin moves cell-nonres back to prod group 9; next sync uses non-prod TargetGroupID=10 -> must still block!
	ledger.BindAccountGroups(nonResID, []int64{9})
	_, err = s.SyncToolGatewayCells(t.Context(), &ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         "us-node-01",
		IngressBaseURL: "https://us-node.example",
		TargetGroupID:  10,
		SnapshotOnly:   true,
		Cells: []ToolGatewaySyncCellInput{{
			CellID:             "cell-nonres",
			AuthMode:           &loginMode,
			NonResidentialTest: &nonRes,
			NodeSchedulable:    &ready,
			Revision:           3,
		}},
	})
	require.NoError(t, err)
	nonResAcc, err = ledger.GetAccount(t.Context(), nonResID)
	require.NoError(t, err)
	require.True(t, cellgateway.ExtraBool(nonResAcc.Extra, "non_residential_test_blocked"), "cell in prod group must stay blocked even when node default group is non-prod")
	require.False(t, nonResAcc.Schedulable)

	// 6. Genuine identity conflict (wrong node_id on same origin/cell_id) still returns 409 TOOL_GATEWAY_SYNC_CONFLICT.
	_, err = s.SyncToolGatewayCells(t.Context(), &ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         "wrong-node-99",
		IngressBaseURL: "https://us-node.example",
		TargetGroupID:  7,
		Cells: []ToolGatewaySyncCellInput{{
			CellID: "cell-01",
			APIKey: "agw_key_c1_v2",
		}},
	})
	require.Error(t, err)
	require.Equal(t, "TOOL_GATEWAY_SYNC_CONFLICT", infraerrors.Reason(err))

	// 7. Legacy manual Cell (node_id == "") whose only prior group was deleted/inactive MUST bind TargetGroupID
	//    on keyed adoption (matching PostgreSQL's deleted_at IS NULL filter).
	legacyID := ledger.PutAccount(cellgateway.CellAccount{
		Name:        "manual-legacy-deleted-group",
		Platform:    PlatformAnthropic,
		Type:        cellgateway.AccountTypeAPIKey,
		Status:      cellgateway.StatusActive,
		Schedulable: true,
		GroupIDs:    []int64{99999}, // inactive/deleted group absent from m.groups
		Credentials: map[string]any{"base_url": "https://us-node.example", "api_key": "agw_legacy_key"},
		Extra:       map[string]any{"tool_gateway_mode": true, "cell_id": "cell-legacy-deleted-grp"},
	})
	res, err = s.SyncToolGatewayCells(t.Context(), &ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         "us-node-01",
		IngressBaseURL: "https://us-node.example",
		TargetGroupID:  7,
		Cells: []ToolGatewaySyncCellInput{{
			CellID:          "cell-legacy-deleted-grp",
			Name:            "us-node-01/legacy-adopted",
			APIKey:          "agw_legacy_key",
			NodeSchedulable: &ready,
			Revision:        1,
		}},
	})
	require.NoError(t, err)
	require.Equal(t, legacyID, res.Items[0].AccountID)
	require.Equal(t, []int64{7}, res.Items[0].GroupIDs)
	legacyAcc, err := ledger.GetAccount(t.Context(), legacyID)
	require.NoError(t, err)
	require.Equal(t, []int64{7}, legacyAcc.GroupIDs, "legacy adoption with only deleted group must bind initial TargetGroupID")
}

func TestToolGatewaySyncCarryoverUsesCellActualGroup(t *testing.T) {
	s, ledger := newTestSyncAdminService(t)
	ledger.PutGroup(cellgateway.MemGroup{ID: 9, Name: "toolgateway-env-prod", Platform: PlatformAnthropic})
	gRepo := s.groupRepo.(*toolGatewaySyncGroupRepo)
	gRepo.groups[9] = &Group{ID: 9, Name: "toolgateway-env-prod", Platform: PlatformAnthropic}

	attrCapture := &captureCarryoverAttrRepo{}
	s.carryoverAttrRepo = attrCapture
	s.usageBillingRepo = &noopCarryoverBillingRepo{}
	s.billingService = NewBillingService(s.cfg, NewPricingService(s.cfg, nil))

	ready := true
	res, err := s.SyncToolGatewayCells(t.Context(), &ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         "us-node-01",
		IngressBaseURL: "https://us-node.example",
		TargetGroupID:  7,
		Cells: []ToolGatewaySyncCellInput{{
			CellID:          "cell-01",
			APIKey:          "agw_key_c1",
			NodeSchedulable: &ready,
			Revision:        1,
		}},
	})
	require.NoError(t, err)
	ledger.BindAccountGroups(res.Items[0].AccountID, []int64{9})

	_, err = s.SyncToolGatewayCells(t.Context(), &ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         "us-node-01",
		IngressBaseURL: "https://us-node.example",
		TargetGroupID:  7,
		SnapshotOnly:   true,
		Cells: []ToolGatewaySyncCellInput{{
			CellID:          "cell-01",
			NodeSchedulable: &ready,
			Revision:        2,
			CarryoverReceipts: []CarryoverSettlementReceipt{{
				CarryoverID: cellgateway.CarryoverIDPrefix + "1",
				SessionID:   "sess-1",
				Model:       "claude-sonnet-4-5",
				InputTokens: 100,
			}},
		}},
	})
	require.NoError(t, err)
	require.Equal(t, [][]int64{{9}}, attrCapture.calledGroupSets, "carryover attribution must use the cell's actual group instead of node default target_group_id")

	// Multi-group cell [7, 9]: passes ALL bound groups atomically in ascending order in a single attribution call.
	attrCapture.calledGroupSets = nil
	ledger.BindAccountGroups(res.Items[0].AccountID, []int64{9, 7})
	_, err = s.SyncToolGatewayCells(t.Context(), &ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         "us-node-01",
		IngressBaseURL: "https://us-node.example",
		TargetGroupID:  7,
		SnapshotOnly:   true,
		Cells: []ToolGatewaySyncCellInput{{
			CellID:          "cell-01",
			NodeSchedulable: &ready,
			Revision:        3,
			CarryoverReceipts: []CarryoverSettlementReceipt{{
				CarryoverID: cellgateway.CarryoverIDPrefix + "2",
				SessionID:   "sess-multi",
				Model:       "claude-sonnet-4-5",
				InputTokens: 100,
			}},
		}},
	})
	require.NoError(t, err)
	require.Equal(t, [][]int64{{7, 9}}, attrCapture.calledGroupSets, "multi-group cell must pass all bound groups atomically in ascending order")

	// Ungrouped existing cell []: passes nil/empty group slice rather than blindly blaming batch.TargetGroupID=7.
	attrCapture.calledGroupSets = nil
	ledger.BindAccountGroups(res.Items[0].AccountID, nil)
	_, err = s.SyncToolGatewayCells(t.Context(), &ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         "us-node-01",
		IngressBaseURL: "https://us-node.example",
		TargetGroupID:  7,
		SnapshotOnly:   true,
		Cells: []ToolGatewaySyncCellInput{{
			CellID:          "cell-01",
			NodeSchedulable: &ready,
			Revision:        4,
			CarryoverReceipts: []CarryoverSettlementReceipt{{
				CarryoverID: cellgateway.CarryoverIDPrefix + "3",
				SessionID:   "sess-ungrouped",
				Model:       "claude-sonnet-4-5",
				InputTokens: 100,
			}},
		}},
	})
	require.NoError(t, err)
	require.Equal(t, [][]int64{nil}, attrCapture.calledGroupSets, "ungrouped cell must not blindly blame batch.TargetGroupID")
}
