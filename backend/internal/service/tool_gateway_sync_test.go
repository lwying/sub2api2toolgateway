package service

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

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
