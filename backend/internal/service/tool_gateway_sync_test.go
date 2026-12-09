package service

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/stretchr/testify/require"
)

type toolGatewaySyncGroupRepo struct {
	GroupRepository
	groups map[int64]*Group
}

func TestToolGatewaySyncMaxMainSessions(t *testing.T) {
	for _, tc := range []struct {
		name, capacity string
		want           int
		invalid        bool
	}{
		{"omitted", `"max_scopes":12`, 0, false},
		{"zero", `"max_scopes":12,"max_main_sessions":0`, 0, false},
		{"positive", `"max_scopes":12,"max_main_sessions":2`, 2, false},
		{"upper boundary", `"max_scopes":64,"max_main_sessions":64`, 64, false},
		{"without scopes", `"max_main_sessions":2`, 2, false},
		{"negative", `"max_main_sessions":-1`, 0, true},
		{"above 64", `"max_main_sessions":65`, 0, true},
		{"above scopes", `"max_scopes":2,"max_main_sessions":3`, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &captureSyncRepository{}
			s := &adminServiceImpl{accountRepo: repo, groupRepo: &toolGatewaySyncGroupRepo{groups: map[int64]*Group{7: {Platform: PlatformAnthropic}}}}
			var cell ToolGatewaySyncCellInput
			require.NoError(t, json.Unmarshal([]byte(`{"cell_id":"cell-01",`+tc.capacity+`}`), &cell))
			input := ToolGatewaySyncInput{SchemaVersion: 1, NodeID: "node-one", IngressBaseURL: "https://node.example", TargetGroupID: 7, Cells: []ToolGatewaySyncCellInput{cell}}
			_, err := s.SyncToolGatewayCells(t.Context(), &input)
			if tc.invalid {
				require.Error(t, err)
				require.Equal(t, "INVALID_TOOL_GATEWAY_SYNC", infraerrors.Reason(err))
				require.Nil(t, repo.batch)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, repo.batch.Cells[0].MaxMainSessions)
		})
	}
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

type captureSyncRepository struct {
	AccountRepository
	batch  *ToolGatewaySyncInput
	cipher SecretEncryptor
}

func (r *captureSyncRepository) ApplyToolGatewaySync(ctx context.Context, b *ToolGatewaySyncInput, c SecretEncryptor) (*ToolGatewaySyncResult, error) {
	r.batch = b
	r.cipher = c
	return &ToolGatewaySyncResult{NodeID: b.NodeID}, nil
}

func TestToolGatewaySyncValidatesBeforeStorage(t *testing.T) {
	r := &captureSyncRepository{}
	s := &adminServiceImpl{accountRepo: r, groupRepo: &toolGatewaySyncGroupRepo{groups: map[int64]*Group{7: {Platform: PlatformAnthropic}, 8: {Platform: PlatformOpenAI}}}, cfg: &config.Config{Totp: config.TotpConfig{EncryptionKey: strings.Repeat("42", 32), EncryptionKeyConfigured: true}}}
	valid := ToolGatewaySyncInput{SchemaVersion: 1, NodeID: "node-one", IngressBaseURL: "https://node.example/", TargetGroupID: 7, Cells: []ToolGatewaySyncCellInput{{CellID: "cell-01", APIKey: "fixture", Concurrency: 4, MaxScopes: 12}}}
	for _, mutate := range []func(*ToolGatewaySyncInput){func(b *ToolGatewaySyncInput) { b.SchemaVersion = 2 }, func(b *ToolGatewaySyncInput) { b.NodeID = "" }, func(b *ToolGatewaySyncInput) { b.IngressBaseURL = "http://node.example" }, func(b *ToolGatewaySyncInput) { b.TargetGroupID = 8 }, func(b *ToolGatewaySyncInput) { b.Cells = append(b.Cells, b.Cells[0]) }, func(b *ToolGatewaySyncInput) { b.Cells = nil }} {
		v := valid
		mutate(&v)
		_, err := s.SyncToolGatewayCells(t.Context(), &v)
		require.Error(t, err)
		require.Nil(t, r.batch)
	}
	_, err := s.SyncToolGatewayCells(t.Context(), &valid)
	require.NoError(t, err)
	require.NotNil(t, r.cipher)
	require.Equal(t, "https://node.example", r.batch.IngressBaseURL)
	require.Equal(t, 4, r.batch.Cells[0].Concurrency)
	require.Equal(t, 12, r.batch.Cells[0].MaxScopes)
	withControl := valid
	withControl.ControlBaseURL = "http://node.example"
	withControl.NodeControlToken = "fixture-token"
	r.batch = nil
	_, err = s.SyncToolGatewayCells(t.Context(), &withControl)
	require.ErrorContains(t, err, "invalid control_base_url")
	require.Nil(t, r.batch)
	for _, origin := range []string{"http://127.0.0.1:8080", "http://192.168.1.5:9090", "http://nodeadm:9090"} {
		withControl.ControlBaseURL = origin
		_, err = s.SyncToolGatewayCells(t.Context(), &withControl)
		require.NoError(t, err)
		require.Equal(t, origin, r.batch.ControlBaseURL)
	}
	for _, snapshotOnly := range []bool{false, true} {
		for _, missingURL := range []bool{false, true} {
			partial := withControl
			partial.SnapshotOnly = snapshotOnly
			if missingURL {
				partial.ControlBaseURL = ""
			} else {
				partial.NodeControlToken = ""
			}
			_, err = s.SyncToolGatewayCells(t.Context(), &partial)
			require.NoError(t, err)
			require.Empty(t, r.batch.ControlBaseURL)
			require.Empty(t, r.batch.NodeControlToken)
			require.Equal(t, snapshotOnly, r.batch.SnapshotOnly)
		}
	}
	s.cfg.Totp.EncryptionKeyConfigured = false
	_, err = s.SyncToolGatewayCells(t.Context(), &valid)
	require.Error(t, err)
}
