package service

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/stretchr/testify/require"
)

func TestToolGatewayAdmissionService(t *testing.T) {
	ledger := cellgateway.NewMemCellLedgerAdapter()
	groupID := ledger.PutGroup(cellgateway.MemGroup{ID: 7, Name: "toolgateway-login-prod", Platform: PlatformAnthropic})
	ledger.PutAccount(cellgateway.CellAccount{
		ID:          11,
		Name:        "cell-11",
		Platform:    PlatformAnthropic,
		Type:        AccountTypeAPIKey,
		Status:      StatusActive,
		Schedulable: true,
		GroupIDs:    []int64{groupID},
		Credentials: map[string]any{"base_url": "https://node.example", "api_key": "agw_key_11"},
		Extra:       map[string]any{"tool_gateway_mode": true, "cell_id": "cell-11"},
	})
	ledger.PutAccount(cellgateway.CellAccount{
		ID:          12,
		Name:        "cell-12",
		Platform:    PlatformAnthropic,
		Type:        AccountTypeAPIKey,
		Status:      StatusActive,
		Schedulable: true,
		GroupIDs:    []int64{groupID},
		Credentials: map[string]any{"base_url": "https://node.example", "api_key": "agw_key_12"},
		Extra:       map[string]any{"tool_gateway_mode": true, "cell_id": "cell-12"},
	})

	svc := &adminServiceImpl{}
	svc.SetCellGateway(cellgateway.New(&config.Config{}, ledger, nil))

	res, err := svc.AdmitToolGatewayCell(t.Context(), 11)
	require.NoError(t, err)
	require.Equal(t, int64(11), res.AccountID)
	require.Equal(t, "cell-11", res.CellID)
	require.True(t, res.Admitted)
	require.False(t, res.AlreadyAdmitted)

	res2, err := svc.AdmitToolGatewayCell(t.Context(), 11)
	require.NoError(t, err)
	require.True(t, res2.AlreadyAdmitted)

	gotMap, err := svc.GetToolGatewayCellAdmissionMap(t.Context(), []int64{11, 12})
	require.NoError(t, err)
	require.True(t, gotMap[11])
	require.False(t, gotMap[12])

	emptyMap, err := svc.GetToolGatewayCellAdmissionMap(t.Context(), nil)
	require.NoError(t, err)
	require.Empty(t, emptyMap)

	_, err = svc.AdmitToolGatewayCell(t.Context(), 0)
	require.Error(t, err)
	require.Equal(t, http.StatusBadRequest, infraerrors.Code(err))

	// AdminService without CellGateway wired fails closed.
	plainSvc := &adminServiceImpl{}
	fallbackMap, err := plainSvc.GetToolGatewayCellAdmissionMap(t.Context(), []int64{11})
	require.NoError(t, err)
	require.Empty(t, fallbackMap)

	_, err = plainSvc.AdmitToolGatewayCell(t.Context(), 11)
	require.Error(t, err)
	require.Equal(t, http.StatusServiceUnavailable, infraerrors.Code(err))
}

func TestToolGatewayActiveRunHoldCountService(t *testing.T) {
	ledger := cellgateway.NewMemCellLedgerAdapter()
	groupID := ledger.PutGroup(cellgateway.MemGroup{ID: 7, Name: "toolgateway-login-prod", Platform: PlatformAnthropic})
	for _, id := range []int64{10, 11} {
		ledger.PutAccount(cellgateway.CellAccount{
			ID:          id,
			Name:        "cell",
			Platform:    PlatformAnthropic,
			Type:        AccountTypeAPIKey,
			Status:      StatusActive,
			Schedulable: true,
			GroupIDs:    []int64{groupID},
			Credentials: map[string]any{"base_url": "https://node.example", "api_key": "agw_key_" + string(rune('a'+id))},
			Extra:       map[string]any{"tool_gateway_mode": true, "cell_id": "cell-" + string(rune('a'+id)), "max_scopes": 4},
		})
		_, err := ledger.AdmitCell(t.Context(), id)
		require.NoError(t, err)
	}

	// Leave 2 active non-terminal tool-wait holds on account 10.
	for _, sess := range []string{"sess-1", "sess-2"} {
		err := ledger.SelectAndLease(t.Context(), cellgateway.LeaseRequest{
			Post: cellgateway.CellPost{
				Key:     cellgateway.SessionKey{Group: groupID, User: 1, ID: sess},
				Account: 10,
				Fence:   cellgateway.NewFenceUUID(),
				Model:   "claude-sonnet-5-5",
			},
			Bound: false,
		}, func(c context.Context, seg *cellgateway.ProvisionalSegment) (cellgateway.LeaseDisposition, error) {
			disp := seg.MarkDispatched()
			accSeg, err := disp.Accept(c)
			if err != nil {
				return nil, err
			}
			return accSeg.CompleteToolWait(c)
		})
		require.NoError(t, err)
	}

	svc := &adminServiceImpl{}
	svc.SetCellGateway(cellgateway.New(&config.Config{}, ledger, nil))

	got, err := svc.GetToolGatewayActiveRunHoldCountMap(t.Context(), []int64{10, 11})
	require.NoError(t, err)
	require.Equal(t, 2, got[10])
	require.Equal(t, 0, got[11])

	empty, err := svc.GetToolGatewayActiveRunHoldCountMap(t.Context(), nil)
	require.NoError(t, err)
	require.Empty(t, empty)

	plainSvc := &adminServiceImpl{}
	fallback, err := plainSvc.GetToolGatewayActiveRunHoldCountMap(t.Context(), []int64{10})
	require.NoError(t, err)
	require.Empty(t, fallback)
}

func TestSyncToolGatewayCellsFreshEmptyVolumeClearedOnSnapshotOnly(t *testing.T) {
	ledger := cellgateway.NewMemCellLedgerAdapter()
	ledger.PutGroup(cellgateway.MemGroup{ID: 7, Name: "toolgateway-login-prod", Platform: PlatformAnthropic})
	cfg := &config.Config{
		Totp: config.TotpConfig{
			EncryptionKey:           strings.Repeat("42", 32),
			EncryptionKeyConfigured: true,
		},
	}
	svc := &adminServiceImpl{
		groupRepo: &toolGatewaySyncGroupRepo{groups: map[int64]*Group{7: {ID: 7, Name: "toolgateway-login-prod", Platform: PlatformAnthropic}}},
		cfg:       cfg,
	}
	svc.SetCellGateway(cellgateway.New(cfg, ledger, nil))

	input := ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         "node-one",
		IngressBaseURL: "https://node.example",
		TargetGroupID:  7,
		SnapshotOnly:   false,
		Cells: []ToolGatewaySyncCellInput{
			{CellID: "cell-01", APIKey: "secret-key", FreshEmptyVolume: true},
		},
	}
	res, err := svc.SyncToolGatewayCells(t.Context(), &input)
	require.NoError(t, err)
	require.Len(t, res.Items, 1)
	require.True(t, res.Items[0].Admitted)

	// A SnapshotOnly sync for a brand-new unregistered cell-02 drops APIKey & FreshEmptyVolume -> skipped_unregistered!
	snapshotInput := ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         "node-one",
		IngressBaseURL: "https://node.example",
		TargetGroupID:  7,
		SnapshotOnly:   true,
		Cells: []ToolGatewaySyncCellInput{
			{CellID: "cell-02", APIKey: "secret-key-2", FreshEmptyVolume: true},
		},
	}
	snapRes, err := svc.SyncToolGatewayCells(t.Context(), &snapshotInput)
	require.NoError(t, err)
	require.Equal(t, "skipped_unregistered", snapRes.Items[0].Action)
	require.False(t, snapRes.Items[0].Admitted)
}
