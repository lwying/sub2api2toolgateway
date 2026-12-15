package service

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/stretchr/testify/require"
)

type stubToolGatewayAdmissionRepo struct {
	AccountRepository
	admissionMap map[int64]bool
	holdCountMap map[int64]int
	admitResult  *ToolGatewayAdmissionResult
	admitErr     error
	lastLookup   []int64
	lastHoldIDs  []int64
	lastAdmitID  int64
}

func (r *stubToolGatewayAdmissionRepo) GetToolGatewayCellAdmissionMap(_ context.Context, accountIDs []int64) (map[int64]bool, error) {
	r.lastLookup = append([]int64(nil), accountIDs...)
	return r.admissionMap, nil
}

func (r *stubToolGatewayAdmissionRepo) GetToolGatewayActiveRunHoldCountMap(_ context.Context, accountIDs []int64) (map[int64]int, error) {
	r.lastHoldIDs = append([]int64(nil), accountIDs...)
	return r.holdCountMap, nil
}

func (r *stubToolGatewayAdmissionRepo) AdmitToolGatewayCell(_ context.Context, accountID int64) (*ToolGatewayAdmissionResult, error) {
	r.lastAdmitID = accountID
	return r.admitResult, r.admitErr
}

func TestToolGatewayAdmissionService(t *testing.T) {
	repo := &stubToolGatewayAdmissionRepo{
		admissionMap: map[int64]bool{11: true},
		admitResult: &ToolGatewayAdmissionResult{
			AccountID:       11,
			CellID:          "cell-11",
			Admitted:        true,
			AlreadyAdmitted: false,
			ConfirmedAt:     "2026-12-15T10:00:00Z",
		},
	}
	svc := &adminServiceImpl{accountRepo: repo}

	gotMap, err := svc.GetToolGatewayCellAdmissionMap(t.Context(), []int64{11, 12})
	require.NoError(t, err)
	require.Equal(t, []int64{11, 12}, repo.lastLookup)
	require.True(t, gotMap[11])
	require.False(t, gotMap[12])

	emptyMap, err := svc.GetToolGatewayCellAdmissionMap(t.Context(), nil)
	require.NoError(t, err)
	require.Empty(t, emptyMap)

	res, err := svc.AdmitToolGatewayCell(t.Context(), 11)
	require.NoError(t, err)
	require.Equal(t, int64(11), repo.lastAdmitID)
	require.Equal(t, "cell-11", res.CellID)
	require.True(t, res.Admitted)

	_, err = svc.AdmitToolGatewayCell(t.Context(), 0)
	require.Error(t, err)
	require.Equal(t, http.StatusBadRequest, infraerrors.Code(err))

	// Repository without ToolGatewayAdmissionRepository fails closed.
	plainSvc := &adminServiceImpl{accountRepo: &captureSyncRepository{}}
	fallbackMap, err := plainSvc.GetToolGatewayCellAdmissionMap(t.Context(), []int64{11})
	require.NoError(t, err)
	require.Empty(t, fallbackMap)

	_, err = plainSvc.AdmitToolGatewayCell(t.Context(), 11)
	require.Error(t, err)
	require.Equal(t, http.StatusServiceUnavailable, infraerrors.Code(err))
}

func TestToolGatewayActiveRunHoldCountService(t *testing.T) {
	repo := &stubToolGatewayAdmissionRepo{
		holdCountMap: map[int64]int{10: 2, 11: 0},
	}
	svc := &adminServiceImpl{accountRepo: repo}

	got, err := svc.GetToolGatewayActiveRunHoldCountMap(t.Context(), []int64{10, 11})
	require.NoError(t, err)
	require.Equal(t, []int64{10, 11}, repo.lastHoldIDs)
	require.Equal(t, 2, got[10])
	require.Equal(t, 0, got[11])

	empty, err := svc.GetToolGatewayActiveRunHoldCountMap(t.Context(), nil)
	require.NoError(t, err)
	require.Empty(t, empty)

	plainSvc := &adminServiceImpl{accountRepo: &captureSyncRepository{}}
	fallback, err := plainSvc.GetToolGatewayActiveRunHoldCountMap(t.Context(), []int64{10})
	require.NoError(t, err)
	require.Empty(t, fallback)
}

func TestSyncToolGatewayCellsFreshEmptyVolumeClearedOnSnapshotOnly(t *testing.T) {
	repo := &captureSyncRepository{}
	svc := &adminServiceImpl{
		accountRepo: repo,
		groupRepo:   &toolGatewaySyncGroupRepo{groups: map[int64]*Group{7: {Platform: PlatformAnthropic}}},
		cfg: &config.Config{
			Totp: config.TotpConfig{
				EncryptionKey:           strings.Repeat("42", 32),
				EncryptionKeyConfigured: true,
			},
		},
	}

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
	_, err := svc.SyncToolGatewayCells(t.Context(), &input)
	require.NoError(t, err)
	require.True(t, repo.batch.Cells[0].FreshEmptyVolume)

	snapshotInput := input
	snapshotInput.SnapshotOnly = true
	_, err = svc.SyncToolGatewayCells(t.Context(), &snapshotInput)
	require.NoError(t, err)
	require.False(t, repo.batch.Cells[0].FreshEmptyVolume)
	require.Empty(t, repo.batch.Cells[0].APIKey)
}
