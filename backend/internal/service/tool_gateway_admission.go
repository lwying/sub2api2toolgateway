package service

import (
	"context"
	"net/http"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

// ToolGatewayAdmissionResult describes the outcome of explicitly admitting a
// single ToolGateway Cell account in PostgreSQL.
type ToolGatewayAdmissionResult struct {
	AccountID       int64  `json:"account_id"`
	CellID          string `json:"cell_id"`
	Admitted        bool   `json:"admitted"`
	AlreadyAdmitted bool   `json:"already_admitted"`
	ConfirmedAt     string `json:"confirmed_at"`
}

// ToolGatewayAdmissionService exposes authoritative Cell admission status
// lookups and explicit admin admission without expanding unrelated
// AdminService test stubs.
type ToolGatewayAdmissionService interface {
	GetToolGatewayCellAdmissionMap(ctx context.Context, accountIDs []int64) (map[int64]bool, error)
	AdmitToolGatewayCell(ctx context.Context, accountID int64) (*ToolGatewayAdmissionResult, error)
}

// ToolGatewayRunHoldConcurrencyService exposes batched active non-expired
// main-session run-hold counts from PostgreSQL tool_gateway_run_holds for
// ToolGateway Cell accounts without expanding unrelated AdminService stubs.
type ToolGatewayRunHoldConcurrencyService interface {
	GetToolGatewayActiveRunHoldCountMap(ctx context.Context, accountIDs []int64) (map[int64]int, error)
}

func (s *adminServiceImpl) GetToolGatewayActiveRunHoldCountMap(ctx context.Context, accountIDs []int64) (map[int64]int, error) {
	if len(accountIDs) == 0 || s == nil || s.cellGateway == nil {
		return map[int64]int{}, nil
	}
	maps, err := s.cellGateway.InspectFleetStatus(ctx, accountIDs)
	if err != nil {
		return nil, err
	}
	if maps.ActiveRunHolds == nil {
		return map[int64]int{}, nil
	}
	return maps.ActiveRunHolds, nil
}

func (s *adminServiceImpl) GetToolGatewayCellAdmissionMap(ctx context.Context, accountIDs []int64) (map[int64]bool, error) {
	if len(accountIDs) == 0 || s == nil || s.cellGateway == nil {
		return map[int64]bool{}, nil
	}
	maps, err := s.cellGateway.InspectFleetStatus(ctx, accountIDs)
	if err != nil {
		return nil, err
	}
	if maps.Admitted == nil {
		return map[int64]bool{}, nil
	}
	return maps.Admitted, nil
}

func (s *adminServiceImpl) AdmitToolGatewayCell(ctx context.Context, accountID int64) (*ToolGatewayAdmissionResult, error) {
	if accountID <= 0 {
		return nil, infraerrors.BadRequest("INVALID_ACCOUNT_ID", "account id must be > 0")
	}
	if s == nil || s.cellGateway == nil {
		return nil, infraerrors.New(http.StatusServiceUnavailable, "TOOL_GATEWAY_ADMISSION_UNAVAILABLE", "transactional admission repository required")
	}
	res, err := s.cellGateway.AdmitCell(ctx, accountID)
	if err != nil {
		return nil, err
	}
	return &ToolGatewayAdmissionResult{
		AccountID:       res.AccountID,
		CellID:          res.CellID,
		Admitted:        res.Admitted,
		AlreadyAdmitted: res.AlreadyAdmitted,
		ConfirmedAt:     res.ConfirmedAt,
	}, nil
}
