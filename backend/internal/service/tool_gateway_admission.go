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

// ToolGatewayAdmissionRepository persists and queries authoritative ToolGateway
// Cell admissions against PostgreSQL tool_gateway_cell_admissions.
type ToolGatewayAdmissionRepository interface {
	GetToolGatewayCellAdmissionMap(ctx context.Context, accountIDs []int64) (map[int64]bool, error)
	AdmitToolGatewayCell(ctx context.Context, accountID int64) (*ToolGatewayAdmissionResult, error)
}

func (s *adminServiceImpl) GetToolGatewayCellAdmissionMap(ctx context.Context, accountIDs []int64) (map[int64]bool, error) {
	if len(accountIDs) == 0 {
		return map[int64]bool{}, nil
	}
	if s == nil || s.accountRepo == nil {
		return map[int64]bool{}, nil
	}
	repo, ok := s.accountRepo.(ToolGatewayAdmissionRepository)
	if !ok {
		return map[int64]bool{}, nil
	}
	return repo.GetToolGatewayCellAdmissionMap(ctx, accountIDs)
}

func (s *adminServiceImpl) AdmitToolGatewayCell(ctx context.Context, accountID int64) (*ToolGatewayAdmissionResult, error) {
	if accountID <= 0 {
		return nil, infraerrors.BadRequest("INVALID_ACCOUNT_ID", "account id must be > 0")
	}
	if s == nil || s.accountRepo == nil {
		return nil, infraerrors.New(http.StatusServiceUnavailable, "TOOL_GATEWAY_ADMISSION_UNAVAILABLE", "transactional admission repository required")
	}
	repo, ok := s.accountRepo.(ToolGatewayAdmissionRepository)
	if !ok {
		return nil, infraerrors.New(http.StatusServiceUnavailable, "TOOL_GATEWAY_ADMISSION_UNAVAILABLE", "transactional admission repository required")
	}
	return repo.AdmitToolGatewayCell(ctx, accountID)
}
