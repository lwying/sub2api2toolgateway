package service

import (
	"context"
	"errors"
	"net/http"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

const (
	CellRefreshUsage  = string(cellgateway.ControlActionRefreshUsage)
	CellResetCredits  = string(cellgateway.ControlActionInspectResetCredits)
	CellRedeemCredit  = string(cellgateway.ControlActionRedeemResetCredit)
	CellClearUpstream = string(cellgateway.ControlActionClearUpstreamState)
)

// CellControlAdminService exposes the 4 strongly typed Node Admin reverse-control
// endpoints on AdminService without expanding unrelated test stubs.
type CellControlAdminService interface {
	RefreshCellUsage(ctx context.Context, id int64, force bool) (map[string]any, bool, error)
	InspectCellResetCredits(ctx context.Context, id int64) (map[string]any, bool, error)
	RedeemCellResetCredit(ctx context.Context, id int64, key cellgateway.IdempotencyKey) (map[string]any, bool, error)
	ClearCellUpstreamState(ctx context.Context, id int64) (bool, error)
}

func (a *Account) hasCellControl() bool {
	return a.IsToolGateway() && a.GetCredential("control_base_url") != "" && a.GetCredential("node_control_token") != ""
}

// HasCellControl reports whether this ToolGateway account has both control_base_url
// and node_control_token configured without exposing either credential value.
func (a *Account) HasCellControl() bool {
	return a.hasCellControl()
}

func (s *adminServiceImpl) RefreshCellUsage(ctx context.Context, id int64, force bool) (map[string]any, bool, error) {
	if s == nil || s.cellGateway == nil {
		return nil, false, infraerrors.New(http.StatusServiceUnavailable, "CELL_CONTROL_UNAVAILABLE", "Cell control is unavailable")
	}
	return s.cellGateway.RefreshUsage(cellgateway.WithForceRefreshUsage(ctx, force), id)
}

func (s *adminServiceImpl) InspectCellResetCredits(ctx context.Context, id int64) (map[string]any, bool, error) {
	if s == nil || s.cellGateway == nil {
		return nil, false, infraerrors.New(http.StatusServiceUnavailable, "CELL_CONTROL_UNAVAILABLE", "Cell control is unavailable")
	}
	return s.cellGateway.InspectResetCredits(ctx, id)
}

func (s *adminServiceImpl) RedeemCellResetCredit(ctx context.Context, id int64, key cellgateway.IdempotencyKey) (map[string]any, bool, error) {
	if s == nil || s.cellGateway == nil {
		return nil, false, infraerrors.New(http.StatusServiceUnavailable, "CELL_CONTROL_UNAVAILABLE", "Cell control is unavailable")
	}
	return s.cellGateway.RedeemResetCredit(ctx, id, key)
}

func (s *adminServiceImpl) ClearCellUpstreamState(ctx context.Context, id int64) (bool, error) {
	if s == nil || s.accountRepo == nil {
		return false, infraerrors.New(http.StatusServiceUnavailable, "CELL_CONTROL_UNAVAILABLE", "Cell control is unavailable")
	}
	a, err := s.accountRepo.GetByID(ctx, id)
	if err != nil {
		return false, err
	}
	if !a.IsToolGateway() {
		return false, nil
	}
	if err := scopedAccountAccess(ctx, s.accountRepo, a, "accounts.recover", false); err != nil {
		return true, err
	}
	if s.cellGateway == nil {
		return true, infraerrors.New(http.StatusServiceUnavailable, "CELL_CONTROL_UNAVAILABLE", "Cell control is unavailable")
	}
	return s.cellGateway.ClearUpstreamState(ctx, id, true)
}

// ControlCell dispatches string control actions through the 4 typed Turnstile methods.
func (s *adminServiceImpl) ControlCell(ctx context.Context, id int64, action, key string) (any, bool, error) {
	switch action {
	case CellRefreshUsage:
		return s.RefreshCellUsage(ctx, id, false)
	case CellResetCredits:
		return s.InspectCellResetCredits(ctx, id)
	case CellRedeemCredit:
		return s.RedeemCellResetCredit(ctx, id, cellgateway.IdempotencyKey(key))
	case CellClearUpstream:
		handled, err := s.ClearCellUpstreamState(ctx, id)
		return nil, handled, err
	default:
		return nil, true, errors.New("unsupported Cell control action")
	}
}
