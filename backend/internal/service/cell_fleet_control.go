package service

import (
	"context"
	"net/http"
	"net/url"
	"strings"
	"sync"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

const (
	maxBatchCellControlIDs    = 50
	maxBatchGlobalConcurrency = 4
)

// CellFleetControlAdminService exposes the 6 new typed Node Admin remote-control
// actions plus per-node throttled batch remediation without widening AdminService.
type CellFleetControlAdminService interface {
	GetCellHealthDetail(ctx context.Context, id int64) (map[string]any, bool, error)
	ReconcileCellHistory(ctx context.Context, id int64, idemKey string) (map[string]any, bool, error)
	RecoverCell(ctx context.Context, id int64, req cellgateway.CellRecoverRequest, idemKey string) (map[string]any, bool, error)
	ResetCellLedger(ctx context.Context, id int64, req cellgateway.CellResetLedgerRequest, idemKey string) (map[string]any, bool, error)
	StopCellRun(ctx context.Context, id int64, body map[string]any) (map[string]any, bool, error)
	GetCellSelfHealPolicy(ctx context.Context, id int64) (map[string]any, bool, error)
	SetCellSelfHealPolicy(ctx context.Context, id int64, patch map[string]any) (map[string]any, bool, error)
	BatchCellControl(ctx context.Context, req BatchCellControlRequest) (*BatchCellControlReceipt, error)
}

// BatchCellControlRequest submits one bounded fleet remediation or policy update.
type BatchCellControlRequest struct {
	AccountIDs     []int64        `json:"account_ids"`
	Action         string         `json:"action"`
	Force          bool           `json:"force,omitempty"`
	ResetBreaker   bool           `json:"reset_breaker,omitempty"`
	Policy         map[string]any `json:"policy,omitempty"`
	IdempotencyKey string         `json:"idempotency_key,omitempty"`
}

// BatchCellControlItemReceipt reports one Cell's outcome.
type BatchCellControlItemReceipt struct {
	AccountID int64  `json:"account_id"`
	NodeID    string `json:"node_id,omitempty"`
	CellID    string `json:"cell_id,omitempty"`
	Status    string `json:"status"` // ok, unsupported, denied, failed
	Error     string `json:"error,omitempty"`
}

// BatchCellControlReceipt summarizes a batch operation.
type BatchCellControlReceipt struct {
	Total       int                           `json:"total"`
	Succeeded   int                           `json:"succeeded"`
	Unsupported int                           `json:"unsupported"`
	Denied      int                           `json:"denied"`
	Failed      int                           `json:"failed"`
	Items       []BatchCellControlItemReceipt `json:"items"`
}

func (s *adminServiceImpl) fleetGateway() (*cellgateway.Gateway, error) {
	if s == nil || s.cellGateway == nil {
		return nil, infraerrors.New(http.StatusServiceUnavailable, "CELL_CONTROL_UNAVAILABLE", "Cell control is unavailable")
	}
	gw, ok := s.cellGateway.(*cellgateway.Gateway)
	if !ok {
		return nil, infraerrors.New(http.StatusServiceUnavailable, "CELL_CONTROL_UNAVAILABLE", "Cell fleet control is unavailable")
	}
	return gw, nil
}

func (s *adminServiceImpl) authorizeCellFleet(ctx context.Context, id int64, write bool) (*Account, bool, error) {
	if s == nil || s.accountRepo == nil {
		return nil, false, infraerrors.New(http.StatusServiceUnavailable, "CELL_CONTROL_UNAVAILABLE", "Cell control is unavailable")
	}
	a, err := s.accountRepo.GetByID(ctx, id)
	if err != nil {
		return nil, false, err
	}
	if !a.IsToolGateway() {
		return a, false, nil
	}
	if err := scopedAccountAccess(ctx, s.accountRepo, a, "accounts.read", false); err != nil {
		return a, true, err
	}
	if write {
		if err := scopedAccountAccess(ctx, s.accountRepo, a, "accounts.recover", false); err != nil {
			return a, true, infraerrors.Forbidden("FORBIDDEN", "Insufficient permissions")
		}
	}
	return a, true, nil
}

func (s *adminServiceImpl) GetCellHealthDetail(ctx context.Context, id int64) (map[string]any, bool, error) {
	_, handled, err := s.authorizeCellFleet(ctx, id, false)
	if err != nil || !handled {
		return nil, handled, err
	}
	gw, err := s.fleetGateway()
	if err != nil {
		return nil, true, err
	}
	return gw.GetCellHealthDetail(ctx, id)
}

func (s *adminServiceImpl) ReconcileCellHistory(ctx context.Context, id int64, idemKey string) (map[string]any, bool, error) {
	_, handled, err := s.authorizeCellFleet(ctx, id, true)
	if err != nil || !handled {
		return nil, handled, err
	}
	gw, err := s.fleetGateway()
	if err != nil {
		return nil, true, err
	}
	return gw.ReconcileCellHistory(ctx, id, idemKey)
}

func (s *adminServiceImpl) RecoverCell(ctx context.Context, id int64, req cellgateway.CellRecoverRequest, idemKey string) (map[string]any, bool, error) {
	_, handled, err := s.authorizeCellFleet(ctx, id, true)
	if err != nil || !handled {
		return nil, handled, err
	}
	gw, err := s.fleetGateway()
	if err != nil {
		return nil, true, err
	}
	return gw.RecoverCell(ctx, id, req, idemKey)
}

func (s *adminServiceImpl) ResetCellLedger(ctx context.Context, id int64, req cellgateway.CellResetLedgerRequest, idemKey string) (map[string]any, bool, error) {
	_, handled, err := s.authorizeCellFleet(ctx, id, true)
	if err != nil || !handled {
		return nil, handled, err
	}
	gw, err := s.fleetGateway()
	if err != nil {
		return nil, true, err
	}
	return gw.ResetCellLedger(ctx, id, req, idemKey)
}

func (s *adminServiceImpl) StopCellRun(ctx context.Context, id int64, body map[string]any) (map[string]any, bool, error) {
	_, handled, err := s.authorizeCellFleet(ctx, id, true)
	if err != nil || !handled {
		return nil, handled, err
	}
	gw, err := s.fleetGateway()
	if err != nil {
		return nil, true, err
	}
	return gw.StopCellRun(ctx, id, body)
}

func (s *adminServiceImpl) GetCellSelfHealPolicy(ctx context.Context, id int64) (map[string]any, bool, error) {
	_, handled, err := s.authorizeCellFleet(ctx, id, false)
	if err != nil || !handled {
		return nil, handled, err
	}
	gw, err := s.fleetGateway()
	if err != nil {
		return nil, true, err
	}
	return gw.GetCellSelfHealPolicy(ctx, id)
}

func (s *adminServiceImpl) SetCellSelfHealPolicy(ctx context.Context, id int64, patch map[string]any) (map[string]any, bool, error) {
	_, handled, err := s.authorizeCellFleet(ctx, id, true)
	if err != nil || !handled {
		return nil, handled, err
	}
	gw, err := s.fleetGateway()
	if err != nil {
		return nil, true, err
	}
	return gw.SetCellSelfHealPolicy(ctx, id, patch)
}

func batchNodeBucket(a *Account) string {
	if a == nil {
		return "unknown"
	}
	if nid := strings.TrimSpace(a.GetExtraString("node_id")); nid != "" {
		return nid
	}
	if raw := strings.TrimSpace(a.GetCredential("control_base_url")); raw != "" {
		if u, err := url.Parse(raw); err == nil && u.Hostname() != "" {
			return u.Hostname()
		}
	}
	return "unknown"
}

// BatchCellControl executes bounded fleet remediation or policy updates with:
//   - Hard cap len(AccountIDs) <= 50
//   - Per-node_id concurrency cap = 1 for heavy actions (recover/reset-ledger)
//   - Global concurrency cap <= 4
//   - Full RBAC enforcement via scopedAccountAccess(..., "accounts.recover", false)
func (s *adminServiceImpl) BatchCellControl(ctx context.Context, req BatchCellControlRequest) (*BatchCellControlReceipt, error) {
	if len(req.AccountIDs) == 0 || len(req.AccountIDs) > maxBatchCellControlIDs {
		return nil, infraerrors.BadRequest("INVALID_BATCH_REQUEST", "account_ids must contain between 1 and 50 entries")
	}
	seenIDs := make(map[int64]struct{}, len(req.AccountIDs))
	uniqueIDs := make([]int64, 0, len(req.AccountIDs))
	for _, id := range req.AccountIDs {
		if _, dup := seenIDs[id]; dup {
			continue
		}
		seenIDs[id] = struct{}{}
		uniqueIDs = append(uniqueIDs, id)
	}
	req.AccountIDs = uniqueIDs
	switch req.Action {
	case "reconcile-history", "recover", "reset-ledger", "self-heal-policy":
	default:
		return nil, infraerrors.BadRequest("INVALID_BATCH_REQUEST", "unsupported batch action")
	}
	gw, err := s.fleetGateway()
	if err != nil {
		return nil, err
	}

	// Authorize every target before executing any heavy operation so a read-only
	// caller always receives 403 FORBIDDEN consistently. Preserve non-403 lookup/DB
	// errors per item instead of masking them as "unsupported".
	targets := make([]*Account, len(req.AccountIDs))
	authErrs := make([]error, len(req.AccountIDs))
	for i, id := range req.AccountIDs {
		a, handled, authErr := s.authorizeCellFleet(ctx, id, true)
		if authErr != nil {
			if infraerrors.Code(authErr) == http.StatusForbidden {
				return nil, authErr
			}
			authErrs[i] = authErr
			continue
		}
		if handled {
			targets[i] = a
		}
	}

	items := make([]BatchCellControlItemReceipt, len(req.AccountIDs))
	globalSem := make(chan struct{}, maxBatchGlobalConcurrency)
	var nodeMu sync.Mutex
	nodeSems := make(map[string]chan struct{})
	getNodeSem := func(bucket string) chan struct{} {
		nodeMu.Lock()
		defer nodeMu.Unlock()
		ch := nodeSems[bucket]
		if ch == nil {
			ch = make(chan struct{}, 1)
			nodeSems[bucket] = ch
		}
		return ch
	}

	var wg sync.WaitGroup
	for i, id := range req.AccountIDs {
		i, id, a, preErr := i, id, targets[i], authErrs[i]
		wg.Add(1)
		go func() {
			defer wg.Done()
			if preErr != nil {
				status := "failed"
				if infraerrors.Code(preErr) == http.StatusNotFound {
					status = "unsupported"
				}
				items[i] = BatchCellControlItemReceipt{
					AccountID: id,
					Status:    status,
					Error:     cellgateway.SanitizeTelemetryString(preErr.Error()),
				}
				return
			}
			if a == nil {
				items[i] = BatchCellControlItemReceipt{AccountID: id, Status: "unsupported", Error: "not_tool_gateway_cell"}
				return
			}
			bucket := batchNodeBucket(a)
			item := BatchCellControlItemReceipt{
				AccountID: id,
				NodeID:    bucket,
				CellID:    a.GetExtraString("cell_id"),
			}

			// Acquire per-node lock (capacity 1) for heavy operations BEFORE global slot
			// so a single node cannot monopolize all 4 global slots.
			var nodeSem chan struct{}
			if req.Action == "recover" || req.Action == "reset-ledger" {
				nodeSem = getNodeSem(bucket)
				select {
				case nodeSem <- struct{}{}:
					defer func() { <-nodeSem }()
				case <-ctx.Done():
					item.Status = "failed"
					item.Error = "context_canceled"
					items[i] = item
					return
				}
			}
			select {
			case globalSem <- struct{}{}:
				defer func() { <-globalSem }()
			case <-ctx.Done():
				item.Status = "failed"
				item.Error = "context_canceled"
				items[i] = item
				return
			}

			var opErr error
			switch req.Action {
			case "reconcile-history":
				_, _, opErr = gw.ReconcileCellHistory(ctx, id, req.IdempotencyKey)
			case "recover":
				_, _, opErr = gw.RecoverCell(ctx, id, cellgateway.CellRecoverRequest{ResetBreaker: req.ResetBreaker}, req.IdempotencyKey)
			case "reset-ledger":
				_, _, opErr = gw.ResetCellLedger(ctx, id, cellgateway.CellResetLedgerRequest{Force: req.Force}, req.IdempotencyKey)
			case "self-heal-policy":
				_, _, opErr = gw.SetCellSelfHealPolicy(ctx, id, req.Policy)
			}
			if opErr != nil {
				switch infraerrors.Code(opErr) {
				case http.StatusNotImplemented, http.StatusNotFound:
					item.Status = "unsupported"
				case http.StatusForbidden:
					item.Status = "denied"
				default:
					item.Status = "failed"
				}
				item.Error = cellgateway.SanitizeTelemetryString(opErr.Error())
			} else {
				item.Status = "ok"
			}
			items[i] = item
		}()
	}
	wg.Wait()

	receipt := &BatchCellControlReceipt{Total: len(items), Items: items}
	for _, it := range items {
		switch it.Status {
		case "ok":
			receipt.Succeeded++
		case "unsupported":
			receipt.Unsupported++
		case "denied":
			receipt.Denied++
		default:
			receipt.Failed++
		}
	}
	return receipt, nil
}
