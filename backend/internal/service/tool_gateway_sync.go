package service

import (
	"context"
	"net/http"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

// ToolGatewaySyncService exposes idempotent batch Cell import and status sync
// without expanding unrelated AdminService test stubs.
type ToolGatewaySyncService interface {
	SyncToolGatewayCells(ctx context.Context, input *ToolGatewaySyncInput) (*ToolGatewaySyncResult, error)
}

type ToolGatewaySyncCellInput struct {
	ConfigGeneration         int64                        `json:"config_generation,omitempty"`
	AccountBindingGeneration int64                        `json:"account_binding_generation,omitempty"`
	Revision                 int64                        `json:"revision,omitempty"`
	ObservedAt               string                       `json:"observed_at,omitempty"`
	AuthMode                 *string                      `json:"auth_mode,omitempty"`
	SubscriptionType         *string                      `json:"subscription_type,omitempty"`
	LoginExpiresAt           *string                      `json:"login_expires_at,omitempty"`
	LoginExpiresSupported    *bool                        `json:"login_expires_supported,omitempty"`
	SubjectHash              *string                      `json:"subject_hash,omitempty"`
	IdentityState            *string                      `json:"identity_state,omitempty"`
	NodeSchedulable          *bool                        `json:"node_schedulable,omitempty"`
	NodeReason               *string                      `json:"node_reason,omitempty"`
	UpstreamHealth           map[string]any               `json:"upstream_health,omitempty"`
	QuotaSnapshot            map[string]any               `json:"quota_snapshot,omitempty"`
	ResetCredits             map[string]any               `json:"reset_credits,omitempty"`
	ResetCreditsSummary      map[string]any               `json:"reset_credits_summary,omitempty"`
	OperationID              string                       `json:"operation_id,omitempty"`
	CellID                   string                       `json:"cell_id"`
	Name                     string                       `json:"name,omitempty"`
	APIKey                   string                       `json:"api_key,omitempty"`
	Concurrency              int                          `json:"concurrency,omitempty"`
	MaxScopes                int                          `json:"max_scopes,omitempty"`
	MaxMainSessions          int                          `json:"max_main_sessions,omitempty"`
	Schedulable              *bool                        `json:"schedulable,omitempty"`
	Reason                   string                       `json:"reason,omitempty"`
	FreshEmptyVolume         bool                         `json:"fresh_empty_volume,omitempty"`
	NonResidentialTest       *bool                        `json:"non_residential_test,omitempty"`
	HistoryFork              *bool                        `json:"history_fork,omitempty"`
	MainOnly                 *bool                        `json:"main_only,omitempty"`
	StickyOnlyEnterPercent   *float64                     `json:"sticky_only_enter_percent,omitempty"`
	StickyOnlyExitPercent    *float64                     `json:"sticky_only_exit_percent,omitempty"`
	AllRolesRunning          *bool                        `json:"all_roles_running,omitempty"`
	NeedsRecover             *bool                        `json:"needs_recover,omitempty"`
	ReadinessLatch           string                       `json:"readiness_latch,omitempty"`
	RunsUnknown              *bool                        `json:"runs_unknown,omitempty"`
	UnreconciledCount        *int                         `json:"unreconciled_count,omitempty"`
	SafeReconcilableCount    *int                         `json:"safe_reconcilable_count,omitempty"`
	ActiveRunCount           *int                         `json:"active_run_count,omitempty"`
	MaxApprovalWaitMS        *int64                       `json:"max_approval_wait_ms,omitempty"`
	AutoHealState            string                       `json:"auto_heal_state,omitempty"`
	AutoHealAttempts         *int                         `json:"auto_heal_attempts,omitempty"`
	LastAutoHealAt           *time.Time                   `json:"last_auto_heal_at,omitempty"`
	LastAutoHealError        string                       `json:"last_auto_heal_error,omitempty"`
	NodeControlCapabilities  []string                     `json:"node_control_capabilities,omitempty"`
	CarryoverReceipts        []CarryoverSettlementReceipt `json:"carryover_receipts,omitempty"`
}

type ToolGatewaySyncInput struct {
	ControlBaseURL         string                     `json:"control_base_url,omitempty"`
	NodeControlToken       string                     `json:"node_control_token,omitempty"`
	SnapshotOnly           bool                       `json:"snapshot_only,omitempty"`
	SchemaVersion          int                        `json:"schema_version"`
	NodeID                 string                     `json:"node_id"`
	IngressBaseURL         string                     `json:"ingress_base_url"`
	TargetGroupID          int64                      `json:"target_group_id"`
	StickyOnlyEnterPercent *float64                   `json:"sticky_only_enter_percent,omitempty"`
	StickyOnlyExitPercent  *float64                   `json:"sticky_only_exit_percent,omitempty"`
	Cells                  []ToolGatewaySyncCellInput `json:"cells"`
}

type ToolGatewaySyncItemResult struct {
	Stale               bool     `json:"stale,omitempty"`
	KeySHA256           string   `json:"key_sha256,omitempty"`
	CellID              string   `json:"cell_id"`
	AccountID           int64    `json:"account_id,omitempty"`
	Name                string   `json:"name,omitempty"`
	Schedulable         bool     `json:"schedulable"`
	Action              string   `json:"action"` // created / updated / skipped_unregistered
	CredentialUpdated   bool     `json:"credential_updated,omitempty"`
	Admitted            bool     `json:"admitted,omitempty"`
	Message             string   `json:"message,omitempty"`
	SettledCarryoverIDs []string `json:"settled_carryover_ids,omitempty"`
}

type ToolGatewaySyncResult struct {
	NodeID  string                      `json:"node_id"`
	Created int                         `json:"created"`
	Updated int                         `json:"updated"`
	Skipped int                         `json:"skipped"`
	Items   []ToolGatewaySyncItemResult `json:"items"`
}

func CellTargetDigest(origin, id, key string) string {
	return cellgateway.ComputeTargetDigestHex(origin, id, key)
}

func (s *adminServiceImpl) SyncToolGatewayCells(ctx context.Context, input *ToolGatewaySyncInput) (*ToolGatewaySyncResult, error) {
	cgBatch := toCellGatewaySyncBatch(input)
	cgBatch, _, err := cellgateway.ValidateAndNormalizeSyncBatch(cgBatch, s.cfg)
	if err != nil {
		// Defer encryption-key check until group validation passes so bad target_group_id
		// still returns 400/404 before 503 TOOL_GATEWAY_SYNC_KEY_UNAVAILABLE.
		if infraerrors.Reason(err) != "TOOL_GATEWAY_SYNC_KEY_UNAVAILABLE" {
			return nil, err
		}
		cgBatch = toCellGatewaySyncBatch(input)
	}

	if s.groupRepo == nil {
		return nil, infraerrors.New(http.StatusInternalServerError, "TOOL_GATEWAY_SYNC_UNAVAILABLE", "group repository not configured")
	}
	targetGroup, err := s.groupRepo.GetByIDLite(ctx, input.TargetGroupID)
	if err != nil {
		return nil, err
	}
	if targetGroup.Platform != PlatformAnthropic {
		return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "target_group_id must reference an anthropic group")
	}
	if err := s.ValidateAccountGroupBindings(ctx, []int64{input.TargetGroupID}); err != nil {
		return nil, err
	}
	if s.cellGateway == nil {
		return nil, infraerrors.New(http.StatusServiceUnavailable, "TOOL_GATEWAY_SYNC_UNAVAILABLE", "transactional sync repository required")
	}

	receipt, err := s.cellGateway.SyncNodeBatch(ctx, cgBatch)
	if err != nil {
		return nil, err
	}
	res := fromCellGatewaySyncReceipt(receipt)
	// Settle out-of-band carryover receipts strictly OUTSIDE ApplyToolGatewaySync's
	// 5s FOR UPDATE transaction, using independent short billing transactions.
	if res != nil && cgBatch != nil {
		s.settleCarryoverReceipts(ctx, cgBatch, res)
	}
	if res == nil || res.Created > 0 || res.Updated > 0 || res.Skipped == 0 {
		s.invalidateAvailableModelsCache(nil, PlatformAnthropic)
	}
	return res, nil
}

func toCellGatewaySyncBatch(in *ToolGatewaySyncInput) *cellgateway.NodeSyncBatch {
	if in == nil {
		return nil
	}
	cells := make([]cellgateway.NodeSyncCellInput, len(in.Cells))
	for i := range in.Cells {
		cells[i] = in.Cells[i].toCellGateway()
	}
	return &cellgateway.NodeSyncBatch{
		ControlBaseURL:         in.ControlBaseURL,
		NodeControlToken:       in.NodeControlToken,
		SnapshotOnly:           in.SnapshotOnly,
		SchemaVersion:          in.SchemaVersion,
		NodeID:                 in.NodeID,
		IngressBaseURL:         in.IngressBaseURL,
		TargetGroupID:          in.TargetGroupID,
		StickyOnlyEnterPercent: in.StickyOnlyEnterPercent,
		StickyOnlyExitPercent:  in.StickyOnlyExitPercent,
		Cells:                  cells,
	}
}

func fromCellGatewaySyncReceipt(r *cellgateway.NodeSyncReceipt) *ToolGatewaySyncResult {
	if r == nil {
		return nil
	}
	items := make([]ToolGatewaySyncItemResult, len(r.Items))
	for i, it := range r.Items {
		items[i] = ToolGatewaySyncItemResult{
			Stale:               it.Stale,
			KeySHA256:           it.KeySHA256,
			CellID:              it.CellID,
			AccountID:           it.AccountID,
			Name:                it.Name,
			Schedulable:         it.Schedulable,
			Action:              it.Action,
			CredentialUpdated:   it.CredentialUpdated,
			Admitted:            it.Admitted,
			Message:             it.Message,
			SettledCarryoverIDs: append([]string(nil), it.SettledCarryoverIDs...),
		}
	}
	return &ToolGatewaySyncResult{
		NodeID:  r.NodeID,
		Created: r.Created,
		Updated: r.Updated,
		Skipped: r.Skipped,
		Items:   items,
	}
}
