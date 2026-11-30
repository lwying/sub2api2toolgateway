package service

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

const (
	toolGatewaySyncSchemaVersion = 1
	maxToolGatewaySyncBatchSize  = 200
	maxToolGatewayIdentRunes     = 128
)

// ToolGatewaySyncService exposes idempotent batch Cell import and status sync
// without expanding unrelated AdminService test stubs.
type ToolGatewaySyncService interface {
	SyncToolGatewayCells(ctx context.Context, input *ToolGatewaySyncInput) (*ToolGatewaySyncResult, error)
}

type ToolGatewaySyncCellInput struct {
	CellID      string `json:"cell_id"`
	Name        string `json:"name,omitempty"`
	APIKey      string `json:"api_key,omitempty"`
	Concurrency int    `json:"concurrency,omitempty"`
	Schedulable *bool  `json:"schedulable,omitempty"`
	Reason      string `json:"reason,omitempty"`
}

type ToolGatewaySyncInput struct {
	SchemaVersion  int                        `json:"schema_version"`
	NodeID         string                     `json:"node_id"`
	IngressBaseURL string                     `json:"ingress_base_url"`
	TargetGroupID  int64                      `json:"target_group_id"`
	Cells          []ToolGatewaySyncCellInput `json:"cells"`
}

type ToolGatewaySyncItemResult struct {
	CellID            string `json:"cell_id"`
	AccountID         int64  `json:"account_id,omitempty"`
	Name              string `json:"name,omitempty"`
	Schedulable       bool   `json:"schedulable"`
	Action            string `json:"action"` // created / updated / skipped_unregistered
	CredentialUpdated bool   `json:"credential_updated,omitempty"`
	Message           string `json:"message,omitempty"`
}

type ToolGatewaySyncResult struct {
	NodeID  string                      `json:"node_id"`
	Created int                         `json:"created"`
	Updated int                         `json:"updated"`
	Skipped int                         `json:"skipped"`
	Items   []ToolGatewaySyncItemResult `json:"items"`
}

func validateToolGatewaySyncIdentifier(field, raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", fmt.Sprintf("%s is required", field))
	}
	if utf8.RuneCountInString(trimmed) > maxToolGatewayIdentRunes {
		return "", infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", fmt.Sprintf("%s exceeds %d characters", field, maxToolGatewayIdentRunes))
	}
	if strings.ContainsFunc(trimmed, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	}) {
		return "", infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", fmt.Sprintf("%s must not contain whitespace or control characters", field))
	}
	return trimmed, nil
}

func normalizeToolGatewayIngressOrigin(raw string) (string, error) {
	u, err := parseNodeIngressOrigin(raw)
	if err != nil {
		return "", infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", err.Error())
	}
	u.Path = ""
	u.RawPath = ""
	return strings.TrimRight(u.String(), "/"), nil
}

func truncateToolGatewayAccountName(raw, fallback string) string {
	name := strings.TrimSpace(raw)
	if name == "" {
		name = fallback
	}
	runes := []rune(name)
	if len(runes) > maxAccountNameRunes {
		runes = runes[:maxAccountNameRunes]
	}
	return string(runes)
}

func canonicalAccountOrigin(acc *Account) string {
	u, err := parseNodeIngressOrigin(acc.GetCredential("base_url"))
	if err != nil {
		return strings.TrimRight(strings.TrimSpace(acc.GetCredential("base_url")), "/")
	}
	u.Path = ""
	u.RawPath = ""
	return strings.TrimRight(u.String(), "/")
}

func (s *adminServiceImpl) SyncToolGatewayCells(ctx context.Context, input *ToolGatewaySyncInput) (*ToolGatewaySyncResult, error) {
	if input == nil {
		return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "sync payload is required")
	}
	if input.SchemaVersion != toolGatewaySyncSchemaVersion {
		return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", fmt.Sprintf("unsupported schema_version %d; expected %d", input.SchemaVersion, toolGatewaySyncSchemaVersion))
	}
	nodeID, err := validateToolGatewaySyncIdentifier("node_id", input.NodeID)
	if err != nil {
		return nil, err
	}
	ingressOrigin, err := normalizeToolGatewayIngressOrigin(input.IngressBaseURL)
	if err != nil {
		return nil, err
	}
	if input.TargetGroupID <= 0 {
		return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "target_group_id must be > 0")
	}
	if len(input.Cells) == 0 || len(input.Cells) > maxToolGatewaySyncBatchSize {
		return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", fmt.Sprintf("cells must contain between 1 and %d items", maxToolGatewaySyncBatchSize))
	}

	seenCells := make(map[string]struct{}, len(input.Cells))
	for i := range input.Cells {
		cellID, err := validateToolGatewaySyncIdentifier("cell_id", input.Cells[i].CellID)
		if err != nil {
			return nil, err
		}
		if _, dup := seenCells[cellID]; dup {
			return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", fmt.Sprintf("duplicate cell_id %q in batch", cellID))
		}
		seenCells[cellID] = struct{}{}
	}

	if s.groupRepo == nil {
		return nil, infraerrors.New(http.StatusInternalServerError, "TOOL_GATEWAY_SYNC_UNAVAILABLE", "group repository not configured")
	}
	targetGroup, err := s.groupRepo.GetByID(ctx, input.TargetGroupID)
	if err != nil {
		return nil, err
	}
	if targetGroup.Platform != PlatformAnthropic {
		return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "target_group_id must reference an anthropic group")
	}
	targetGroups := []int64{input.TargetGroupID}
	if err := s.ValidateAccountGroupBindings(ctx, targetGroups); err != nil {
		return nil, err
	}

	// Enforce dedicated ToolGateway group boundary (deploy/toolgateway.md:
	// "A dedicated group has Cell members and no ordinary members.")
	groupMembers, err := s.accountRepo.ListByGroup(ctx, input.TargetGroupID)
	if err != nil {
		return nil, fmt.Errorf("inspect target group %d members: %w", input.TargetGroupID, err)
	}
	for i := range groupMembers {
		if !groupMembers[i].IsToolGateway() {
			return nil, infraerrors.BadRequest("TOOL_GATEWAY_MIXED_GROUP_FORBIDDEN",
				fmt.Sprintf("target group %d contains ordinary non-ToolGateway account %d; use a dedicated ToolGateway group", input.TargetGroupID, groupMembers[i].ID))
		}
	}

	// Guard against non-ToolGateway accounts claiming the same node_id.
	nodeMatches, err := s.accountRepo.FindByExtraField(ctx, "node_id", nodeID)
	if err != nil {
		return nil, fmt.Errorf("find accounts for node %q: %w", nodeID, err)
	}
	for _, acc := range nodeMatches {
		rawCellID, _ := acc.Extra["cell_id"].(string)
		if strings.TrimSpace(rawCellID) != "" && !acc.IsToolGateway() {
			return nil, infraerrors.Newf(http.StatusConflict, "TOOL_GATEWAY_SYNC_CONFLICT",
				"existing account %d with node_id=%q is not a ToolGateway account", acc.ID, nodeID)
		}
	}

	// Load all ToolGateway accounts so we match both (node_id, cell_id) AND
	// legacy S3-05 manual accounts by (base_url, cell_id), while rejecting alias registration
	// of the same (base_url, cell_id) under a different node_id.
	allToolGateway, err := s.accountRepo.FindByExtraField(ctx, "tool_gateway_mode", true)
	if err != nil {
		return nil, fmt.Errorf("find existing ToolGateway accounts: %w", err)
	}

	byCellID := make(map[string]Account)
	for _, acc := range allToolGateway {
		if !acc.IsToolGateway() {
			continue
		}
		rawCellID, _ := acc.Extra["cell_id"].(string)
		cellID := strings.TrimSpace(rawCellID)
		if cellID == "" {
			continue
		}
		rawNodeID, _ := acc.Extra["node_id"].(string)
		accNodeID := strings.TrimSpace(rawNodeID)
		accOrigin := canonicalAccountOrigin(&acc)

		switch {
		case accNodeID == nodeID:
			if prev, exists := byCellID[cellID]; exists {
				return nil, infraerrors.Newf(http.StatusConflict, "TOOL_GATEWAY_SYNC_CONFLICT",
					"ambiguous ToolGateway accounts (%d, %d) found for node_id=%q cell_id=%q", prev.ID, acc.ID, nodeID, cellID)
			}
			byCellID[cellID] = acc
		case accOrigin == ingressOrigin && accNodeID == "":
			if prev, exists := byCellID[cellID]; exists {
				return nil, infraerrors.Newf(http.StatusConflict, "TOOL_GATEWAY_SYNC_CONFLICT",
					"ambiguous ToolGateway accounts (%d, %d) found for origin=%q cell_id=%q", prev.ID, acc.ID, ingressOrigin, cellID)
			}
			byCellID[cellID] = acc
		case accOrigin == ingressOrigin && accNodeID != nodeID:
			if _, requested := seenCells[cellID]; requested {
				return nil, infraerrors.Newf(http.StatusConflict, "TOOL_GATEWAY_ALIAS_CONFLICT",
					"Cell %s at %s is already registered under node_id=%q (account %d); refusing duplicate alias", cellID, ingressOrigin, accNodeID, acc.ID)
			}
		}
	}

	result := &ToolGatewaySyncResult{
		NodeID: nodeID,
		Items:  make([]ToolGatewaySyncItemResult, 0, len(input.Cells)),
	}

	for _, item := range input.Cells {
		cellID := strings.TrimSpace(item.CellID)
		apiKey := strings.TrimSpace(item.APIKey)
		reason := strings.TrimSpace(item.Reason)
		if utf8.RuneCountInString(reason) > 256 {
			reason = string([]rune(reason)[:256])
		}

		matched, found := byCellID[cellID]
		if !found {
			if apiKey == "" {
				result.Skipped++
				result.Items = append(result.Items, ToolGatewaySyncItemResult{
					CellID:      cellID,
					Schedulable: false,
					Action:      "skipped_unregistered",
					Message:     "cell is not registered in sub2api yet; import or rotate with api_key",
				})
				continue
			}

			// Default new cells to unschedulable when unspecified (deploy/toolgateway.md);
			// honor explicit schedulable boolean when supplied by Node Admin or operator.
			desiredSchedulable := false
			if item.Schedulable != nil {
				desiredSchedulable = *item.Schedulable
			}
			concurrency := item.Concurrency
			if concurrency <= 0 {
				concurrency = 1
			}
			extra := map[string]any{
				"tool_gateway_mode": true,
				"node_id":           nodeID,
				"cell_id":           cellID,
			}
			if reason != "" {
				extra["sync_reason"] = reason
			}
			name := truncateToolGatewayAccountName(item.Name, nodeID+"/"+cellID)
			created, err := s.CreateAccount(ctx, &CreateAccountInput{
				Name:                  name,
				Platform:              PlatformAnthropic,
				Type:                  AccountTypeAPIKey,
				Credentials:           map[string]any{"base_url": ingressOrigin, "api_key": apiKey},
				Extra:                 extra,
				Concurrency:           concurrency,
				GroupIDs:              targetGroups,
				SkipDefaultGroupBind:  true,
				SkipMixedChannelCheck: true,
			})
			if err != nil {
				return nil, fmt.Errorf("create ToolGateway account for %s/%s: %w", nodeID, cellID, err)
			}

			// Lock-free optimistic duplicate guard across concurrent requests (mirrors CreateShadow).
			recheck, rErr := s.accountRepo.FindByExtraField(ctx, "node_id", nodeID)
			if rErr == nil {
				sameCellCount := 0
				lowestID := created.ID
				for _, cand := range recheck {
					cid, _ := cand.Extra["cell_id"].(string)
					if strings.TrimSpace(cid) == cellID && cand.IsToolGateway() {
						sameCellCount++
						if cand.ID < lowestID {
							lowestID = cand.ID
						}
					}
				}
				if sameCellCount > 1 && created.ID > lowestID {
					_ = s.accountRepo.Delete(context.WithoutCancel(ctx), created.ID)
					return nil, infraerrors.Newf(http.StatusConflict, "TOOL_GATEWAY_SYNC_CONFLICT",
						"concurrent sync created ToolGateway account for %s/%s; retry", nodeID, cellID)
				}
			}

			if !desiredSchedulable {
				if err := s.accountRepo.SetSchedulable(ctx, created.ID, false); err != nil {
					return nil, fmt.Errorf("set initial schedulable=false for %s/%s: %w", nodeID, cellID, err)
				}
			}
			result.Created++
			result.Items = append(result.Items, ToolGatewaySyncItemResult{
				CellID:            cellID,
				AccountID:         created.ID,
				Name:              created.Name,
				Schedulable:       desiredSchedulable,
				Action:            "created",
				CredentialUpdated: true,
			})
			continue
		}

		current, err := s.accountRepo.GetByID(ctx, matched.ID)
		if err != nil {
			return nil, fmt.Errorf("load ToolGateway account %d (%s/%s): %w", matched.ID, nodeID, cellID, err)
		}
		existingOrigin := canonicalAccountOrigin(current)
		if apiKey == "" && ingressOrigin != existingOrigin {
			return nil, infraerrors.Newf(http.StatusConflict, "TOOL_GATEWAY_ORIGIN_MISMATCH",
				"ingress_base_url %q differs from registered origin %q for %s/%s; supply explicit api_key to update destination",
				ingressOrigin, existingOrigin, nodeID, cellID)
		}

		desiredSchedulable := current.Schedulable
		if item.Schedulable != nil {
			desiredSchedulable = *item.Schedulable
		}

		extra, err := cloneAccountJSONMap(current.Extra)
		if err != nil {
			return nil, fmt.Errorf("clone ToolGateway extra for %d: %w", current.ID, err)
		}
		if extra == nil {
			extra = make(map[string]any, 4)
		}
		extra["tool_gateway_mode"] = true
		extra["node_id"] = nodeID
		extra["cell_id"] = cellID
		if reason != "" {
			extra["sync_reason"] = reason
		} else {
			delete(extra, "sync_reason")
		}

		existingKey := strings.TrimSpace(current.GetCredential("api_key"))
		var credUpdate map[string]any
		credentialUpdated := false
		if apiKey != "" && (apiKey != existingKey || ingressOrigin != existingOrigin) {
			credUpdate = map[string]any{
				"base_url": ingressOrigin,
				"api_key":  apiKey,
			}
			credentialUpdated = true
		}

		var concurrencyPtr *int
		if item.Concurrency > 0 {
			c := item.Concurrency
			concurrencyPtr = &c
		} else if current.Concurrency <= 0 {
			c := 1
			concurrencyPtr = &c
		}

		var groupIDsPtr *[]int64
		if !slices.Equal(current.GroupIDs, targetGroups) {
			groupsCopy := append([]int64(nil), targetGroups...)
			groupIDsPtr = &groupsCopy
		}

		var updatedName string
		if strings.TrimSpace(item.Name) != "" {
			updatedName = truncateToolGatewayAccountName(item.Name, current.Name)
		}

		updatedAcc, err := s.UpdateAccount(ctx, current.ID, &UpdateAccountInput{
			Name:                  updatedName,
			Credentials:           credUpdate,
			Extra:                 extra,
			Concurrency:           concurrencyPtr,
			GroupIDs:              groupIDsPtr,
			SkipMixedChannelCheck: true,
		})
		if err != nil {
			return nil, fmt.Errorf("update ToolGateway account %d (%s/%s): %w", current.ID, nodeID, cellID, err)
		}

		if updatedAcc.Schedulable != desiredSchedulable {
			if err := s.accountRepo.SetSchedulable(ctx, current.ID, desiredSchedulable); err != nil {
				return nil, fmt.Errorf("update schedulable for ToolGateway account %d (%s/%s): %w", current.ID, nodeID, cellID, err)
			}
		}
		if desiredSchedulable {
			_ = s.accountRepo.ClearTempUnschedulable(ctx, current.ID)
		}

		result.Updated++
		result.Items = append(result.Items, ToolGatewaySyncItemResult{
			CellID:            cellID,
			AccountID:         current.ID,
			Name:              updatedAcc.Name,
			Schedulable:       desiredSchedulable,
			Action:            "updated",
			CredentialUpdated: credentialUpdated,
		})
	}

	return result, nil
}
