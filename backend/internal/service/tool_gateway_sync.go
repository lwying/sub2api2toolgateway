package service

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/secretbox"
	"net"
	"net/http"
	"strings"
	"time"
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
	ConfigGeneration         int64          `json:"config_generation,omitempty"`
	AccountBindingGeneration int64          `json:"account_binding_generation,omitempty"`
	Revision                 int64          `json:"revision,omitempty"`
	ObservedAt               string         `json:"observed_at,omitempty"`
	AuthMode                 *string        `json:"auth_mode,omitempty"`
	SubscriptionType         *string        `json:"subscription_type,omitempty"`
	LoginExpiresAt           *string        `json:"login_expires_at,omitempty"`
	LoginExpiresSupported    *bool          `json:"login_expires_supported,omitempty"`
	SubjectHash              *string        `json:"subject_hash,omitempty"`
	IdentityState            *string        `json:"identity_state,omitempty"`
	NodeSchedulable          *bool          `json:"node_schedulable,omitempty"`
	NodeReason               *string        `json:"node_reason,omitempty"`
	UpstreamHealth           map[string]any `json:"upstream_health,omitempty"`
	QuotaSnapshot            map[string]any `json:"quota_snapshot,omitempty"`
	ResetCredits             map[string]any `json:"reset_credits,omitempty"`
	ResetCreditsSummary      map[string]any `json:"reset_credits_summary,omitempty"`
	OperationID              string         `json:"operation_id,omitempty"`
	CellID                   string         `json:"cell_id"`
	Name                     string         `json:"name,omitempty"`
	APIKey                   string         `json:"api_key,omitempty"`
	Concurrency              int            `json:"concurrency,omitempty"`
	MaxScopes                int            `json:"max_scopes,omitempty"`
	MaxMainSessions          int            `json:"max_main_sessions,omitempty"`
	Schedulable            *bool    `json:"schedulable,omitempty"`
	Reason                 string   `json:"reason,omitempty"`
	FreshEmptyVolume       bool     `json:"fresh_empty_volume,omitempty"`
	NonResidentialTest     *bool    `json:"non_residential_test,omitempty"`
	StickyOnlyEnterPercent *float64 `json:"sticky_only_enter_percent,omitempty"`
	StickyOnlyExitPercent  *float64 `json:"sticky_only_exit_percent,omitempty"`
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
	Stale             bool   `json:"stale,omitempty"`
	KeySHA256         string `json:"key_sha256,omitempty"`
	CellID            string `json:"cell_id"`
	AccountID         int64  `json:"account_id,omitempty"`
	Name              string `json:"name,omitempty"`
	Schedulable       bool   `json:"schedulable"`
	Action            string `json:"action"` // created / updated / skipped_unregistered
	CredentialUpdated bool   `json:"credential_updated,omitempty"`
	Admitted          bool   `json:"admitted,omitempty"`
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
	host := strings.ToLower(u.Hostname())
	if port := u.Port(); port != "" && port != "443" {
		host = net.JoinHostPort(host, port)
	} else if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	u.Host = host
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

// ToolGatewaySyncRepository applies the entire validated batch in one database
// transaction, including both uniqueness identities and scheduler notification.
type ToolGatewaySyncRepository interface {
	ApplyToolGatewaySync(context.Context, *ToolGatewaySyncInput, SecretEncryptor) (*ToolGatewaySyncResult, error)
}

func cellKeyCipher(cfg *config.Config) (SecretEncryptor, error) {
	if cfg == nil || !cfg.Totp.EncryptionKeyConfigured {
		return nil, errors.New("persistent encryption key required for ToolGateway credentials")
	}
	return secretbox.New(cfg.Totp.EncryptionKey)
}

func CellTargetDigest(origin, id, key string) string {
	d := cellDigest(origin, id, key)
	return hex.EncodeToString(d[:])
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

	if err := ValidateCellStickyThresholds(input.StickyOnlyEnterPercent, input.StickyOnlyExitPercent); err != nil {
		return nil, err
	}

	seenCells := make(map[string]struct{}, len(input.Cells))
	for _, c := range input.Cells {
		cellID, err := validateToolGatewaySyncIdentifier("cell_id", c.CellID)
		if err != nil {
			return nil, err
		}
		if _, dup := seenCells[cellID]; dup {
			return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", fmt.Sprintf("duplicate cell_id %q in batch", cellID))
		}
		seenCells[cellID] = struct{}{}
		if c.MaxMainSessions < 0 || c.MaxMainSessions > 64 {
			return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "max_main_sessions must be between 0 and 64")
		}
		if c.MaxScopes > 0 && c.MaxMainSessions > c.MaxScopes {
			return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "max_main_sessions must not exceed max_scopes")
		}
		effEnter := c.StickyOnlyEnterPercent
		if effEnter == nil {
			effEnter = input.StickyOnlyEnterPercent
		}
		effExit := c.StickyOnlyExitPercent
		if effExit == nil {
			effExit = input.StickyOnlyExitPercent
		}
		if err := ValidateCellStickyThresholds(effEnter, effExit); err != nil {
			return nil, err
		}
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
	repo, ok := s.accountRepo.(ToolGatewaySyncRepository)
	if !ok {
		return nil, infraerrors.New(503, "TOOL_GATEWAY_SYNC_UNAVAILABLE", "transactional sync repository required")
	}
	batch := *input
	batch.NodeID = nodeID
	batch.IngressBaseURL = ingressOrigin
	batch.NodeControlToken = strings.TrimSpace(input.NodeControlToken)
	if input.ControlBaseURL == "" || batch.NodeControlToken == "" {
		batch.ControlBaseURL, batch.NodeControlToken = "", ""
	} else {
		u, err := parseCellControlOrigin(input.ControlBaseURL)
		if err != nil {
			return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "invalid control_base_url")
		}
		batch.ControlBaseURL = u.String()
		if strings.ContainsFunc(batch.NodeControlToken, unicode.IsControl) {
			return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "invalid node_control_token")
		}
	}
	batch.Cells = append([]ToolGatewaySyncCellInput(nil), input.Cells...)
	var cipher SecretEncryptor
	for i := range batch.Cells {
		c := &batch.Cells[i]
		c.CellID = strings.TrimSpace(c.CellID)
		c.APIKey = strings.TrimSpace(c.APIKey)
		if batch.SnapshotOnly {
			c.APIKey = ""
			c.FreshEmptyVolume = false
		}
		if c.ConfigGeneration < 0 || c.AccountBindingGeneration < 0 || c.Revision < 0 {
			return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "invalid credential or generation in snapshot")
		}
		if c.ObservedAt != "" {
			if _, err := time.Parse(time.RFC3339Nano, c.ObservedAt); err != nil {
				return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "invalid observed_at")
			}
		}
		c.Name = truncateToolGatewayAccountName(c.Name, nodeID+"/"+c.CellID)
		c.Reason = strings.TrimSpace(c.Reason)
		if utf8.RuneCountInString(c.Reason) > 256 {
			c.Reason = string([]rune(c.Reason)[:256])
		}
		if c.StickyOnlyEnterPercent == nil && input.StickyOnlyEnterPercent != nil {
			v := *input.StickyOnlyEnterPercent
			c.StickyOnlyEnterPercent = &v
		}
		if c.StickyOnlyExitPercent == nil && input.StickyOnlyExitPercent != nil {
			v := *input.StickyOnlyExitPercent
			c.StickyOnlyExitPercent = &v
		}
		if c.APIKey != "" && cipher == nil {
			var err error
			cipher, err = cellKeyCipher(s.cfg)
			if err != nil {
				return nil, infraerrors.New(503, "TOOL_GATEWAY_SYNC_KEY_UNAVAILABLE", "persistent encryption key required")
			}
		}
	}
	res, err := repo.ApplyToolGatewaySync(ctx, &batch, cipher)
	if err != nil {
		return nil, err
	}
	if res == nil || res.Created > 0 || res.Updated > 0 || res.Skipped == 0 {
		s.invalidateAvailableModelsCache(nil, PlatformAnthropic)
	}
	return res, nil
}
