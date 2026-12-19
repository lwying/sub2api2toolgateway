package service

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
)

// toolGatewayCapabilitySpecSHA256 pins the exact SHA-256 digest of
// tool_gateway_capability_spec.json, which is byte-identical to
// internal/cellgateway/capability_spec.json and
// agent-cli/internal/modelprofile/capability_spec.json.
const toolGatewayCapabilitySpecSHA256 = cellgateway.CapabilitySpecSHA256

//go:embed tool_gateway_capability_spec.json
var toolGatewayCapabilitySpecJSON []byte

var toolGatewayCapSpecDigest string

func init() {
	sum := sha256.Sum256(toolGatewayCapabilitySpecJSON)
	toolGatewayCapSpecDigest = hex.EncodeToString(sum[:])
	if toolGatewayCapSpecDigest != toolGatewayCapabilitySpecSHA256 {
		panic(fmt.Sprintf("tool_gateway_capability_spec.json SHA-256 mismatch: got %s, want %s", toolGatewayCapSpecDigest, toolGatewayCapabilitySpecSHA256))
	}
}

// ValidateToolGatewayRequest performs a strictly read-only capability and model
// retirement preflight on raw ToolGateway request JSON bytes via cellgateway.
func ValidateToolGatewayRequest(body []byte, model string) error {
	return cellgateway.ValidateRequest(body, model)
}

// ValidateToolGatewayAccountRequest runs read-only capability and retirement
// checks for both the public requested model and any account-level mapped target.
func ValidateToolGatewayAccountRequest(account *Account, body []byte, model string) error {
	if err := ValidateToolGatewayRequest(body, model); err != nil {
		return err
	}
	if account == nil || !account.IsToolGateway() {
		return nil
	}
	trimmed := strings.TrimSpace(model)
	if trimmed == "" {
		return nil
	}
	mapped, matched := account.ResolveMappedModel(trimmed)
	mapped = strings.TrimSpace(mapped)
	if !matched || mapped == "" {
		return nil
	}
	if IsRetiredToolGatewayModel(mapped) {
		return fmt.Errorf("model %q maps to retired %q which is no longer supported on ToolGateway", trimmed, mapped)
	}
	if !strings.EqualFold(mapped, trimmed) {
		return ValidateToolGatewayRequest(body, mapped)
	}
	return nil
}

// IsToolGatewayTargetGroup reports whether key's group can route /v1/messages/*
// subpaths to at least one ToolGateway Cell.
func (s *GatewayService) IsToolGatewayTargetGroup(ctx context.Context, key *APIKey, sessionID, reqModel string) bool {
	if s == nil || key == nil {
		return false
	}
	if s.cellPins != nil && key.GroupID != nil {
		if dedicated, err := s.HasCellGroup(ctx, key.GroupID, sessionID); err == nil && dedicated {
			return true
		}
	}
	accounts := s.listToolGatewayCandidateAccountsForPrecheck(ctx, key, reqModel)
	for i := range accounts {
		if accounts[i].IsToolGateway() {
			return true
		}
	}
	return false
}

// ValidateToolGatewayPreSelection runs read-only C1/C4 validation after client
// auth and before acquiring any user/account concurrency slot or CellRoute hold
// whenever the target group exclusively routes to ToolGateway accounts.
func (s *GatewayService) ValidateToolGatewayPreSelection(ctx context.Context, key *APIKey, sessionID string, cellBody []byte, reqModel string) error {
	if s == nil || key == nil {
		return nil
	}
	isDedicatedCellGroup := false
	if s.cellPins != nil && key.GroupID != nil {
		dedicated, err := s.HasCellGroup(ctx, key.GroupID, sessionID)
		if err == nil && dedicated {
			isDedicatedCellGroup = true
		}
	}

	accounts := s.listToolGatewayCandidateAccountsForPrecheck(ctx, key, reqModel)
	isPureToolGatewayGroup := isDedicatedCellGroup
	if !isPureToolGatewayGroup && len(accounts) > 0 {
		allTG := true
		for i := range accounts {
			if !accounts[i].IsToolGateway() {
				allTG = false
				break
			}
		}
		isPureToolGatewayGroup = allTG
	}
	if !isPureToolGatewayGroup {
		return nil
	}

	if err := ValidateToolGatewayRequest(cellBody, reqModel); err != nil {
		return err
	}

	trimmedModel := strings.TrimSpace(reqModel)
	if trimmedModel == "" || len(accounts) == 0 {
		return nil
	}

	sawMappedRetired := false
	sawNonRetiredSupport := false
	for i := range accounts {
		acc := &accounts[i]
		if !acc.IsToolGateway() {
			continue
		}
		mapped, matched := acc.ResolveMappedModel(trimmedModel)
		if matched && IsRetiredToolGatewayModel(mapped) {
			sawMappedRetired = true
			continue
		}
		if acc.IsModelSupported(trimmedModel) {
			sawNonRetiredSupport = true
			if matched && strings.TrimSpace(mapped) != "" && !strings.EqualFold(strings.TrimSpace(mapped), trimmedModel) {
				if err := ValidateToolGatewayRequest(cellBody, mapped); err != nil {
					return err
				}
			}
		}
	}
	if sawMappedRetired && !sawNonRetiredSupport {
		return fmt.Errorf("model %q maps to retired claude-sonnet-4-6 and is no longer supported on ToolGateway", trimmedModel)
	}
	return nil
}

func (s *GatewayService) listToolGatewayCandidateAccountsForPrecheck(ctx context.Context, key *APIKey, reqModel string) []Account {
	if s == nil || key == nil {
		return nil
	}
	if s.accountRepo != nil {
		if accounts, err := s.listModelCatalogAccounts(ctx, key.GroupID); err == nil && len(accounts) > 0 {
			out := make([]Account, 0, len(accounts))
			for i := range accounts {
				if accounts[i].Platform == PlatformAnthropic {
					out = append(out, accounts[i])
				}
			}
			if len(out) > 0 {
				return out
			}
		}
	}
	if s.schedulerSnapshot == nil && s.accountRepo == nil {
		return nil
	}
	resolvedCtx, platform, forced, err := s.resolvePlatform(ctx, key.GroupID, key.Group, reqModel)
	if err != nil || platform != PlatformAnthropic {
		return nil
	}
	accounts, _, err := s.listSchedulableAccounts(resolvedCtx, key.GroupID, platform, forced)
	if err != nil {
		return nil
	}
	return accounts
}

func stripToolGatewayExternalPrefixes(raw string) string {
	return cellgateway.StripExternalPrefixes(raw)
}
