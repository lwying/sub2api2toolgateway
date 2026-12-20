package service

import (
	"context"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
)

// ValidateToolGatewayRequest performs a strictly read-only capability and model
// retirement preflight on raw ToolGateway request JSON bytes via cellgateway.
func ValidateToolGatewayRequest(body []byte, model string) error {
	return cellgateway.ValidateRequest(body, model)
}

// ValidateToolGatewayAccountRequest runs read-only capability and retirement
// checks for both the public requested model and any account-level mapped target.
func ValidateToolGatewayAccountRequest(account *Account, body []byte, model string) error {
	return cellgateway.ValidateAccountRequest(account.toCellGatewayAccount(), body, model)
}

// IsToolGatewayTargetGroup reports whether key's group can route /v1/messages/*
// subpaths to at least one ToolGateway Cell.
func (s *GatewayService) IsToolGatewayTargetGroup(ctx context.Context, key *APIKey, sessionID, reqModel string) bool {
	if s == nil || key == nil {
		return false
	}
	if s.hasCellLedger() && key.GroupID != nil {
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
// auth and before acquiring any user/account concurrency slot or Cell hold
// whenever the target group exclusively routes to ToolGateway accounts.
func (s *GatewayService) ValidateToolGatewayPreSelection(ctx context.Context, key *APIKey, sessionID string, cellBody []byte, reqModel string) error {
	if s == nil || key == nil {
		return nil
	}
	isDedicatedCellGroup := false
	if s.hasCellLedger() && key.GroupID != nil {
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

	cellAccounts := make([]cellgateway.CellAccount, 0, len(accounts))
	for i := range accounts {
		if ca := accounts[i].toCellGatewayAccount(); ca != nil {
			cellAccounts = append(cellAccounts, *ca)
		}
	}
	return cellgateway.ValidateCandidateAccountsRequest(cellAccounts, cellBody, reqModel)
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
