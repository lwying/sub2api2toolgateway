package service

import (
	"context"
	"sort"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
)

// ToolGatewayCellDiagnostics holds real-time advisory anti-association and
// Pro group-guardrail diagnostics for a ToolGateway Cell account.
type ToolGatewayCellDiagnostics struct {
	EgressCorrelation *cellgateway.CellEgressCorrelation
	ConfigWarnings    []string
	NonCCGroupIDs     []int64
	NonCCGroupNames   []string
}

// ToolGatewayDiagnosticsService exposes fleet-wide advisory egress anti-association
// and non_cc_group_mix diagnostics without expanding unrelated AdminService stubs.
type ToolGatewayDiagnosticsService interface {
	GetToolGatewayCellDiagnostics(ctx context.Context, accountIDs []int64) (map[int64]ToolGatewayCellDiagnostics, error)
}

func (s *adminServiceImpl) GetToolGatewayCellDiagnostics(ctx context.Context, accountIDs []int64) (map[int64]ToolGatewayCellDiagnostics, error) {
	out := make(map[int64]ToolGatewayCellDiagnostics, len(accountIDs))
	if len(accountIDs) == 0 || s == nil || s.accountRepo == nil || s.cellGateway == nil {
		return out, nil
	}

	requested := make(map[int64]struct{}, len(accountIDs))
	for _, id := range accountIDs {
		if id > 0 {
			requested[id] = struct{}{}
		}
	}
	if len(requested) == 0 {
		return out, nil
	}

	anthropicAccounts, err := s.accountRepo.ListByPlatform(ctx, PlatformAnthropic)
	if err != nil {
		return nil, err
	}

	groupByID := make(map[int64]Group)

	entries := make([]cellgateway.FleetEgressEntry, 0, len(anthropicAccounts))
	requestedAccounts := make(map[int64]*Account, len(requested))
	for i := range anthropicAccounts {
		acc := &anthropicAccounts[i]
		if !acc.IsToolGateway() {
			continue
		}
		if _, ok := requested[acc.ID]; ok {
			requestedAccounts[acc.ID] = acc
		}
		for _, g := range acc.Groups {
			if g != nil && g.ID > 0 {
				if _, exists := groupByID[g.ID]; !exists {
					groupByID[g.ID] = *g
				}
			}
		}
		entries = append(entries, cellgateway.FleetEgressEntry{
			AccountID:       acc.ID,
			CellID:          acc.GetExtraString("cell_id"),
			NodeID:          acc.GetExtraString("node_id"),
			GroupIDs:        accountEffectiveGroupIDs(acc),
			AuthMode:        acc.GetExtraString("auth_mode"),
			Active:          acc.IsActive() && !cellgateway.IsCellInactiveLifecycleReason(acc.CellNodeReason()),
			Fingerprint:     cellgateway.EgressFingerprintFromExtra(acc.Extra),
			NodeCorrelation: cellgateway.EgressCorrelationFromExtra(acc.Extra),
		})
	}

	correlations := cellgateway.ComputeFleetEgressCorrelation(entries)

	for id := range requested {
		acc := requestedAccounts[id]
		if acc == nil {
			continue
		}
		var diag ToolGatewayCellDiagnostics
		if corr, ok := correlations[id]; ok && corr != nil {
			diag.EgressCorrelation = corr
		}
		if strings.EqualFold(strings.TrimSpace(acc.GetExtraString("auth_mode")), "login") {
			nonCCIDs, nonCCNames := s.resolveNonCCGroupsForAccount(ctx, acc, groupByID)
			if len(nonCCIDs) > 0 {
				diag.ConfigWarnings = []string{cellgateway.CellConfigWarningNonCCGroupMix}
				diag.NonCCGroupIDs = nonCCIDs
				diag.NonCCGroupNames = nonCCNames
			}
		}
		if diag.EgressCorrelation != nil || len(diag.ConfigWarnings) > 0 {
			out[id] = diag
		}
	}
	return out, nil
}

func accountEffectiveGroupIDs(acc *Account) []int64 {
	if acc == nil {
		return nil
	}
	if len(acc.GroupIDs) > 0 {
		return acc.GroupIDs
	}
	if len(acc.Groups) == 0 {
		return nil
	}
	ids := make([]int64, 0, len(acc.Groups))
	for _, g := range acc.Groups {
		if g != nil && g.ID > 0 {
			ids = append(ids, g.ID)
		}
	}
	return ids
}

func (s *adminServiceImpl) resolveNonCCGroupsForAccount(ctx context.Context, acc *Account, groupByID map[int64]Group) ([]int64, []string) {
	if acc == nil {
		return nil, nil
	}
	groupIDs := accountEffectiveGroupIDs(acc)
	if len(groupIDs) == 0 {
		return nil, nil
	}
	return s.resolveNonCCGroupsByIDs(ctx, groupIDs, groupByID)
}

func (s *adminServiceImpl) resolveNonCCGroupsByIDs(ctx context.Context, groupIDs []int64, groupByID map[int64]Group) ([]int64, []string) {
	if len(groupIDs) == 0 {
		return nil, nil
	}
	seenIDs := make(map[int64]struct{}, len(groupIDs))
	var nonCCIDs []int64
	var nonCCNames []string
	for _, gid := range groupIDs {
		if gid <= 0 {
			continue
		}
		if _, dup := seenIDs[gid]; dup {
			continue
		}
		seenIDs[gid] = struct{}{}
		g, ok := groupByID[gid]
		if !ok && s != nil && s.groupRepo != nil {
			loaded, err := s.groupRepo.GetByIDLite(ctx, gid)
			if err == nil && loaded != nil {
				g = *loaded
				ok = true
				if groupByID != nil {
					groupByID[gid] = g
				}
			}
		}
		if !ok || g.Platform != PlatformAnthropic || g.ClaudeCodeOnly {
			continue
		}
		nonCCIDs = append(nonCCIDs, gid)
		if name := strings.TrimSpace(g.Name); name != "" {
			nonCCNames = append(nonCCNames, name)
		}
	}
	sort.Slice(nonCCIDs, func(i, j int) bool { return nonCCIDs[i] < nonCCIDs[j] })
	sort.Strings(nonCCNames)
	return nonCCIDs, nonCCNames
}
