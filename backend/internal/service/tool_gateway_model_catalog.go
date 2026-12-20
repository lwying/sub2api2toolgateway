package service

import (
	"sort"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/pkg/claude"
)

// IsRetiredToolGatewayModel reports whether requestedModel targets a retired
// model family declared in internal/cellgateway/capability_spec.json on ToolGateway
// accounts across all auth modes (e.g. claude-sonnet-4-6, claude-sonnet-4.6,
// [1m] variants, and dated snapshots).
func IsRetiredToolGatewayModel(requestedModel string) bool {
	return cellgateway.IsRetiredModel(requestedModel)
}

// toolGatewayListingModelIDs delegates to cellgateway.CellAccount.ListingModelIDs.
func (a *Account) toolGatewayListingModelIDs() []string {
	return a.toCellGatewayAccount().ListingModelIDs()
}

func orderAnthropicCatalogModels(modelSet map[string]struct{}) []string {
	if len(modelSet) == 0 {
		return []string{}
	}
	ordered := make([]string, 0, len(modelSet))
	used := make(map[string]struct{}, len(modelSet))
	for _, m := range claude.DefaultModels {
		if _, ok := modelSet[m.ID]; ok {
			ordered = append(ordered, m.ID)
			used[m.ID] = struct{}{}
		}
	}
	if len(used) < len(modelSet) {
		extras := make([]string, 0, len(modelSet)-len(used))
		for id := range modelSet {
			if _, ok := used[id]; !ok {
				extras = append(extras, id)
			}
		}
		sort.Strings(extras)
		ordered = append(ordered, extras...)
	}
	return ordered
}
