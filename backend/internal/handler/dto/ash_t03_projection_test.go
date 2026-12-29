package dto

import (
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

func TestASHT03LiteListAndDetailCarrySanitizedSelfHealTelemetry(t *testing.T) {
	acc := &service.Account{
		ID:       1,
		Name:     "node-01/cell-01",
		Platform: service.PlatformAnthropic,
		Type:     service.AccountTypeAPIKey,
		Status:   service.StatusActive,
		Extra: map[string]any{
			"tool_gateway_mode":         true,
			"node_schedulable":          false,
			"node_reason":               "auto_heal_circuit_open",
			"all_roles_running":         false,
			"needs_recover":             true,
			"readiness_latch":           "termination_unconfirmed",
			"runs_unknown":              true,
			"unreconciled_count":        float64(4),
			"safe_reconcilable_count":   float64(1),
			"active_run_count":          float64(2),
			"max_approval_wait_ms":      float64(1_200_000),
			"auto_heal_state":           "circuit_open",
			"auto_heal_attempts":        float64(3),
			"last_auto_heal_at":         "2026-12-28T05:00:00Z",
			"last_auto_heal_error":      "recover_failed",
			"node_control_capabilities": []any{"health-detail", "recover"},
			"node_control_token":        "super-secret-token",
		},
	}

	full := AccountFromService(acc)
	list := AccountListItemFromAccount(full)
	if full.CellAccountProjection == nil || list.CellAccountProjection == nil {
		t.Fatal("missing CellAccountProjection")
	}
	if list.AutoHealState != "circuit_open" || list.NodeSchedulable {
		t.Fatalf("list projection = state:%q sched:%v, want circuit_open/false", list.AutoHealState, list.NodeSchedulable)
	}
	if list.NeedsRecover == nil || !*list.NeedsRecover {
		t.Fatalf("list.NeedsRecover = %v, want true", list.NeedsRecover)
	}
	if list.MaxApprovalWaitMS == nil || *list.MaxApprovalWaitMS != 1_200_000 {
		t.Fatalf("list.MaxApprovalWaitMS = %v, want 1200000", list.MaxApprovalWaitMS)
	}
	if _, leaked := list.Extra["node_control_token"]; leaked {
		t.Fatal("node_control_token leaked into extra")
	}
	if _, rawDup := list.Extra["auto_heal_state"]; rawDup {
		t.Fatal("raw auto_heal_state was not filtered by redactCellAccountExtra")
	}
	if list.HasControl {
		t.Fatal("HasControl = true without control credentials, want false")
	}

	accWithControl := *acc
	accWithControl.Credentials = map[string]any{
		"control_base_url":   "https://node.example.test",
		"node_control_token": "ctrl-secret-123456",
	}
	fullWithCtrl := AccountFromService(&accWithControl)
	listWithCtrl := AccountListItemFromAccount(fullWithCtrl)
	if !fullWithCtrl.HasControl || !listWithCtrl.HasControl {
		t.Fatalf("HasControl = full:%v list:%v, want true/true", fullWithCtrl.HasControl, listWithCtrl.HasControl)
	}
	if _, leaked := listWithCtrl.Extra["control_base_url"]; leaked {
		t.Fatal("control_base_url leaked into extra")
	}
	if _, leaked := listWithCtrl.Extra["node_control_token"]; leaked {
		t.Fatal("node_control_token leaked into extra")
	}
}
