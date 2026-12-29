package cellgateway

import (
	"strings"
	"testing"
	"time"
)

func TestASHT03SyncTelemetryProjectionAndCircuitOpenForcesUnschedulable(t *testing.T) {
	allRoles := true
	needsRecover := false
	runsUnknown := true
	unrecCount := 2
	safeCount := 1
	activeCount := 3
	maxWait := int64(900_000)
	attempts := 3
	lastAt := time.Date(2026, 12, 28, 5, 0, 0, 0, time.UTC)
	schedTrue := true
	reason := "auto_heal_circuit_open"

	cell := NodeSyncCellInput{
		CellID:          "cell-01",
		NodeSchedulable: &schedTrue,
		NodeReason:      &reason,
		CellHealthTelemetry: CellHealthTelemetry{
			AllRolesRunning:         &allRoles,
			NeedsRecover:            &needsRecover,
			ReadinessLatch:          "termination_unconfirmed",
			RunsUnknown:             &runsUnknown,
			UnreconciledCount:       &unrecCount,
			SafeReconcilableCount:   &safeCount,
			ActiveRunCount:          &activeCount,
			MaxApprovalWaitMS:       &maxWait,
			AutoHealState:           "circuit_open",
			AutoHealAttempts:        &attempts,
			LastAutoHealAt:          &lastAt,
			LastAutoHealError:       "recover_failed\n" + strings.Repeat("x", 400),
			NodeControlCapabilities: []string{"health-detail", "recover", "recover"},
		},
	}

	patch := cell.Projection()
	if patch["node_schedulable"] != false {
		t.Fatalf("Projection() node_schedulable = %v, want false when circuit_open", patch["node_schedulable"])
	}
	if patch["auto_heal_state"] != "circuit_open" {
		t.Fatalf("Projection() auto_heal_state = %v, want circuit_open", patch["auto_heal_state"])
	}
	if patch["all_roles_running"] != true || patch["max_approval_wait_ms"] != int64(900_000) {
		t.Fatalf("Projection() missing telemetry fields: %+v", patch)
	}
	if errStr, ok := patch["last_auto_heal_error"].(string); !ok || len([]rune(errStr)) > 256 || strings.Contains(errStr, "\n") {
		t.Fatalf("last_auto_heal_error not sanitized/bounded: %q", errStr)
	}

	// circuit_open overrides stale "ready" node_reason so UI and routing stay aligned.
	readyReason := "ready"
	spoofed := NodeSyncCellInput{
		CellID:              "cell-spoof",
		NodeSchedulable:     &schedTrue,
		NodeReason:          &readyReason,
		CellHealthTelemetry: CellHealthTelemetry{AutoHealState: "circuit_open"},
	}
	sp := spoofed.Projection()
	if sp["node_schedulable"] != false || sp["node_reason"] != "auto_heal_circuit_open" || sp["sync_reason"] != "auto_heal_circuit_open" {
		t.Fatalf("circuit_open with ready reason = %+v, want false/auto_heal_circuit_open", sp)
	}

	// Legacy cell omitting all 13 new fields must NOT synthesize false fault booleans.
	legacy := NodeSyncCellInput{CellID: "cell-legacy", NodeSchedulable: &schedTrue}
	lp := legacy.Projection()
	for _, k := range []string{"all_roles_running", "needs_recover", "readiness_latch", "runs_unknown", "auto_heal_state", "max_approval_wait_ms"} {
		if _, present := lp[k]; present {
			t.Fatalf("legacy Projection() unexpectedly synthesized %q=%v", k, lp[k])
		}
	}
}

func TestASHT03ValidateSyncBatchRejectsInvalidAutoHealStateAndNegativeCounts(t *testing.T) {
	neg := -1
	badBatch := &NodeSyncBatch{
		SchemaVersion:  SyncSchemaVersion,
		NodeID:         "node-01",
		IngressBaseURL: "https://node.example.com",
		TargetGroupID:  1,
		Cells: []NodeSyncCellInput{
			{CellID: "cell-01", CellHealthTelemetry: CellHealthTelemetry{AutoHealState: "bogus_state"}},
		},
	}
	if _, _, err := ValidateAndNormalizeSyncBatch(badBatch, nil); err == nil {
		t.Fatal("expected error for invalid auto_heal_state")
	}
	badBatch.Cells[0] = NodeSyncCellInput{CellID: "cell-01", CellHealthTelemetry: CellHealthTelemetry{UnreconciledCount: &neg}}
	if _, _, err := ValidateAndNormalizeSyncBatch(badBatch, nil); err == nil {
		t.Fatal("expected error for negative unreconciled_count")
	}
}

func TestASHT03ProjectionClearsStaleLatchAndErrorOnRecovery(t *testing.T) {
	allRoles := true
	runsUnknown := false
	recovered := NodeSyncCellInput{
		CellID: "cell-01",
		CellHealthTelemetry: CellHealthTelemetry{
			AllRolesRunning:   &allRoles,
			RunsUnknown:       &runsUnknown,
			ReadinessLatch:    "",
			AutoHealState:     "idle",
			LastAutoHealError: "",
		},
	}
	patch := recovered.Projection()
	latch, hasLatch := patch["readiness_latch"]
	if !hasLatch || latch != "" {
		t.Fatalf("expected explicit empty readiness_latch to clear stale value, got has=%v val=%v", hasLatch, latch)
	}
	errVal, hasErr := patch["last_auto_heal_error"]
	if !hasErr || errVal != "" {
		t.Fatalf("expected explicit empty last_auto_heal_error to clear stale value, got has=%v val=%v", hasErr, errVal)
	}
}

func TestASHT03UnmeasuredSyncDoesNotClearReadinessLatch(t *testing.T) {
	allRoles := true
	unmeasured := NodeSyncCellInput{
		CellID: "cell-01",
		CellHealthTelemetry: CellHealthTelemetry{
			AllRolesRunning: &allRoles,
			RunsUnknown:     nil,
			AutoHealState:   "healing",
			ReadinessLatch:  "",
		},
	}
	patch := unmeasured.Projection()
	if val, present := patch["readiness_latch"]; present {
		t.Fatalf("unmeasured sync (RunsUnknown==nil, empty ReadinessLatch) must omit readiness_latch from projection patch, got %q", val)
	}

	// Explicit non-empty readiness_latch on an unmeasured sync is still projected.
	explicitLatch := NodeSyncCellInput{
		CellID: "cell-01",
		CellHealthTelemetry: CellHealthTelemetry{
			RunsUnknown:    nil,
			AutoHealState:  "healing",
			ReadinessLatch: "termination_unconfirmed",
		},
	}
	ep := explicitLatch.Projection()
	if ep["readiness_latch"] != "termination_unconfirmed" {
		t.Fatalf("explicit non-empty readiness_latch = %v, want termination_unconfirmed", ep["readiness_latch"])
	}

	// Measured sync (RunsUnknown != nil) with empty ReadinessLatch clears stale latch.
	runsUnknown := false
	measured := NodeSyncCellInput{
		CellID: "cell-01",
		CellHealthTelemetry: CellHealthTelemetry{
			RunsUnknown:    &runsUnknown,
			AutoHealState:  "idle",
			ReadinessLatch: "",
		},
	}
	mp := measured.Projection()
	if val, present := mp["readiness_latch"]; !present || val != "" {
		t.Fatalf("measured sync with empty readiness_latch should clear it, got present=%v val=%v", present, val)
	}
}
