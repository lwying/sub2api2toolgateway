//go:build unit || integration

package cellgateway

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/domain"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

// LedgerHoldView exposes the observable tool_gateway_run_holds state for contract assertions.
type LedgerHoldView struct {
	Exists        bool
	Provisional   bool
	Fence         string
	AcceptedOrder int64
	TerminalSeen  bool
	ToolWait      bool
}

// CellLedgerContractHarness connects RunCellLedgerContractSuite to either
// MemCellLedgerAdapter (-tags=unit) or PostgresRedisCellLedgerAdapter (-tags=integration).
type CellLedgerContractHarness struct {
	Ledger                 CellLedgerPort
	Cipher                 SecretEncryptor
	CreateGroup            func(ctx context.Context, name, description, platform string) int64
	BindAccountGroups      func(ctx context.Context, accountID int64, groupIDs []int64)
	SetGroupStickyJSON     func(ctx context.Context, rawJSON string)
	InspectHold            func(ctx context.Context, accountID int64, sessionID string) LedgerHoldView
	CountPosts             func(ctx context.Context, accountID int64, sessionID string) int
	InspectPin             func(ctx context.Context, groupID int64, sessionID string) (accountID int64, exists bool)
	InjectLegacyStickyKeys func(ctx context.Context, accountID int64, enter, exit float64, adminSource bool)
}

// RunCellLedgerContractSuite verifies all three-stage Typestate invariants,
// SubScope CompleteToolWait non-clobbering, SetCellSchedulable duplicate &
// single-survivor auto-recovery, and Sticky-only migration + hysteresis latches.
func RunCellLedgerContractSuite(t *testing.T, newHarness func(t *testing.T) CellLedgerContractHarness) {
	t.Helper()

	seedAdmittedCell := func(t *testing.T, h CellLedgerContractHarness, groupID int64, nodeSuffix, cellID string) (int64, [32]byte) {
		t.Helper()
		ctx := t.Context()
		nodeID := "node-" + nodeSuffix
		origin := "https://" + nodeID + ".example"
		apiKey := "agw_contract_key_" + cellID
		ready := true
		authLogin := "login"
		rec, err := h.Ledger.SyncNodeBatch(ctx, &NodeSyncBatch{
			SchemaVersion:  SyncSchemaVersion,
			NodeID:         nodeID,
			IngressBaseURL: origin,
			TargetGroupID:  groupID,
			Cells: []NodeSyncCellInput{{
				CellID:           cellID,
				Name:             nodeID + "/" + cellID,
				APIKey:           apiKey,
				Concurrency:      2,
				MaxScopes:        4,
				MaxMainSessions:  2,
				AuthMode:         &authLogin,
				NodeSchedulable:  &ready,
				FreshEmptyVolume: true,
			}},
		}, h.Cipher)
		if err != nil {
			t.Fatalf("SyncNodeBatch seed failed: %v", err)
		}
		if len(rec.Items) != 1 || rec.Items[0].AccountID <= 0 {
			t.Fatalf("unexpected sync receipt: %+v", rec)
		}
		accID := rec.Items[0].AccountID
		if !rec.Items[0].Admitted {
			if _, err := h.Ledger.AdmitCell(ctx, accID); err != nil {
				t.Fatalf("AdmitCell failed: %v", err)
			}
		}
		return accID, ComputeTargetDigest(origin, cellID, apiKey)
	}

	t.Run("Stage1_ProvisionalAutoRollbacksOnEarlyReturnOrPanic", func(t *testing.T) {
		h := newHarness(t)
		ctx := t.Context()
		gid := h.CreateGroup(ctx, "tg-test-"+NewFenceUUID()[:8], "[non-prod]", domain.PlatformAnthropic)
		accID, target := seedAdmittedCell(t, h, gid, NewFenceUUID()[:8], "cell-prov")

		sessErr := "sess-prov-err-" + NewFenceUUID()
		wantErr := errors.New("pre-send capability veto")
		err := h.Ledger.SelectAndLease(ctx, LeaseRequest{
			Post: CellPost{
				Key:     SessionKey{Group: gid, User: 101, ID: sessErr},
				Account: accID,
				Target:  target,
				Fence:   NewFenceUUID(),
				Model:   "claude-sonnet-5-5",
			},
			Bound: false,
		}, func(_ context.Context, seg *ProvisionalSegment) (LeaseDisposition, error) {
			hv := h.InspectHold(ctx, accID, sessErr)
			if !hv.Exists || !hv.Provisional {
				t.Fatalf("expected provisional hold inside Stage 1, got %+v", hv)
			}
			if cnt := h.CountPosts(ctx, accID, sessErr); cnt != 1 {
				t.Fatalf("expected 1 post inside Stage 1, got %d", cnt)
			}
			_ = seg
			return nil, wantErr
		})
		if !errors.Is(err, wantErr) {
			t.Fatalf("expected %v, got %v", wantErr, err)
		}
		if hv := h.InspectHold(ctx, accID, sessErr); hv.Exists {
			t.Fatalf("provisional hold must auto-rollback on pre-dispatch error, got %+v", hv)
		}
		if cnt := h.CountPosts(ctx, accID, sessErr); cnt != 0 {
			t.Fatalf("provisional post must auto-rollback, got %d", cnt)
		}
		if _, pinned := h.InspectPin(ctx, gid, sessErr); pinned {
			t.Fatalf("unsent provisional attempt must never write 30d binding")
		}

		// Pre-dispatch panic must ALSO auto-rollback the provisional hold!
		sessPanic := "sess-prov-panic-" + NewFenceUUID()
		func() {
			defer func() {
				if r := recover(); r == nil {
					t.Fatalf("expected panic to propagate")
				}
			}()
			_ = h.Ledger.SelectAndLease(ctx, LeaseRequest{
				Post: CellPost{
					Key:     SessionKey{Group: gid, User: 101, ID: sessPanic},
					Account: accID,
					Target:  target,
					Fence:   NewFenceUUID(),
					Model:   "claude-sonnet-5-5",
				},
				Bound: false,
			}, func(_ context.Context, _ *ProvisionalSegment) (LeaseDisposition, error) {
				panic("boom before MarkDispatched")
			})
		}()
		if hv := h.InspectHold(ctx, accID, sessPanic); hv.Exists {
			t.Fatalf("provisional hold must auto-rollback on pre-dispatch panic, got %+v", hv)
		}
	})

	t.Run("Stage2_DispatchedPanicAndUnhandledErrorDefaultFailClosedFenced", func(t *testing.T) {
		h := newHarness(t)
		ctx := t.Context()
		gid := h.CreateGroup(ctx, "tg-test-"+NewFenceUUID()[:8], "[non-prod]", domain.PlatformAnthropic)
		accID, target := seedAdmittedCell(t, h, gid, NewFenceUUID()[:8], "cell-disp-fence")

		sessPanic := "sess-disp-panic-" + NewFenceUUID()
		func() {
			defer func() {
				if r := recover(); r == nil {
					t.Fatalf("expected post-dispatch panic to propagate")
				}
			}()
			_ = h.Ledger.SelectAndLease(ctx, LeaseRequest{
				Post: CellPost{
					Key:     SessionKey{Group: gid, User: 102, ID: sessPanic},
					Account: accID,
					Target:  target,
					Fence:   NewFenceUUID(),
					Model:   "claude-sonnet-5-5",
				},
				Bound: false,
			}, func(_ context.Context, seg *ProvisionalSegment) (LeaseDisposition, error) {
				_ = seg.MarkDispatched()
				panic("crash after bytes hit wire")
			})
		}()

		hv := h.InspectHold(ctx, accID, sessPanic)
		if !hv.Exists {
			t.Fatalf("post-dispatch panic MUST leave hold fenced (never auto-rollback)")
		}
		if cnt := h.CountPosts(ctx, accID, sessPanic); cnt != 1 {
			t.Fatalf("post-dispatch panic MUST keep post fence intact, got %d", cnt)
		}
		_, lookupErr := h.Ledger.LookupSession(ctx, SessionKey{Group: gid, User: 102, ID: sessPanic})
		if !errors.Is(lookupErr, ErrCellBusy) {
			t.Fatalf("fenced ambiguous session must report ErrCellBusy, got %v", lookupErr)
		}
	})

	t.Run("Stage2_SettleBeforeBindRetiresHoldWithoutWriting30dBinding", func(t *testing.T) {
		h := newHarness(t)
		ctx := t.Context()
		gid := h.CreateGroup(ctx, "tg-test-"+NewFenceUUID()[:8], "[non-prod]", domain.PlatformAnthropic)
		accID, target := seedAdmittedCell(t, h, gid, NewFenceUUID()[:8], "cell-prebind")

		for _, reason := range []string{"dial_refused", "refused_before_start", "fresh_first_turn_zero_tool_terminal"} {
			sessID := fmt.Sprintf("sess-%s-%s", reason, NewFenceUUID())
			err := h.Ledger.SelectAndLease(ctx, LeaseRequest{
				Post: CellPost{
					Key:     SessionKey{Group: gid, User: 103, ID: sessID},
					Account: accID,
					Target:  target,
					Fence:   NewFenceUUID(),
					Model:   "claude-sonnet-5-5",
				},
				Bound: false,
			}, func(c context.Context, seg *ProvisionalSegment) (LeaseDisposition, error) {
				disp := seg.MarkDispatched()
				return disp.SettleBeforeBind(c)
			})
			if err != nil {
				t.Fatalf("%s SettleBeforeBind failed: %v", reason, err)
			}
			if hv := h.InspectHold(ctx, accID, sessID); hv.Exists {
				t.Fatalf("%s must clear provisional hold, got %+v", reason, hv)
			}
			if cnt := h.CountPosts(ctx, accID, sessID); cnt != 0 {
				t.Fatalf("%s must clear post row, got %d", reason, cnt)
			}
			if _, pinned := h.InspectPin(ctx, gid, sessID); pinned {
				t.Fatalf("%s must NEVER write 30d sticky binding", reason)
			}
			winner, err := h.Ledger.LookupSession(ctx, SessionKey{Group: gid, User: 103, ID: sessID})
			if err != nil || winner != 0 {
				t.Fatalf("%s session must remain unbound for failover, got winner=%d err=%v", reason, winner, err)
			}
		}
	})

	t.Run("Stage3_SubScopeCompleteToolWaitAndCompleteTurnTerminalNeverClobberParentHold", func(t *testing.T) {
		h := newHarness(t)
		ctx := t.Context()
		gid := h.CreateGroup(ctx, "tg-test-"+NewFenceUUID()[:8], "[non-prod]", domain.PlatformAnthropic)
		accID, target := seedAdmittedCell(t, h, gid, NewFenceUUID()[:8], "cell-subscope")

		sessID := "sess-parent-with-subscopes-" + NewFenceUUID()
		parentKey := SessionKey{Group: gid, User: 202, ID: sessID}
		parentFence := NewFenceUUID()

		err := h.Ledger.SelectAndLease(ctx, LeaseRequest{
			Post: CellPost{
				Key:     parentKey,
				Account: accID,
				Target:  target,
				Fence:   parentFence,
				Model:   "claude-sonnet-5-5",
			},
			Bound: false,
		}, func(c context.Context, parentProv *ProvisionalSegment) (LeaseDisposition, error) {
			parentAcc, err := parentProv.MarkDispatched().Accept(c)
			if err != nil {
				return nil, fmt.Errorf("parent Accept: %w", err)
			}
			parentViewBefore := h.InspectHold(c, accID, sessID)
			if !parentViewBefore.Exists || parentViewBefore.Provisional || parentViewBefore.Fence != parentFence || parentViewBefore.AcceptedOrder <= 0 {
				return nil, fmt.Errorf("unexpected parent hold after Accept: %+v", parentViewBefore)
			}

			// Concurrent joined SubScope 1 finishes with CompleteToolWait (the bugfix path!).
			err = h.Ledger.SelectAndLease(c, LeaseRequest{
				Post: CellPost{
					Key:      parentKey,
					Account:  accID,
					Target:   target,
					Fence:    NewFenceUUID(),
					Model:    "claude-sonnet-5-5",
					SubScope: true,
				},
				Bound: true,
			}, func(sc context.Context, subProv *ProvisionalSegment) (LeaseDisposition, error) {
				if subProv.Post().CreatedHold {
					return nil, errors.New("joined SubScope must have CreatedHold == false")
				}
				subAcc, err := subProv.MarkDispatched().Accept(sc)
				if err != nil {
					return nil, fmt.Errorf("subscope 1 Accept: %w", err)
				}
				return subAcc.CompleteToolWait(sc)
			})
			if err != nil {
				return nil, err
			}

			afterSubToolWait := h.InspectHold(c, accID, sessID)
			if !afterSubToolWait.Exists ||
				afterSubToolWait.Fence != parentViewBefore.Fence ||
				afterSubToolWait.AcceptedOrder != parentViewBefore.AcceptedOrder ||
				afterSubToolWait.ToolWait ||
				afterSubToolWait.TerminalSeen {
				return nil, fmt.Errorf("SubScope CompleteToolWait corrupted parent hold: before=%+v after=%+v", parentViewBefore, afterSubToolWait)
			}
			if cnt := h.CountPosts(c, accID, sessID); cnt != 1 {
				return nil, fmt.Errorf("expected only parent post (1) remaining after SubScope CompleteToolWait, got %d", cnt)
			}

			// Concurrent joined SubScope 2 finishes with CompleteTurnTerminal (must auto-Retain parent hold!).
			err = h.Ledger.SelectAndLease(c, LeaseRequest{
				Post: CellPost{
					Key:      parentKey,
					Account:  accID,
					Target:   target,
					Fence:    NewFenceUUID(),
					Model:    "claude-sonnet-5-5",
					SubScope: true,
				},
				Bound: true,
			}, func(sc context.Context, subProv *ProvisionalSegment) (LeaseDisposition, error) {
				subAcc, err := subProv.MarkDispatched().Accept(sc)
				if err != nil {
					return nil, fmt.Errorf("subscope 2 Accept: %w", err)
				}
				return subAcc.CompleteTurnTerminal(sc)
			})
			if err != nil {
				return nil, err
			}

			afterSubTerm := h.InspectHold(c, accID, sessID)
			if !afterSubTerm.Exists || afterSubTerm.Fence != parentFence || afterSubTerm.TerminalSeen {
				return nil, fmt.Errorf("SubScope CompleteTurnTerminal must retain parent hold, got %+v", afterSubTerm)
			}

			// Now parent main turn completes terminally and MUST cleanly release the hold!
			return parentAcc.CompleteTurnTerminal(c)
		})
		if err != nil {
			t.Fatalf("parent + SubScope flow failed: %v", err)
		}
		if hv := h.InspectHold(ctx, accID, sessID); hv.Exists {
			t.Fatalf("parent CompleteTurnTerminal must cleanly release hold after SubScopes finished, got %+v", hv)
		}
		if cnt := h.CountPosts(ctx, accID, sessID); cnt != 0 {
			t.Fatalf("expected 0 posts after parent terminal, got %d", cnt)
		}
		if pinnedID, ok := h.InspectPin(ctx, gid, sessID); !ok || pinnedID != accID {
			t.Fatalf("30d sticky binding must remain pinned to %d, got id=%d ok=%v", accID, pinnedID, ok)
		}
	})

	t.Run("SetCellSchedulable_DuplicateConflictGateAndSingleSurvivorAutoRecovery", func(t *testing.T) {
		h := newHarness(t)
		ctx := t.Context()
		gid := h.CreateGroup(ctx, "tg-test-"+NewFenceUUID()[:8], "[non-prod]", domain.PlatformAnthropic)
		sharedHash := strings.Repeat("f1", 32)
		ready := true
		authLogin := "login"

		syncOne := func(nodeSuffix, cellID string) int64 {
			nodeID := "node-" + nodeSuffix
			rec, err := h.Ledger.SyncNodeBatch(ctx, &NodeSyncBatch{
				SchemaVersion:  SyncSchemaVersion,
				NodeID:         nodeID,
				IngressBaseURL: "https://" + nodeID + ".example",
				TargetGroupID:  gid,
				Cells: []NodeSyncCellInput{{
					CellID:          cellID,
					Name:            nodeID + "/" + cellID,
					APIKey:          "agw_dup_" + nodeID,
					Concurrency:     2,
					AuthMode:        &authLogin,
					SubjectHash:     &sharedHash,
					NodeSchedulable: &ready,
				}},
			}, h.Cipher)
			if err != nil {
				t.Fatalf("SyncNodeBatch %s failed: %v", nodeID, err)
			}
			return rec.Items[0].AccountID
		}

		accA := syncOne("dup-a-"+NewFenceUUID()[:8], "cell-a")
		accB := syncOne("dup-b-"+NewFenceUUID()[:8], "cell-b")

		// Both must now be conflict-paused.
		stateA, err := h.Ledger.GetAccount(ctx, accA)
		if err != nil || stateA.Schedulable || !ExtraBool(stateA.Extra, "duplicate_subject_conflict") {
			t.Fatalf("expected accA conflict-paused, got %+v err=%v", stateA, err)
		}
		stateB, err := h.Ledger.GetAccount(ctx, accB)
		if err != nil || stateB.Schedulable || !ExtraBool(stateB.Extra, "duplicate_subject_conflict") {
			t.Fatalf("expected accB conflict-paused, got %+v err=%v", stateB, err)
		}

		// Admin disables accA -> sole surviving conflict-paused partner accB MUST auto-recover!
		afterDisableA, isTG, err := h.Ledger.SetCellSchedulable(ctx, accA, false)
		if err != nil || !isTG || afterDisableA.Schedulable || ExtraBool(afterDisableA.Extra, "duplicate_subject_conflict") {
			t.Fatalf("expected accA disabled with conflict cleared, got %+v isTG=%v err=%v", afterDisableA, isTG, err)
		}
		recoveredB, err := h.Ledger.GetAccount(ctx, accB)
		if err != nil || !recoveredB.Schedulable || ExtraBool(recoveredB.Extra, "duplicate_subject_conflict") {
			t.Fatalf("expected sole survivor accB to auto-recover schedulable=true, got %+v err=%v", recoveredB, err)
		}

		// Attempting to re-enable accA while accB is active with the same subject_hash MUST fail with 409!
		_, _, dupErr := h.Ledger.SetCellSchedulable(ctx, accA, true)
		if dupErr == nil || infraerrors.Code(dupErr) != http.StatusConflict || infraerrors.Reason(dupErr) != "DUPLICATE_SUBJECT_FINGERPRINT" {
			t.Fatalf("expected 409 DUPLICATE_SUBJECT_FINGERPRINT, got %v", dupErr)
		}
	})

	t.Run("StickyOnly_LegacyMigrationAndPerGroupRedisHysteresisLatches", func(t *testing.T) {
		h := newHarness(t)
		ctx := t.Context()
		groupTight := h.CreateGroup(ctx, "tg-tight-"+NewFenceUUID()[:8], "[non-prod] [sticky_only:80/75]", domain.PlatformAnthropic)
		groupBase := h.CreateGroup(ctx, "tg-base-"+NewFenceUUID()[:8], "[non-prod]", domain.PlatformAnthropic)

		nodeSuffix := NewFenceUUID()[:8]
		nodeID := "node-" + nodeSuffix
		origin := "https://" + nodeID + ".example"
		accID, target := seedAdmittedCell(t, h, groupTight, nodeSuffix, "cell-sticky")
		h.BindAccountGroups(ctx, accID, []int64{groupTight, groupBase})

		// Simulate pre-upgrade legacy unstamped sticky_only_enter_percent=85 on the account.
		h.InjectLegacyStickyKeys(ctx, accID, 85.0, 75.0, false)

		now := time.Now().UTC()
		obs := now.Add(-30 * time.Second).Format(time.RFC3339Nano)
		futureReset := now.Add(2 * time.Hour).Format(time.RFC3339Nano)
		enter85, exit75 := 85.0, 75.0
		ready := true
		authLogin := "login"

		pushUtil := func(rev int64, util float64) {
			t.Helper()
			_, err := h.Ledger.SyncNodeBatch(ctx, &NodeSyncBatch{
				SchemaVersion:          SyncSchemaVersion,
				NodeID:                 nodeID,
				IngressBaseURL:         origin,
				TargetGroupID:          groupTight,
				SnapshotOnly:           true,
				StickyOnlyEnterPercent: &enter85,
				StickyOnlyExitPercent:  &exit75,
				Cells: []NodeSyncCellInput{{
					CellID:                   "cell-sticky",
					AccountBindingGeneration: 1,
					Revision:                 rev,
					AuthMode:                 &authLogin,
					NodeSchedulable:          &ready,
					QuotaSnapshot: map[string]any{
						"account_binding_generation": 1,
						"observed_at":                obs,
						"windows": []any{
							map[string]any{
								"kind":        "five_hour",
								"utilization": util,
								"freshness":   "fresh",
								"observed_at": obs,
								"resets_at":   futureReset,
							},
						},
					},
				}},
			}, nil)
			if err != nil {
				t.Fatalf("pushUtil(%.1f) failed: %v", util, err)
			}
		}

		// 1. At 82%: legacy sticky_only_* migrated to node_sticky_only_*; groupTight (80/75) latches true, groupBase (85/75) stays false!
		pushUtil(1, 82.0)
		accAfter, err := h.Ledger.GetAccount(ctx, accID)
		if err != nil {
			t.Fatalf("GetAccount: %v", err)
		}
		if _, hasLegacy := accAfter.Extra[AdminStickyEnterExtraKey]; hasLegacy {
			t.Fatalf("legacy unstamped sticky_only_enter_percent must be deleted after sync migration, extra=%+v", accAfter.Extra)
		}
		if v, ok := ExtraFloat(accAfter.Extra, NodeStickyEnterExtraKey); !ok || v != 85.0 {
			t.Fatalf("expected node_sticky_only_enter_percent=85, got %v (ok=%v)", v, ok)
		}
		latchedTight, err := h.Ledger.IsGroupStickyLatched(ctx, accID, groupTight)
		if err != nil || !latchedTight {
			t.Fatalf("expected groupTight (80/75) latched at 82%%, got %v err=%v", latchedTight, err)
		}
		latchedBase, err := h.Ledger.IsGroupStickyLatched(ctx, accID, groupBase)
		if err != nil || latchedBase {
			t.Fatalf("expected groupBase (85/75) NOT latched at 82%%, got %v err=%v", latchedBase, err)
		}

		// 2. Drop to 78%: hysteresis keeps groupTight latched (>= 75%), blocking new sessions in groupTight while admitting groupBase!
		obs = time.Now().UTC().Format(time.RFC3339Nano)
		pushUtil(2, 78.0)
		latchedTight, err = h.Ledger.IsGroupStickyLatched(ctx, accID, groupTight)
		if err != nil || !latchedTight {
			t.Fatalf("expected groupTight to remain latched at 78%% via hysteresis, got %v err=%v", latchedTight, err)
		}
		errTight := h.Ledger.SelectAndLease(ctx, LeaseRequest{
			Post: CellPost{
				Key:          SessionKey{Group: groupTight, User: 301, ID: "sess-tight-78-" + NewFenceUUID()},
				Account:      accID,
				Target:       target,
				Fence:        NewFenceUUID(),
				Model:        "claude-sonnet-5-5",
				StickyPolicy: &StickyPolicy{EnterPercent: 80, ExitPercent: 75},
			},
			Bound: false,
		}, func(_ context.Context, seg *ProvisionalSegment) (LeaseDisposition, error) {
			return seg.AbortBeforeSend(), nil
		})
		if !errors.Is(errTight, ErrCellUnavailable) {
			t.Fatalf("groupTight must reject new session while hysteresis latch is active at 78%%, got %v", errTight)
		}

		errBase := h.Ledger.SelectAndLease(ctx, LeaseRequest{
			Post: CellPost{
				Key:     SessionKey{Group: groupBase, User: 301, ID: "sess-base-78-" + NewFenceUUID()},
				Account: accID,
				Target:  target,
				Fence:   NewFenceUUID(),
				Model:   "claude-sonnet-5-5",
			},
			Bound: false,
		}, func(_ context.Context, seg *ProvisionalSegment) (LeaseDisposition, error) {
			return seg.AbortBeforeSend(), nil
		})
		if errBase != nil {
			t.Fatalf("groupBase (85/75) must still admit new session at 78%%, got %v", errBase)
		}

		// 3. Drop to 74% (< 75%): groupTight latch clears and new sessions reopen!
		obs = time.Now().UTC().Add(time.Second).Format(time.RFC3339Nano)
		pushUtil(3, 74.0)
		latchedTight, err = h.Ledger.IsGroupStickyLatched(ctx, accID, groupTight)
		if err != nil || latchedTight {
			t.Fatalf("expected groupTight latch cleared at 74%%, got %v err=%v", latchedTight, err)
		}
		errReopen := h.Ledger.SelectAndLease(ctx, LeaseRequest{
			Post: CellPost{
				Key:          SessionKey{Group: groupTight, User: 301, ID: "sess-tight-74-" + NewFenceUUID()},
				Account:      accID,
				Target:       target,
				Fence:        NewFenceUUID(),
				Model:        "claude-sonnet-5-5",
				StickyPolicy: &StickyPolicy{EnterPercent: 80, ExitPercent: 75},
			},
			Bound: false,
		}, func(_ context.Context, seg *ProvisionalSegment) (LeaseDisposition, error) {
			return seg.AbortBeforeSend(), nil
		})
		if errReopen != nil {
			t.Fatalf("groupTight must reopen new-session admission at 74%%, got %v", errReopen)
		}
	})

	t.Run("SnapshotFleet_PropagatesErrCellBusyWhileProvisionalInFlight", func(t *testing.T) {
		h := newHarness(t)
		ctx := t.Context()
		groupID := h.CreateGroup(ctx, "tg-prod-snap-busy", "Prod group", domain.PlatformAnthropic)
		accID, target := seedAdmittedCell(t, h, groupID, "snapbusy", "cell-01")
		sessID := "sess-snap-busy-" + NewFenceUUID()

		err := h.Ledger.SelectAndLease(ctx, LeaseRequest{
			Post: CellPost{
				Key:     SessionKey{Group: groupID, User: 901, ID: sessID},
				Account: accID,
				Target:  target,
				Fence:   NewFenceUUID(),
				Model:   "claude-sonnet-5-5",
			},
			Bound: false,
		}, func(ctx context.Context, seg *ProvisionalSegment) (LeaseDisposition, error) {
			snap, snapErr := h.Ledger.SnapshotFleet(ctx, FleetSnapshotRequest{
				GroupID:   groupID,
				UserID:    901,
				SessionID: sessID,
			})
			if !errors.Is(snapErr, ErrCellBusy) {
				t.Fatalf("SnapshotFleet must propagate ErrCellBusy while provisional hold is in flight, got snap=%+v err=%v", snap, snapErr)
			}
			_, ownerErr := h.Ledger.SnapshotFleet(ctx, FleetSnapshotRequest{
				GroupID:   groupID,
				UserID:    902,
				SessionID: sessID,
			})
			if !errors.Is(ownerErr, ErrCellSessionOwner) {
				t.Fatalf("SnapshotFleet must propagate ErrCellSessionOwner for different user while provisional hold is in flight, got err=%v", ownerErr)
			}
			return seg.AbortBeforeSend(), nil
		})
		if err != nil {
			t.Fatalf("unexpected SelectAndLease error: %v", err)
		}
	})

	t.Run("CSRT08_SyncedConcurrencyNormalizedToEffectiveMainSessions", func(t *testing.T) {
		h := newHarness(t)
		ctx := t.Context()
		gid := h.CreateGroup(ctx, "tg-csrt08-"+NewFenceUUID()[:8], "[non-prod]", domain.PlatformAnthropic)
		nodeID := "node-csrt08-" + NewFenceUUID()[:8]
		origin := "https://" + nodeID + ".example"
		apiKey := "agw_csrt08_key_" + NewFenceUUID()[:8]
		ready := true
		authLogin := "login"

		// 1. Legacy un-upgraded Node Admin sends raw MaxActive=8 as Concurrency alongside MaxScopes=12, MaxMainSessions=3.
		rec, err := h.Ledger.SyncNodeBatch(ctx, &NodeSyncBatch{
			SchemaVersion:  SyncSchemaVersion,
			NodeID:         nodeID,
			IngressBaseURL: origin,
			TargetGroupID:  gid,
			Cells: []NodeSyncCellInput{{
				CellID:           "cell-scoped",
				Name:             nodeID + "/cell-scoped",
				APIKey:           apiKey,
				Revision:         1,
				Concurrency:      8,
				MaxScopes:        12,
				MaxMainSessions:  3,
				AuthMode:         &authLogin,
				NodeSchedulable:  &ready,
				FreshEmptyVolume: true,
			}},
		}, h.Cipher)
		if err != nil {
			t.Fatalf("SyncNodeBatch create failed: %v", err)
		}
		accID := rec.Items[0].AccountID
		if !rec.Items[0].Admitted {
			if _, err := h.Ledger.AdmitCell(ctx, accID); err != nil {
				t.Fatalf("AdmitCell failed: %v", err)
			}
		}
		acc, err := h.Ledger.GetAccount(ctx, accID)
		if err != nil {
			t.Fatalf("GetAccount failed: %v", err)
		}
		if acc.Concurrency != 3 {
			t.Fatalf("normalized account concurrency = %d, want 3 (effective max_main_sessions)", acc.Concurrency)
		}
		if ExtraInt64(acc.Extra, "max_scopes") != 12 || ExtraInt64(acc.Extra, "max_main_sessions") != 3 {
			t.Fatalf("unexpected capacity extra: %+v", acc.Extra)
		}

		// Verify run_holds enforces exactly 3 independent main sessions and rejects the 4th with ErrCellBusy.
		target := ComputeTargetDigest(origin, "cell-scoped", apiKey)
		holdEntered := make(chan struct{}, 3)
		releaseHolds := make(chan struct{})
		holdDone := make(chan error, 3)
		for i := range 3 {
			sessID := fmt.Sprintf("csrt08-main-%d-%s", i, NewFenceUUID())
			go func(id string) {
				holdDone <- h.Ledger.SelectAndLease(ctx, LeaseRequest{
					Post: CellPost{
						Key:     SessionKey{Group: gid, User: 801, ID: id},
						Account: accID,
						Target:  target,
						Fence:   NewFenceUUID(),
						Model:   "claude-sonnet-5-5",
					},
					Bound: false,
				}, func(c context.Context, seg *ProvisionalSegment) (LeaseDisposition, error) {
					accepted, aErr := seg.MarkDispatched().Accept(c)
					if aErr != nil {
						return nil, aErr
					}
					holdEntered <- struct{}{}
					<-releaseHolds
					return accepted.CompleteTurnTerminal(c)
				})
			}(sessID)
		}
		for range 3 {
			select {
			case <-holdEntered:
			case <-time.After(5 * time.Second):
				close(releaseHolds)
				t.Fatal("timed out waiting for 3 main sessions to acquire holds")
			}
		}
		fourthErr := h.Ledger.SelectAndLease(ctx, LeaseRequest{
			Post: CellPost{
				Key:     SessionKey{Group: gid, User: 801, ID: "csrt08-main-4-" + NewFenceUUID()},
				Account: accID,
				Target:  target,
				Fence:   NewFenceUUID(),
				Model:   "claude-sonnet-5-5",
			},
			Bound: false,
		}, func(_ context.Context, seg *ProvisionalSegment) (LeaseDisposition, error) {
			return seg.AbortBeforeSend(), nil
		})
		close(releaseHolds)
		for range 3 {
			if err := <-holdDone; err != nil {
				t.Fatalf("main session hold failed: %v", err)
			}
		}
		if !errors.Is(fourthErr, ErrCellBusy) {
			t.Fatalf("4th independent main session must fail with ErrCellBusy at limit 3, got %v", fourthErr)
		}

		// 2. SnapshotOnly sync from legacy Node Admin with Concurrency=8, MaxScopes=12, MaxMainSessions=2 -> normalizes to 2.
		_, err = h.Ledger.SyncNodeBatch(ctx, &NodeSyncBatch{
			SchemaVersion:  SyncSchemaVersion,
			NodeID:         nodeID,
			IngressBaseURL: origin,
			TargetGroupID:  gid,
			SnapshotOnly:   true,
			Cells: []NodeSyncCellInput{{
				CellID:          "cell-scoped",
				Revision:        2,
				Concurrency:     8,
				MaxScopes:       12,
				MaxMainSessions: 2,
				NodeSchedulable: &ready,
			}},
		}, nil)
		if err != nil {
			t.Fatalf("SnapshotOnly sync (2) failed: %v", err)
		}
		acc, err = h.Ledger.GetAccount(ctx, accID)
		if err != nil {
			t.Fatalf("GetAccount after snapshot(2) failed: %v", err)
		}
		if acc.Concurrency != 2 || ExtraInt64(acc.Extra, "max_main_sessions") != 2 {
			t.Fatalf("after snapshot(2): concurrency=%d max_main_sessions=%d, want 2/2", acc.Concurrency, ExtraInt64(acc.Extra, "max_main_sessions"))
		}

		// 3. SnapshotOnly sync with blank MaxMainSessions=0 (MaxScopes=9, legacy Concurrency=3) -> normalizes to 9 & clears max_main_sessions!
		_, err = h.Ledger.SyncNodeBatch(ctx, &NodeSyncBatch{
			SchemaVersion:  SyncSchemaVersion,
			NodeID:         nodeID,
			IngressBaseURL: origin,
			TargetGroupID:  gid,
			SnapshotOnly:   true,
			Cells: []NodeSyncCellInput{{
				CellID:          "cell-scoped",
				Revision:        3,
				Concurrency:     3,
				MaxScopes:       9,
				MaxMainSessions: 0,
				NodeSchedulable: &ready,
			}},
		}, nil)
		if err != nil {
			t.Fatalf("SnapshotOnly sync (9/3/0) failed: %v", err)
		}
		acc, err = h.Ledger.GetAccount(ctx, accID)
		if err != nil {
			t.Fatalf("GetAccount after snapshot(9/3/0) failed: %v", err)
		}
		if acc.Concurrency != 9 || ExtraInt64(acc.Extra, "max_scopes") != 9 || ExtraInt64(acc.Extra, "max_main_sessions") != 0 {
			t.Fatalf("after snapshot(9/3/0): concurrency=%d scopes=%d main=%d, want 9/9/0",
				acc.Concurrency, ExtraInt64(acc.Extra, "max_scopes"), ExtraInt64(acc.Extra, "max_main_sessions"))
		}

		// 4. Keyless decommission without capacity fields preserves existing concurrency=9.
		stopped := false
		_, err = h.Ledger.SyncNodeBatch(ctx, &NodeSyncBatch{
			SchemaVersion:  SyncSchemaVersion,
			NodeID:         nodeID,
			IngressBaseURL: origin,
			TargetGroupID:  gid,
			Cells: []NodeSyncCellInput{{
				CellID:      "cell-scoped",
				Schedulable: &stopped,
				Reason:      "decommissioned",
			}},
		}, nil)
		if err != nil {
			t.Fatalf("decommission sync failed: %v", err)
		}
		acc, err = h.Ledger.GetAccount(ctx, accID)
		if err != nil {
			t.Fatalf("GetAccount after decommission failed: %v", err)
		}
		if acc.Concurrency != 9 {
			t.Fatalf("keyless decommission must preserve concurrency=9, got %d", acc.Concurrency)
		}

		// 5. Single-session cell stays at Concurrency=1.
		singleRec, err := h.Ledger.SyncNodeBatch(ctx, &NodeSyncBatch{
			SchemaVersion:  SyncSchemaVersion,
			NodeID:         nodeID,
			IngressBaseURL: origin,
			TargetGroupID:  gid,
			Cells: []NodeSyncCellInput{{
				CellID:          "cell-single",
				Name:            nodeID + "/cell-single",
				APIKey:          "agw_csrt08_single_" + NewFenceUUID()[:8],
				Concurrency:     1,
				AuthMode:        &authLogin,
				NodeSchedulable: &ready,
			}},
		}, h.Cipher)
		if err != nil {
			t.Fatalf("single-session sync failed: %v", err)
		}
		singleAcc, err := h.Ledger.GetAccount(ctx, singleRec.Items[0].AccountID)
		if err != nil {
			t.Fatalf("GetAccount single failed: %v", err)
		}
		if singleAcc.Concurrency != 1 {
			t.Fatalf("single-session concurrency = %d, want 1", singleAcc.Concurrency)
		}
	})

	t.Run("TIST05_TotalHoldsWarmAffinityAndTierDefaultStickyParity", func(t *testing.T) {
		h := newHarness(t)
		ctx := t.Context()
		gid := h.CreateGroup(ctx, "tg-tist05-parity-"+NewFenceUUID()[:8], "[non-prod]", domain.PlatformAnthropic)
		nodeID := "node-tist05-" + NewFenceUUID()[:8]
		origin := "https://" + nodeID + ".example"
		ready := true
		authLogin := "login"
		tierMax20x := SubscriptionTierMax20x
		tierPro := SubscriptionTierPro
		obs := time.Now().UTC().Format(time.RFC3339Nano)
		futureReset := time.Now().UTC().Add(3 * time.Hour).Format(time.RFC3339Nano)

		rec, err := h.Ledger.SyncNodeBatch(ctx, &NodeSyncBatch{
			SchemaVersion:  SyncSchemaVersion,
			NodeID:         nodeID,
			IngressBaseURL: origin,
			TargetGroupID:  gid,
			Cells: []NodeSyncCellInput{
				{
					CellID:           "cell-pro-full",
					Name:             nodeID + "/cell-pro-full",
					APIKey:           "agw_tist05_pro_" + NewFenceUUID()[:8],
					Revision:         1,
					Concurrency:      2,
					MaxScopes:        4,
					MaxMainSessions:  2,
					AuthMode:         &authLogin,
					SubscriptionTier: &tierPro,
					NodeSchedulable:  &ready,
					FreshEmptyVolume: true,
					QuotaSnapshot: map[string]any{
						"observed_at": obs,
						"windows": []any{
							map[string]any{"kind": "five_hour", "utilization": 86.0, "freshness": "fresh", "observed_at": obs, "resets_at": futureReset},
						},
					},
				},
				{
					CellID:           "cell-max20x-open",
					Name:             nodeID + "/cell-max20x-open",
					APIKey:           "agw_tist05_max20_" + NewFenceUUID()[:8],
					Revision:         1,
					Concurrency:      2,
					MaxScopes:        4,
					MaxMainSessions:  2,
					AuthMode:         &authLogin,
					SubscriptionTier: &tierMax20x,
					NodeSchedulable:  &ready,
					FreshEmptyVolume: true,
					QuotaSnapshot: map[string]any{
						"observed_at": obs,
						"windows": []any{
							map[string]any{"kind": "five_hour", "utilization": 91.0, "freshness": "fresh", "observed_at": obs, "resets_at": futureReset},
						},
					},
				},
			},
		}, h.Cipher)
		if err != nil {
			t.Fatalf("SyncNodeBatch failed: %v", err)
		}
		if len(rec.Items) != 2 {
			t.Fatalf("expected 2 synced items, got %d", len(rec.Items))
		}
		proID := rec.Items[0].AccountID
		max20ID := rec.Items[1].AccountID
		h.BindAccountGroups(ctx, proID, []int64{gid})
		h.BindAccountGroups(ctx, max20ID, []int64{gid})
		if _, err := h.Ledger.AdmitCell(ctx, proID); err != nil {
			t.Fatalf("AdmitCell pro failed: %v", err)
		}
		if _, err := h.Ledger.AdmitCell(ctx, max20ID); err != nil {
			t.Fatalf("AdmitCell max20 failed: %v", err)
		}

		// 1. Tier-aware default Sticky-only latch parity: Pro latched at 86% (default 85%), Max 20x NOT latched at 91% (default 93%)!
		proLatched, err := h.Ledger.IsGroupStickyLatched(ctx, proID, gid)
		if err != nil || !proLatched {
			t.Fatalf("Pro at 86%% must be sticky-latched under default 85%%, got %v err=%v", proLatched, err)
		}
		max20Latched, err := h.Ledger.IsGroupStickyLatched(ctx, max20ID, gid)
		if err != nil || max20Latched {
			t.Fatalf("Max 20x at 91%% must NOT be sticky-latched under default 93%%, got %v err=%v", max20Latched, err)
		}

		max20Acc, err := h.Ledger.GetAccount(ctx, max20ID)
		if err != nil {
			t.Fatalf("GetAccount max20 failed: %v", err)
		}
		max20Target := max20Acc.TargetDigest()

		// 2. Create 1 terminal_seen=true short fence + 1 active tool_wait hold on Max 20x -> ActiveHolds=1, TotalHolds=2!
		const userA int64 = 8501
		const userB int64 = 8502
		sessTerm := "sess-tist05-term-" + NewFenceUUID()
		err = h.Ledger.SelectAndLease(ctx, LeaseRequest{
			Post: CellPost{
				Key:     SessionKey{Group: gid, User: userA, ID: sessTerm},
				Account: max20ID,
				Target:  max20Target,
				Fence:   NewFenceUUID(),
				Model:   "claude-sonnet-5-5",
			},
			Bound: false,
		}, func(c context.Context, seg *ProvisionalSegment) (LeaseDisposition, error) {
			active, aErr := seg.MarkDispatched().Accept(c)
			if aErr != nil {
				return nil, aErr
			}
			return active.MarkDisconnectFenced(c)
		})
		if err != nil {
			t.Fatalf("Max 20x at 91%% must admit new session and create short fence, got %v", err)
		}

		sessActive := "sess-tist05-active-" + NewFenceUUID()
		err = h.Ledger.SelectAndLease(ctx, LeaseRequest{
			Post: CellPost{
				Key:     SessionKey{Group: gid, User: userB, ID: sessActive},
				Account: max20ID,
				Target:  max20Target,
				Fence:   NewFenceUUID(),
				Model:   "claude-sonnet-5-5",
			},
			Bound: false,
		}, func(c context.Context, seg *ProvisionalSegment) (LeaseDisposition, error) {
			active, aErr := seg.MarkDispatched().Accept(c)
			if aErr != nil {
				return nil, aErr
			}
			return active.CompleteToolWait(c)
		})
		if err != nil {
			t.Fatalf("Max 20x second session failed: %v", err)
		}

		// 3. SnapshotFleet must report ActiveHolds=1, TotalHolds=2, and WarmAffinity parity for both users!
		snapA, err := h.Ledger.SnapshotFleet(ctx, FleetSnapshotRequest{GroupID: gid, UserID: userA})
		if err != nil {
			t.Fatalf("SnapshotFleet userA failed: %v", err)
		}
		act := snapA.Activity[max20ID]
		if act.ActiveHolds != 1 || act.TotalHolds != 2 {
			t.Fatalf("expected ActiveHolds=1, TotalHolds=2 (1 active + 1 terminal_seen short fence), got %+v", act)
		}
		if len(snapA.WarmAffinity) != 1 || snapA.WarmAffinity[0].AccountID != max20ID || snapA.WarmAffinity[0].HasActiveUserHold || snapA.WarmAffinity[0].LastSeenAt.IsZero() || snapA.WarmAffinity[0].Rank != 0 {
			t.Fatalf("expected userA WarmAffinity=[{AccountID:%d, HasActiveUserHold:false, non-zero LastSeenAt, Rank:0}], got %+v", max20ID, snapA.WarmAffinity)
		}

		snapB, err := h.Ledger.SnapshotFleet(ctx, FleetSnapshotRequest{GroupID: gid, UserID: userB})
		if err != nil {
			t.Fatalf("SnapshotFleet userB failed: %v", err)
		}
		if len(snapB.WarmAffinity) != 1 || snapB.WarmAffinity[0].AccountID != max20ID || !snapB.WarmAffinity[0].HasActiveUserHold || snapB.WarmAffinity[0].LastSeenAt.IsZero() || snapB.WarmAffinity[0].Rank != 0 {
			t.Fatalf("expected userB WarmAffinity=[{AccountID:%d, HasActiveUserHold:true, non-zero LastSeenAt, Rank:0}], got %+v", max20ID, snapB.WarmAffinity)
		}

		// 4. R2-F1 dual-ledger parity: legacy login Cell (subscription_type="max", no subscription_tier,
		// MaxMainSessions=0 so extra["max_main_sessions"] is unset, Concurrency=4 -> effective max_20x 93%/88%).
		legacySubType := "max"
		legacyRec, err := h.Ledger.SyncNodeBatch(ctx, &NodeSyncBatch{
			SchemaVersion:  SyncSchemaVersion,
			NodeID:         nodeID,
			IngressBaseURL: origin,
			TargetGroupID:  gid,
			Cells: []NodeSyncCellInput{{
				CellID:           "cell-legacy-max4",
				Name:             nodeID + "/cell-legacy-max4",
				APIKey:           "agw_tist05_legacymax4_" + NewFenceUUID()[:8],
				Revision:         1,
				Concurrency:      4,
				MaxScopes:        4,
				MaxMainSessions:  0,
				AuthMode:         &authLogin,
				SubscriptionType: &legacySubType,
				NodeSchedulable:  &ready,
				FreshEmptyVolume: true,
				QuotaSnapshot: map[string]any{
					"observed_at": obs,
					"windows": []any{
						map[string]any{"kind": "five_hour", "utilization": 91.0, "freshness": "fresh", "observed_at": obs, "resets_at": futureReset},
					},
				},
			}},
		}, h.Cipher)
		if err != nil {
			t.Fatalf("SyncNodeBatch legacy max4 failed: %v", err)
		}
		legacyID := legacyRec.Items[0].AccountID
		h.BindAccountGroups(ctx, legacyID, []int64{gid})
		if _, err := h.Ledger.AdmitCell(ctx, legacyID); err != nil {
			t.Fatalf("AdmitCell legacy max4 failed: %v", err)
		}
		legacyLatched91, err := h.Ledger.IsGroupStickyLatched(ctx, legacyID, gid)
		if err != nil || legacyLatched91 {
			t.Fatalf("legacy max Concurrency=4 at 91%% must NOT latch under max_20x 93%% default, got %v err=%v", legacyLatched91, err)
		}
		legacyAcc, err := h.Ledger.GetAccount(ctx, legacyID)
		if err != nil {
			t.Fatalf("GetAccount legacy max4 failed: %v", err)
		}
		if ExtraBool(legacyAcc.Extra, "sticky_only_active") {
			t.Fatalf("legacy max Concurrency=4 at 91%% must NOT set sticky_only_active")
		}
		if err := h.Ledger.SelectAndLease(ctx, LeaseRequest{
			Post: CellPost{
				Key:     SessionKey{Group: gid, User: userA, ID: "sess-legacy-max4-91-" + NewFenceUUID()},
				Account: legacyID,
				Target:  legacyAcc.TargetDigest(),
				Fence:   NewFenceUUID(),
				Model:   "claude-sonnet-5-5",
			},
			Bound: false,
		}, func(_ context.Context, seg *ProvisionalSegment) (LeaseDisposition, error) {
			return seg.AbortBeforeSend(), nil
		}); err != nil {
			t.Fatalf("legacy max Concurrency=4 at 91%% must admit new session under max_20x 93%% default, got %v", err)
		}

		// Push a SnapshotOnly note-only sync (QuotaSnapshot == nil, zero capacity fields) while
		// existing quota_snapshot sits at 91.0% -> MUST preserve Concurrency=4 (max_20x 93%/88%)
		// and MUST NOT corrupt sticky_only_active to true!
		legacyNote := "note-only sync at 91%"
		if _, err := h.Ledger.SyncNodeBatch(ctx, &NodeSyncBatch{
			SchemaVersion:  SyncSchemaVersion,
			NodeID:         nodeID,
			IngressBaseURL: origin,
			TargetGroupID:  gid,
			SnapshotOnly:   true,
			Cells: []NodeSyncCellInput{{
				CellID:   "cell-legacy-max4",
				Revision: 2,
				Note:     &legacyNote,
			}},
		}, nil); err != nil {
			t.Fatalf("SnapshotOnly note-only sync for legacy max4 failed: %v", err)
		}
		legacyAccAfterNote, err := h.Ledger.GetAccount(ctx, legacyID)
		if err != nil {
			t.Fatalf("GetAccount legacy max4 after note-only sync failed: %v", err)
		}
		if ExtraBool(legacyAccAfterNote.Extra, "sticky_only_active") {
			t.Fatalf("legacy max Concurrency=4 at 91%% must NOT set sticky_only_active after SnapshotOnly note-only sync")
		}
		legacyLatchedAfterNote, err := h.Ledger.IsGroupStickyLatched(ctx, legacyID, gid)
		if err != nil || legacyLatchedAfterNote {
			t.Fatalf("legacy max Concurrency=4 at 91%% must remain unlatched after SnapshotOnly note-only sync, got %v err=%v", legacyLatchedAfterNote, err)
		}

		// Push 93.0% snapshot-only update (zero capacity fields!) -> must latch & reject new session!
		obs93 := time.Now().UTC().Add(time.Second).Format(time.RFC3339Nano)
		if _, err := h.Ledger.SyncNodeBatch(ctx, &NodeSyncBatch{
			SchemaVersion:  SyncSchemaVersion,
			NodeID:         nodeID,
			IngressBaseURL: origin,
			TargetGroupID:  gid,
			SnapshotOnly:   true,
			Cells: []NodeSyncCellInput{{
				CellID:   "cell-legacy-max4",
				Revision: 3,
				QuotaSnapshot: map[string]any{
					"observed_at": obs93,
					"windows": []any{
						map[string]any{"kind": "five_hour", "utilization": 93.0, "freshness": "fresh", "observed_at": obs93, "resets_at": futureReset},
					},
				},
			}},
		}, nil); err != nil {
			t.Fatalf("SnapshotOnly 93%% sync for legacy max4 failed: %v", err)
		}
		legacyLatched93, err := h.Ledger.IsGroupStickyLatched(ctx, legacyID, gid)
		if err != nil || !legacyLatched93 {
			t.Fatalf("legacy max Concurrency=4 at 93%% must latch under max_20x 93%% default, got %v err=%v", legacyLatched93, err)
		}
		errLegacy93 := h.Ledger.SelectAndLease(ctx, LeaseRequest{
			Post: CellPost{
				Key:     SessionKey{Group: gid, User: userA, ID: "sess-legacy-max4-93-" + NewFenceUUID()},
				Account: legacyID,
				Target:  legacyAcc.TargetDigest(),
				Fence:   NewFenceUUID(),
				Model:   "claude-sonnet-5-5",
			},
			Bound: false,
		}, func(_ context.Context, seg *ProvisionalSegment) (LeaseDisposition, error) {
			return seg.AbortBeforeSend(), nil
		})
		if !errors.Is(errLegacy93, ErrCellUnavailable) {
			t.Fatalf("legacy max Concurrency=4 at 93%% must reject new session, got %v", errLegacy93)
		}
	})
}
