//go:build unit

package cellgateway

import (
	"math"
	"testing"
	"time"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/stretchr/testify/require"
)

func TestStickyDualQueryPriorityClampingMigrationAndJitter(t *testing.T) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	obs := now.Add(-time.Minute).Format(time.RFC3339Nano)
	futureReset := now.Add(2 * time.Hour).Format(time.RFC3339Nano)

	t.Run("legacy unstamped sticky_only_* migrates to node_sticky_only_* while admin override stays intact", func(t *testing.T) {
		legacy := map[string]any{
			"sticky_only_enter_percent": 83.0,
			"sticky_only_exit_percent":  74.0,
		}
		require.True(t, MigrateLegacyStickyExtra(legacy))
		require.Equal(t, 83.0, legacy[NodeStickyEnterExtraKey])
		require.Equal(t, 74.0, legacy[NodeStickyExitExtraKey])
		_, hasOldEnter := legacy[AdminStickyEnterExtraKey]
		_, hasOldExit := legacy[AdminStickyExitExtraKey]
		require.False(t, hasOldEnter)
		require.False(t, hasOldExit)

		admin := map[string]any{
			"sticky_only_override_source":    "admin",
			"sticky_only_enter_percent":      81.0,
			"sticky_only_exit_percent":       72.0,
			"node_sticky_only_enter_percent": 85.0,
		}
		require.False(t, MigrateLegacyStickyExtra(admin))
		require.Equal(t, 81.0, admin[AdminStickyEnterExtraKey])
		require.Equal(t, 85.0, admin[NodeStickyEnterExtraKey])
	})

	t.Run("group 80/75 overrides node 85/75, and group 90/80 clamps to physical node 85/75 as (85, 80)", func(t *testing.T) {
		extra := map[string]any{
			"auth_mode":                      "login",
			"node_sticky_only_enter_percent": 85.0,
			"node_sticky_only_exit_percent":  75.0,
		}
		tightGroup := &StickyPolicy{EnterPercent: 80.0, ExitPercent: 75.0}
		gotTight := ResolveTrafficGroupStickyPolicy(extra, tightGroup)
		require.Equal(t, StickyPolicy{EnterPercent: 80.0, ExitPercent: 75.0}, gotTight)

		looseGroup := ParseStickyPolicyFromGroupDescription("Loose [sticky_only:90/80]")
		require.NotNil(t, looseGroup)
		gotClamped := ResolveTrafficGroupStickyPolicy(extra, looseGroup)
		require.Equal(t, StickyPolicy{EnterPercent: 85.0, ExitPercent: 80.0}, gotClamped)

		tooHighExitGroup := ParseStickyPolicyFromGroupDescription("High exit [sticky_only:90/86]")
		require.NotNil(t, tooHighExitGroup)
		gotExitClamped := ResolveTrafficGroupStickyPolicy(extra, tooHighExitGroup)
		require.Equal(t, StickyPolicy{EnterPercent: 85.0, ExitPercent: 84.0}, gotExitClamped)

		// Admin override 84/75 beats group 80/75, still subject to physical node floor.
		adminExtra := map[string]any{
			"auth_mode":                      "login",
			"sticky_only_override_source":    "admin",
			"sticky_only_enter_percent":      84.0,
			"sticky_only_exit_percent":       75.0,
			"node_sticky_only_enter_percent": 82.0,
		}
		gotAdminClamped := ResolveTrafficGroupStickyPolicy(adminExtra, tightGroup)
		require.Equal(t, StickyPolicy{EnterPercent: 82.0, ExitPercent: 75.0}, gotAdminClamped)
	})

	t.Run("fresh same-generation upstream_health.sticky_only == true unconditionally vetoes new-session admission", func(t *testing.T) {
		extra := map[string]any{
			"auth_mode":                  "login",
			"account_binding_generation": int64(2),
			"upstream_health": map[string]any{
				"state":       "available",
				"sticky_only": true,
				"updated_at":  now.Format(time.RFC3339Nano),
			},
			"quota_snapshot": map[string]any{
				"account_binding_generation": int64(2),
				"observed_at":                obs,
				"windows": []any{
					map[string]any{
						"kind":        "five_hour",
						"utilization": 78.0,
						"freshness":   "fresh",
						"observed_at": obs,
						"resets_at":   futureReset,
					},
				},
			},
		}
		// Even if group has 85/80 (where 78% < 80% would clear group latch) and wasGroupSticky=false,
		// physical Cell still holds sticky_only=true (78% >= 75%) so Query 2 MUST veto!
		require.True(t, EvaluateTrafficGroupStickyOnly(1, extra, now, &StickyPolicy{EnterPercent: 85, ExitPercent: 80}, false))
	})

	t.Run("[resets_at, resets_at+jitter) never locks non-sticky account lacking utilization", func(t *testing.T) {
		resetAt := now
		inJitter := resetAt.Add(30 * time.Second)
		extra := map[string]any{
			"cell_id": "cell-reset-no-util",
			"quota_snapshot": map[string]any{
				"windows": []any{
					map[string]any{
						"kind":        "five_hour",
						"freshness":   "stale",
						"observed_at": resetAt.Add(-5 * time.Minute).Format(time.RFC3339Nano),
						"resets_at":   resetAt.Format(time.RFC3339Nano),
					},
				},
			},
		}
		require.False(t, EvaluateStickyWindows(extra, "cell-reset-no-util", inJitter, DefaultStickyPolicy(), false))
		require.True(t, EvaluateStickyWindows(extra, "cell-reset-no-util", inJitter, DefaultStickyPolicy(), true))
	})

	t.Run("StickyLatchTTL enforces max(untilReset+jitter, 5m)", func(t *testing.T) {
		seed := "cell-ttl"
		jitter := StickyResetJitter(seed)
		longExtra := map[string]any{
			"quota_snapshot": map[string]any{
				"windows": []any{
					map[string]any{"kind": "five_hour", "resets_at": futureReset},
				},
			},
		}
		require.Equal(t, 2*time.Hour+jitter, StickyLatchTTL(longExtra, seed, now))
		require.Equal(t, StickyLatchMinTTL, StickyLatchTTL(map[string]any{}, seed, now))
	})
}

func TestValidateStickyThresholds_RelaxedAndDisableable(t *testing.T) {
	f := func(v float64) *float64 { return &v }
	cases := []struct {
		name    string
		enter   *float64
		exit    *float64
		wantErr bool
	}{
		{name: "both omitted", enter: nil, exit: nil, wantErr: false},
		{name: "disabled 0/0", enter: f(0), exit: f(0), wantErr: false},
		{name: "disabled 0/nil", enter: f(0), exit: nil, wantErr: false},
		{name: "disabled 0 with non-zero exit rejected", enter: f(0), exit: f(10), wantErr: true},
		{name: "disabled 0 with negative exit rejected", enter: f(0), exit: f(-1), wantErr: true},
		{name: "disabled 0 with NaN exit rejected", enter: f(0), exit: f(math.NaN()), wantErr: true},
		{name: "min enter 50/40", enter: f(50), exit: f(40), wantErr: false},
		{name: "min enter 50/nil", enter: f(50), exit: nil, wantErr: false},
		{name: "min enter 50/0", enter: f(50), exit: f(0), wantErr: false},
		{name: "max enter 100/95", enter: f(100), exit: f(95), wantErr: false},
		{name: "relaxed 92/80", enter: f(92), exit: f(80), wantErr: false},
		{name: "enter below min 49/40 rejected", enter: f(49), exit: f(40), wantErr: true},
		{name: "enter above max 101/80 rejected", enter: f(101), exit: f(80), wantErr: true},
		{name: "exit equals enter 85/85 rejected", enter: f(85), exit: f(85), wantErr: true},
		{name: "exit negative 85/-1 rejected", enter: f(85), exit: f(-1), wantErr: true},
		{name: "enter nil exit 0 valid", enter: nil, exit: f(0), wantErr: false},
		{name: "enter nil exit 84.9 valid", enter: nil, exit: f(84.9), wantErr: false},
		{name: "enter nil exit 85 rejected", enter: nil, exit: f(85), wantErr: true},
		{name: "NaN enter rejected", enter: f(math.NaN()), exit: nil, wantErr: true},
		{name: "Inf enter rejected", enter: f(math.Inf(1)), exit: nil, wantErr: true},
		{name: "NaN exit rejected", enter: f(85), exit: f(math.NaN()), wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateStickyThresholds(tc.enter, tc.exit)
			if tc.wantErr {
				require.Error(t, err)
				require.Equal(t, "INVALID_CELL_STICKY_THRESHOLD", infraerrors.Reason(err))
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestStickyDisabledZeroAndRelaxedEvaluation(t *testing.T) {
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	obs := now.Add(-time.Minute).Format(time.RFC3339Nano)
	futureReset := now.Add(2 * time.Hour).Format(time.RFC3339Nano)

	t.Run("explicit 0/0 disables sticky-only even at 94% utilization and clears prior latches", func(t *testing.T) {
		extra := map[string]any{
			"auth_mode":                      "login",
			"cell_id":                        "cell-disabled",
			"account_binding_generation":     int64(1),
			"node_sticky_only_enter_percent": 0.0,
			"node_sticky_only_exit_percent":  0.0,
			"sticky_only_active":             true,
			"upstream_health": map[string]any{
				"state":       "available",
				"sticky_only": true,
				"updated_at":  now.Format(time.RFC3339Nano),
			},
			"quota_snapshot": map[string]any{
				"account_binding_generation": int64(1),
				"observed_at":                obs,
				"windows": []any{
					map[string]any{
						"kind":        "five_hour",
						"utilization": 94.0,
						"freshness":   "fresh",
						"observed_at": obs,
						"resets_at":   futureReset,
					},
				},
			},
		}
		require.Equal(t, StickyPolicy{EnterPercent: 0, ExitPercent: 0}, ResolvePhysicalNodeStickyPolicy(extra))
		require.Equal(t, StickyPolicy{EnterPercent: 0, ExitPercent: 0}, ResolveIntrinsicStickyPolicy(extra))
		require.Equal(t, StickyPolicy{EnterPercent: 0, ExitPercent: 0}, ResolveTrafficGroupStickyPolicy(extra, nil))
		require.False(t, EvaluateIntrinsicStickyOnly(1, extra, now), "enter==0 must never latch at 94% even with prior sticky_only_active")
		require.False(t, HasFreshPhysicalUpstreamStickyVeto(1, extra, now), "enter==0 must not veto via stale upstream_health.sticky_only")
		require.False(t, EvaluateTrafficGroupStickyOnly(1, extra, now, nil, true), "enter==0 must clear prior group latch")
		latched, _ := ComputeGroupStickyLatchState(1, extra, now, nil, true)
		require.False(t, latched, "ComputeGroupStickyLatchState must clear latch when enter==0")
	})

	t.Run("omitted exit resolves to 75 when enter > 75 else max(0, enter-10)", func(t *testing.T) {
		p50 := ResolvePhysicalNodeStickyPolicy(map[string]any{
			"node_sticky_only_enter_percent": 50.0,
		})
		require.Equal(t, StickyPolicy{EnterPercent: 50.0, ExitPercent: 40.0}, p50)

		p75 := ResolvePhysicalNodeStickyPolicy(map[string]any{
			"node_sticky_only_enter_percent": 75.0,
		})
		require.Equal(t, StickyPolicy{EnterPercent: 75.0, ExitPercent: 65.0}, p75)

		p92 := ResolvePhysicalNodeStickyPolicy(map[string]any{
			"node_sticky_only_enter_percent": 92.0,
		})
		require.Equal(t, StickyPolicy{EnterPercent: 92.0, ExitPercent: 75.0}, p92)

		// Admin re-enabling enter=50 over disabled node 0/0 defaults exit to 40 (not 0).
		adminReEnable := ResolveIntrinsicStickyPolicy(map[string]any{
			"node_sticky_only_enter_percent": 0.0,
			"node_sticky_only_exit_percent":  0.0,
			"sticky_only_override_source":    "admin",
			"sticky_only_enter_percent":      50.0,
		})
		require.Equal(t, StickyPolicy{EnterPercent: 50.0, ExitPercent: 40.0}, adminReEnable)
	})

	t.Run("relaxed 92/80 does not latch at 88% and latches at 93%", func(t *testing.T) {
		makeExtra := func(util float64) map[string]any {
			return map[string]any{
				"auth_mode":                      "login",
				"cell_id":                        "cell-92",
				"node_sticky_only_enter_percent": 92.0,
				"node_sticky_only_exit_percent":  80.0,
				"quota_snapshot": map[string]any{
					"observed_at": obs,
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
			}
		}
		require.False(t, EvaluateIntrinsicStickyOnly(1, makeExtra(88.0), now))
		require.True(t, EvaluateIntrinsicStickyOnly(1, makeExtra(93.0), now))
	})

	t.Run("group sticky policy parsers support 0/0, 50..100, and reject invalid pairs", func(t *testing.T) {
		require.Equal(t, &StickyPolicy{EnterPercent: 0, ExitPercent: 0}, ParseStickyPolicyFromGroupDescription("Off [sticky_only:0/0]"))
		require.Equal(t, &StickyPolicy{EnterPercent: 0, ExitPercent: 0}, ParseStickyPolicyFromGroupDescription("Off [sticky_only:0]"))
		require.Nil(t, ParseStickyPolicyFromGroupDescription("Bad [sticky_only:0/10]"))
		require.Equal(t, &StickyPolicy{EnterPercent: 50, ExitPercent: 40}, ParseStickyPolicyFromGroupDescription("Low [sticky_only:50]"))
		require.Equal(t, &StickyPolicy{EnterPercent: 100, ExitPercent: 95}, ParseStickyPolicyFromGroupDescription("Max [sticky_only:100/95]"))
		require.Nil(t, ParseStickyPolicyFromGroupDescription("TooLow [sticky_only:49/40]"))
		require.Nil(t, ParseStickyPolicyFromGroupDescription("TooHigh [sticky_only:101/80]"))

		parsed := ParseGroupStickyPoliciesJSON(`{
			"1":{"enter_percent":0,"exit_percent":0},
			"2":{"enter_percent":0},
			"3":{"enter_percent":0,"exit_percent":10},
			"4":{"enter_percent":50},
			"5":{"enter_percent":100,"exit_percent":95},
			"6":{"enter_percent":49,"exit_percent":40}
		}`)
		require.Equal(t, StickyPolicy{EnterPercent: 0, ExitPercent: 0}, parsed["1"])
		require.Equal(t, StickyPolicy{EnterPercent: 0, ExitPercent: 0}, parsed["2"])
		_, has3 := parsed["3"]
		require.False(t, has3)
		require.Equal(t, StickyPolicy{EnterPercent: 50, ExitPercent: 40}, parsed["4"])
		require.Equal(t, StickyPolicy{EnterPercent: 100, ExitPercent: 95}, parsed["5"])
		_, has6 := parsed["6"]
		require.False(t, has6)
	})

	t.Run("ValidateAndNormalizeSyncBatch preserves explicit 0/0 and per-cell disable overrides", func(t *testing.T) {
		f := func(v float64) *float64 { return &v }
		norm, _, err := ValidateAndNormalizeSyncBatch(&NodeSyncBatch{
			SchemaVersion:          SyncSchemaVersion,
			NodeID:                 "node-01",
			IngressBaseURL:         "https://node.example",
			TargetGroupID:          1,
			StickyOnlyEnterPercent: f(85),
			StickyOnlyExitPercent:  f(75),
			Cells: []NodeSyncCellInput{
				{CellID: "cell-inherit"},
				{CellID: "cell-disable", StickyOnlyEnterPercent: f(0)},
				{CellID: "cell-low", StickyOnlyEnterPercent: f(50)},
			},
		}, nil)
		require.NoError(t, err)
		require.Len(t, norm.Cells, 3)

		// cell-inherit inherits batch 85/75.
		require.NotNil(t, norm.Cells[0].StickyOnlyEnterPercent)
		require.NotNil(t, norm.Cells[0].StickyOnlyExitPercent)
		require.Equal(t, 85.0, *norm.Cells[0].StickyOnlyEnterPercent)
		require.Equal(t, 75.0, *norm.Cells[0].StickyOnlyExitPercent)

		// cell-disable normalizes (0, nil) -> (0, 0) without inheriting batch 75.
		require.NotNil(t, norm.Cells[1].StickyOnlyEnterPercent)
		require.NotNil(t, norm.Cells[1].StickyOnlyExitPercent)
		require.Equal(t, 0.0, *norm.Cells[1].StickyOnlyEnterPercent)
		require.Equal(t, 0.0, *norm.Cells[1].StickyOnlyExitPercent)
		projDisable := norm.Cells[1].Projection()
		require.Equal(t, 0.0, projDisable[NodeStickyEnterExtraKey])
		require.Equal(t, 0.0, projDisable[NodeStickyExitExtraKey])

		// cell-low keeps (50, nil) without inheriting incompatible batch exit 75.
		require.NotNil(t, norm.Cells[2].StickyOnlyEnterPercent)
		require.Equal(t, 50.0, *norm.Cells[2].StickyOnlyEnterPercent)
		require.Nil(t, norm.Cells[2].StickyOnlyExitPercent)

		// Batch-level (0, nil) normalizes to (0, 0) on cells.
		normZero, _, err := ValidateAndNormalizeSyncBatch(&NodeSyncBatch{
			SchemaVersion:          SyncSchemaVersion,
			NodeID:                 "node-01",
			IngressBaseURL:         "https://node.example",
			TargetGroupID:          1,
			StickyOnlyEnterPercent: f(0),
			Cells:                  []NodeSyncCellInput{{CellID: "cell-zero"}},
		}, nil)
		require.NoError(t, err)
		require.NotNil(t, normZero.Cells[0].StickyOnlyEnterPercent)
		require.NotNil(t, normZero.Cells[0].StickyOnlyExitPercent)
		require.Equal(t, 0.0, *normZero.Cells[0].StickyOnlyEnterPercent)
		require.Equal(t, 0.0, *normZero.Cells[0].StickyOnlyExitPercent)
	})
}

func TestInheritBatchStickyThresholds(t *testing.T) {
	f := func(v float64) *float64 { return &v }

	cases := []struct {
		name       string
		cellEnter  *float64
		cellExit   *float64
		batchEnter *float64
		batchExit  *float64
		wantEnter  *float64
		wantExit   *float64
	}{
		{
			name:      "nil/nil with nil batch",
			wantEnter: nil,
			wantExit:  nil,
		},
		{
			name:       "batch fallback when cell unset",
			batchEnter: f(85),
			batchExit:  f(75),
			wantEnter:  f(85),
			wantExit:   f(75),
		},
		{
			name:      "batch exit only fallback when cell unset",
			batchExit: f(70),
			wantEnter: nil,
			wantExit:  f(70),
		},
		{
			name:       "cell overrides both enter and exit",
			cellEnter:  f(90),
			cellExit:   f(80),
			batchEnter: f(85),
			batchExit:  f(75),
			wantEnter:  f(90),
			wantExit:   f(80),
		},
		{
			name:       "cell enter override does not inherit batch exit",
			cellEnter:  f(50),
			batchEnter: f(85),
			batchExit:  f(75),
			wantEnter:  f(50),
			wantExit:   nil,
		},
		{
			name:       "cell exit override still inherits batch enter",
			cellExit:   f(70),
			batchEnter: f(85),
			batchExit:  f(75),
			wantEnter:  f(85),
			wantExit:   f(70),
		},
		{
			name:       "cell (0, nil) normalizes to (0, 0) without inheriting batch exit",
			cellEnter:  f(0),
			batchEnter: f(85),
			batchExit:  f(75),
			wantEnter:  f(0),
			wantExit:   f(0),
		},
		{
			name:       "batch (0, nil) normalizes to (0, 0)",
			batchEnter: f(0),
			wantEnter:  f(0),
			wantExit:   f(0),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotEnter, gotExit := InheritBatchStickyThresholds(tc.cellEnter, tc.cellExit, tc.batchEnter, tc.batchExit)
			if tc.wantEnter == nil {
				require.Nil(t, gotEnter)
			} else {
				require.NotNil(t, gotEnter)
				require.Equal(t, *tc.wantEnter, *gotEnter)
			}
			if tc.wantExit == nil {
				require.Nil(t, gotExit)
			} else {
				require.NotNil(t, gotExit)
				require.Equal(t, *tc.wantExit, *gotExit)
			}
		})
	}

	t.Run("returned pointers never alias cell or batch inputs", func(t *testing.T) {
		cellEnter, cellExit := f(90), f(80)
		batchEnter, batchExit := f(85), f(75)

		gotEnter, gotExit := InheritBatchStickyThresholds(cellEnter, cellExit, batchEnter, batchExit)
		require.NotSame(t, cellEnter, gotEnter)
		require.NotSame(t, cellExit, gotExit)
		*cellEnter = 11
		*cellExit = 12
		require.Equal(t, 90.0, *gotEnter)
		require.Equal(t, 80.0, *gotExit)

		gotBatchEnter, gotBatchExit := InheritBatchStickyThresholds(nil, nil, batchEnter, batchExit)
		require.NotSame(t, batchEnter, gotBatchEnter)
		require.NotSame(t, batchExit, gotBatchExit)
		*batchEnter = 21
		*batchExit = 22
		require.Equal(t, 85.0, *gotBatchEnter)
		require.Equal(t, 75.0, *gotBatchExit)
	})
}
