//go:build unit

package cellgateway

import (
	"context"
	"crypto/sha256"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type fakeOrphanTransport struct {
	mu           sync.Mutex
	healthDetail map[string]any
	stopErr      error
	stopCalls    []ControlCallRequest
	healthCalls  int
}

func (f *fakeOrphanTransport) CallControl(_ context.Context, req ControlCallRequest) (*ControlCallResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch req.Action {
	case ControlActionHealthDetail:
		f.healthCalls++
		return &ControlCallResponse{StatusCode: http.StatusOK, Payload: cloneJSONMap(f.healthDetail)}, nil
	case ControlActionStopRun:
		f.stopCalls = append(f.stopCalls, req)
		if f.stopErr != nil {
			return nil, f.stopErr
		}
		return &ControlCallResponse{StatusCode: http.StatusOK, Payload: map[string]any{"stopped": true}}, nil
	default:
		return &ControlCallResponse{StatusCode: http.StatusOK, Payload: map[string]any{}}, nil
	}
}

func TestRateLimitedOrphanReclaimLifecycle(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 28, 6, 23, 40, 0, time.UTC)
	ledger := NewMemCellLedgerAdapter()
	ledger.SetNow(func() time.Time { return now })
	resetAt := now.Add(time.Hour)
	ledger.PutAccount(CellAccount{
		ID:            7,
		Name:          "us-node-01/us-login-01",
		Type:          AccountTypeAPIKey,
		Platform:      "anthropic",
		Status:        "active",
		Schedulable:   true,
		Concurrency:   2,
		Credentials: map[string]any{
			"base_url":                     "https://cell-01.example.test",
			"api_key":                      "cell-api-key-test-0123456789",
			"control_base_url":             "http://10.10.0.2:18081",
			"node_control_token":           "ctrl-tok-secret-0123456789",
			"account_scheduling_threshold": 95,
		},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"cell_id":           "cell-01",
			"node_id":          "us-node-01",
			"node_schedulable": true,
			"quota_snapshot": map[string]any{
				"windows": []any{
					map[string]any{
						"kind":        "five_hour",
						"status":      "allowed_warning",
						"freshness":   "fresh",
						"utilization": 96.0,
						"observed_at": now.Format(time.RFC3339Nano),
						"resets_at":   resetAt.Format(time.RFC3339Nano),
					},
				},
			},
		},
	})
	_, err := ledger.AdmitCell(ctx, 7)
	require.NoError(t, err)
	ledger.PutGroup(MemGroup{ID: 2, Name: "prod", Platform: "anthropic"})
	ledger.BindAccountGroups(7, []int64{2})

	const sessionID = "89067d0d-d34c-4353-a88a-39a99221e58c"
	sessDigest := sha256.Sum256([]byte(sessionID))
	acc, err := ledger.GetAccount(ctx, 7)
	require.NoError(t, err)
	// Seed active 30-day binding + active tool_wait hold.
	ledger.mu.Lock()
	ledger.bindings[memBindingKey(2, sessionID)] = &memSessionBinding{
		GroupID:   2,
		SessionID: sessionID,
		AccountID: 7,
		ExpiresAt: now.Add(720 * time.Hour),
	}
	ledger.holds[memHoldKey(7, sessDigest)] = &memRunHold{
		AccountID:     7,
		Target:        acc.TargetDigest(),
		GroupID:       2,
		UserID:        2,
		SessionDigest: sessDigest,
		Fence:         "fence-1",
		Provisional:   false,
		AcceptedOrder: 1,
		ToolWait:      true,
		UpdatedAt:     now,
	}
	ledger.mu.Unlock()

	tr := &fakeOrphanTransport{
		healthDetail: map[string]any{
			"active_targets_measured": true,
			"active_run_targets": []any{
				map[string]any{
					"scope": map[string]any{
						"tenant":  "cell-01",
						"runtime": "runtime-main",
						"session": sessionID,
						"agent":   "sub-1",
					},
					"owner":            "gw-cell-01",
					"incarnation":      "inc-1",
					"run":              "run-sub-1",
					"fence":            float64(1),
					"generation":       "gen-sub-1",
					"emitted_calls":    float64(1),
					"approval_wait_ms": float64(30_000),
				},
				map[string]any{
					"scope": map[string]any{
						"tenant":  "cell-01",
						"runtime": "runtime-main",
						"session": sessionID,
						"branch":  "fork-1",
					},
					"owner":            "gw-cell-01",
					"incarnation":      "inc-1",
					"run":              "run-main-1",
					"fence":            float64(1),
					"generation":       "gen-main-1",
					"emitted_calls":    float64(1),
					"approval_wait_ms": float64(30_000),
				},
			},
		},
	}
	gw := NewGateway(nil, ledger, tr)

	// Record hard-limit bound rejection at t=0 (simulating SQD-01 429). Zero synchronous stops, hold intact.
	gw.recordHardLimitBoundReject(7, "claude-opus-5-6", resetAt, true, now)
	require.Empty(t, tr.stopCalls)
	ledger.mu.Lock()
	require.Len(t, ledger.holds, 1)
	require.Len(t, ledger.bindings, 1)
	ledger.mu.Unlock()

	// At t=+30s: below 60s settle grace & below 3m subagent grace -> 0 stops.
	now = now.Add(30 * time.Second)
	require.NoError(t, gw.ReclaimRateLimitedOrphans(ctx))
	require.Empty(t, tr.stopCalls)

	// At t=+3m05s (approval_wait_ms=185s for both): stops ONLY sub-1; main & hold stay intact.
	now = now.Add(155 * time.Second)
	tr.mu.Lock()
	targets := tr.healthDetail["active_run_targets"].([]any)
	targets[0].(map[string]any)["approval_wait_ms"] = float64(185_000)
	targets[1].(map[string]any)["approval_wait_ms"] = float64(185_000)
	tr.mu.Unlock()
	require.NoError(t, gw.ReclaimRateLimitedOrphans(ctx))
	tr.mu.Lock()
	require.Len(t, tr.stopCalls, 1)
	require.Equal(t, "run-sub-1", tr.stopCalls[0].Body["run"])
	require.Equal(t, "gen-sub-1", tr.stopCalls[0].Body["generation"])
	_, hasReason0 := tr.stopCalls[0].Body["reason"]
	require.False(t, hasReason0, "nodeadm stop-run uses DisallowUnknownFields and rejects reason")
	tr.mu.Unlock()
	ledger.mu.Lock()
	require.Len(t, ledger.holds, 1)
	require.Len(t, ledger.bindings, 1)
	ledger.mu.Unlock()

	// At t=+10m05s: stops main run AND releases tool_wait hold while preserving 30-day binding!
	now = now.Add(7 * time.Minute)
	tr.mu.Lock()
	targets[1].(map[string]any)["approval_wait_ms"] = float64(605_000)
	tr.healthDetail["active_run_targets"] = []any{targets[1]}
	tr.mu.Unlock()
	require.NoError(t, gw.ReclaimRateLimitedOrphans(ctx))
	tr.mu.Lock()
	require.Len(t, tr.stopCalls, 2)
	require.Equal(t, "run-main-1", tr.stopCalls[1].Body["run"])
	require.Equal(t, "gen-main-1", tr.stopCalls[1].Body["generation"])
	_, hasReason1 := tr.stopCalls[1].Body["reason"]
	require.False(t, hasReason1, "nodeadm stop-run uses DisallowUnknownFields and rejects reason")
	tr.mu.Unlock()
	ledger.mu.Lock()
	require.Empty(t, ledger.holds, "tool_wait hold must be released after confirmed main stop-run")
	require.Len(t, ledger.bindings, 1, "30-day sticky session binding must remain intact")
	ledger.mu.Unlock()

	// Negative test: raising threshold to 100 disables reclaim (0 stops).
	ledger.mu.Lock()
	ledger.accounts[7].Credentials["account_scheduling_threshold"] = 100
	ledger.holds[memHoldKey(7, sessDigest)] = &memRunHold{
		AccountID: 7, Target: acc.TargetDigest(), GroupID: 2, UserID: 2,
		SessionDigest: sessDigest, Fence: "fence-2", AcceptedOrder: 1, ToolWait: true, UpdatedAt: now,
	}
	ledger.mu.Unlock()
	gw.recordHardLimitBoundReject(7, "claude-opus-5-6", resetAt, true, now.Add(-2*time.Minute))
	callsBefore := len(tr.stopCalls)
	require.NoError(t, gw.ReclaimRateLimitedOrphans(ctx))
	require.Len(t, tr.stopCalls, callsBefore)

	// Negative test: stop-run failure must NOT release tool_wait hold.
	ledger.mu.Lock()
	ledger.accounts[7].Credentials["account_scheduling_threshold"] = 95
	ledger.mu.Unlock()
	tr.mu.Lock()
	tr.stopErr = http.ErrAbortHandler
	tr.mu.Unlock()
	gw.recordHardLimitBoundReject(7, "claude-opus-5-6", resetAt, true, now.Add(-2*time.Minute))
	now = now.Add(2 * time.Minute)
	require.NoError(t, gw.ReclaimRateLimitedOrphans(ctx))
	ledger.mu.Lock()
	require.Len(t, ledger.holds, 1, "failed stop-run must NOT release tool_wait hold")
	ledger.mu.Unlock()

	// Platform-level scheduling threshold fallback also triggers reclaim once cleared error.
	ledger.mu.Lock()
	delete(ledger.accounts[7].Credentials, "account_scheduling_threshold")
	ledger.mu.Unlock()
	ledger.SetPlatformSchedulingThreshold("anthropic", 95)
	tr.mu.Lock()
	tr.stopErr = nil
	tr.mu.Unlock()
	gw.recordHardLimitBoundReject(7, "claude-opus-5-6", resetAt, true, now.Add(-2*time.Minute))
	now = now.Add(2 * time.Minute)
	require.NoError(t, gw.ReclaimRateLimitedOrphans(ctx))
	tr.mu.Lock()
	require.Len(t, tr.stopCalls, 4)
	tr.mu.Unlock()
	ledger.mu.Lock()
	require.Empty(t, ledger.holds, "platform-level threshold reclaim must release tool_wait hold")
	require.Len(t, ledger.bindings, 1, "30-day sticky session binding must remain intact")
	ledger.mu.Unlock()
}

func TestRateLimitedOrphanReclaimModelLimitsSubagentHoldGuardAndSyncGrace(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 28, 8, 0, 0, 0, time.UTC)
	resetAt := now.Add(time.Hour)
	const sessionID = "sess-review-p1"
	sessDigest := sha256.Sum256([]byte(sessionID))

	makeLedger := func(extra map[string]any, thresh int) (*MemCellLedgerAdapter, *CellAccount) {
		l := NewMemCellLedgerAdapter()
		l.SetNow(func() time.Time { return now })
		creds := map[string]any{
			"base_url":           "https://cell-01.example.test",
			"api_key":            "cell-api-key-test-0123456789",
			"control_base_url":   "http://10.10.0.2:18081",
			"node_control_token": "ctrl-tok-secret-0123456789",
		}
		if thresh > 0 {
			creds["account_scheduling_threshold"] = thresh
		}
		extraCopy := cloneJSONMap(extra)
		extraCopy["tool_gateway_mode"] = true
		extraCopy["cell_id"] = "cell-01"
		extraCopy["node_id"] = "us-node-01"
		extraCopy["node_schedulable"] = true
		l.PutAccount(CellAccount{
			ID: 7, Name: "us-node-01/us-login-01", Type: AccountTypeAPIKey, Platform: "anthropic",
			Status: "active", Schedulable: true, Concurrency: 2, Credentials: creds, Extra: extraCopy,
		})
		_, err := l.AdmitCell(ctx, 7)
		require.NoError(t, err)
		l.PutGroup(MemGroup{ID: 2, Name: "prod", Platform: "anthropic"})
		l.BindAccountGroups(7, []int64{2})
		acc, err := l.GetAccount(ctx, 7)
		require.NoError(t, err)
		l.mu.Lock()
		l.bindings[memBindingKey(2, sessionID)] = &memSessionBinding{
			GroupID: 2, SessionID: sessionID, AccountID: 7, ExpiresAt: now.Add(720 * time.Hour),
		}
		l.holds[memHoldKey(7, sessDigest)] = &memRunHold{
			AccountID: 7, Target: acc.TargetDigest(), GroupID: 2, UserID: 2,
			SessionDigest: sessDigest, Fence: "fence-1", AcceptedOrder: 1, ToolWait: true, UpdatedAt: now,
		}
		l.mu.Unlock()
		return l, acc
	}

	// 1. Model-level limits (model_weekly, upstream_health.model_cooldowns, extra.model_rate_limits) MUST trigger reclaim.
	modelCases := []struct {
		name   string
		extra  map[string]any
		thresh int
	}{
		{
			name:   "model_weekly_threshold",
			thresh: 95,
			extra: map[string]any{
				"quota_snapshot": map[string]any{
					"windows": []any{
						map[string]any{
							"kind": "model_weekly", "scope": "opus", "status": "allowed_warning",
							"freshness": "fresh", "utilization": 96.0,
							"observed_at": now.Format(time.RFC3339Nano), "resets_at": resetAt.Format(time.RFC3339Nano),
						},
					},
				},
			},
		},
		{
			name: "upstream_health_model_cooldowns",
			extra: map[string]any{
				"upstream_health": map[string]any{
					"state": "available",
					"model_cooldowns": map[string]any{
						"claude-opus-5-6": map[string]any{
							"state": "cooldown", "reason_code": "rate_limited",
							"until": resetAt.Format(time.RFC3339Nano),
						},
					},
				},
			},
		},
		{
			name: "extra_model_rate_limits",
			extra: map[string]any{
				"model_rate_limits": map[string]any{
					"claude-opus-5-6": map[string]any{
						"rate_limit_reset_at": resetAt.Format(time.RFC3339Nano),
					},
				},
			},
		},
	}
	for _, tc := range modelCases {
		t.Run(tc.name, func(t *testing.T) {
			now = time.Date(2026, 12, 28, 8, 0, 0, 0, time.UTC)
			ledger, _ := makeLedger(tc.extra, tc.thresh)
			tr := &fakeOrphanTransport{
				healthDetail: map[string]any{
					"active_targets_measured": true,
					"active_run_targets": []any{
						map[string]any{
							"scope":            map[string]any{"tenant": "cell-01", "runtime": "runtime-main", "session": sessionID, "agent": "sub-m"},
							"owner":            "gw-cell-01",
							"incarnation":      "inc-1",
							"run":              "run-m-1",
							"fence":            float64(1),
							"generation":       "gen-m-1",
							"emitted_calls":    float64(1),
							"approval_wait_ms": float64(200_000),
						},
					},
				},
			}
			gw := NewGateway(nil, ledger, tr)
			gw.recordHardLimitBoundReject(7, "claude-opus-5-6", resetAt, true, now)
			now = now.Add(65 * time.Second)
			require.NoError(t, gw.ReclaimRateLimitedOrphans(ctx))
			tr.mu.Lock()
			require.Len(t, tr.stopCalls, 1, "model-level limit must NOT be dropped or skipped")
			tr.mu.Unlock()
		})
	}

	// 2. Main run stops at 10m while same-session subagent is still running (emitted_calls=0) -> hold stays intact!
	t.Run("subagent_still_active_blocks_session_hold_release", func(t *testing.T) {
		now = time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC)
		resetAt = now.Add(time.Hour)
		ledger, _ := makeLedger(map[string]any{
			"quota_snapshot": map[string]any{
				"windows": []any{
					map[string]any{
						"kind": "five_hour", "status": "allowed_warning", "freshness": "fresh", "utilization": 96.0,
						"observed_at": now.Format(time.RFC3339Nano), "resets_at": resetAt.Format(time.RFC3339Nano),
					},
				},
			},
		}, 95)
		tr := &fakeOrphanTransport{
			healthDetail: map[string]any{
				"active_targets_measured": true,
				"active_run_targets": []any{
					map[string]any{
						"scope":            map[string]any{"tenant": "cell-01", "runtime": "runtime-main", "session": sessionID},
						"owner":            "gw-cell-01",
						"incarnation":      "inc-1",
						"run":              "run-main",
						"fence":            float64(1),
						"generation":       "gen-main",
						"emitted_calls":    float64(1),
						"approval_wait_ms": float64(650_000),
					},
					map[string]any{
						"scope":            map[string]any{"tenant": "cell-01", "runtime": "runtime-main", "session": sessionID, "agent": "sub-live"},
						"owner":            "gw-cell-01",
						"incarnation":      "inc-1",
						"run":              "run-sub-live",
						"fence":            float64(1),
						"generation":       "gen-sub-live",
						"emitted_calls":    float64(0),
						"approval_wait_ms": float64(10_000),
					},
				},
			},
		}
		gw := NewGateway(nil, ledger, tr)
		gw.recordHardLimitBoundReject(7, "claude-opus-5-6", resetAt, true, now)
		now = now.Add(65 * time.Second)
		require.NoError(t, gw.ReclaimRateLimitedOrphans(ctx))
		tr.mu.Lock()
		require.Len(t, tr.stopCalls, 1)
		require.Equal(t, "run-main", tr.stopCalls[0].Body["run"])
		tr.mu.Unlock()
		ledger.mu.Lock()
		require.Len(t, ledger.holds, 1, "active subagent in same session must block tool_wait hold release")
		ledger.mu.Unlock()

		// Once the subagent finishes emitting and crosses 3m grace and stops, hold is released.
		now = now.Add(200 * time.Second)
		tr.mu.Lock()
		tr.healthDetail["active_run_targets"] = []any{
			map[string]any{
				"scope":            map[string]any{"tenant": "cell-01", "runtime": "runtime-main", "session": sessionID, "agent": "sub-live"},
				"owner":            "gw-cell-01",
				"incarnation":      "inc-1",
				"run":              "run-sub-live",
				"fence":            float64(1),
				"generation":       "gen-sub-live",
				"emitted_calls":    float64(1),
				"approval_wait_ms": float64(200_000),
			},
		}
		tr.mu.Unlock()
		require.NoError(t, gw.ReclaimRateLimitedOrphans(ctx))
		ledger.mu.Lock()
		require.Empty(t, ledger.holds, "hold should release once last active target in session confirms stopped")
		require.Len(t, ledger.bindings, 1)
		ledger.mu.Unlock()
	})

	// 3. SyncNodeBatch-seeded candidate enforces full 60s settle grace from first observed hard limit.
	t.Run("sync_seeded_candidate_enforces_60s_settle_grace", func(t *testing.T) {
		now = time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
		resetAt = now.Add(time.Hour)
		ledger, _ := makeLedger(map[string]any{
			"quota_snapshot": map[string]any{
				"windows": []any{
					map[string]any{
						"kind": "five_hour", "status": "allowed_warning", "freshness": "fresh", "utilization": 96.0,
						"observed_at": now.Format(time.RFC3339Nano), "resets_at": resetAt.Format(time.RFC3339Nano),
					},
				},
			},
		}, 95)
		tr := &fakeOrphanTransport{
			healthDetail: map[string]any{
				"active_targets_measured": true,
				"active_run_targets": []any{
					map[string]any{
						"scope":            map[string]any{"tenant": "cell-01", "runtime": "runtime-main", "session": sessionID, "agent": "sub-s"},
						"owner":            "gw-cell-01",
						"incarnation":      "inc-1",
						"run":              "run-sync-1",
						"fence":            float64(1),
						"generation":       "gen-sync-1",
						"emitted_calls":    float64(1),
						"approval_wait_ms": float64(700_000),
					},
				},
			},
		}
		gw := NewGateway(nil, ledger, tr)
		gw.seedOrphanReclaimCandidate(7, now)

		// t=0: stamps firstObservedHardLimitAt -> 0 stops.
		require.NoError(t, gw.ReclaimRateLimitedOrphans(ctx))
		tr.mu.Lock()
		require.Empty(t, tr.stopCalls, "sync-seeded candidate must wait 60s settle grace at t=0")
		tr.mu.Unlock()

		// t=+30s: still within 60s settle grace -> 0 stops.
		now = now.Add(30 * time.Second)
		require.NoError(t, gw.ReclaimRateLimitedOrphans(ctx))
		tr.mu.Lock()
		require.Empty(t, tr.stopCalls, "sync-seeded candidate must wait 60s settle grace at t=+30s")
		tr.mu.Unlock()

		// t=+60s: settle grace elapsed -> stops orphan.
		now = now.Add(30 * time.Second)
		require.NoError(t, gw.ReclaimRateLimitedOrphans(ctx))
		tr.mu.Lock()
		require.Len(t, tr.stopCalls, 1)
		tr.mu.Unlock()
	})
}
