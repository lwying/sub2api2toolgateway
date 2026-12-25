//go:build integration

package repository

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/google/uuid"
	"github.com/lib/pq"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestPostgresRedisCellLedgerAdapterContractSuite(t *testing.T) {
	enc, err := NewAESEncryptor(&config.Config{
		Totp: config.TotpConfig{
			EncryptionKey:           strings.Repeat("42", 32),
			EncryptionKeyConfigured: true,
		},
	})
	require.NoError(t, err)

	cellgateway.RunCellLedgerContractSuite(t, func(subT *testing.T) cellgateway.CellLedgerContractHarness {
		subT.Helper()
		cleanup := &toolGatewayFixtureCleanup{}
		registerToolGatewayCleanup(subT, cleanup)

		var createdRedisKeys []string
		var settingsTouched bool
		subT.Cleanup(func() {
			cCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if len(createdRedisKeys) > 0 {
				_ = integrationRedis.Del(cCtx, createdRedisKeys...).Err()
			}
			if settingsTouched {
				_, _ = integrationDB.ExecContext(cCtx, `DELETE FROM settings WHERE key = $1`, cellgateway.SettingKeyGroupStickyPolicies)
			}
		})

		ledger := NewPostgresRedisCellLedgerAdapter(integrationEntClient, integrationDB, integrationRedis, nil)

		return cellgateway.CellLedgerContractHarness{
			Ledger: ledger,
			Cipher: enc,
			CreateGroup: func(_ context.Context, name, description, platform string) int64 {
				if platform == "" {
					platform = service.PlatformAnthropic
				}
				g := mustCreateGroup(subT, integrationEntClient, &service.Group{
					Name:           name + "-" + uuid.NewString()[:8],
					Description:    description,
					Platform:       platform,
					RateMultiplier: 1,
				})
				cleanup.groupIDs = append(cleanup.groupIDs, g.ID)
				return g.ID
			},
			BindAccountGroups: func(ctx context.Context, accountID int64, groupIDs []int64) {
				cleanup.accountIDs = append(cleanup.accountIDs, accountID)
				_, execErr := integrationDB.ExecContext(ctx, `DELETE FROM account_groups WHERE account_id = $1`, accountID)
				require.NoError(subT, execErr)
				for _, gid := range groupIDs {
					_, execErr = integrationDB.ExecContext(ctx, `INSERT INTO account_groups(account_id, group_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`, accountID, gid)
					require.NoError(subT, execErr)
					createdRedisKeys = append(createdRedisKeys, cellgateway.StickyLatchKey(accountID, gid))
				}
				refreshAccountStickyLatches(ctx, integrationDB, integrationRedis, accountID)
			},
			SetGroupStickyJSON: func(ctx context.Context, rawJSON string) {
				settingsTouched = true
				_, execErr := integrationDB.ExecContext(ctx, `INSERT INTO settings(key, value, updated_at)
					VALUES ($1, $2, now())
					ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()`,
					cellgateway.SettingKeyGroupStickyPolicies, rawJSON)
				require.NoError(subT, execErr)
			},
			InspectHold: func(ctx context.Context, accountID int64, sessionID string) cellgateway.LedgerHoldView {
				cleanup.accountIDs = append(cleanup.accountIDs, accountID)
				d := sha256.Sum256([]byte(sessionID))
				var view cellgateway.LedgerHoldView
				scanErr := integrationDB.QueryRowContext(ctx, `SELECT provisional, fence::text, accepted_order, terminal_seen, tool_wait
					FROM tool_gateway_run_holds
					WHERE account_id = $1 AND session_digest = $2`, accountID, d[:]).
					Scan(&view.Provisional, &view.Fence, &view.AcceptedOrder, &view.TerminalSeen, &view.ToolWait)
				if errors.Is(scanErr, sql.ErrNoRows) {
					return cellgateway.LedgerHoldView{}
				}
				require.NoError(subT, scanErr)
				view.Exists = true
				return view
			},
			CountPosts: func(ctx context.Context, accountID int64, sessionID string) int {
				cleanup.accountIDs = append(cleanup.accountIDs, accountID)
				d := sha256.Sum256([]byte(sessionID))
				var count int
				scanErr := integrationDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM tool_gateway_run_posts WHERE account_id = $1 AND session_digest = $2`, accountID, d[:]).Scan(&count)
				require.NoError(subT, scanErr)
				return count
			},
			InspectPin: func(ctx context.Context, groupID int64, sessionID string) (int64, bool) {
				rKey := fmt.Sprintf("tg_pin:%d:%s", groupID, sessionID)
				createdRedisKeys = append(createdRedisKeys, rKey)
				if val, rErr := integrationRedis.Get(ctx, rKey).Result(); rErr == nil {
					// Enforce 100% unchanged tg_pin:<group>:<id> = "<user>:<account>:<expMs>" wire format.
					parts := strings.Split(val, ":")
					require.Len(subT, parts, 3, "tg_pin wire format must remain user:account:expMs, got %q", val)
					_, e1 := strconv.ParseInt(parts[0], 10, 64)
					accID, e2 := strconv.ParseInt(parts[1], 10, 64)
					expMs, e3 := strconv.ParseInt(parts[2], 10, 64)
					require.NoError(subT, e1)
					require.NoError(subT, e2)
					require.NoError(subT, e3)
					require.Greater(subT, expMs, time.Now().UnixMilli())
					return accID, true
				} else if !errors.Is(rErr, redis.Nil) {
					require.NoError(subT, rErr)
				}
				var accID int64
				scanErr := integrationDB.QueryRowContext(ctx, `SELECT account_id FROM tool_gateway_session_bindings WHERE group_id = $1 AND session_id = $2 AND expires_at > clock_timestamp()`, groupID, sessionID).Scan(&accID)
				if errors.Is(scanErr, sql.ErrNoRows) {
					return 0, false
				}
				require.NoError(subT, scanErr)
				return accID, true
			},
			InjectLegacyStickyKeys: func(ctx context.Context, accountID int64, enter, exit float64, adminSource bool) {
				cleanup.accountIDs = append(cleanup.accountIDs, accountID)
				var raw []byte
				require.NoError(subT, integrationDB.QueryRowContext(ctx, `SELECT extra FROM accounts WHERE id = $1`, accountID).Scan(&raw))
				extra := map[string]any{}
				require.NoError(subT, json.Unmarshal(raw, &extra))
				delete(extra, cellgateway.NodeStickyEnterExtraKey)
				delete(extra, cellgateway.NodeStickyExitExtraKey)
				extra[cellgateway.AdminStickyEnterExtraKey] = enter
				extra[cellgateway.AdminStickyExitExtraKey] = exit
				if adminSource {
					extra[cellgateway.StickyOverrideSourceExtraKey] = cellgateway.StickyOverrideSourceAdmin
				} else {
					delete(extra, cellgateway.StickyOverrideSourceExtraKey)
				}
				encoded, mErr := json.Marshal(extra)
				require.NoError(subT, mErr)
				_, execErr := integrationDB.ExecContext(ctx, `UPDATE accounts SET extra = $2::jsonb WHERE id = $1`, accountID, string(encoded))
				require.NoError(subT, execErr)
			},
		}
	})
}

func TestPostgresRedisSyncNodeBatchZero40P01DeadlockUnderCrossGroupContention(t *testing.T) {
	ctx := t.Context()
	cleanup := &toolGatewayFixtureCleanup{}
	registerToolGatewayCleanup(t, cleanup)

	groupA := mustCreateGroup(t, integrationEntClient, &service.Group{
		Name:           "tg-deadlock-a-" + uuid.NewString()[:8],
		Platform:       service.PlatformAnthropic,
		RateMultiplier: 1,
	})
	groupB := mustCreateGroup(t, integrationEntClient, &service.Group{
		Name:           "tg-deadlock-b-" + uuid.NewString()[:8],
		Platform:       service.PlatformAnthropic,
		RateMultiplier: 1,
	})
	cleanup.groupIDs = append(cleanup.groupIDs, groupA.ID, groupB.ID)

	enc, err := NewAESEncryptor(&config.Config{
		Totp: config.TotpConfig{
			EncryptionKey:           strings.Repeat("42", 32),
			EncryptionKeyConfigured: true,
		},
	})
	require.NoError(t, err)

	ledger := NewPostgresRedisCellLedgerAdapter(integrationEntClient, integrationDB, integrationRedis, nil)

	nodeA := "node-dl-a-" + uuid.NewString()[:8]
	nodeB := "node-dl-b-" + uuid.NewString()[:8]
	originA := "https://" + nodeA + ".example"
	originB := "https://" + nodeB + ".example"

	hash1 := fmt.Sprintf("%064x", time.Now().UnixNano())
	hash2 := fmt.Sprintf("%064x", time.Now().UnixNano()+1)
	authLogin := "login"
	ready := true

	// Initial registration of slot A in groupA and slot B in groupB.
	recA, err := ledger.SyncNodeBatch(ctx, &cellgateway.NodeSyncBatch{
		SchemaVersion:  1,
		NodeID:         nodeA,
		IngressBaseURL: originA,
		TargetGroupID:  groupA.ID,
		Cells: []cellgateway.NodeSyncCellInput{{
			CellID:                   "cell-a",
			Name:                     "slot-a",
			APIKey:                   "agw_dl_a",
			AccountBindingGeneration: 1,
			Revision:                 1,
			AuthMode:                 &authLogin,
			NodeSchedulable:          &ready,
			SubjectHash:              &hash1,
		}},
	}, enc)
	require.NoError(t, err)
	accA := recA.Items[0].AccountID

	recB, err := ledger.SyncNodeBatch(ctx, &cellgateway.NodeSyncBatch{
		SchemaVersion:  1,
		NodeID:         nodeB,
		IngressBaseURL: originB,
		TargetGroupID:  groupB.ID,
		Cells: []cellgateway.NodeSyncCellInput{{
			CellID:                   "cell-b",
			Name:                     "slot-b",
			APIKey:                   "agw_dl_b",
			AccountBindingGeneration: 1,
			Revision:                 1,
			AuthMode:                 &authLogin,
			NodeSchedulable:          &ready,
			SubjectHash:              &hash2,
		}},
	}, enc)
	require.NoError(t, err)
	accB := recB.Items[0].AccountID
	cleanup.accountIDs = append(cleanup.accountIDs, accA, accB)

	t.Cleanup(func() {
		cCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = integrationRedis.Del(cCtx,
			cellgateway.StickyLatchKey(accA, groupA.ID),
			cellgateway.StickyLatchKey(accB, groupB.ID),
		).Err()
		_, _ = integrationDB.ExecContext(cCtx, `DELETE FROM ops_error_logs WHERE account_id = ANY($1)`, pq.Array([]int64{accA, accB}))
	})

	// Hammer concurrent cross-group SyncNodeBatch + SetCellSchedulable swapping hash1 <-> hash2.
	const workers = 6
	const rounds = 12
	var wg sync.WaitGroup
	errCh := make(chan error, workers*rounds)
	start := make(chan struct{})

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			<-start
			for r := 0; r < rounds; r++ {
				rev := int64(10 + r*workers + workerID)
				h := hash1
				if (workerID+r)%2 == 1 {
					h = hash2
				}
				switch workerID % 3 {
				case 0:
					_, sErr := ledger.SyncNodeBatch(ctx, &cellgateway.NodeSyncBatch{
						SchemaVersion:  1,
						NodeID:         nodeA,
						IngressBaseURL: originA,
						TargetGroupID:  groupA.ID,
						SnapshotOnly:   true,
						Cells: []cellgateway.NodeSyncCellInput{{
							CellID:                   "cell-a",
							AccountBindingGeneration: 1,
							Revision:                 rev,
							AuthMode:                 &authLogin,
							NodeSchedulable:          &ready,
							SubjectHash:              &h,
						}},
					}, nil)
					if sErr != nil {
						errCh <- sErr
					}
				case 1:
					_, sErr := ledger.SyncNodeBatch(ctx, &cellgateway.NodeSyncBatch{
						SchemaVersion:  1,
						NodeID:         nodeB,
						IngressBaseURL: originB,
						TargetGroupID:  groupB.ID,
						SnapshotOnly:   true,
						Cells: []cellgateway.NodeSyncCellInput{{
							CellID:                   "cell-b",
							AccountBindingGeneration: 1,
							Revision:                 rev,
							AuthMode:                 &authLogin,
							NodeSchedulable:          &ready,
							SubjectHash:              &h,
						}},
					}, nil)
					if sErr != nil {
						errCh <- sErr
					}
				default:
					targetID := accA
					if r%2 == 1 {
						targetID = accB
					}
					_, _, toggleErr := ledger.SetCellSchedulable(ctx, targetID, r%3 == 0)
					// 409 DUPLICATE_SUBJECT_FINGERPRINT is an expected business conflict, never a 40P01 deadlock!
					if toggleErr != nil && !strings.Contains(toggleErr.Error(), "subject_hash") {
						errCh <- toggleErr
					}
				}
			}
		}(w)
	}
	close(start)
	wg.Wait()
	close(errCh)

	for e := range errCh {
		var pqErr *pq.Error
		if errors.As(e, &pqErr) {
			t.Fatalf("unexpected PostgreSQL error (SQLSTATE=%s): %v", pqErr.Code, e)
		}
		require.NoError(t, e)
	}

	// Verify invariant: for each subject_hash, at most 1 slot is simultaneously active & schedulable.
	for _, h := range []string{hash1, hash2} {
		var activeCount int
		require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT COUNT(*)
			FROM accounts a
			WHERE a.id = ANY($1)
			  AND a.deleted_at IS NULL
			  AND a.status = 'active'
			  AND a.schedulable = true
			  AND COALESCE((a.extra->>'node_schedulable')::boolean, true) = true
			  AND LOWER(TRIM(COALESCE(a.extra->>'subject_hash',''))) = $2`,
			pq.Array([]int64{accA, accB}), h).Scan(&activeCount))
		require.LessOrEqual(t, activeCount, 1, "at most 1 simultaneously active slot allowed for subject_hash %s", h)
	}
}

func TestQENT03_PostgresBeginQuotaHardCapAndTempUnschedImmunity(t *testing.T) {
	ctx := context.Background()
	cleanup := &toolGatewayFixtureCleanup{}
	registerToolGatewayCleanup(t, cleanup)

	var createdRedisKeys []string
	t.Cleanup(func() {
		cCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if len(createdRedisKeys) > 0 {
			_ = integrationRedis.Del(cCtx, createdRedisKeys...).Err()
		}
		_, _ = integrationDB.ExecContext(cCtx, `DELETE FROM settings WHERE key = $1`, cellgateway.SettingKeyAccountSchedulingThresholds)
	})

	g := mustCreateGroup(t, integrationEntClient, &service.Group{
		Name:           "tg-qen-t03-pg-" + uuid.NewString()[:8],
		Platform:       service.PlatformAnthropic,
		RateMultiplier: 1,
	})
	cleanup.groupIDs = append(cleanup.groupIDs, g.ID)

	now := time.Now().UTC().Truncate(time.Second)
	resetAt := now.Add(2 * time.Hour)
	ledger := NewPostgresRedisCellLedgerAdapter(integrationEntClient, integrationDB, integrationRedis, nil)

	acc := mustCreateAccount(t, integrationEntClient, &service.Account{
		Name:        "node-qen-pg/cell-01-" + uuid.NewString()[:6],
		Platform:    service.PlatformAnthropic,
		Type:        service.AccountTypeAPIKey,
		Status:      service.StatusActive,
		Schedulable: true,
		Concurrency: 4,
		Credentials: map[string]any{
			"api_key":  "cell-pg-key-" + uuid.NewString()[:8],
			"base_url": "https://node-pg.example:8443",
		},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"node_id":           "node-qen-pg",
			"cell_id":           "cell-pg-01",
			"auth_mode":         "login",
			"max_scopes":        4,
			"max_main_sessions": 4,
			"quota_snapshot": map[string]any{
				"windows": []any{
					map[string]any{
						"kind":        "five_hour",
						"utilization": 50.0,
						"freshness":   "fresh",
						"observed_at": now.Format(time.RFC3339Nano),
						"resets_at":   resetAt.Format(time.RFC3339Nano),
					},
				},
			},
		},
	})
	cleanup.accountIDs = append(cleanup.accountIDs, acc.ID)
	_, err := integrationDB.ExecContext(ctx, `INSERT INTO account_groups(account_id, group_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`, acc.ID, g.ID)
	require.NoError(t, err)
	createdRedisKeys = append(createdRedisKeys, cellgateway.StickyLatchKey(acc.ID, g.ID))

	_, err = ledger.AdmitCell(ctx, acc.ID)
	require.NoError(t, err)
	loaded, err := ledger.GetAccount(ctx, acc.ID)
	require.NoError(t, err)
	target := loaded.TargetDigest()

	// Seed platform threshold {"anthropic":95} in PostgreSQL settings table.
	_, err = integrationDB.ExecContext(ctx, `INSERT INTO settings(key, value, updated_at)
		VALUES ($1, $2, now())
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()`,
		cellgateway.SettingKeyAccountSchedulingThresholds, `{"anthropic":95}`)
	require.NoError(t, err)

	// Pin two sessions at 50%: one idle, one in active tool_wait.
	sidIdle := "pg-qen-idle-" + uuid.NewString()[:8]
	sidTW := "pg-qen-tw-" + uuid.NewString()[:8]
	createdRedisKeys = append(createdRedisKeys, fmt.Sprintf("tg_pin:%d:%s", g.ID, sidIdle), fmt.Sprintf("tg_pin:%d:%s", g.ID, sidTW))

	require.NoError(t, ledger.SelectAndLease(ctx, cellgateway.LeaseRequest{
		Post:  cellgateway.CellPost{Key: cellgateway.SessionKey{Group: g.ID, User: 7001, ID: sidIdle}, Account: acc.ID, Target: target, Model: "claude-sonnet-5-5"},
		Bound: false,
	}, func(c context.Context, seg *cellgateway.ProvisionalSegment) (cellgateway.LeaseDisposition, error) {
		accSeg, aErr := seg.MarkDispatched().Accept(c)
		require.NoError(t, aErr)
		return accSeg.CompleteTurnTerminal(c)
	}))

	require.NoError(t, ledger.SelectAndLease(ctx, cellgateway.LeaseRequest{
		Post:  cellgateway.CellPost{Key: cellgateway.SessionKey{Group: g.ID, User: 7001, ID: sidTW}, Account: acc.ID, Target: target, Model: "claude-sonnet-5-5"},
		Bound: false,
	}, func(c context.Context, seg *cellgateway.ProvisionalSegment) (cellgateway.LeaseDisposition, error) {
		accSeg, aErr := seg.MarkDispatched().Accept(c)
		require.NoError(t, aErr)
		return accSeg.CompleteToolWait(c)
	}))

	// Update quota_snapshot to 96% AND inject a legacy JSON account_scheduling_threshold temp_unschedulable_reason row.
	legacyReason := `{"source":"account_scheduling_threshold","platform":"anthropic","threshold_percent":95}`
	newExtra, err := json.Marshal(map[string]any{
		"tool_gateway_mode": true,
		"node_id":           "node-qen-pg",
		"cell_id":           "cell-pg-01",
		"auth_mode":         "login",
		"max_scopes":        4,
		"max_main_sessions": 4,
		"quota_snapshot": map[string]any{
			"windows": []any{
				map[string]any{
					"kind":        "five_hour",
					"utilization": 96.0,
					"freshness":   "fresh",
					"observed_at": now.Format(time.RFC3339Nano),
					"resets_at":   resetAt.Format(time.RFC3339Nano),
				},
			},
		},
	})
	require.NoError(t, err)
	_, err = integrationDB.ExecContext(ctx,
		`UPDATE accounts SET extra = $1, temp_unschedulable_until = $2, temp_unschedulable_reason = $3 WHERE id = $4`,
		newExtra, resetAt, legacyReason, acc.ID)
	require.NoError(t, err)

	// Verify Projections #1 (loadAccountsSQL) and #3 (SetCellSchedulable) preserve TempUnschedulableReason.
	loadedAfter, err := ledger.GetAccount(ctx, acc.ID)
	require.NoError(t, err)
	require.Equal(t, legacyReason, loadedAfter.TempUnschedulableReason)
	outAcc, isCell, err := ledger.SetCellSchedulable(ctx, acc.ID, true)
	require.NoError(t, err)
	require.True(t, isCell)
	require.Equal(t, legacyReason, outAcc.TempUnschedulableReason)

	// 1. Fresh session (!bound) MUST return ErrCellUnavailable (NOT *CooldownError).
	freshErr := ledger.SelectAndLease(ctx, cellgateway.LeaseRequest{
		Post:  cellgateway.CellPost{Key: cellgateway.SessionKey{Group: g.ID, User: 7001, ID: "pg-fresh-" + uuid.NewString()[:8]}, Account: acc.ID, Target: target, Model: "claude-sonnet-5-5"},
		Bound: false,
	}, func(_ context.Context, seg *cellgateway.ProvisionalSegment) (cellgateway.LeaseDisposition, error) {
		return seg.AbortBeforeSend(), nil
	})
	require.ErrorIs(t, freshErr, cellgateway.ErrCellUnavailable)
	var freshCD *cellgateway.CooldownError
	require.False(t, errors.As(freshErr, &freshCD))

	// 2. Bound non-tool request MUST return *CooldownError{State: "rate_limited"} (429), immune to legacy JSON temp_unschedulable_reason.
	boundErr := ledger.SelectAndLease(ctx, cellgateway.LeaseRequest{
		Post:  cellgateway.CellPost{Key: cellgateway.SessionKey{Group: g.ID, User: 7001, ID: sidIdle}, Account: acc.ID, Target: target, Model: "claude-sonnet-5-5"},
		Bound: true,
	}, func(_ context.Context, seg *cellgateway.ProvisionalSegment) (cellgateway.LeaseDisposition, error) {
		return seg.AbortBeforeSend(), nil
	})
	var boundCD *cellgateway.CooldownError
	require.ErrorAs(t, boundErr, &boundCD)
	require.Equal(t, "rate_limited", boundCD.State)
	require.WithinDuration(t, resetAt, boundCD.Until, time.Second)

	// 3. SQD-01: confirmed active tool_wait tool_result MUST NOT penetrate 96% hard cap (returns *CooldownError{State:"rate_limited"}, leaving hold intact).
	penErr := ledger.SelectAndLease(ctx, cellgateway.LeaseRequest{
		Post:  cellgateway.CellPost{Key: cellgateway.SessionKey{Group: g.ID, User: 7001, ID: sidTW}, Account: acc.ID, Target: target, Model: "claude-sonnet-5-5", ToolResult: true},
		Bound: true,
	}, func(_ context.Context, seg *cellgateway.ProvisionalSegment) (cellgateway.LeaseDisposition, error) {
		t.Fatal("active tool_result must not penetrate 96% scheduling threshold")
		return seg.AbortBeforeSend(), nil
	})
	var penCD *cellgateway.CooldownError
	require.ErrorAs(t, penErr, &penCD)
	require.Equal(t, "rate_limited", penCD.State)
	require.WithinDuration(t, resetAt, penCD.Until, time.Second)

	// 4. Setting per-account credentials.account_scheduling_threshold = 100 immediately restores BOTH bound idle and in-flight tool_result!
	_, err = integrationDB.ExecContext(ctx,
		`UPDATE accounts SET credentials = credentials || '{"account_scheduling_threshold":100}'::jsonb WHERE id = $1`, acc.ID)
	require.NoError(t, err)
	require.NoError(t, ledger.SelectAndLease(ctx, cellgateway.LeaseRequest{
		Post:  cellgateway.CellPost{Key: cellgateway.SessionKey{Group: g.ID, User: 7001, ID: sidIdle}, Account: acc.ID, Target: target, Model: "claude-sonnet-5-5"},
		Bound: true,
	}, func(_ context.Context, seg *cellgateway.ProvisionalSegment) (cellgateway.LeaseDisposition, error) {
		return seg.AbortBeforeSend(), nil
	}))
	require.NoError(t, ledger.SelectAndLease(ctx, cellgateway.LeaseRequest{
		Post:  cellgateway.CellPost{Key: cellgateway.SessionKey{Group: g.ID, User: 7001, ID: sidTW}, Account: acc.ID, Target: target, Model: "claude-sonnet-5-5", ToolResult: true},
		Bound: true,
	}, func(c context.Context, seg *cellgateway.ProvisionalSegment) (cellgateway.LeaseDisposition, error) {
		accSeg, aErr := seg.MarkDispatched().Accept(c)
		require.NoError(t, aErr)
		return accSeg.CompleteTurnTerminal(c)
	}))

	// 5. Non-threshold ops temp_unschedulable_reason MUST still reject as ErrCellUnavailable (NOT *CooldownError).
	_, err = integrationDB.ExecContext(ctx,
		`UPDATE accounts SET temp_unschedulable_reason = '{"source":"manual_ops","error_message":"maintenance"}' WHERE id = $1`, acc.ID)
	require.NoError(t, err)
	opsErr := ledger.SelectAndLease(ctx, cellgateway.LeaseRequest{
		Post:  cellgateway.CellPost{Key: cellgateway.SessionKey{Group: g.ID, User: 7001, ID: sidIdle}, Account: acc.ID, Target: target, Model: "claude-sonnet-5-5"},
		Bound: true,
	}, func(_ context.Context, seg *cellgateway.ProvisionalSegment) (cellgateway.LeaseDisposition, error) {
		return seg.AbortBeforeSend(), nil
	})
	require.ErrorIs(t, opsErr, cellgateway.ErrCellUnavailable)
	var opsCD *cellgateway.CooldownError
	require.False(t, errors.As(opsErr, &opsCD))
}
