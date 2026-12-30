//go:build unit

package handler

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	adminhandler "github.com/Wei-Shaw/sub2api/internal/handler/admin"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type tisT06UserIntensityUsageRepo struct {
	mu    sync.Mutex
	costs map[int64]service.UserIntensityWindowCost
	calls atomic.Int32
}

func (r *tisT06UserIntensityUsageRepo) GetUserWindowCosts(_ context.Context, userID int64, _, _ time.Time) (service.UserIntensityWindowCost, error) {
	r.calls.Add(1)
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.costs[userID], nil
}

type tisT06OpsSystemLogRepo struct {
	service.OpsRepository
	mu        sync.Mutex
	inserted  []*service.OpsInsertSystemLogInput
	flushedCh chan struct{}
}

func (r *tisT06OpsSystemLogRepo) BatchInsertSystemLogs(_ context.Context, inputs []*service.OpsInsertSystemLogInput) (int64, error) {
	r.mu.Lock()
	r.inserted = append(r.inserted, inputs...)
	ch := r.flushedCh
	r.mu.Unlock()
	if ch != nil {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	return int64(len(inputs)), nil
}

func (r *tisT06OpsSystemLogRepo) snapshot() []*service.OpsInsertSystemLogInput {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*service.OpsInsertSystemLogInput, len(r.inserted))
	copy(out, r.inserted)
	return out
}

type tisT06LeaseTrackingLedger struct {
	*cellgateway.MemCellLedgerAdapter
	mu              sync.Mutex
	leaseAttemptsBy map[int64]int
}

func newTIST06LeaseTrackingLedger(nowFn func() time.Time) *tisT06LeaseTrackingLedger {
	base := cellgateway.NewMemCellLedgerAdapter()
	if nowFn != nil {
		base.SetNow(nowFn)
	}
	return &tisT06LeaseTrackingLedger{
		MemCellLedgerAdapter: base,
		leaseAttemptsBy:      make(map[int64]int),
	}
}

func (l *tisT06LeaseTrackingLedger) SelectAndLease(
	ctx context.Context,
	req cellgateway.LeaseRequest,
	fn func(ctx context.Context, seg *cellgateway.ProvisionalSegment) (cellgateway.LeaseDisposition, error),
) error {
	l.mu.Lock()
	l.leaseAttemptsBy[req.Post.Account]++
	l.mu.Unlock()
	return l.MemCellLedgerAdapter.SelectAndLease(ctx, req, fn)
}

func (l *tisT06LeaseTrackingLedger) LeaseAttempts(accountID int64) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.leaseAttemptsBy[accountID]
}

func (l *tisT06LeaseTrackingLedger) ResetLeaseAttempts() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.leaseAttemptsBy = make(map[int64]int)
}

type tisT06WireEnv struct {
	router       *gin.Engine
	ledger       *tisT06LeaseTrackingLedger
	group        *service.Group
	usageRepo    *openAIWSUsageHandlerUsageLogRepoStub
	intensity    *service.UserIntensityResolver
	intensityDB  *tisT06UserIntensityUsageRepo
	cfg          *config.Config
	gwHandler    *GatewayHandler
	adminHandler *adminhandler.AccountHandler
}

func newTIST06WireEnv(
	t *testing.T,
	groupID int64,
	nowFn func() time.Time,
	costs map[int64]service.UserIntensityWindowCost,
	ingressFn func(*http.Request) (*http.Response, error),
) *tisT06WireEnv {
	t.Helper()
	gin.SetMode(gin.TestMode)

	cfg := &config.Config{}
	cfg.RunMode = config.RunModeSimple
	cfg.Default.RateMultiplier = 1
	cfg.Totp.EncryptionKey = strings.Repeat("5a", 32)
	cfg.Totp.EncryptionKeyConfigured = true

	group := &service.Group{
		ID:             groupID,
		Hydrated:       true,
		Name:           fmt.Sprintf("tg-tis-t06-%d", groupID),
		Platform:       service.PlatformAnthropic,
		Status:         service.StatusActive,
		RateMultiplier: 1,
	}

	ledger := newTIST06LeaseTrackingLedger(nowFn)
	ledger.PutGroup(cellgateway.MemGroup{
		ID:          group.ID,
		Name:        group.Name,
		Description: group.Description,
		Platform:    group.Platform,
	})
	cg := cellgateway.New(cfg, ledger, nil)

	adminSvc := service.NewAdminService(
		cfg, nil, &sqdT06AdminGroupRepo{group: group}, nil, nil, nil, nil, nil,
		nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
	)
	cgSetter, ok := adminSvc.(interface{ SetCellGateway(cellgateway.Turnstile) })
	require.True(t, ok, "adminSvc must implement SetCellGateway")
	cgSetter.SetCellGateway(cg)
	adminH := adminhandler.NewAccountHandler(adminSvc, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)

	intensityDB := &tisT06UserIntensityUsageRepo{costs: costs}
	intensityOpts := []service.UserIntensityOption{}
	if nowFn != nil {
		intensityOpts = append(intensityOpts, service.WithUserIntensityNow(nowFn))
	}
	intensity := service.NewUserIntensityResolver(intensityDB, nil, nil, intensityOpts...)

	snap := service.NewSchedulerSnapshotService(&sqdT06LiveLedgerSchedulerCache{ledger: ledger.MemCellLedgerAdapter, groupID: group.ID}, nil, nil, nil, nil)
	usage := &openAIWSUsageHandlerUsageLogRepoStub{created: make(chan *service.UsageLog, 16)}
	charges := &compatStreamUsageBillingRepo{}
	slots := service.NewConcurrencyService(&fakeConcurrencyCache{})
	gw := service.NewGatewayService(
		nil, &fakeGroupRepo{group: group}, usage, charges, nil, nil, nil, &stickyWritebackCache{},
		cfg, snap, slots, service.NewBillingService(cfg, nil), nil, nil, nil,
		nodeIngressStub{ingressFn}, &service.DeferredService{}, nil, nil, nil, nil, nil,
		nil, nil, nil, nil, nil, nil,
	)
	gw.SetCellGateway(cg)
	gw.SetCellLedger(ledger)
	gw.SetUserIntensityResolver(intensity)

	billingCache := service.NewBillingCacheService(newHandlerInflightCache(100), nil, nil, nil, nil, nil, cfg, nil)
	t.Cleanup(billingCache.Stop)

	gwH := &GatewayHandler{
		gatewayService:      gw,
		billingCacheService: billingCache,
		cfg:                 cfg,
		maxAccountSwitches:  3,
		concurrencyHelper:   NewConcurrencyHelper(slots, SSEPingFormatClaude, 0),
	}

	router := gin.New()
	router.POST("/api/v1/admin/tool-gateway/cells/sync", adminH.SyncToolGatewayCells)

	return &tisT06WireEnv{
		router:       router,
		ledger:       ledger,
		group:        group,
		usageRepo:    usage,
		intensity:    intensity,
		intensityDB:  intensityDB,
		cfg:          cfg,
		gwHandler:    gwH,
		adminHandler: adminH,
	}
}

func (e *tisT06WireEnv) postSync(t *testing.T, payload string) map[string]int64 {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/tool-gateway/cells/sync", strings.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	e.router.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code, "cells/sync failed: %s", rec.Body.String())

	var resp struct {
		Code int `json:"code"`
		Data struct {
			Items []struct {
				CellID    string `json:"cell_id"`
				AccountID int64  `json:"account_id"`
				Admitted  bool   `json:"admitted"`
			} `json:"items"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	require.Zero(t, resp.Code)
	out := make(map[string]int64, len(resp.Data.Items))
	for _, item := range resp.Data.Items {
		out[item.CellID] = item.AccountID
	}
	return out
}

func (e *tisT06WireEnv) postMessages(t *testing.T, userID int64, sessionID, reqID, body string) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body))
	if reqID != "" {
		c.Request = c.Request.WithContext(context.WithValue(c.Request.Context(), ctxkey.RequestID, reqID))
	}
	c.Request.Header.Set("Content-Type", "application/json")
	c.Request.Header.Set("Anthropic-Version", "2023-06-01")
	c.Request.Header.Set(cellgateway.ClaudeCodeSessionHeader, sessionID)
	key := &service.APIKey{
		ID:      9800 + userID,
		UserID:  userID,
		Name:    fmt.Sprintf("tis-t06-key-%d", userID),
		Key:     fmt.Sprintf("sk-secret-tis-t06-%d", userID),
		GroupID: &e.group.ID,
		Group:   e.group,
		User:    &service.User{ID: userID, Email: fmt.Sprintf("u%d@example.com", userID), Balance: 500},
	}
	c.Set(string(middleware.ContextKeyAPIKey), key)
	c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: userID, Concurrency: 4})
	e.gwHandler.Messages(c)
	return w
}

func TestTIST06_CrossRepoWireE2E_TierNoteSmartSchedulingBillingAndRollingUpgrade(t *testing.T) {
	t.Run("1_tier_propagation_tristate_note_and_admin_override_precedence", func(t *testing.T) {
		now := time.Date(2026, 12, 30, 15, 0, 0, 0, time.UTC)
		env := newTIST06WireEnv(t, 981, func() time.Time { return now }, nil, nil)

		// Initial sync matching exact agent-cli Sub2APISyncBundle JSON wire schema.
		initSync := fmt.Sprintf(`{
			"schema_version": 1,
			"node_id": "node-us-east-1",
			"ingress_base_url": "https://node-us-east-1.internal.example",
			"target_group_id": 981,
			"cells": [
				{
					"cell_id": "cell-pro", "name": "us-east-pro-01", "api_key": "agw_cell_key_pro",
					"fresh_empty_volume": true, "concurrency": 2, "max_main_sessions": 2, "max_scopes": 9,
					"schedulable": true, "node_schedulable": true, "node_reason": "ready", "reason": "ready",
					"auth_mode": "login", "subscription_type": "pro", "subscription_tier": "pro",
					"note": "us-east-pro", "account_binding_generation": 1, "config_generation": 1,
					"revision": 1, "observed_at": %q, "subject_hash": %q, "identity_state": "ready",
					"upstream_health": {"state":"available","sticky_only":false,"updated_at":%q}
				},
				{
					"cell_id": "cell-5x", "name": "us-east-5x-01", "api_key": "agw_cell_key_5x",
					"fresh_empty_volume": true, "concurrency": 3, "max_main_sessions": 3, "max_scopes": 12,
					"schedulable": true, "node_schedulable": true, "node_reason": "ready", "reason": "ready",
					"auth_mode": "login", "subscription_type": "max", "subscription_tier": "max_5x",
					"note": "us-east-5x", "account_binding_generation": 1, "config_generation": 1,
					"revision": 2, "observed_at": %q, "subject_hash": %q, "identity_state": "ready",
					"upstream_health": {"state":"available","sticky_only":false,"updated_at":%q}
				},
				{
					"cell_id": "cell-20x", "name": "us-east-20x-01", "api_key": "agw_cell_key_20x",
					"fresh_empty_volume": true, "concurrency": 4, "max_main_sessions": 4, "max_scopes": 16,
					"schedulable": true, "node_schedulable": true, "node_reason": "ready", "reason": "ready",
					"auth_mode": "login", "subscription_type": "max", "subscription_tier": "max_20x",
					"note": "us-east-20x", "account_binding_generation": 1, "config_generation": 1,
					"revision": 3, "observed_at": %q, "subject_hash": %q, "identity_state": "ready",
					"upstream_health": {"state":"available","sticky_only":false,"updated_at":%q}
				}
			]
		}`,
			now.Format(time.RFC3339Nano), strings.Repeat("1", 64), now.Format(time.RFC3339Nano),
			now.Format(time.RFC3339Nano), strings.Repeat("2", 64), now.Format(time.RFC3339Nano),
			now.Format(time.RFC3339Nano), strings.Repeat("3", 64), now.Format(time.RFC3339Nano),
		)
		ids := env.postSync(t, initSync)
		require.Len(t, ids, 3)

		accPro, err := env.ledger.GetAccount(context.Background(), ids["cell-pro"])
		require.NoError(t, err)
		acc5x, err := env.ledger.GetAccount(context.Background(), ids["cell-5x"])
		require.NoError(t, err)
		acc20x, err := env.ledger.GetAccount(context.Background(), ids["cell-20x"])
		require.NoError(t, err)

		require.Equal(t, cellgateway.SubscriptionTierPro, cellgateway.ResolveCellSubscriptionTier(accPro.Extra, accPro.Concurrency))
		require.Equal(t, cellgateway.SubscriptionTierMax5x, cellgateway.ResolveCellSubscriptionTier(acc5x.Extra, acc5x.Concurrency))
		require.Equal(t, cellgateway.SubscriptionTierMax20x, cellgateway.ResolveCellSubscriptionTier(acc20x.Extra, acc20x.Concurrency))
		require.Equal(t, "us-east-pro", accPro.Extra["cell_note"])
		require.NotNil(t, accPro.Notes)
		require.Equal(t, "us-east-pro", *accPro.Notes, "initial creation must initialize accounts.notes")

		// Operator edits local Commercial Gateway accounts.notes manually -> sync MUST NOT overwrite it.
		manualOpsNote := "manual-cg-ops-note"
		accPro.Notes = &manualOpsNote
		env.ledger.PutAccount(*accPro)

		// Tri-state note #1: update note to "us-east-pro-v2".
		updateNoteSync := fmt.Sprintf(`{
			"schema_version": 1, "snapshot_only": true, "node_id": "node-us-east-1",
			"ingress_base_url": "https://node-us-east-1.internal.example", "target_group_id": 981,
			"cells": [{
				"cell_id": "cell-pro", "name": "us-east-pro-01", "concurrency": 2, "max_main_sessions": 2,
				"schedulable": true, "node_schedulable": true, "auth_mode": "login",
				"subscription_type": "pro", "subscription_tier": "pro", "note": "us-east-pro-v2",
				"account_binding_generation": 1, "config_generation": 1, "revision": 4,
				"observed_at": %q, "subject_hash": %q, "identity_state": "ready"
			}]
		}`, now.Add(5*time.Second).Format(time.RFC3339Nano), strings.Repeat("1", 64))
		env.postSync(t, updateNoteSync)

		accPro, err = env.ledger.GetAccount(context.Background(), ids["cell-pro"])
		require.NoError(t, err)
		require.Equal(t, "us-east-pro-v2", accPro.Extra["cell_note"])
		require.NotNil(t, accPro.Notes)
		require.Equal(t, manualOpsNote, *accPro.Notes, "sync update MUST NOT overwrite manual accounts.notes")

		// Tri-state note #2: omitted note (nil) MUST preserve existing extra["cell_note"].
		omittedNoteSync := fmt.Sprintf(`{
			"schema_version": 1, "snapshot_only": true, "node_id": "node-us-east-1",
			"ingress_base_url": "https://node-us-east-1.internal.example", "target_group_id": 981,
			"cells": [{
				"cell_id": "cell-pro", "name": "us-east-pro-01", "concurrency": 2, "max_main_sessions": 2,
				"schedulable": true, "node_schedulable": true, "auth_mode": "login",
				"subscription_type": "pro", "subscription_tier": "pro",
				"account_binding_generation": 1, "config_generation": 1, "revision": 5,
				"observed_at": %q, "subject_hash": %q, "identity_state": "ready"
			}]
		}`, now.Add(10*time.Second).Format(time.RFC3339Nano), strings.Repeat("1", 64))
		env.postSync(t, omittedNoteSync)

		accPro, err = env.ledger.GetAccount(context.Background(), ids["cell-pro"])
		require.NoError(t, err)
		require.Equal(t, "us-east-pro-v2", accPro.Extra["cell_note"], "nil note MUST preserve existing cell_note")

		// Tri-state note #3: explicit empty string "" MUST clear extra["cell_note"] while keeping manual accounts.notes intact.
		clearNoteSync := fmt.Sprintf(`{
			"schema_version": 1, "snapshot_only": true, "node_id": "node-us-east-1",
			"ingress_base_url": "https://node-us-east-1.internal.example", "target_group_id": 981,
			"cells": [{
				"cell_id": "cell-pro", "name": "us-east-pro-01", "concurrency": 2, "max_main_sessions": 2,
				"schedulable": true, "node_schedulable": true, "auth_mode": "login",
				"subscription_type": "pro", "subscription_tier": "pro", "note": "",
				"account_binding_generation": 1, "config_generation": 1, "revision": 6,
				"observed_at": %q, "subject_hash": %q, "identity_state": "ready"
			}]
		}`, now.Add(15*time.Second).Format(time.RFC3339Nano), strings.Repeat("1", 64))
		env.postSync(t, clearNoteSync)

		accPro, err = env.ledger.GetAccount(context.Background(), ids["cell-pro"])
		require.NoError(t, err)
		_, hasNote := accPro.Extra["cell_note"]
		require.False(t, hasNote, "explicit empty note \"\" MUST clear extra[cell_note]")
		require.NotNil(t, accPro.Notes)
		require.Equal(t, manualOpsNote, *accPro.Notes, "clearing cell_note MUST preserve manual accounts.notes")

		// admin_subscription_tier precedence over detected node tier.
		accPro.Extra["admin_subscription_tier"] = "max_20x"
		env.ledger.PutAccount(*accPro)
		require.Equal(t, cellgateway.SubscriptionTierMax20x, cellgateway.ResolveCellSubscriptionTier(accPro.Extra, accPro.Concurrency))
		delete(accPro.Extra, "admin_subscription_tier")
		env.ledger.PutAccount(*accPro)
		require.Equal(t, cellgateway.SubscriptionTierPro, cellgateway.ResolveCellSubscriptionTier(accPro.Extra, accPro.Concurrency))
	})

	t.Run("2_3d_smart_scheduling_totalholds_tier_sticky_warm_yield_and_bound_immutability", func(t *testing.T) {
		now := time.Date(2026, 12, 30, 15, 10, 0, 0, time.UTC)
		reset5h := now.Add(3 * time.Hour)
		var mu sync.Mutex
		var hitKeys []string

		const (
			heavyUserID int64 = 5001
			lightUserID int64 = 5002
		)
		env := newTIST06WireEnv(
			t, 982,
			func() time.Time { return now },
			map[int64]service.UserIntensityWindowCost{
				heavyUserID: {Cost5h: 24.0, Cost7d: 280.0},
				lightUserID: {Cost5h: 0.8, Cost7d: 5.0},
			},
			func(req *http.Request) (*http.Response, error) {
				mu.Lock()
				hitKeys = append(hitKeys, req.Header.Get("X-Api-Key"))
				mu.Unlock()
				h := make(http.Header)
				h.Set("Content-Type", "application/json")
				h.Set("X-AGW-Segment-Outcome", "accepted")
				h.Set("X-AGW-Turn-Terminal", "true")
				h.Set("X-AGW-Internal-Debug", "strip-me")
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     h,
					Body:       io.NopCloser(strings.NewReader(`{"id":"msg_3d","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":12,"output_tokens":6}}`)),
				}, nil
			},
		)

		buildCellJSON := func(cellID, key, tier string, maxMain int, util5h float64, rev int, hashDigit string) string {
			subType := "pro"
			if tier != "pro" {
				subType = "max"
			}
			return fmt.Sprintf(`{
				"cell_id": %q, "name": %q, "api_key": %q, "fresh_empty_volume": true,
				"concurrency": %d, "max_main_sessions": %d, "max_scopes": 12,
				"schedulable": true, "node_schedulable": true, "auth_mode": "login",
				"subscription_type": %q, "subscription_tier": %q,
				"account_binding_generation": 1, "config_generation": 1, "revision": %d,
				"observed_at": %q, "subject_hash": %q, "identity_state": "ready",
				"upstream_health": {"state":"available","sticky_only":false,"updated_at":%q},
				"quota_snapshot": {
					"subject_hash": %q, "account_binding_generation": 1, "subscription_type": %q, "subscription_tier": %q,
					"observed_at": %q,
					"windows": [{"kind":"five_hour","utilization":%.1f,"status":"allowed","resets_at":%q,"observed_at":%q,"freshness":"fresh","source":"cli_usage"}]
				}
			}`, cellID, "n-"+cellID, key, maxMain, maxMain, subType, tier, rev,
				now.Format(time.RFC3339Nano), strings.Repeat(hashDigit, 64), now.Format(time.RFC3339Nano),
				strings.Repeat(hashDigit, 64), subType, tier, now.Format(time.RFC3339Nano),
				util5h, reset5h.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano))
		}

		syncMixed := fmt.Sprintf(`{
			"schema_version": 1, "node_id": "node-3d", "ingress_base_url": "https://node-3d.internal.example", "target_group_id": 982,
			"cells": [%s, %s, %s]
		}`,
			buildCellJSON("cell-pro", "key-pro", "pro", 2, 0.0, 1, "a"),
			buildCellJSON("cell-5x", "key-5x", "max_5x", 2, 6.0, 2, "b"),
			buildCellJSON("cell-20x", "key-20x", "max_20x", 2, 12.0, 3, "c"),
		)
		ids := env.postSync(t, syncMixed)

		msgBody := `{"model":"claude-sonnet-5-5","max_tokens":64,"stream":false,"messages":[{"role":"user","content":"plan"}]}`

		// 1. Heavy user prefers max_20x (even at 12% vs Pro 0%).
		w := env.postMessages(t, heavyUserID, "sess-heavy-1", "req-h1", msgBody)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, "key-20x", hitKeys[len(hitKeys)-1])
		require.Empty(t, w.Header().Get("X-AGW-Internal-Debug"))

		// 2. Light user prefers pro (0%) over max_20x.
		w = env.postMessages(t, lightUserID, "sess-light-1", "req-l1", msgBody)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, "key-pro", hitKeys[len(hitKeys)-1])

		// 3. TotalHolds short-fence avoidance: fill cell-20x with 2 terminal_seen=true short fences (= max_main_sessions).
		acc20x, err := env.ledger.GetAccount(context.Background(), ids["cell-20x"])
		require.NoError(t, err)
		for i := 0; i < 2; i++ {
			err := env.ledger.SelectAndLease(context.Background(), cellgateway.LeaseRequest{
				Post: cellgateway.CellPost{
					Key: cellgateway.SessionKey{
						Group: env.group.ID,
						User:  9100 + int64(i),
						ID:    fmt.Sprintf("sf-20x-%d", i),
					},
					Account: acc20x.ID,
					Target:  acc20x.TargetDigest(),
					Fence:   cellgateway.NewFenceUUID(),
					Model:   "claude-sonnet-5-5",
				},
			}, func(ctx context.Context, seg *cellgateway.ProvisionalSegment) (cellgateway.LeaseDisposition, error) {
				active, aErr := seg.MarkDispatched().Accept(ctx)
				require.NoError(t, aErr)
				return active.MarkDisconnectFenced(ctx)
			})
			require.NoError(t, err)
		}
		env.ledger.ResetLeaseAttempts()
		w = env.postMessages(t, heavyUserID, "sess-heavy-sf", "req-hsf", msgBody)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, "key-5x", hitKeys[len(hitKeys)-1], "heavy user must skip short-fence full max_20x and pick max_5x")
		require.Zero(t, env.ledger.LeaseAttempts(ids["cell-20x"]), "physicallyFull TotalHolds cell must suffer ZERO wasted Begin lock collisions")

		// 4. Tier-aware default Sticky-only thresholds (pro 85/75, max_5x 90/82, max_20x 93/88).
		accPro, err := env.ledger.GetAccount(context.Background(), ids["cell-pro"])
		require.NoError(t, err)
		acc5x, err := env.ledger.GetAccount(context.Background(), ids["cell-5x"])
		require.NoError(t, err)
		require.Equal(t, cellgateway.StickyPolicy{EnterPercent: 85, ExitPercent: 75}, cellgateway.DefaultStickyPolicyForAccount(accPro.Extra, accPro.Concurrency))
		require.Equal(t, cellgateway.StickyPolicy{EnterPercent: 90, ExitPercent: 82}, cellgateway.DefaultStickyPolicyForAccount(acc5x.Extra, acc5x.Concurrency))
		require.Equal(t, cellgateway.StickyPolicy{EnterPercent: 93, ExitPercent: 88}, cellgateway.DefaultStickyPolicyForAccount(acc20x.Extra, acc20x.Concurrency))

		// Push 86% to pro and 5x (pro enters Sticky-only; max_5x stays open; max_20x stays open at 91%).
		// Clear short fences by testing in a fresh env with 86%/91%/94% transitions.
		syncSticky := fmt.Sprintf(`{
			"schema_version": 1, "snapshot_only": true, "node_id": "node-3d", "ingress_base_url": "https://node-3d.internal.example", "target_group_id": 982,
			"cells": [%s, %s]
		}`,
			buildCellJSON("cell-pro", "key-pro", "pro", 2, 86.0, 10, "a"),
			buildCellJSON("cell-5x", "key-5x", "max_5x", 2, 86.0, 11, "b"),
		)
		env.postSync(t, syncSticky)
		// Light user's fresh session cannot use pro (86% >= 85% Sticky-only) so it routes to max_5x (86% < 90%)!
		w = env.postMessages(t, lightUserID, "sess-light-sticky86", "req-ls86", msgBody)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, "key-5x", hitKeys[len(hitKeys)-1], "at 86%% pro is Sticky-only while max_5x (90%% default) stays open")

		// 5. ADR-0008 bound session immutability with ZERO UserIntensityResolver calls on bound hot path.
		env.ledger.SeedSessionBinding(env.group.ID, heavyUserID, "sess-bound-pro", ids["cell-pro"])
		dbBefore := env.intensityDB.calls.Load()
		l1Before := env.intensity.Metrics().L1HitCount
		w = env.postMessages(t, heavyUserID, "sess-bound-pro", "req-bound-1", msgBody)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, "key-pro", hitKeys[len(hitKeys)-1], "bound session must stay pinned to cell-pro even when Sticky-only and heavy user")
		require.Equal(t, dbBefore, env.intensityDB.calls.Load(), "bound hot path must make ZERO DB intensity calls")
		require.Equal(t, l1Before, env.intensity.Metrics().L1HitCount, "bound hot path must make ZERO L1 intensity calls")

		// 6. 6h warm affinity yield on pure-Pro pool: heavy yields at >= 25%, light stays pinned < 70%.
		pureProEnv := newTIST06WireEnv(
			t, 983,
			func() time.Time { return now },
			map[int64]service.UserIntensityWindowCost{
				heavyUserID: {Cost5h: 25.0, Cost7d: 300.0},
				lightUserID: {Cost5h: 0.5, Cost7d: 4.0},
			},
			func(req *http.Request) (*http.Response, error) {
				mu.Lock()
				hitKeys = append(hitKeys, req.Header.Get("X-Api-Key"))
				mu.Unlock()
				return &http.Response{
					StatusCode: http.StatusOK,
					Header: http.Header{
						"Content-Type":          {"application/json"},
						"X-AGW-Segment-Outcome": {"accepted"},
						"X-AGW-Turn-Terminal":   {"true"},
					},
					Body: io.NopCloser(strings.NewReader(`{"id":"msg_pro","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)),
				}, nil
			},
		)
		syncPurePro := fmt.Sprintf(`{
			"schema_version": 1, "node_id": "node-pro", "ingress_base_url": "https://node-pro.internal.example", "target_group_id": 983,
			"cells": [%s, %s]
		}`,
			buildCellJSON("pro-1", "key-pro-1", "pro", 2, 30.0, 1, "d"),
			buildCellJSON("pro-2", "key-pro-2", "pro", 2, 0.0, 2, "e"),
		)
		proIDs := pureProEnv.postSync(t, syncPurePro)
		// Seed warm affinity (within 6h) on pro-1 (30% util) for both heavy and light users.
		pureProEnv.ledger.SeedSessionBinding(983, heavyUserID, "sess-warm-h", proIDs["pro-1"])
		pureProEnv.ledger.SeedSessionBinding(983, lightUserID, "sess-warm-l", proIDs["pro-1"])

		w = pureProEnv.postMessages(t, heavyUserID, "sess-warm-h-new", "req-wh", msgBody)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, "key-pro-2", hitKeys[len(hitKeys)-1], "heavy user on 30%% Pro (>=25%%) must yield warm affinity to idle sibling pro-2")

		w = pureProEnv.postMessages(t, lightUserID, "sess-warm-l-new", "req-wl", msgBody)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, "key-pro-1", hitKeys[len(hitKeys)-1], "light user on 30%% Pro (<70%%) must keep warm affinity on pro-1")
	})

	t.Run("3_multitool_atomic_billing_wire_structured_log_ops_sink_and_zero_leak", func(t *testing.T) {
		require.NoError(t, logger.Init(logger.InitOptions{
			Level:       "info",
			Format:      "json",
			ServiceName: "sub2api",
			Environment: "test",
			Output:      logger.OutputOptions{ToStdout: false, ToFile: false},
		}))
		opsRepo := &tisT06OpsSystemLogRepo{flushedCh: make(chan struct{}, 8)}
		opsSink := service.NewOpsSystemLogSink(opsRepo)
		opsSink.Start()
		logger.SetSink(opsSink)
		t.Cleanup(func() {
			logger.SetSink(nil)
			opsSink.Stop()
		})

		hop := atomic.Int32{}
		hop1SSE := strings.Join([]string{
			`event: message_start`,
			`data: {"type":"message_start","message":{"id":"msg_hop1","model":"claude-sonnet-5-5","usage":{"input_tokens":60,"cache_read_input_tokens":1000,"cache_creation_input_tokens":150,"output_tokens":1}}}`,
			``,
			`event: content_block_start`,
			`data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_tis06","name":"Read","input":{"path":"a.go"}}}`,
			``,
			`: agw-billable-usage {"cache_creation_input_tokens":0,"cache_read_input_tokens":0,"input_tokens":0,"output_tokens":0}`,
			``,
			`event: message_delta`,
			`data: {"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":45}}`,
			``,
			`event: message_stop`,
			`data: {"type":"message_stop"}`,
			``,
		}, "\n")
		hop2SSE := strings.Join([]string{
			`event: message_start`,
			`data: {"type":"message_start","message":{"id":"msg_hop2","model":"claude-sonnet-5-5","usage":{"input_tokens":80,"cache_read_input_tokens":2200,"cache_creation_input_tokens":250,"output_tokens":1}}}`,
			``,
			`event: content_block_delta`,
			`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"final answer"}}`,
			``,
			`: agw-billable-usage {"cache_creation_input_tokens":400,"cache_read_input_tokens":3200,"duration_ms":14500,"first_token_ms":920,"input_tokens":180,"output_tokens":640}`,
			``,
			`event: message_delta`,
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":75}}`,
			``,
			`event: message_stop`,
			`data: {"type":"message_stop"}`,
			``,
		}, "\n")

		now := time.Now().UTC().Truncate(time.Second)
		env := newTIST06WireEnv(t, 984, func() time.Time { return now }, nil, func(*http.Request) (*http.Response, error) {
			if hop.Add(1) == 1 {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header: http.Header{
						"Content-Type":          {"text/event-stream"},
						"X-AGW-Segment-Outcome": {"accepted"},
						"X-AGW-Turn-Terminal":   {"false"},
						"X-AGW-Operation-Id":    {"op-hop-1"},
						"X-AGW-Internal-Secret": {"must-strip-hop1"},
					},
					Body: io.NopCloser(strings.NewReader(hop1SSE)),
				}, nil
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: http.Header{
					"Content-Type":          {"text/event-stream"},
					"X-AGW-Segment-Outcome": {"accepted"},
					"X-AGW-Turn-Terminal":   {"true"},
					"X-AGW-Operation-Id":    {"op-hop-2"},
					"X-AGW-Internal-Secret": {"must-strip-hop2"},
				},
				Body: io.NopCloser(strings.NewReader(hop2SSE)),
			}, nil
		})

		env.postSync(t, fmt.Sprintf(`{
			"schema_version": 1, "node_id": "node-bill", "ingress_base_url": "https://node-bill.internal.example", "target_group_id": 984,
			"cells": [{
				"cell_id": "cell-bill", "name": "bill-01", "api_key": "key-bill", "fresh_empty_volume": true,
				"concurrency": 2, "max_main_sessions": 2, "max_scopes": 12, "schedulable": true, "node_schedulable": true,
				"node_reason": "ready", "reason": "ready",
				"auth_mode": "login", "subscription_type": "max", "subscription_tier": "max_20x",
				"account_binding_generation": 1, "config_generation": 1, "revision": 1,
				"observed_at": %q, "subject_hash": %q, "identity_state": "ready",
				"upstream_health": {"state":"available","sticky_only":false,"updated_at":%q}
			}]
		}`, now.Format(time.RFC3339Nano), strings.Repeat("f", 64), now.Format(time.RFC3339Nano)))

		const fullSessionID = "sess-multitool-abcdef123456"
		hop1Body := `{"model":"claude-sonnet-5-5","stream":true,"max_tokens":512,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"SECRET_PROMPT_DO_NOT_LOG"}]}`
		w1 := env.postMessages(t, 6001, fullSessionID, "req-hop-1", hop1Body)
		require.Equal(t, http.StatusOK, w1.Code, w1.Body.String())
		for k := range w1.Header() {
			require.False(t, strings.HasPrefix(strings.ToLower(k), "x-agw-"), "hop1 leaked header %s", k)
		}
		require.NotContains(t, w1.Body.String(), ": agw-")

		hop2Body := `{"model":"claude-sonnet-5-5","stream":true,"max_tokens":512,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"SECRET_PROMPT_DO_NOT_LOG"},{"role":"assistant","content":[{"type":"tool_use","id":"toolu_tis06","name":"Read","input":{"path":"a.go"}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_tis06","content":"file contents"}]}]}`
		w2 := env.postMessages(t, 6001, fullSessionID, "req-hop-2", hop2Body)
		require.Equal(t, http.StatusOK, w2.Code, w2.Body.String())
		for k := range w2.Header() {
			require.False(t, strings.HasPrefix(strings.ToLower(k), "x-agw-"), "hop2 leaked header %s", k)
		}
		require.NotContains(t, w2.Body.String(), ": agw-")
		require.NotContains(t, w2.Body.String(), "first_token_ms")
		require.NotContains(t, w2.Body.String(), "duration_ms")

		// Verify Hop 1 recorded explicit zero UsageLog and Hop 2 recorded atomic settlement
		// with cumulative duration_ms + deferred Hop 1 first_token_ms.
		select {
		case ul1 := <-env.usageRepo.created:
			require.Equal(t, 0, ul1.InputTokens)
			require.Equal(t, 0, ul1.OutputTokens)
			require.Equal(t, 0, ul1.CacheReadTokens)
			require.Equal(t, 0, ul1.CacheCreationTokens)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for Hop 1 explicit-zero UsageLog")
		}
		select {
		case ul2 := <-env.usageRepo.created:
			require.Equal(t, 180, ul2.InputTokens)
			require.Equal(t, 640, ul2.OutputTokens)
			require.Equal(t, 3200, ul2.CacheReadTokens)
			require.Equal(t, 400, ul2.CacheCreationTokens)
			require.NotNil(t, ul2.DurationMs)
			require.Equal(t, 14500, *ul2.DurationMs)
			require.NotNil(t, ul2.FirstTokenMs)
			require.Equal(t, 920, *ul2.FirstTokenMs)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for atomic Hop 2 UsageLog")
		}

		// Flush OpsSystemLogSink deterministically via Stop() and verify toolgateway.billing rows indexed.
		logger.SetSink(nil)
		opsSink.Stop()

		rows := opsRepo.snapshot()
		var billingRows []*service.OpsInsertSystemLogInput
		for _, row := range rows {
			if row != nil && row.Component == "toolgateway.billing" {
				billingRows = append(billingRows, row)
			}
		}
		require.Len(t, billingRows, 2, "OpsSystemLogSink must index both hop1 (zero_billable) and hop2 (agw_billable) toolgateway.billing logs")
		var sawHop1, sawHop2 bool
		for _, row := range billingRows {
			require.NotContains(t, row.Message, fullSessionID)
			require.NotContains(t, row.Message, "SECRET_PROMPT_DO_NOT_LOG")
			require.NotContains(t, row.Message, "sk-secret-tis-t06-6001")
			if row.RequestID == "req-hop-1" {
				sawHop1 = true
				require.Contains(t, row.ExtraJSON, `"billing_source":"zero_billable"`)
			}
			if row.RequestID == "req-hop-2" {
				sawHop2 = true
				require.Contains(t, row.ExtraJSON, `"billing_source":"agw_billable"`)
				require.Contains(t, row.ExtraJSON, `"billed_duration_ms":14500`)
				require.Contains(t, row.ExtraJSON, `"first_token_ms":920`)
			}
		}
		require.True(t, sawHop1 && sawHop2, "expected indexed billing logs for both hop 1 and hop 2")
	})

	t.Run("4_bidirectional_rolling_upgrade_parity", func(t *testing.T) {
		now := time.Now().UTC().Truncate(time.Second)

		// Direction A: Old agent-cli (omitting subscription_tier, note, first_token_ms) -> New sub2api.
		oldSSE := strings.Join([]string{
			`event: message_start`,
			`data: {"type":"message_start","message":{"id":"msg_old","model":"claude-sonnet-5-5","usage":{"input_tokens":20,"output_tokens":1}}}`,
			``,
			`event: content_block_delta`,
			`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"legacy"}}`,
			``,
			`: agw-billable-usage {"input_tokens":30,"output_tokens":40,"duration_ms":5100}`,
			``,
			`event: message_delta`,
			`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":40}}`,
			``,
			`event: message_stop`,
			`data: {"type":"message_stop"}`,
			``,
		}, "\n")
		env := newTIST06WireEnv(t, 985, func() time.Time { return now }, nil, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header: http.Header{
					"Content-Type":          {"text/event-stream"},
					"X-AGW-Segment-Outcome": {"accepted"},
					"X-AGW-Turn-Terminal":   {"true"},
				},
				Body: io.NopCloser(strings.NewReader(oldSSE)),
			}, nil
		})

		oldSync := fmt.Sprintf(`{
			"schema_version": 1, "node_id": "node-legacy", "ingress_base_url": "https://node-legacy.internal.example", "target_group_id": 985,
			"cells": [
				{
					"cell_id": "legacy-max-4", "name": "legacy-max-4", "api_key": "key-l4", "fresh_empty_volume": true,
					"concurrency": 4, "max_main_sessions": 4, "schedulable": true, "node_schedulable": true,
					"node_reason": "ready", "reason": "ready",
					"auth_mode": "login", "subscription_type": "max",
					"account_binding_generation": 1, "config_generation": 1, "revision": 1,
					"observed_at": %q, "subject_hash": %q, "identity_state": "ready",
					"upstream_health": {"state":"available","sticky_only":false,"updated_at":%q}
				},
				{
					"cell_id": "legacy-max-2", "name": "legacy-max-2", "api_key": "key-l2", "fresh_empty_volume": true,
					"concurrency": 2, "max_main_sessions": 2, "schedulable": true, "node_schedulable": true,
					"node_reason": "ready", "reason": "ready",
					"auth_mode": "login", "subscription_type": "max",
					"account_binding_generation": 1, "config_generation": 1, "revision": 2,
					"observed_at": %q, "subject_hash": %q, "identity_state": "ready",
					"upstream_health": {"state":"available","sticky_only":false,"updated_at":%q}
				}
			]
		}`,
			now.Format(time.RFC3339Nano), strings.Repeat("7", 64), now.Format(time.RFC3339Nano),
			now.Format(time.RFC3339Nano), strings.Repeat("8", 64), now.Format(time.RFC3339Nano),
		)
		ids := env.postSync(t, oldSync)
		acc4, err := env.ledger.GetAccount(context.Background(), ids["legacy-max-4"])
		require.NoError(t, err)
		acc2, err := env.ledger.GetAccount(context.Background(), ids["legacy-max-2"])
		require.NoError(t, err)
		require.Equal(t, cellgateway.SubscriptionTierMax20x, cellgateway.ResolveCellSubscriptionTier(acc4.Extra, acc4.Concurrency), "OQ-4 fallback: max with max_main_sessions>=4 -> max_20x")
		require.Equal(t, cellgateway.SubscriptionTierMax5x, cellgateway.ResolveCellSubscriptionTier(acc2.Extra, acc2.Concurrency), "OQ-4 fallback: max with max_main_sessions<4 -> max_5x")

		w := env.postMessages(t, 7001, "sess-legacy-wire", "req-legacy", `{"model":"claude-sonnet-5-5","stream":true,"max_tokens":64,"messages":[{"role":"user","content":"hi"}]}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		select {
		case ul := <-env.usageRepo.created:
			require.Equal(t, 30, ul.InputTokens)
			require.Equal(t, 40, ul.OutputTokens)
			require.NotNil(t, ul.DurationMs)
			require.Equal(t, 5100, *ul.DurationMs)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for legacy UsageLog")
		}

		// Direction B: New agent-cli payload (with subscription_tier, note, first_token_ms) -> Legacy decoder ignoring unknown fields.
		newSyncJSON := `{"schema_version":1,"node_id":"node-new","ingress_base_url":"https://n.example","target_group_id":985,"cells":[{"cell_id":"cell-01","name":"new-cell","concurrency":3,"auth_mode":"login","subscription_type":"max","subscription_tier":"max_20x","note":"us-east-20x"}]}`
		var legacyBundle struct {
			SchemaVersion int    `json:"schema_version"`
			NodeID        string `json:"node_id"`
			Cells         []struct {
				CellID           string `json:"cell_id"`
				Name             string `json:"name"`
				Concurrency      int    `json:"concurrency"`
				AuthMode         string `json:"auth_mode"`
				SubscriptionType string `json:"subscription_type"`
			} `json:"cells"`
		}
		require.NoError(t, json.Unmarshal([]byte(newSyncJSON), &legacyBundle))
		require.Equal(t, "node-new", legacyBundle.NodeID)
		require.Len(t, legacyBundle.Cells, 1)
		require.Equal(t, "cell-01", legacyBundle.Cells[0].CellID)
		require.Equal(t, "max", legacyBundle.Cells[0].SubscriptionType)

		newBillableJSON := `{"input_tokens":180,"output_tokens":640,"cache_read_input_tokens":3200,"cache_creation_input_tokens":400,"duration_ms":14500,"first_token_ms":920}`
		var legacyBillable struct {
			InputTokens              int64 `json:"input_tokens"`
			OutputTokens             int64 `json:"output_tokens"`
			CacheReadInputTokens     int64 `json:"cache_read_input_tokens"`
			CacheCreationInputTokens int64 `json:"cache_creation_input_tokens"`
			DurationMs               int64 `json:"duration_ms"`
		}
		require.NoError(t, json.Unmarshal([]byte(newBillableJSON), &legacyBillable))
		require.Equal(t, int64(180), legacyBillable.InputTokens)
		require.Equal(t, int64(640), legacyBillable.OutputTokens)
		require.Equal(t, int64(14500), legacyBillable.DurationMs)
	})
}
