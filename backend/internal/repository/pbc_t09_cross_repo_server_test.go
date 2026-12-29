//go:build integration && pbc_t09_e2e

package repository

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	adminhandler "github.com/Wei-Shaw/sub2api/internal/handler/admin"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestPBCT09E2EServer(t *testing.T) {
	readyFile := os.Getenv("E2E_READY_FILE")
	if readyFile == "" {
		t.Skip("E2E_READY_FILE not set")
	}
	gin.SetMode(gin.TestMode)
	ctx := context.Background()
	cleanup := &toolGatewayFixtureCleanup{}
	registerToolGatewayCleanup(t, cleanup)

	group := mustCreateGroup(t, integrationEntClient, &service.Group{Name: "e2e-" + uuid.NewString(), Platform: service.PlatformAnthropic, RateMultiplier: 1.0})
	cleanup.groupIDs = append(cleanup.groupIDs, group.ID)
	user := mustCreateUser(t, integrationEntClient, &service.User{Balance: 100.0})
	cleanup.userIDs = append(cleanup.userIDs, user.ID)
	key := mustCreateApiKey(t, integrationEntClient, &service.APIKey{UserID: user.ID, GroupID: &group.ID, Key: uuid.NewString(), Name: "e2e-key"})
	cleanup.apiKeyIDs = append(cleanup.apiKeyIDs, key.ID)

	cfg := &config.Config{Totp: config.TotpConfig{EncryptionKeyConfigured: true, EncryptionKey: strings.Repeat("78", 32)}}
	adminAccounts := NewAdminAccountRepository(integrationEntClient, integrationDB, nil)
	adminGroups := NewAdminGroupRepository(integrationEntClient, integrationDB)
	usageLogs := NewUsageLogRepository(integrationEntClient, integrationDB)
	usageBilling := NewUsageBillingRepository(integrationEntClient, integrationDB)
	pricing := service.NewPricingService(cfg, nil)
	require.NoError(t, pricing.Initialize())
	billing := service.NewBillingService(cfg, pricing)
	resolver := service.NewModelPricingResolver(nil, billing)

	// Verify claude-opus-5-6 Fast 2x (priority) cost directly on embedded PricingService + BillingService.
	fastCost, err := billing.CalculateCostUnified(service.CostInput{
		Ctx: ctx, Model: "claude-opus-5-6", ServiceTier: "priority",
		Tokens:   service.UsageTokens{InputTokens: 500, OutputTokens: 2000, CacheReadTokens: 10000, CacheCreation5mTokens: 1000},
		Resolver: resolver,
	})
	require.NoError(t, err)
	require.InDelta(t, 0.098, fastCost.TotalCost, 1e-9, "claude-opus-5-6 Fast 2x rate mismatch")

	ledger := NewCellLedgerAdapter(integrationEntClient, integrationDB, integrationRedis, nil)
	cellGw := service.ProvideCellGateway(cfg, ledger, nil)
	svc := service.ProvideAdminService(
		cfg, nil, adminGroups, adminAccounts, nil, nil, nil, nil, nil, nil, nil, nil, nil,
		integrationEntClient, nil, nil, nil, nil, nil, nil, nil, nil, nil, billing, resolver, nil, nil,
		cellGw, usageBilling, usageLogs,
	)
	h := adminhandler.NewAccountHandler(svc, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)

	var legacyMode atomic.Bool
	var ingressCalls95 atomic.Int64
	var e2eAccountID int64
	done := make(chan struct{})
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/admin/tool-gateway/cells/sync", func(w http.ResponseWriter, r *http.Request) {
		var body []byte
		buf := new(bytes.Buffer)
		_, _ = buf.ReadFrom(r.Body)
		body = buf.Bytes()
		if legacyMode.Load() {
			var in struct {
				NodeID string `json:"node_id"`
				Cells  []struct {
					CellID      string `json:"cell_id"`
					Schedulable *bool  `json:"schedulable"`
				} `json:"cells"`
			}
			_ = json.Unmarshal(body, &in)
			items := make([]map[string]any, 0, len(in.Cells))
			for _, cell := range in.Cells {
				sched := true
				if cell.Schedulable != nil {
					sched = *cell.Schedulable
				}
				items = append(items, map[string]any{"cell_id": cell.CellID, "action": "updated", "schedulable": sched})
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"node_id": in.NodeID, "updated": len(items), "items": items}})
			return
		}
		r.Body = http.MaxBytesReader(w, ioNopCloserBytes(body), 16<<20)
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = r
		h.SyncToolGatewayCells(c)
		for k, vv := range rec.Header() {
			for _, v := range vv {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(rec.Code)
		_, _ = w.Write(rec.Body.Bytes())
	})
	mux.HandleFunc("/__e2e/legacy-mode", func(w http.ResponseWriter, r *http.Request) {
		legacyMode.Store(r.URL.Query().Get("on") == "1")
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/__e2e/set-quota-95", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		now := time.Now().UTC()
		resetAt := now.Add(time.Hour)
		if _, sErr := integrationDB.ExecContext(r.Context(), `INSERT INTO settings(key, value, updated_at)
			VALUES ($1, $2, now())
			ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()`,
			cellgateway.SettingKeyAccountSchedulingThresholds, `{"anthropic":95}`); sErr != nil {
			http.Error(w, sErr.Error(), http.StatusInternalServerError)
			return
		}
		extraPatch, _ := json.Marshal(map[string]any{
			"quota_snapshot": map[string]any{
				"windows": []any{
					map[string]any{
						"kind":        "five_hour",
						"utilization": 95.0,
						"freshness":   "fresh",
						"observed_at": now.Format(time.RFC3339Nano),
						"resets_at":   resetAt.Format(time.RFC3339Nano),
					},
				},
			},
		})
		credPatch, _ := json.Marshal(map[string]any{"account_scheduling_threshold": 95})
		if _, uErr := integrationDB.ExecContext(r.Context(),
			`UPDATE accounts SET extra = COALESCE(extra, '{}'::jsonb) || $1::jsonb, credentials = COALESCE(credentials, '{}'::jsonb) || $2::jsonb WHERE id = $3`,
			string(extraPatch), string(credPatch), e2eAccountID); uErr != nil {
			http.Error(w, uErr.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/v1/messages", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(r.Body)
		gid := group.ID
		handled, _, segErr := cellGw.HandleSegment(r.Context(), cellgateway.SegmentRequest{
			GroupID:            &gid,
			UserID:             user.ID,
			Path:               "/v1/messages",
			Model:              "claude-sonnet-5",
			Stream:             false,
			Header:             r.Header.Clone(),
			Body:               buf.Bytes(),
			Response:           w,
			MaxAccountSwitches: 3,
			Hooks: cellgateway.SegmentHooks{
				DoIngress: func(context.Context, *cellgateway.CellAccount, *http.Request) (*http.Response, error) {
					ingressCalls95.Add(1)
					return nil, errors.New("95% hard cap penetrated")
				},
			},
		})
		if !handled && segErr == nil {
			http.Error(w, "not handled by cell gateway", http.StatusInternalServerError)
		} else if segErr != nil {
			http.Error(w, segErr.Error(), http.StatusBadGateway)
		}
	})
	mux.HandleFunc("/__e2e/state", func(w http.ResponseWriter, r *http.Request) {
		var bal float64
		if qErr := integrationDB.QueryRowContext(r.Context(), `SELECT balance FROM users WHERE id = $1`, user.ID).Scan(&bal); qErr != nil {
			http.Error(w, qErr.Error(), 500)
			return
		}
		var count int
		if qErr := integrationDB.QueryRowContext(r.Context(), `SELECT COUNT(*) FROM usage_logs WHERE user_id = $1 AND output_tokens > 0`, user.ID).Scan(&count); qErr != nil {
			http.Error(w, qErr.Error(), 500)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"balance":          bal,
			"settled_logs":     count,
			"opus_fast_2x_cost": fastCost.TotalCost,
			"ingress_calls_95": ingressCalls95.Load(),
		})
	})
	mux.HandleFunc("/__e2e/shutdown", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		select {
		case <-done:
		default:
			close(done)
		}
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()

	// Seed cell-01 and two bound sessions (with 0-token first hops).
	nodeID := "e2e-node-01"
	regBody, _ := json.Marshal(map[string]any{
		"schema_version": 1, "node_id": nodeID, "ingress_base_url": "https://e2e.example:8443", "target_group_id": group.ID,
		"cells": []map[string]any{{"cell_id": "cell-01", "api_key": "e2e-secret", "concurrency": 1, "schedulable": true}},
	})
	resp, err := http.Post(srv.URL+"/api/v1/admin/tool-gateway/cells/sync", "application/json", bytes.NewReader(regBody))
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var regReply struct {
		Code int
		Data service.ToolGatewaySyncResult
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&regReply))
	require.Zero(t, regReply.Code)
	accountID := regReply.Data.Items[0].AccountID
	e2eAccountID = accountID
	cleanup.accountIDs = append(cleanup.accountIDs, accountID)
	_, err = ledger.AdmitCell(ctx, accountID)
	require.NoError(t, err)
	loadedAcc, err := ledger.GetAccount(ctx, accountID)
	require.NoError(t, err)
	targetDigest := loadedAcc.TargetDigest()

	now := time.Now().UTC()
	seedSession := func(sid string, withToolWait bool) {
		sum := sha256.Sum256([]byte(sid))
		_, e := integrationDB.ExecContext(ctx, `INSERT INTO tool_gateway_session_owners (session_digest, user_id) VALUES ($1, $2)`, sum[:], user.ID)
		require.NoError(t, e)
		t.Cleanup(func() { _, _ = integrationDB.ExecContext(context.Background(), `DELETE FROM tool_gateway_session_owners WHERE session_digest = $1`, sum[:]) })
		_, e = integrationDB.ExecContext(ctx, `INSERT INTO tool_gateway_session_bindings (group_id, session_id, user_id, account_id, target_digest, expires_at, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $7)`,
			group.ID, sid, user.ID, accountID, targetDigest[:], now.Add(time.Hour), now.Add(-2*time.Minute))
		require.NoError(t, e)
		t.Cleanup(func() {
			_, _ = integrationDB.ExecContext(context.Background(), `DELETE FROM tool_gateway_run_holds WHERE group_id = $1 AND session_id = $2`, group.ID, sid)
			_, _ = integrationDB.ExecContext(context.Background(), `DELETE FROM tool_gateway_session_bindings WHERE group_id = $1 AND session_id = $2`, group.ID, sid)
			_ = integrationRedis.Del(context.Background(), fmt.Sprintf("tg_pin:%d:%s", group.ID, sid)).Err()
		})
		if withToolWait {
			require.NoError(t, ledger.SelectAndLease(ctx, cellgateway.LeaseRequest{
				Post:  cellgateway.CellPost{Key: cellgateway.SessionKey{Group: group.ID, User: user.ID, ID: sid}, Account: accountID, Target: targetDigest, Model: "claude-sonnet-5"},
				Bound: true,
			}, func(c context.Context, seg *cellgateway.ProvisionalSegment) (cellgateway.LeaseDisposition, error) {
				accSeg, aErr := seg.MarkDispatched().Accept(c)
				require.NoError(t, aErr)
				return accSeg.CompleteToolWait(c)
			}))
		}
		_, e = usageLogs.Create(ctx, &service.UsageLog{
			UserID: user.ID, APIKeyID: key.ID, AccountID: accountID, GroupID: &group.ID,
			RequestID: "e2e-zero-" + uuid.NewString()[:8], Model: "claude-sonnet-5",
			SessionID: &sid, BillingType: service.BillingTypeBalance, RequestType: service.RequestTypeSync,
			CreatedAt: now.Add(-1 * time.Minute),
		})
		require.NoError(t, e)
	}
	sess1 := "e2e-sess-sonnet-" + uuid.NewString()[:8]
	sess2 := "e2e-sess-opus-" + uuid.NewString()[:8]
	seedSession(sess1, true)
	seedSession(sess2, false)

	meta, _ := json.Marshal(map[string]any{
		"url": srv.URL, "node_id": nodeID, "group_id": group.ID, "user_id": user.ID,
		"account_id": accountID, "session_1": sess1, "session_2": sess2,
		"opus_fast_2x_cost": fastCost.TotalCost,
	})
	require.NoError(t, os.WriteFile(readyFile, meta, 0o600))
	select {
	case <-done:
	case <-time.After(3 * time.Minute):
		t.Fatal("E2E server timed out waiting for shutdown")
	}
}

func ioNopCloserBytes(b []byte) *bytesReadCloser { return &bytesReadCloser{Reader: bytes.NewReader(b)} }

type bytesReadCloser struct{ *bytes.Reader }

func (*bytesReadCloser) Close() error { return nil }
