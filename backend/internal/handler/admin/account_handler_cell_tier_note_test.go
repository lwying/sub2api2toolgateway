package admin

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/pagination"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type cellTierNoteTestAccountRepo struct {
	service.AdminAccountRepository
	accounts map[int64]*service.Account
}

func (r *cellTierNoteTestAccountRepo) GetByID(_ context.Context, id int64) (*service.Account, error) {
	acc, ok := r.accounts[id]
	if !ok {
		return nil, service.ErrAccountNotFound
	}
	return cloneServiceAccount(acc), nil
}

func (r *cellTierNoteTestAccountRepo) Update(_ context.Context, acc *service.Account) error {
	r.accounts[acc.ID] = cloneServiceAccount(acc)
	return nil
}

func (r *cellTierNoteTestAccountRepo) UpdateWithAccountBillingSettings(ctx context.Context, acc *service.Account, _ service.AccountBillingSettingsUpdate) error {
	return r.Update(ctx, acc)
}

func (r *cellTierNoteTestAccountRepo) ListWithFilters(_ context.Context, params pagination.PaginationParams, _, _, _, _ string, _ int64, _ string) ([]service.Account, *pagination.PaginationResult, error) {
	out := make([]service.Account, 0, len(r.accounts))
	for _, acc := range r.accounts {
		out = append(out, *cloneServiceAccount(acc))
	}
	return out, &pagination.PaginationResult{
		Total:    int64(len(out)),
		Page:     params.Page,
		PageSize: params.PageSize,
		Pages:    1,
	}, nil
}

func (r *cellTierNoteTestAccountRepo) ListShadowsByParent(_ context.Context, _ int64) ([]*service.Account, error) {
	return nil, nil
}

func (r *cellTierNoteTestAccountRepo) ListByPlatform(_ context.Context, platform string) ([]service.Account, error) {
	out := make([]service.Account, 0, len(r.accounts))
	for _, acc := range r.accounts {
		if acc != nil && acc.Platform == platform && acc.Status == service.StatusActive {
			out = append(out, *cloneServiceAccount(acc))
		}
	}
	return out, nil
}

func cloneServiceAccount(acc *service.Account) *service.Account {
	if acc == nil {
		return nil
	}
	cp := *acc
	if acc.Notes != nil {
		n := *acc.Notes
		cp.Notes = &n
	}
	if acc.Extra != nil {
		cp.Extra = maps.Clone(acc.Extra)
	}
	if acc.Credentials != nil {
		cp.Credentials = maps.Clone(acc.Credentials)
	}
	if acc.GroupIDs != nil {
		cp.GroupIDs = append([]int64(nil), acc.GroupIDs...)
	}
	return &cp
}

func setupCellTierNoteHTTPSeam(t *testing.T) (*gin.Engine, *cellgateway.MemCellLedgerAdapter, *cellTierNoteTestAccountRepo) {
	t.Helper()
	gin.SetMode(gin.TestMode)

	cfg := &config.Config{
		Totp: config.TotpConfig{
			EncryptionKey:           strings.Repeat("42", 32),
			EncryptionKeyConfigured: true,
		},
	}
	group := &service.Group{
		ID:       7,
		Hydrated: true,
		Name:     "tg-group",
		Platform: service.PlatformAnthropic,
		Status:   service.StatusActive,
	}
	ledger := cellgateway.NewMemCellLedgerAdapter()
	ledger.PutGroup(cellgateway.MemGroup{
		ID:       group.ID,
		Name:     group.Name,
		Platform: group.Platform,
	})
	cg := cellgateway.New(cfg, ledger, nil)

	accRepo := &cellTierNoteTestAccountRepo{accounts: make(map[int64]*service.Account)}
	adminSvc := service.NewAdminService(
		cfg, nil, &telemetrySyncGroupRepo{group: group}, accRepo, nil, nil, nil, nil,
		nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
	)
	setter, ok := adminSvc.(interface{ SetCellGateway(cellgateway.Turnstile) })
	require.True(t, ok)
	setter.SetCellGateway(cg)

	h := NewAccountHandler(adminSvc, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	router := gin.New()
	router.POST("/api/v1/admin/tool-gateway/cells/sync", h.SyncToolGatewayCells)
	router.PUT("/api/v1/admin/accounts/:id", h.Update)
	router.GET("/api/v1/admin/accounts", h.List)
	return router, ledger, accRepo
}

func TestCellTierNoteSyncAndAdminOverrideRoundTrip(t *testing.T) {
	router, ledger, accRepo := setupCellTierNoteHTTPSeam(t)

	// 1. Node Admin syncs subscription_tier=max_20x & note="BatchA\nLine2"
	syncBody := `{
		"schema_version": 1,
		"node_id": "us-node-01",
		"ingress_base_url": "https://ingress.example.test",
		"target_group_id": 7,
		"cells": [{
			"cell_id": "cell-01",
			"name": "us-node-01/us-login-01",
			"api_key": "agw_cell_test_key_0123456789",
			"concurrency": 4,
			"max_scopes": 16,
			"max_main_sessions": 4,
			"account_binding_generation": 1,
			"revision": 1,
			"auth_mode": "login",
			"subscription_type": "max",
			"subscription_tier": "max_20x",
			"note": "  BatchA\r\nLine2\u0000  ",
			"schedulable": true,
			"node_schedulable": true,
			"node_reason": "ready"
		}]
	}`
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/tool-gateway/cells/sync", strings.NewReader(syncBody))
	req.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	var syncResp struct {
		Data service.ToolGatewaySyncResult `json:"data"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &syncResp))
	require.Len(t, syncResp.Data.Items, 1)
	accID := syncResp.Data.Items[0].AccountID
	require.Positive(t, accID)

	synced, err := ledger.GetAccount(context.Background(), accID)
	require.NoError(t, err)
	require.Equal(t, "max_20x", synced.Extra["subscription_tier"])
	require.Equal(t, "BatchA Line2", synced.Extra["cell_note"])

	// Mirror synced Cell into adminSvc AccountRepository for PUT /accounts/:id & GET /accounts?lite=1.
	initialNote := "BatchA Line2"
	now := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	accRepo.accounts[accID] = &service.Account{
		ID:          accID,
		Name:        synced.Name,
		Notes:       &initialNote,
		Platform:    service.PlatformAnthropic,
		Type:        service.AccountTypeAPIKey,
		Status:      service.StatusActive,
		Schedulable: true,
		Concurrency: synced.Concurrency,
		Credentials: maps.Clone(synced.Credentials),
		Extra:       maps.Clone(synced.Extra),
		GroupIDs:    []int64{7},
		CreatedAt:   now,
		UpdatedAt:   now,
	}

	accountURL := fmt.Sprintf("/api/v1/admin/accounts/%d", accID)

	// 2. Invalid admin_subscription_tier MUST return HTTP 400 INVALID_CELL_SUBSCRIPTION_TIER.
	badPayload, _ := json.Marshal(map[string]any{
		"name": "renamed-cell-01",
		"extra": map[string]any{
			"tool_gateway_mode":       true,
			"cell_id":                 "cell-01",
			"admin_subscription_tier": "ultra_99x",
		},
	})
	recBad := httptest.NewRecorder()
	reqBad := httptest.NewRequest(http.MethodPut, accountURL, bytes.NewReader(badPayload))
	reqBad.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(recBad, reqBad)
	require.Equal(t, http.StatusBadRequest, recBad.Code, recBad.Body.String())
	require.Contains(t, recBad.Body.String(), "INVALID_CELL_SUBSCRIPTION_TIER")

	// 3. Valid admin edit: rename + set admin_subscription_tier=max_5x (omitting managed keys subscription_tier & cell_note).
	editPayload, _ := json.Marshal(map[string]any{
		"name": "renamed-cell-01",
		"extra": map[string]any{
			"tool_gateway_mode":       true,
			"cell_id":                 "cell-01",
			"admin_subscription_tier": "max_5x",
		},
	})
	recEdit := httptest.NewRecorder()
	reqEdit := httptest.NewRequest(http.MethodPut, accountURL, bytes.NewReader(editPayload))
	reqEdit.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(recEdit, reqEdit)
	require.Equal(t, http.StatusOK, recEdit.Code, recEdit.Body.String())

	var editResp struct {
		Data map[string]any `json:"data"`
	}
	require.NoError(t, json.Unmarshal(recEdit.Body.Bytes(), &editResp))
	require.Equal(t, "renamed-cell-01", editResp.Data["name"])
	require.Equal(t, "max_20x", editResp.Data["subscription_tier"], "node-synced subscription_tier must not be wiped on admin edit")
	require.Equal(t, "BatchA Line2", editResp.Data["cell_note"], "node-synced cell_note must not be wiped on admin edit")
	require.Equal(t, "max_5x", editResp.Data["admin_subscription_tier"])
	require.Equal(t, "max_5x", editResp.Data["effective_subscription_tier"])
	extraMap, _ := editResp.Data["extra"].(map[string]any)
	require.Equal(t, "max_5x", extraMap["admin_subscription_tier"], "admin_subscription_tier must remain intact in extra for edit forms")

	// 4. GET /api/v1/admin/accounts?lite=1 delivers all four projection fields directly.
	recLite := httptest.NewRecorder()
	reqLite := httptest.NewRequest(http.MethodGet, "/api/v1/admin/accounts?page=1&page_size=20&lite=1", nil)
	router.ServeHTTP(recLite, reqLite)
	require.Equal(t, http.StatusOK, recLite.Code, recLite.Body.String())

	var liteResp struct {
		Data struct {
			Items []map[string]any `json:"items"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(recLite.Body.Bytes(), &liteResp))
	require.Len(t, liteResp.Data.Items, 1)
	item := liteResp.Data.Items[0]
	require.Equal(t, "max_20x", item["subscription_tier"])
	require.Equal(t, "max_5x", item["admin_subscription_tier"])
	require.Equal(t, "max_5x", item["effective_subscription_tier"])
	require.Equal(t, "BatchA Line2", item["cell_note"])

	// 5. Admin clears admin_subscription_tier="" -> effective_subscription_tier reverts to max_20x.
	clearPayload, _ := json.Marshal(map[string]any{
		"name": "renamed-cell-01",
		"extra": map[string]any{
			"tool_gateway_mode":       true,
			"cell_id":                 "cell-01",
			"admin_subscription_tier": "",
		},
	})
	recClear := httptest.NewRecorder()
	reqClear := httptest.NewRequest(http.MethodPut, accountURL, bytes.NewReader(clearPayload))
	reqClear.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(recClear, reqClear)
	require.Equal(t, http.StatusOK, recClear.Code, recClear.Body.String())

	var clearResp struct {
		Data map[string]any `json:"data"`
	}
	require.NoError(t, json.Unmarshal(recClear.Body.Bytes(), &clearResp))
	require.Empty(t, clearResp.Data["admin_subscription_tier"])
	require.Equal(t, "max_20x", clearResp.Data["subscription_tier"])
	require.Equal(t, "max_20x", clearResp.Data["effective_subscription_tier"])
	require.Equal(t, "BatchA Line2", clearResp.Data["cell_note"])
}

func TestCellTierNoteSyncTriStateAndBindingGenerationReset(t *testing.T) {
	router, ledger, _ := setupCellTierNoteHTTPSeam(t)

	postSync := func(body string) service.ToolGatewaySyncResult {
		t.Helper()
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/tool-gateway/cells/sync", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		router.ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var resp struct {
			Data service.ToolGatewaySyncResult `json:"data"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
		return resp.Data
	}

	// Initial sync with tier + note
	r1 := postSync(`{
		"schema_version": 1,
		"node_id": "us-node-01",
		"ingress_base_url": "https://ingress.example.test",
		"target_group_id": 7,
		"cells": [{
			"cell_id": "cell-02",
			"name": "us-node-01/cell-02",
			"api_key": "agw_cell_test_key_2222222222",
			"account_binding_generation": 1,
			"revision": 1,
			"auth_mode": "login",
			"subscription_type": "max",
			"subscription_tier": "max_20x",
			"note": "Initial Note"
		}]
	}`)
	accID := r1.Items[0].AccountID

	// SnapshotOnly sync omitting note (nil) and carrying invalid subscription_tier -> preserves note & valid tier
	postSync(`{
		"schema_version": 1,
		"node_id": "us-node-01",
		"ingress_base_url": "https://ingress.example.test",
		"target_group_id": 7,
		"snapshot_only": true,
		"cells": [{
			"cell_id": "cell-02",
			"account_binding_generation": 1,
			"revision": 2,
			"subscription_tier": "bogus_tier"
		}]
	}`)
	acc, err := ledger.GetAccount(context.Background(), accID)
	require.NoError(t, err)
	require.Equal(t, "Initial Note", acc.Extra["cell_note"], "omitted note (nil) must preserve cell_note")
	require.Equal(t, "max_20x", acc.Extra["subscription_tier"], "invalid subscription_tier must be ignored")

	// Newer quota_snapshot with observed_at=10:05 sets timestamp; older out-of-order quota_snapshot (10:00) with subscription_tier=pro must NOT overwrite max_20x.
	postSync(`{
		"schema_version": 1,
		"node_id": "us-node-01",
		"ingress_base_url": "https://ingress.example.test",
		"target_group_id": 7,
		"snapshot_only": true,
		"cells": [{
			"cell_id": "cell-02",
			"account_binding_generation": 1,
			"revision": 3,
			"quota_snapshot": {"subscription_type": "max", "subscription_tier": "max_20x", "observed_at": "2026-12-30T10:05:00Z"}
		}]
	}`)
	postSync(`{
		"schema_version": 1,
		"node_id": "us-node-01",
		"ingress_base_url": "https://ingress.example.test",
		"target_group_id": 7,
		"snapshot_only": true,
		"cells": [{
			"cell_id": "cell-02",
			"account_binding_generation": 1,
			"revision": 4,
			"quota_snapshot": {"subscription_type": "pro", "subscription_tier": "pro", "observed_at": "2026-12-30T10:00:00Z"}
		}]
	}`)
	acc, err = ledger.GetAccount(context.Background(), accID)
	require.NoError(t, err)
	require.Equal(t, "max_20x", acc.Extra["subscription_tier"], "older out-of-order quota_snapshot must not downgrade subscription_tier")

	// Binding generation advances (1 -> 2) without subscription_tier, and explicit note="" -> clears stale tier & deletes cell_note
	postSync(`{
		"schema_version": 1,
		"node_id": "us-node-01",
		"ingress_base_url": "https://ingress.example.test",
		"target_group_id": 7,
		"snapshot_only": true,
		"cells": [{
			"cell_id": "cell-02",
			"account_binding_generation": 2,
			"revision": 5,
			"subscription_type": "pro",
			"note": ""
		}]
	}`)
	acc, err = ledger.GetAccount(context.Background(), accID)
	require.NoError(t, err)
	_, hasTier := acc.Extra["subscription_tier"]
	require.False(t, hasTier, "advancing account_binding_generation without new tier must clear stale subscription_tier")
	_, hasNote := acc.Extra["cell_note"]
	require.False(t, hasNote, "explicit empty note must delete cell_note")
}
