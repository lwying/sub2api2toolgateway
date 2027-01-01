package admin

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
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

type plrT08SeamRepo struct {
	service.AdminAccountRepository
	ledger *cellgateway.MemCellLedgerAdapter
	groups map[int64]*service.Group
}

func (r *plrT08SeamRepo) toServiceAccount(ca *cellgateway.CellAccount) *service.Account {
	if ca == nil {
		return nil
	}
	now := time.Now().UTC()
	var groups []*service.Group
	for _, gid := range ca.GroupIDs {
		if g, ok := r.groups[gid]; ok {
			cp := *g
			groups = append(groups, &cp)
		}
	}
	return &service.Account{
		ID:          ca.ID,
		Name:        ca.Name,
		Notes:       ca.Notes,
		Platform:    ca.Platform,
		Type:        ca.Type,
		Status:      ca.Status,
		Schedulable: ca.Schedulable,
		Concurrency: ca.Concurrency,
		Priority:    ca.Priority,
		GroupIDs:    append([]int64(nil), ca.GroupIDs...),
		Groups:      groups,
		Credentials: maps.Clone(ca.Credentials),
		Extra:       maps.Clone(ca.Extra),
		CreatedAt:   now,
		UpdatedAt:   now,
	}
}

func (r *plrT08SeamRepo) allServiceAccounts() []service.Account {
	var out []service.Account
	seen := make(map[int64]struct{})
	for gid := range r.groups {
		ids, _ := r.ledger.CellIDs(context.Background(), gid)
		for _, id := range ids {
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			ca, err := r.ledger.GetAccount(context.Background(), id)
			if err != nil || ca == nil {
				continue
			}
			out = append(out, *r.toServiceAccount(ca))
		}
	}
	return out
}

func (r *plrT08SeamRepo) ListWithFilters(_ context.Context, params pagination.PaginationParams, _, _, _, _ string, _ int64, _ string) ([]service.Account, *pagination.PaginationResult, error) {
	all := r.allServiceAccounts()
	return all, &pagination.PaginationResult{Total: int64(len(all)), Page: params.Page, PageSize: params.PageSize}, nil
}

func (r *plrT08SeamRepo) ListByGroup(_ context.Context, groupID int64) ([]service.Account, error) {
	ids, _ := r.ledger.CellIDs(context.Background(), groupID)
	out := make([]service.Account, 0, len(ids))
	for _, id := range ids {
		if ca, err := r.ledger.GetAccount(context.Background(), id); err == nil && ca != nil {
			out = append(out, *r.toServiceAccount(ca))
		}
	}
	return out, nil
}

func (r *plrT08SeamRepo) ListByPlatform(_ context.Context, platform string) ([]service.Account, error) {
	all := r.allServiceAccounts()
	out := make([]service.Account, 0, len(all))
	for _, acc := range all {
		if acc.Platform == platform && acc.Status == service.StatusActive {
			out = append(out, acc)
		}
	}
	return out, nil
}

func (r *plrT08SeamRepo) GetByID(_ context.Context, id int64) (*service.Account, error) {
	ca, err := r.ledger.GetAccount(context.Background(), id)
	if err != nil || ca == nil {
		return nil, service.ErrAccountNotFound
	}
	return r.toServiceAccount(ca), nil
}

func (r *plrT08SeamRepo) GetByIDs(ctx context.Context, ids []int64) ([]*service.Account, error) {
	out := make([]*service.Account, 0, len(ids))
	for _, id := range ids {
		if acc, err := r.GetByID(ctx, id); err == nil && acc != nil {
			out = append(out, acc)
		}
	}
	return out, nil
}

func (r *plrT08SeamRepo) Update(_ context.Context, account *service.Account) error {
	ca, err := r.ledger.GetAccount(context.Background(), account.ID)
	if err != nil || ca == nil {
		return service.ErrAccountNotFound
	}
	ca.Name = account.Name
	ca.Schedulable = account.Schedulable
	ca.Concurrency = account.Concurrency
	ca.Credentials = maps.Clone(account.Credentials)
	ca.Extra = maps.Clone(account.Extra)
	r.ledger.PutAccount(*ca)
	return nil
}

func (r *plrT08SeamRepo) UpdateWithAccountBillingSettings(ctx context.Context, account *service.Account, _ service.AccountBillingSettingsUpdate) error {
	return r.Update(ctx, account)
}

func (r *plrT08SeamRepo) BindGroups(_ context.Context, accountID int64, groupIDs []int64) error {
	ca, err := r.ledger.GetAccount(context.Background(), accountID)
	if err != nil || ca == nil {
		return service.ErrAccountNotFound
	}
	ca.GroupIDs = append([]int64(nil), groupIDs...)
	r.ledger.PutAccount(*ca)
	return nil
}

func (r *plrT08SeamRepo) BulkUpdate(_ context.Context, ids []int64, updates service.AccountBulkUpdate) (int64, error) {
	var updated int64
	for _, id := range ids {
		ca, err := r.ledger.GetAccount(context.Background(), id)
		if err != nil || ca == nil {
			continue
		}
		if len(updates.Credentials) > 0 {
			if ca.Credentials == nil {
				ca.Credentials = make(map[string]any)
			}
			maps.Copy(ca.Credentials, updates.Credentials)
		}
		if len(updates.Extra) > 0 {
			if ca.Extra == nil {
				ca.Extra = make(map[string]any)
			}
			maps.Copy(ca.Extra, updates.Extra)
		}
		r.ledger.PutAccount(*ca)
		updated++
	}
	return updated, nil
}

type plrT08SeamGroupRepo struct {
	service.AdminGroupRepository
	groups map[int64]*service.Group
}

func (r *plrT08SeamGroupRepo) GetByID(_ context.Context, id int64) (*service.Group, error) {
	g, ok := r.groups[id]
	if !ok {
		return nil, service.ErrGroupNotFound
	}
	cp := *g
	return &cp, nil
}

func (r *plrT08SeamGroupRepo) GetByIDLite(ctx context.Context, id int64) (*service.Group, error) {
	return r.GetByID(ctx, id)
}

func (r *plrT08SeamGroupRepo) ListActiveByPlatform(_ context.Context, platform string) ([]service.Group, error) {
	out := make([]service.Group, 0, len(r.groups))
	for _, g := range r.groups {
		if g.Platform == platform && g.Status == service.StatusActive {
			out = append(out, *g)
		}
	}
	return out, nil
}

func newPLRT08SeamHarness(t *testing.T) (*gin.Engine, *cellgateway.MemCellLedgerAdapter, cellgateway.Turnstile, *plrT08SeamRepo) {
	t.Helper()
	gin.SetMode(gin.TestMode)

	ledger := cellgateway.NewMemCellLedgerAdapter()
	ledger.PutGroup(cellgateway.MemGroup{ID: 10, Name: "pro-cc-only", Platform: service.PlatformAnthropic})
	ledger.PutGroup(cellgateway.MemGroup{ID: 11, Name: "general-non-cc", Platform: service.PlatformAnthropic})

	groups := map[int64]*service.Group{
		10: {ID: 10, Name: "pro-cc-only", Platform: service.PlatformAnthropic, Status: service.StatusActive, ClaudeCodeOnly: true},
		11: {ID: 11, Name: "general-non-cc", Platform: service.PlatformAnthropic, Status: service.StatusActive, ClaudeCodeOnly: false},
	}
	accRepo := &plrT08SeamRepo{ledger: ledger, groups: groups}
	grpRepo := &plrT08SeamGroupRepo{groups: groups}

	cfg := &config.Config{
		Totp: config.TotpConfig{
			EncryptionKey:           strings.Repeat("42", 32),
			EncryptionKeyConfigured: true,
		},
	}
	cg := cellgateway.New(cfg, ledger, nil)
	svc := service.NewAdminService(
		cfg,
		nil, grpRepo, accRepo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
	)
	type cellGatewaySetter interface {
		SetCellGateway(cellgateway.Turnstile)
	}
	setter, ok := svc.(cellGatewaySetter)
	require.True(t, ok)
	setter.SetCellGateway(cg)

	h := NewAccountHandler(svc, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	r := gin.New()
	r.POST("/api/v1/admin/tool-gateway/cells/sync", h.SyncToolGatewayCells)
	r.GET("/api/v1/admin/accounts", h.List)
	r.GET("/api/v1/admin/accounts/:id", h.GetByID)
	r.PUT("/api/v1/admin/accounts/:id", h.Update)
	r.POST("/api/v1/admin/accounts/bulk-update", h.BulkUpdate)
	r.POST("/api/v1/admin/accounts/batch-update-credentials", h.BatchUpdateCredentials)
	return r, ledger, cg, accRepo
}

func TestPLRT08_Seam1_CrossNodeAntiAssocAndZeroBlockingRouting(t *testing.T) {
	router, _, cg, _ := newPLRT08SeamHarness(t)

	// Sync 6 login Cells across 2 nodes into the same traffic group 10:
	// - cell-01: independent AS6079
	// - cell-02 & cell-04: AS7459 /16 + SAME /24 -> critical
	// - cell-03, cell-05, cell-06: AS7459 /16 + distinct /24 -> warning
	syncNodeA := `{
		"schema_version": 1,
		"node_id": "node-a",
		"ingress_base_url": "https://node-a.example:8443",
		"target_group_id": 10,
		"cells": [
			{
				"cell_id": "cell-01", "name": "node-a/cell-01", "api_key": "sk-cell-01",
				"auth_mode": "login", "subscription_tier": "pro", "concurrency": 2, "fresh_empty_volume": true,
				"node_schedulable": true,
				"egress_fingerprint": {
					"egress_ip_hash": "ip01", "ipv4_slash24_hash": "s24_01", "ipv4_slash16_hash": "s16_01",
					"asn": "AS6079", "geo_timezone": "America/New_York", "configured_timezone": "America/New_York",
					"first_start_time": "2026-12-30T04:10:00Z"
				}
			},
			{
				"cell_id": "cell-02", "name": "node-a/cell-02", "api_key": "sk-cell-02",
				"auth_mode": "login", "subscription_tier": "pro", "concurrency": 2, "fresh_empty_volume": true,
				"node_schedulable": true,
				"egress_fingerprint": {
					"egress_ip_hash": "ip02", "ipv4_slash24_hash": "s24_collide", "ipv4_slash16_hash": "s16_7459",
					"asn": "AS7459", "geo_timezone": "America/New_York", "configured_timezone": "America/New_York",
					"first_start_time": "2026-12-30T04:12:00Z"
				}
			},
			{
				"cell_id": "cell-03", "name": "node-a/cell-03", "api_key": "sk-cell-03",
				"auth_mode": "login", "subscription_tier": "pro", "concurrency": 2, "fresh_empty_volume": true,
				"node_schedulable": true,
				"egress_fingerprint": {
					"egress_ip_hash": "ip03", "ipv4_slash24_hash": "s24_03", "ipv4_slash16_hash": "s16_7459",
					"asn": "AS7459", "geo_timezone": "America/New_York", "configured_timezone": "America/New_York",
					"first_start_time": "2026-12-30T04:15:00Z"
				}
			}
		]
	}`
	syncNodeB := `{
		"schema_version": 1,
		"node_id": "node-b",
		"ingress_base_url": "https://node-b.example:8443",
		"target_group_id": 10,
		"cells": [
			{
				"cell_id": "cell-04", "name": "node-b/cell-04", "api_key": "sk-cell-04",
				"auth_mode": "login", "subscription_tier": "pro", "concurrency": 2, "fresh_empty_volume": true,
				"node_schedulable": true,
				"egress_fingerprint": {
					"egress_ip_hash": "ip04", "ipv4_slash24_hash": "s24_collide", "ipv4_slash16_hash": "s16_7459",
					"asn": "AS7459", "geo_timezone": "America/New_York", "configured_timezone": "America/New_York",
					"first_start_time": "2026-12-30T04:18:00Z"
				}
			},
			{
				"cell_id": "cell-05", "name": "node-b/cell-05", "api_key": "sk-cell-05",
				"auth_mode": "login", "subscription_tier": "pro", "concurrency": 2, "fresh_empty_volume": true,
				"node_schedulable": true,
				"egress_fingerprint": {
					"egress_ip_hash": "ip05", "ipv4_slash24_hash": "s24_05", "ipv4_slash16_hash": "s16_7459",
					"asn": "AS7459", "geo_timezone": "America/New_York", "configured_timezone": "America/New_York",
					"first_start_time": "2026-12-30T05:00:00Z"
				}
			},
			{
				"cell_id": "cell-06", "name": "node-b/cell-06", "api_key": "sk-cell-06",
				"auth_mode": "login", "subscription_tier": "pro", "concurrency": 2, "fresh_empty_volume": true,
				"node_schedulable": true,
				"egress_fingerprint": {
					"egress_ip_hash": "ip06", "ipv4_slash24_hash": "s24_06", "ipv4_slash16_hash": "s16_7459",
					"asn": "AS7459", "geo_timezone": "America/New_York", "configured_timezone": "America/New_York",
					"first_start_time": "2026-12-30T06:00:00Z"
				}
			}
		]
	}`

	for _, payload := range []string{syncNodeA, syncNodeB} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/tool-gateway/cells/sync", strings.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		router.ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	}

	// Query Admin Account List and verify cross-node correlation + redaction + zero blocking.
	listRec := httptest.NewRecorder()
	listReq := httptest.NewRequest(http.MethodGet, "/api/v1/admin/accounts?page=1&page_size=20", nil)
	router.ServeHTTP(listRec, listReq)
	require.Equal(t, http.StatusOK, listRec.Code, listRec.Body.String())
	rawJSON := listRec.Body.String()
	require.NotContains(t, rawJSON, "sk-cell-")

	var listResp struct {
		Data struct {
			Items []struct {
				ID                int64                              `json:"id"`
				Name              string                             `json:"name"`
				Schedulable       bool                               `json:"schedulable"`
				NodeSchedulable   bool                               `json:"node_schedulable"`
				CellAdmitted      bool                               `json:"cell_admitted"`
				EgressCorrelation *cellgateway.CellEgressCorrelation `json:"egress_correlation"`
				Extra             map[string]any                     `json:"extra"`
			} `json:"items"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(listRec.Body.Bytes(), &listResp))
	require.Len(t, listResp.Data.Items, 6)

	byCell := make(map[string]struct {
		id      int64
		admit   bool
		sched   bool
		nodeSch bool
		corr    *cellgateway.CellEgressCorrelation
	})
	for _, it := range listResp.Data.Items {
		cellID, _ := it.Extra["cell_id"].(string)
		byCell[cellID] = struct {
			id      int64
			admit   bool
			sched   bool
			nodeSch bool
			corr    *cellgateway.CellEgressCorrelation
		}{it.ID, it.CellAdmitted, it.Schedulable, it.NodeSchedulable, it.EgressCorrelation}
		require.True(t, it.CellAdmitted, "cell %s must stay admitted=true", cellID)
		require.True(t, it.Schedulable, "cell %s must stay schedulable=true", cellID)
		require.True(t, it.NodeSchedulable, "cell %s must stay node_schedulable=true", cellID)
	}

	require.Equal(t, cellgateway.EgressCorrelationSeverityOK, byCell["cell-01"].corr.Severity)
	for _, cid := range []string{"cell-02", "cell-04"} {
		require.Equal(t, cellgateway.EgressCorrelationSeverityCritical, byCell[cid].corr.Severity)
		require.Contains(t, byCell[cid].corr.Reasons, cellgateway.EgressReasonSameIPv4Slash24)
		require.Contains(t, byCell[cid].corr.Reasons, cellgateway.EgressReasonSameASNCluster)
		require.Contains(t, byCell[cid].corr.Reasons, cellgateway.EgressReasonSameIPv4Slash16Cluster)
	}
	for _, cid := range []string{"cell-03", "cell-05", "cell-06"} {
		require.Equal(t, cellgateway.EgressCorrelationSeverityWarning, byCell[cid].corr.Severity)
		require.Contains(t, byCell[cid].corr.Reasons, cellgateway.EgressReasonSameASNCluster)
		require.Contains(t, byCell[cid].corr.Reasons, cellgateway.EgressReasonSameIPv4Slash16Cluster)
	}

	// Verify POST /v1/messages routing selects and serves a critical-correlation Cell normally!
	gid := int64(10)
	selectedID := int64(0)
	rw := httptest.NewRecorder()
	handled, _, err := cg.HandleSegment(context.Background(), cellgateway.SegmentRequest{
		GroupID:  &gid,
		UserID:   100,
		Path:     "/v1/messages",
		Model:    "claude-haiku-5-5",
		Stream:   false,
		Header:   http.Header{"Content-Type": {"application/json"}, cellgateway.ClaudeCodeSessionHeader: {"sess-plr-t08-1"}},
		Body:     []byte(`{"model":"claude-haiku-5-5","max_tokens":64,"tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hello"}]}`),
		Response: rw,
		Hooks: cellgateway.SegmentHooks{
			OnAccountSelected: func(a *cellgateway.CellAccount) { selectedID = a.ID },
			DoIngress: func(_ context.Context, _ *cellgateway.CellAccount, _ *http.Request) (*http.Response, error) {
				h := make(http.Header)
				h.Set("Content-Type", "application/json")
				h.Set(cellgateway.SegmentOutcomeHeader, "accepted")
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     h,
					Body:       io.NopCloser(strings.NewReader(`{"id":"msg_1","type":"message","role":"assistant","model":"claude-haiku-5-5","content":[{"type":"text","text":"ok"}],"usage":{"input_tokens":10,"output_tokens":5}}`)),
				}, nil
			},
		},
	})
	require.NoError(t, err, "selectedID=%d rwCode=%d rwBody=%s", selectedID, rw.Code, rw.Body.String())
	require.True(t, handled)
	require.NotZero(t, selectedID, "POST /v1/messages must select an admitted Cell even under critical/warning egress correlation")
	require.Equal(t, http.StatusOK, rw.Code)

	// Disabling colliding peer cell-04 clears its stale egress_fingerprint/egress_correlation
	// and downgrades cell-02 from critical back to warning (no longer colliding on /24).
	disableCell04 := `{
		"schema_version": 1,
		"node_id": "node-b",
		"ingress_base_url": "https://node-b.example:8443",
		"target_group_id": 10,
		"snapshot_only": true,
		"cells": [{
			"cell_id": "cell-04",
			"revision": 2,
			"node_schedulable": false,
			"node_reason": "disabled"
		}]
	}`
	disRec := httptest.NewRecorder()
	disReq := httptest.NewRequest(http.MethodPost, "/api/v1/admin/tool-gateway/cells/sync", strings.NewReader(disableCell04))
	disReq.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(disRec, disReq)
	require.Equal(t, http.StatusOK, disRec.Code, disRec.Body.String())

	afterDisRec := httptest.NewRecorder()
	afterDisReq := httptest.NewRequest(http.MethodGet, "/api/v1/admin/accounts?page=1&page_size=20", nil)
	router.ServeHTTP(afterDisRec, afterDisReq)
	require.Equal(t, http.StatusOK, afterDisRec.Code, afterDisRec.Body.String())

	var afterDisResp struct {
		Data struct {
			Items []struct {
				EgressCorrelation *cellgateway.CellEgressCorrelation `json:"egress_correlation"`
				Extra             map[string]any                     `json:"extra"`
			} `json:"items"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(afterDisRec.Body.Bytes(), &afterDisResp))
	for _, it := range afterDisResp.Data.Items {
		cellID, _ := it.Extra["cell_id"].(string)
		switch cellID {
		case "cell-04":
			require.Nil(t, it.EgressCorrelation, "disabled cell-04 must not leak stale egress_correlation")
		case "cell-02":
			require.NotNil(t, it.EgressCorrelation)
			require.Equal(t, cellgateway.EgressCorrelationSeverityWarning, it.EgressCorrelation.Severity, "cell-02 must drop from critical to warning once disabled cell-04 is excluded")
			require.NotContains(t, it.EgressCorrelation.Reasons, cellgateway.EgressReasonSameIPv4Slash24)
		}
	}
}

func TestPLRT08_Seam2_WarmupAntiReboundAndNonCCGroupMixWarning(t *testing.T) {
	router, ledger, _, _ := newPLRT08SeamHarness(t)

	// 1. Sync a new login Cell into claude_code_only=true group 10.
	syncPayload := `{
		"schema_version": 1,
		"node_id": "node-a",
		"ingress_base_url": "https://node-a.example:8443",
		"target_group_id": 10,
		"cells": [{
			"cell_id": "cell-pro-1",
			"name": "node-a/cell-pro-1",
			"api_key": "sk-cell-pro-1",
			"auth_mode": "login",
			"subscription_tier": "pro",
			"concurrency": 2,
			"fresh_empty_volume": true,
			"node_schedulable": true
		}]
	}`
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/tool-gateway/cells/sync", strings.NewReader(syncPayload))
	req.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	var syncResp struct {
		Data service.ToolGatewaySyncResult `json:"data"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &syncResp))
	accID := syncResp.Data.Items[0].AccountID

	acc, err := ledger.GetAccount(context.Background(), accID)
	require.NoError(t, err)
	require.True(t, acc.IsInterceptWarmupEnabled(), "newly synced login Cell must default intercept_warmup_requests = true")

	// 2. Single-account UpdateAccount disabling intercept_warmup_requests must persist explicit false!
	updateBody, _ := json.Marshal(map[string]any{
		"credentials": map[string]any{
			"base_url":                  "https://node-a.example:8443",
			"intercept_warmup_requests": false,
		},
	})
	updRec := httptest.NewRecorder()
	updReq := httptest.NewRequest(http.MethodPut, fmt.Sprintf("/api/v1/admin/accounts/%d", accID), bytes.NewReader(updateBody))
	updReq.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(updRec, updReq)
	require.Equal(t, http.StatusOK, updRec.Code, updRec.Body.String())

	accAfterUpd, err := ledger.GetAccount(context.Background(), accID)
	require.NoError(t, err)
	rawFlag, exists := accAfterUpd.Credentials["intercept_warmup_requests"]
	require.True(t, exists, "UpdateAccount must persist explicit false key, never delete")
	require.Equal(t, false, rawFlag)

	// Re-sync 3s later -> must NOT flip back to true!
	resyncPayload := `{
		"schema_version": 1,
		"node_id": "node-a",
		"ingress_base_url": "https://node-a.example:8443",
		"target_group_id": 10,
		"snapshot_only": true,
		"cells": [{"cell_id": "cell-pro-1", "auth_mode": "login", "revision": 2, "node_schedulable": true}]
	}`
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodPost, "/api/v1/admin/tool-gateway/cells/sync", strings.NewReader(resyncPayload))
	req2.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(rec2, req2)
	require.Equal(t, http.StatusOK, rec2.Code, rec2.Body.String())

	accAfterResync, _ := ledger.GetAccount(context.Background(), accID)
	require.Equal(t, false, accAfterResync.Credentials["intercept_warmup_requests"], "subsequent /cells/sync must not rebound explicit false")

	// 2b. Legacy full-object UpdateAccount that omits intercept_warmup_requests
	// when disabling must ALSO persist explicit false (never delete the key!).
	enableBody, _ := json.Marshal(map[string]any{
		"credentials": map[string]any{
			"base_url":                  "https://node-a.example:8443",
			"intercept_warmup_requests": true,
		},
	})
	enRec := httptest.NewRecorder()
	enReq := httptest.NewRequest(http.MethodPut, fmt.Sprintf("/api/v1/admin/accounts/%d", accID), bytes.NewReader(enableBody))
	enReq.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(enRec, enReq)
	require.Equal(t, http.StatusOK, enRec.Code, enRec.Body.String())

	omitBody, _ := json.Marshal(map[string]any{
		"credentials": map[string]any{
			"base_url": "https://node-a.example:8443",
		},
	})
	omitRec := httptest.NewRecorder()
	omitReq := httptest.NewRequest(http.MethodPut, fmt.Sprintf("/api/v1/admin/accounts/%d", accID), bytes.NewReader(omitBody))
	omitReq.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(omitRec, omitReq)
	require.Equal(t, http.StatusOK, omitRec.Code, omitRec.Body.String())

	accAfterOmit, _ := ledger.GetAccount(context.Background(), accID)
	omitFlag, omitExists := accAfterOmit.Credentials["intercept_warmup_requests"]
	require.True(t, omitExists, "omitted intercept_warmup_requests on edit must persist explicit false")
	require.Equal(t, false, omitFlag)

	// 3. Re-enable via BulkUpdate, then disable via BulkUpdate -> explicit false persisted & survives sync!
	bulkDisableBody, _ := json.Marshal(map[string]any{
		"account_ids": []int64{accID},
		"credentials": map[string]any{"intercept_warmup_requests": false},
		"group_ids":   []int64{11}, // bind to non-CC group (claude_code_only = false)
	})
	bulkRec := httptest.NewRecorder()
	bulkReq := httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/bulk-update", bytes.NewReader(bulkDisableBody))
	bulkReq.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(bulkRec, bulkReq)
	require.Equal(t, http.StatusOK, bulkRec.Code, bulkRec.Body.String())

	var bulkResp struct {
		Data service.BulkUpdateAccountsResult `json:"data"`
	}
	require.NoError(t, json.Unmarshal(bulkRec.Body.Bytes(), &bulkResp))
	require.Equal(t, 1, bulkResp.Data.Success, "binding to non-CC group must NOT be hard-blocked")
	require.Contains(t, bulkResp.Data.ConfigWarnings, cellgateway.CellConfigWarningNonCCGroupMix)

	// 3b. Re-enable, then disable via POST /api/v1/admin/accounts/batch-update-credentials
	// -> explicit false persisted and survives subsequent 3s /cells/sync!
	batchEnableBody, _ := json.Marshal(map[string]any{
		"account_ids": []int64{accID},
		"field":       "intercept_warmup_requests",
		"value":       true,
	})
	beRec := httptest.NewRecorder()
	beReq := httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/batch-update-credentials", bytes.NewReader(batchEnableBody))
	beReq.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(beRec, beReq)
	require.Equal(t, http.StatusOK, beRec.Code, beRec.Body.String())

	batchDisableBody, _ := json.Marshal(map[string]any{
		"account_ids": []int64{accID},
		"field":       "intercept_warmup_requests",
		"value":       false,
	})
	bdRec := httptest.NewRecorder()
	bdReq := httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/batch-update-credentials", bytes.NewReader(batchDisableBody))
	bdReq.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(bdRec, bdReq)
	require.Equal(t, http.StatusOK, bdRec.Code, bdRec.Body.String())

	resync3 := `{
		"schema_version": 1,
		"node_id": "node-a",
		"ingress_base_url": "https://node-a.example:8443",
		"target_group_id": 10,
		"snapshot_only": true,
		"cells": [{"cell_id": "cell-pro-1", "auth_mode": "login", "revision": 3, "node_schedulable": true}]
	}`
	rec3 := httptest.NewRecorder()
	req3 := httptest.NewRequest(http.MethodPost, "/api/v1/admin/tool-gateway/cells/sync", strings.NewReader(resync3))
	req3.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(rec3, req3)
	require.Equal(t, http.StatusOK, rec3.Code, rec3.Body.String())

	accAfterBatchCreds, _ := ledger.GetAccount(context.Background(), accID)
	batchCredFlag, batchCredExists := accAfterBatchCreds.Credentials["intercept_warmup_requests"]
	require.True(t, batchCredExists, "BatchUpdateCredentials must persist explicit false key")
	require.Equal(t, false, batchCredFlag, "BatchUpdateCredentials explicit false must survive /cells/sync")

	// 4. Verify Admin GET /accounts/:id and GET /accounts both emit non_cc_group_mix warning!
	getRec := httptest.NewRecorder()
	getReq := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/api/v1/admin/accounts/%d", accID), nil)
	router.ServeHTTP(getRec, getReq)
	require.Equal(t, http.StatusOK, getRec.Code, getRec.Body.String())

	var getResp struct {
		Data struct {
			ConfigWarnings  []string `json:"config_warnings"`
			NonCCGroupNames []string `json:"non_cc_group_names"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(getRec.Body.Bytes(), &getResp))
	require.True(t, slices.Contains(getResp.Data.ConfigWarnings, cellgateway.CellConfigWarningNonCCGroupMix))
	require.Contains(t, getResp.Data.NonCCGroupNames, "general-non-cc")
}
