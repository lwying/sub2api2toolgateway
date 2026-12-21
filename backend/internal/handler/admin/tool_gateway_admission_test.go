package admin

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/adminaccess"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type stubToolGatewayAdmissionAdminService struct {
	service.AdminService
	accounts       []service.Account
	byID           map[int64]*service.Account
	admissionMap   map[int64]bool
	holdCountMap   map[int64]int
	holdBatchCalls int
	lastHoldIDs    []int64
	admitCalls     int
	lastAdmitID    int64
	admitResult    *service.ToolGatewayAdmissionResult
	admitErr       error
}

func (s *stubToolGatewayAdmissionAdminService) ListAccounts(_ context.Context, _, _ int, _, _, _, _ string, _ int64, _, _, _ string) ([]service.Account, int64, error) {
	return s.accounts, int64(len(s.accounts)), nil
}

func (s *stubToolGatewayAdmissionAdminService) GetAccount(_ context.Context, id int64) (*service.Account, error) {
	if a, ok := s.byID[id]; ok {
		return a, nil
	}
	return nil, service.ErrAccountNotFound
}

func (s *stubToolGatewayAdmissionAdminService) GetAccountsByIDs(_ context.Context, _ []int64) ([]*service.Account, error) {
	return nil, nil
}

func (s *stubToolGatewayAdmissionAdminService) GetToolGatewayCellAdmissionMap(_ context.Context, _ []int64) (map[int64]bool, error) {
	out := make(map[int64]bool, len(s.admissionMap))
	for k, v := range s.admissionMap {
		out[k] = v
	}
	return out, nil
}

func (s *stubToolGatewayAdmissionAdminService) GetToolGatewayActiveRunHoldCountMap(_ context.Context, accountIDs []int64) (map[int64]int, error) {
	s.holdBatchCalls++
	s.lastHoldIDs = append([]int64(nil), accountIDs...)
	out := make(map[int64]int, len(s.holdCountMap))
	for _, id := range accountIDs {
		if cnt, ok := s.holdCountMap[id]; ok {
			out[id] = cnt
		}
	}
	return out, nil
}

func (s *stubToolGatewayAdmissionAdminService) AdmitToolGatewayCell(_ context.Context, accountID int64) (*service.ToolGatewayAdmissionResult, error) {
	s.admitCalls++
	s.lastAdmitID = accountID
	return s.admitResult, s.admitErr
}

func TestAdmitToolGatewayCellHandler(t *testing.T) {
	gin.SetMode(gin.TestMode)

	t.Run("rejects restricted scoped admin principal without FullAccess", func(t *testing.T) {
		svc := &stubToolGatewayAdmissionAdminService{}
		h := NewAccountHandler(svc, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)

		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Params = gin.Params{{Key: "id", Value: "42"}}
		req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/42/admit-cell", nil)
		req = req.WithContext(adminaccess.WithPrincipal(req.Context(), &adminaccess.Principal{
			KeyID:  "k1",
			Policy: adminaccess.Policy{FullAccess: false},
		}))
		c.Request = req

		h.AdmitToolGatewayCell(c)
		require.Equal(t, http.StatusForbidden, w.Code)
		require.Zero(t, svc.admitCalls)
	})

	t.Run("rejects invalid account id", func(t *testing.T) {
		svc := &stubToolGatewayAdmissionAdminService{}
		h := NewAccountHandler(svc, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)

		for _, rawID := range []string{"abc", "0", "-3"} {
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Params = gin.Params{{Key: "id", Value: rawID}}
			c.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/"+rawID+"/admit-cell", nil)
			h.AdmitToolGatewayCell(c)
			require.Equal(t, http.StatusBadRequest, w.Code)
		}
		require.Zero(t, svc.admitCalls)
	})

	t.Run("succeeds for full admin and returns exact payload", func(t *testing.T) {
		svc := &stubToolGatewayAdmissionAdminService{
			admitResult: &service.ToolGatewayAdmissionResult{
				AccountID:       42,
				CellID:          "cell-01",
				Admitted:        true,
				AlreadyAdmitted: false,
				ConfirmedAt:     "2026-12-15T10:30:00Z",
			},
		}
		h := NewAccountHandler(svc, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)

		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Params = gin.Params{{Key: "id", Value: "42"}}
		c.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/42/admit-cell", nil)

		h.AdmitToolGatewayCell(c)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, 1, svc.admitCalls)
		require.Equal(t, int64(42), svc.lastAdmitID)

		var envelope struct {
			Code int                                `json:"code"`
			Data service.ToolGatewayAdmissionResult `json:"data"`
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &envelope))
		require.Equal(t, 0, envelope.Code)
		require.Equal(t, int64(42), envelope.Data.AccountID)
		require.Equal(t, "cell-01", envelope.Data.CellID)
		require.True(t, envelope.Data.Admitted)
		require.False(t, envelope.Data.AlreadyAdmitted)
		require.Equal(t, "2026-12-15T10:30:00Z", envelope.Data.ConfirmedAt)
	})

	t.Run("propagates 409 conflict error", func(t *testing.T) {
		svc := &stubToolGatewayAdmissionAdminService{
			admitErr: infraerrors.Conflict("TOOL_GATEWAY_ADMISSION_CONFLICT", "conflict"),
		}
		h := NewAccountHandler(svc, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)

		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Params = gin.Params{{Key: "id", Value: "42"}}
		c.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/42/admit-cell", nil)

		h.AdmitToolGatewayCell(c)
		require.Equal(t, http.StatusConflict, w.Code)
	})
}

func TestAccountHandlerListAndGetByIDCellAdmitted(t *testing.T) {
	gin.SetMode(gin.TestMode)
	now := time.Now().UTC()

	cellAdmitted := service.Account{
		ID:       101,
		Name:     "node-1/cell-01",
		Platform: service.PlatformAnthropic,
		Type:     service.AccountTypeAPIKey,
		Status:   service.StatusActive,
		Credentials: map[string]any{
			"base_url":            "https://node.example",
			"cell_key_ciphertext": "secret-ciphertext-must-not-leak",
			"cell_target_digest":  "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"node_id":           "node-1",
			"cell_id":           "cell-01",
			"node_schedulable":  true,
		},
		Schedulable: true,
		Concurrency: 2,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	cellPending := service.Account{
		ID:       102,
		Name:     "node-1/cell-02",
		Platform: service.PlatformAnthropic,
		Type:     service.AccountTypeAPIKey,
		Status:   service.StatusActive,
		Credentials: map[string]any{
			"base_url": "https://node.example",
			"api_key":  "plaintext-secret-must-not-leak",
		},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"node_id":           "node-1",
			"cell_id":           "cell-02",
			"node_schedulable":  true,
		},
		Schedulable: true,
		Concurrency: 2,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	ordinary := service.Account{
		ID:          103,
		Name:        "ordinary-anthropic",
		Platform:    service.PlatformAnthropic,
		Type:        service.AccountTypeAPIKey,
		Status:      service.StatusActive,
		Credentials: map[string]any{"api_key": "ordinary-secret"},
		Extra:       map[string]any{},
		Schedulable: true,
		Concurrency: 2,
		CreatedAt:   now,
		UpdatedAt:   now,
	}

	svc := &stubToolGatewayAdmissionAdminService{
		accounts: []service.Account{cellAdmitted, cellPending, ordinary},
		byID: map[int64]*service.Account{
			101: &cellAdmitted,
			102: &cellPending,
			103: &ordinary,
		},
		admissionMap: map[int64]bool{
			101: true,
			102: false,
		},
	}

	router := gin.New()
	h := NewAccountHandler(svc, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	router.GET("/api/v1/admin/accounts", h.List)
	router.GET("/api/v1/admin/accounts/:id", h.GetByID)

	for _, tc := range []struct {
		name string
		url  string
	}{
		{name: "full list", url: "/api/v1/admin/accounts?page=1&page_size=20"},
		{name: "lite list", url: "/api/v1/admin/accounts?page=1&page_size=20&lite=1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tc.url, nil))
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			require.NotContains(t, rec.Body.String(), "secret-ciphertext-must-not-leak")
			require.NotContains(t, rec.Body.String(), "cell_key_ciphertext")
			require.NotContains(t, rec.Body.String(), "plaintext-secret-must-not-leak")
			require.NotContains(t, rec.Body.String(), "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")

			var payload struct {
				Data struct {
					Items []map[string]any `json:"items"`
				} `json:"data"`
			}
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &payload))
			require.Len(t, payload.Data.Items, 3)

			byID := make(map[int64]map[string]any, 3)
			for _, item := range payload.Data.Items {
				idVal, ok := item["id"].(float64)
				require.True(t, ok)
				byID[int64(idVal)] = item
			}
			val101, has101 := byID[101]["cell_admitted"]
			require.True(t, has101)
			require.Equal(t, true, val101)
			status101, ok := byID[101]["credentials_status"].(map[string]any)
			require.True(t, ok, "sealed ToolGateway account must report credentials_status")
			require.Equal(t, true, status101["has_api_key"], "sealed ToolGateway account with non-empty cell_key_ciphertext must report has_api_key=true")

			val102, has102 := byID[102]["cell_admitted"]
			require.True(t, has102)
			require.Equal(t, false, val102)

			_, has103 := byID[103]["cell_admitted"]
			require.False(t, has103, "ordinary accounts must omit cell_admitted")

			// Flipping admission status must change ETag on lite=1 & full lists.
			etagBefore := rec.Header().Get("ETag")
			svc.admissionMap[102] = true
			defer func() { svc.admissionMap[102] = false }()
			recAfter := httptest.NewRecorder()
			reqAfter := httptest.NewRequest(http.MethodGet, tc.url, nil)
			reqAfter.Header.Set("If-None-Match", etagBefore)
			router.ServeHTTP(recAfter, reqAfter)
			require.Equal(t, http.StatusOK, recAfter.Code)
			require.NotEqual(t, etagBefore, recAfter.Header().Get("ETag"))
		})
	}

	t.Run("GetByID reflects cell_admitted for ToolGateway and omits for ordinary", func(t *testing.T) {
		for _, tc := range []struct {
			id      string
			present bool
			want    bool
		}{
			{"101", true, true},
			{"102", true, false},
			{"103", false, false},
		} {
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/admin/accounts/"+tc.id, nil))
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			var payload struct {
				Data map[string]any `json:"data"`
			}
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &payload))
			got, has := payload.Data["cell_admitted"]
			require.Equal(t, tc.present, has)
			if tc.present {
				require.Equal(t, tc.want, got)
			}
			if tc.id == "101" {
				require.NotContains(t, rec.Body.String(), "cell_key_ciphertext")
				require.NotContains(t, rec.Body.String(), "secret-ciphertext-must-not-leak")
				credsStatus, ok := payload.Data["credentials_status"].(map[string]any)
				require.True(t, ok, "sealed ToolGateway account GetByID must include credentials_status")
				require.Equal(t, true, credsStatus["has_api_key"])
			}
		}
	})
}

type stubAdminConcurrencyCache struct {
	service.ConcurrencyCache
	counts     map[int64]int
	batchCalls int
	lastIDs    []int64
}

func (c *stubAdminConcurrencyCache) GetAccountConcurrencyBatch(_ context.Context, accountIDs []int64) (map[int64]int, error) {
	c.batchCalls++
	c.lastIDs = append([]int64(nil), accountIDs...)
	out := make(map[int64]int, len(accountIDs))
	for _, id := range accountIDs {
		out[id] = c.counts[id]
	}
	return out, nil
}

func TestAccountHandlerToolGatewayCurrentConcurrencyUsesRunHoldsNotRedis(t *testing.T) {
	gin.SetMode(gin.TestMode)
	now := time.Now().UTC()

	cell1 := service.Account{
		ID:          101,
		Name:        "us-node-01/cell-03",
		Platform:    service.PlatformAnthropic,
		Type:        service.AccountTypeAPIKey,
		Status:      service.StatusActive,
		Credentials: map[string]any{"base_url": "https://node.example", "api_key": "cell-secret-1"},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"node_id":           "us-node-01",
			"cell_id":           "cell-03",
			"max_scopes":        3,
			"max_main_sessions": 3,
			"node_schedulable":  true,
		},
		Schedulable: true,
		Concurrency: 3,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	cell2 := service.Account{
		ID:          102,
		Name:        "us-node-01/cell-02",
		Platform:    service.PlatformAnthropic,
		Type:        service.AccountTypeAPIKey,
		Status:      service.StatusActive,
		Credentials: map[string]any{"base_url": "https://node.example", "api_key": "cell-secret-2"},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"node_id":           "us-node-01",
			"cell_id":           "cell-02",
			"max_scopes":        3,
			"max_main_sessions": 3,
			"node_schedulable":  true,
		},
		Schedulable: true,
		Concurrency: 3,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	ordinary := service.Account{
		ID:          103,
		Name:        "ordinary-anthropic",
		Platform:    service.PlatformAnthropic,
		Type:        service.AccountTypeAPIKey,
		Status:      service.StatusActive,
		Credentials: map[string]any{"api_key": "ordinary-secret"},
		Extra:       map[string]any{},
		Schedulable: true,
		Concurrency: 5,
		CreatedAt:   now,
		UpdatedAt:   now,
	}

	svc := &stubToolGatewayAdmissionAdminService{
		accounts: []service.Account{cell1, cell2, ordinary},
		byID: map[int64]*service.Account{
			101: &cell1,
			102: &cell2,
			103: &ordinary,
		},
		admissionMap: map[int64]bool{101: true, 102: true},
		holdCountMap: map[int64]int{101: 1, 102: 0},
	}
	// Simulate inflated Redis counts (17 / 3) on ToolGateway accounts alongside real Redis count (4) on ordinary account.
	redisCache := &stubAdminConcurrencyCache{
		counts: map[int64]int{
			101: 17,
			102: 9,
			103: 4,
		},
	}
	concurrencySvc := service.NewConcurrencyService(redisCache)

	router := gin.New()
	h := NewAccountHandler(svc, nil, nil, nil, nil, nil, nil, nil, nil, concurrencySvc, nil, nil, nil, nil)
	router.GET("/api/v1/admin/accounts", h.List)
	router.GET("/api/v1/admin/accounts/:id", h.GetByID)

	for _, tc := range []struct {
		name string
		url  string
	}{
		{name: "full list", url: "/api/v1/admin/accounts?page=1&page_size=20"},
		{name: "lite list", url: "/api/v1/admin/accounts?page=1&page_size=20&lite=1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc.holdBatchCalls = 0
			svc.lastHoldIDs = nil
			redisCache.batchCalls = 0
			redisCache.lastIDs = nil

			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tc.url, nil))
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

			// Single batched SQL query for ToolGateway accounts (no N+1) and Redis only for ordinary accounts.
			require.Equal(t, 1, svc.holdBatchCalls)
			require.Equal(t, []int64{101, 102}, svc.lastHoldIDs)
			require.Equal(t, 1, redisCache.batchCalls)
			require.Equal(t, []int64{103}, redisCache.lastIDs)

			var payload struct {
				Data struct {
					Items []map[string]any `json:"items"`
				} `json:"data"`
			}
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &payload))
			require.Len(t, payload.Data.Items, 3)

			byID := make(map[int64]map[string]any, 3)
			for _, item := range payload.Data.Items {
				idVal, ok := item["id"].(float64)
				require.True(t, ok)
				byID[int64(idVal)] = item
			}
			require.Equal(t, float64(1), byID[101]["current_concurrency"], "ToolGateway current_concurrency must reflect active run holds (1 <= 3), never Redis 17")
			require.Equal(t, float64(0), byID[102]["current_concurrency"], "ToolGateway current_concurrency must reflect active run holds (0), never Redis 9")
			require.Equal(t, float64(4), byID[103]["current_concurrency"], "ordinary account current_concurrency must remain Redis-backed (4)")

			// Updating active hold count must invalidate the list ETag.
			etagBefore := rec.Header().Get("ETag")
			svc.holdCountMap[101] = 2
			defer func() { svc.holdCountMap[101] = 1 }()
			recAfter := httptest.NewRecorder()
			reqAfter := httptest.NewRequest(http.MethodGet, tc.url, nil)
			reqAfter.Header.Set("If-None-Match", etagBefore)
			router.ServeHTTP(recAfter, reqAfter)
			require.Equal(t, http.StatusOK, recAfter.Code)
			require.NotEqual(t, etagBefore, recAfter.Header().Get("ETag"))
		})
	}

	t.Run("GetByID aligns ToolGateway current_concurrency to run holds and keeps ordinary Redis-backed", func(t *testing.T) {
		for _, tc := range []struct {
			id   string
			want float64
		}{
			{"101", 1},
			{"102", 0},
			{"103", 4},
		} {
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/admin/accounts/"+tc.id, nil))
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			var payload struct {
				Data map[string]any `json:"data"`
			}
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &payload))
			require.Equal(t, tc.want, payload.Data["current_concurrency"])
		}
	})
}
