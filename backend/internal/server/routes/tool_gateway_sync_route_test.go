//go:build unit

package routes

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/handler"
	adminhandler "github.com/Wei-Shaw/sub2api/internal/handler/admin"
	"github.com/Wei-Shaw/sub2api/internal/pkg/adminaccess"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type toolGatewayRouteSyncService struct {
	service.AdminService
	lastInput *service.ToolGatewaySyncInput
}

func (s *toolGatewayRouteSyncService) SyncToolGatewayCells(_ context.Context, input *service.ToolGatewaySyncInput) (*service.ToolGatewaySyncResult, error) {
	if input.SchemaVersion != 1 {
		return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_SYNC", "unsupported schema_version")
	}
	s.lastInput = input
	return &service.ToolGatewaySyncResult{
		NodeID:  input.NodeID,
		Created: len(input.Cells),
		Items: []service.ToolGatewaySyncItemResult{
			{
				CellID:            input.Cells[0].CellID,
				AccountID:         101,
				Name:              input.Cells[0].Name,
				Schedulable:       true,
				Action:            "created",
				CredentialUpdated: true,
			},
		},
	}, nil
}

type toolGatewayGlobalKeySettings struct {
	service.SettingRepository
	adminKey string
}

func (s *toolGatewayGlobalKeySettings) GetValue(_ context.Context, key string) (string, error) {
	if key == service.SettingKeyAdminAPIKey {
		return s.adminKey, nil
	}
	return "", service.ErrSettingNotFound
}

type toolGatewayAdminUsers struct {
	scopedRouteUsers
}

func (*toolGatewayAdminUsers) GetFirstAdmin(context.Context) (*service.User, error) {
	return &service.User{ID: 1, Role: service.RoleAdmin, Status: service.StatusActive, Email: "admin@example.com"}, nil
}

func TestToolGatewaySyncRouteAuthAndRedaction(t *testing.T) {
	gin.SetMode(gin.TestMode)

	scopedKeys := &scopedRouteKeys{}
	settings := service.NewSettingService(&toolGatewayGlobalKeySettings{adminKey: "admin-secret-global-key"}, nil)
	settings.SetScopedAdminKeyRepository(scopedKeys)

	restrictedKey, _, err := settings.CreateScopedAdminKey(context.Background(), service.ScopedAdminKeyInput{
		Name:    "readonly-accounts",
		Enabled: true,
		Policy: adminaccess.Policy{
			Rules: []adminaccess.Rule{{Permissions: []string{"accounts.read"}, GroupIDs: []int64{1}}},
		},
	}, 9)
	require.NoError(t, err)

	svc := &toolGatewayRouteSyncService{}
	accountHandler := adminhandler.NewAccountHandler(svc, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	auth := middleware.NewAdminAuthMiddleware(nil, service.NewUserService(&toolGatewayAdminUsers{}, nil, nil, nil), settings, nil)

	r := gin.New()
	RegisterAdminRoutes(
		r.Group("/api/v1"),
		&handler.Handlers{Admin: &handler.AdminHandlers{Account: accountHandler}},
		auth,
		middleware.AuditLogMiddleware(func(c *gin.Context) { c.Next() }),
		middleware.StepUpAuthMiddleware(func(c *gin.Context) { c.Next() }),
		nil,
		nil,
	)

	validPayload := `{
		"schema_version": 1,
		"node_id": "us-node-01",
		"ingress_base_url": "https://198.51.100.10:8443",
		"target_group_id": 1,
		"cells": [
			{
				"cell_id": "cell-01",
				"name": "us-node-01/cell-01",
				"api_key": "agw_cell_super_secret",
				"concurrency": 1,
				"schedulable": true
			}
		]
	}`

	// 1. Unauthenticated request is rejected with 401.
	wUnauth := httptest.NewRecorder()
	reqUnauth := httptest.NewRequest(http.MethodPost, "/api/v1/admin/tool-gateway/cells/sync", strings.NewReader(validPayload))
	reqUnauth.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(wUnauth, reqUnauth)
	require.Equal(t, http.StatusUnauthorized, wUnauth.Code)

	// 2. Non-FullAccess scoped admin key is rejected with 403.
	wRestricted := httptest.NewRecorder()
	reqRestricted := httptest.NewRequest(http.MethodPost, "/api/v1/admin/tool-gateway/cells/sync", strings.NewReader(validPayload))
	reqRestricted.Header.Set("Content-Type", "application/json")
	reqRestricted.Header.Set("x-api-key", restrictedKey)
	r.ServeHTTP(wRestricted, reqRestricted)
	require.Equal(t, http.StatusForbidden, wRestricted.Code)
	require.Nil(t, svc.lastInput)

	// 3. Global Admin API Key succeeds with 200 and never echoes api_key.
	wOK := httptest.NewRecorder()
	reqOK := httptest.NewRequest(http.MethodPost, "/api/v1/admin/tool-gateway/cells/sync", strings.NewReader(validPayload))
	reqOK.Header.Set("Content-Type", "application/json")
	reqOK.Header.Set("x-api-key", "admin-secret-global-key")
	r.ServeHTTP(wOK, reqOK)
	require.Equal(t, http.StatusOK, wOK.Code, wOK.Body.String())
	require.Contains(t, wOK.Body.String(), `"created":1`)
	require.NotContains(t, wOK.Body.String(), "agw_cell_super_secret")
	require.NotNil(t, svc.lastInput)
	require.Equal(t, "agw_cell_super_secret", svc.lastInput.Cells[0].APIKey)

	// 4. Invalid schema_version returns 400.
	wBad := httptest.NewRecorder()
	reqBad := httptest.NewRequest(http.MethodPost, "/api/v1/admin/tool-gateway/cells/sync", strings.NewReader(`{"schema_version":2,"node_id":"us-node-01","ingress_base_url":"https://198.51.100.10:8443","target_group_id":1,"cells":[{"cell_id":"cell-01"}]}`))
	reqBad.Header.Set("Content-Type", "application/json")
	reqBad.Header.Set("x-api-key", "admin-secret-global-key")
	r.ServeHTTP(wBad, reqBad)
	require.Equal(t, http.StatusBadRequest, wBad.Code, wBad.Body.String())
}
