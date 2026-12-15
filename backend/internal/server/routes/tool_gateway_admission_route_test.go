package routes

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/handler"
	adminhandler "github.com/Wei-Shaw/sub2api/internal/handler/admin"
	"github.com/Wei-Shaw/sub2api/internal/pkg/adminaccess"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type admitRouteService struct {
	service.AdminService
	calls  int
	lastID int64
}

func (s *admitRouteService) GetToolGatewayCellAdmissionMap(context.Context, []int64) (map[int64]bool, error) {
	return map[int64]bool{}, nil
}

func (s *admitRouteService) AdmitToolGatewayCell(_ context.Context, accountID int64) (*service.ToolGatewayAdmissionResult, error) {
	s.calls++
	s.lastID = accountID
	return &service.ToolGatewayAdmissionResult{
		AccountID:       accountID,
		CellID:          "cell-01",
		Admitted:        true,
		AlreadyAdmitted: false,
		ConfirmedAt:     "2026-12-15T10:30:00Z",
	}, nil
}

type admitRouteScopedKeys struct {
	service.ScopedAdminKeyRepository
	item *service.ScopedAdminKey
}

func (r *admitRouteScopedKeys) InsertScopedAdminKey(_ context.Context, item *service.ScopedAdminKey) error {
	r.item = item
	return nil
}

func (r *admitRouteScopedKeys) GetScopedAdminKey(context.Context, string) (*service.ScopedAdminKey, error) {
	return r.item, nil
}

func (r *admitRouteScopedKeys) TouchScopedAdminKey(context.Context, string, string, time.Time, string, time.Time) error {
	return nil
}

type admitRouteSettings struct {
	service.SettingRepository
	adminKey string
}

func (s *admitRouteSettings) GetValue(_ context.Context, key string) (string, error) {
	if key == service.SettingKeyAdminAPIKey {
		return s.adminKey, nil
	}
	return "", service.ErrSettingNotFound
}

type admitRouteUsers struct {
	service.UserRepository
}

func (*admitRouteUsers) GetByID(context.Context, int64) (*service.User, error) {
	return &service.User{ID: 9, Role: service.RoleAdmin, Status: service.StatusActive, Email: "admin@example.com"}, nil
}

func (*admitRouteUsers) GetFirstAdmin(context.Context) (*service.User, error) {
	return &service.User{ID: 1, Role: service.RoleAdmin, Status: service.StatusActive, Email: "admin@example.com"}, nil
}

func (*admitRouteUsers) GetUserAvatar(context.Context, int64) (*service.UserAvatar, error) {
	return nil, nil
}

type admitRouteAuditRepo struct {
	mu   sync.Mutex
	logs []*service.AuditLog
}

func (r *admitRouteAuditRepo) BatchInsert(_ context.Context, logs []*service.AuditLog) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.logs = append(r.logs, logs...)
	return int64(len(logs)), nil
}

func (r *admitRouteAuditRepo) Insert(_ context.Context, log *service.AuditLog) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.logs = append(r.logs, log)
	return nil
}

func (r *admitRouteAuditRepo) List(context.Context, *service.AuditLogFilter) (*service.AuditLogList, error) {
	return &service.AuditLogList{}, nil
}

func (r *admitRouteAuditRepo) GetByID(context.Context, int64) (*service.AuditLog, error) {
	return nil, service.ErrAuditLogNotFound
}

func (r *admitRouteAuditRepo) Count(context.Context) (int64, error) { return 0, nil }
func (r *admitRouteAuditRepo) TruncateAll(context.Context) error    { return nil }
func (r *admitRouteAuditRepo) DeleteBefore(context.Context, time.Time, int) (int64, error) {
	return 0, nil
}

func TestToolGatewayAdmitCellRouteAuthAndAudit(t *testing.T) {
	gin.SetMode(gin.TestMode)

	scopedKeys := &admitRouteScopedKeys{}
	settings := service.NewSettingService(&admitRouteSettings{adminKey: "admin-secret-global-key"}, nil)
	settings.SetScopedAdminKeyRepository(scopedKeys)

	restrictedKey, _, err := settings.CreateScopedAdminKey(context.Background(), service.ScopedAdminKeyInput{
		Name:    "scoped-accounts-writer",
		Enabled: true,
		Policy: adminaccess.Policy{
			Rules: []adminaccess.Rule{{Permissions: []string{"accounts.read", "accounts.update"}, GroupIDs: []int64{1}}},
		},
	}, 9)
	require.NoError(t, err)

	auditRepo := &admitRouteAuditRepo{}
	auditSvc := service.NewAuditLogService(auditRepo, nil)
	auditSvc.Start()

	svc := &admitRouteService{}
	accountHandler := adminhandler.NewAccountHandler(svc, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	auth := middleware.NewAdminAuthMiddleware(nil, service.NewUserService(&admitRouteUsers{}, nil, nil, nil), settings, nil)

	r := gin.New()
	RegisterAdminRoutes(
		r.Group("/api/v1"),
		&handler.Handlers{Admin: &handler.AdminHandlers{Account: accountHandler}},
		auth,
		middleware.NewAuditLogMiddleware(auditSvc),
		middleware.StepUpAuthMiddleware(func(c *gin.Context) { c.Next() }),
		nil,
		nil,
	)

	// 1. Unauthenticated -> 401.
	wUnauth := httptest.NewRecorder()
	r.ServeHTTP(wUnauth, httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/42/admit-cell", nil))
	require.Equal(t, http.StatusUnauthorized, wUnauth.Code)

	// 2. Restricted scoped admin key -> 403 and handler/service not invoked.
	wRestricted := httptest.NewRecorder()
	reqRestricted := httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/42/admit-cell", nil)
	reqRestricted.Header.Set("x-api-key", restrictedKey)
	r.ServeHTTP(wRestricted, reqRestricted)
	require.Equal(t, http.StatusForbidden, wRestricted.Code)
	require.Zero(t, svc.calls)

	// 3. Global Admin API Key -> 200 and audited as admin.accounts.admit_cell.
	wOK := httptest.NewRecorder()
	reqOK := httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/42/admit-cell", nil)
	reqOK.Header.Set("x-api-key", "admin-secret-global-key")
	r.ServeHTTP(wOK, reqOK)
	require.Equal(t, http.StatusOK, wOK.Code, wOK.Body.String())
	require.Equal(t, 1, svc.calls)
	require.Equal(t, int64(42), svc.lastID)
	require.Contains(t, wOK.Body.String(), `"admitted":true`)
	require.Contains(t, wOK.Body.String(), `"already_admitted":false`)
	require.Contains(t, wOK.Body.String(), `"cell_id":"cell-01"`)

	auditSvc.Stop()
	auditRepo.mu.Lock()
	defer auditRepo.mu.Unlock()
	var foundAdmitAudit bool
	for _, entry := range auditRepo.logs {
		if entry.Action == "admin.accounts.admit_cell" && entry.StatusCode == http.StatusOK {
			foundAdmitAudit = true
			break
		}
	}
	require.True(t, foundAdmitAudit, "expected audit log entry with action admin.accounts.admit_cell")
}
