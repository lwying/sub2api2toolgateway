//go:build unit

package admin

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type clientOSAdminServiceStub struct {
	*stubAdminService
	groups map[int64]*service.Group
	nextID int64
}

func newClientOSAdminServiceStub() *clientOSAdminServiceStub {
	return &clientOSAdminServiceStub{
		stubAdminService: newStubAdminService(),
		groups:           map[int64]*service.Group{},
		nextID:           100,
	}
}

func (s *clientOSAdminServiceStub) CreateGroup(_ context.Context, input *service.CreateGroupInput) (*service.Group, error) {
	normalized, err := service.NormalizeAllowedClientOS(input.AllowedClientOS)
	if err != nil {
		return nil, infraerrors.Newf(http.StatusBadRequest, "INVALID_ALLOWED_CLIENT_OS", "%v", err)
	}
	s.nextID++
	g := &service.Group{
		ID:              s.nextID,
		Name:            input.Name,
		Platform:        service.NormalizeGroupPlatform(input.Platform),
		Status:          service.StatusActive,
		RateMultiplier:  1.0,
		AllowedClientOS: normalized,
	}
	s.groups[g.ID] = g
	return g, nil
}

func (s *clientOSAdminServiceStub) UpdateGroup(_ context.Context, id int64, input *service.UpdateGroupInput) (*service.Group, error) {
	g, ok := s.groups[id]
	if !ok {
		return nil, service.ErrGroupNotFound
	}
	if input.AllowedClientOS != nil {
		normalized, err := service.NormalizeAllowedClientOS(*input.AllowedClientOS)
		if err != nil {
			return nil, infraerrors.Newf(http.StatusBadRequest, "INVALID_ALLOWED_CLIENT_OS", "%v", err)
		}
		g.AllowedClientOS = normalized
	}
	return g, nil
}

func TestGroupHandler_AllowedClientOS_CreateUpdateAndValidation(t *testing.T) {
	gin.SetMode(gin.TestMode)
	stub := newClientOSAdminServiceStub()
	h := NewGroupHandler(stub, nil, nil)
	router := gin.New()
	router.POST("/api/v1/admin/groups", h.Create)
	router.PUT("/api/v1/admin/groups/:id", h.Update)

	// 1. Create with mixed-case duplicate OS names -> 200, normalized & deduped
	createReq := httptest.NewRequest(http.MethodPost, "/api/v1/admin/groups", bytes.NewBufferString(`{
		"name": "win-group",
		"platform": "anthropic",
		"allowed_client_os": ["Windows", "windows"]
	}`))
	createReq.Header.Set("Content-Type", "application/json")
	createRec := httptest.NewRecorder()
	router.ServeHTTP(createRec, createReq)
	require.Equal(t, http.StatusOK, createRec.Code, createRec.Body.String())

	var createResp struct {
		Code int `json:"code"`
		Data struct {
			ID              int64    `json:"id"`
			AllowedClientOS []string `json:"allowed_client_os"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(createRec.Body.Bytes(), &createResp))
	require.Equal(t, []string{"windows"}, createResp.Data.AllowedClientOS)

	// 2. Create with invalid OS -> 400
	badCreateReq := httptest.NewRequest(http.MethodPost, "/api/v1/admin/groups", bytes.NewBufferString(`{
		"name": "bad-group",
		"platform": "openai",
		"allowed_client_os": ["ios"]
	}`))
	badCreateReq.Header.Set("Content-Type", "application/json")
	badCreateRec := httptest.NewRecorder()
	router.ServeHTTP(badCreateRec, badCreateReq)
	require.Equal(t, http.StatusBadRequest, badCreateRec.Code, badCreateRec.Body.String())

	// 3. Update to clear back to [] -> 200 and returns [] (not null)
	clearReq := httptest.NewRequest(http.MethodPut, "/api/v1/admin/groups/101", bytes.NewBufferString(`{
		"allowed_client_os": []
	}`))
	clearReq.Header.Set("Content-Type", "application/json")
	clearRec := httptest.NewRecorder()
	router.ServeHTTP(clearRec, clearReq)
	require.Equal(t, http.StatusOK, clearRec.Code, clearRec.Body.String())
	require.Contains(t, clearRec.Body.String(), `"allowed_client_os":[]`)

	// 4. Update with invalid OS -> 400
	badUpdateReq := httptest.NewRequest(http.MethodPut, "/api/v1/admin/groups/101", bytes.NewBufferString(`{
		"allowed_client_os": ["solaris"]
	}`))
	badUpdateReq.Header.Set("Content-Type", "application/json")
	badUpdateRec := httptest.NewRecorder()
	router.ServeHTTP(badUpdateRec, badUpdateReq)
	require.Equal(t, http.StatusBadRequest, badUpdateRec.Code, badUpdateRec.Body.String())
}
