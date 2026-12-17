//go:build unit

package handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	middleware2 "github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type spyConcurrencyCacheForClientOS struct {
	fakeConcurrencyCache
	userAcquireCalls    int
	accountAcquireCalls int
}

func (s *spyConcurrencyCacheForClientOS) AcquireUserSlot(ctx context.Context, userID int64, maxConcurrency int, requestID string) (bool, error) {
	s.userAcquireCalls++
	return s.fakeConcurrencyCache.AcquireUserSlot(ctx, userID, maxConcurrency, requestID)
}

func (s *spyConcurrencyCacheForClientOS) AcquireAccountSlot(ctx context.Context, accountID int64, maxConcurrency int, requestID string) (bool, error) {
	s.accountAcquireCalls++
	return s.fakeConcurrencyCache.AcquireAccountSlot(ctx, accountID, maxConcurrency, requestID)
}

func TestGatewayHandlerMessages_ClientOSRestriction_RejectsBeforeSlots(t *testing.T) {
	gin.SetMode(gin.TestMode)

	groupID := int64(5001)
	group := &service.Group{
		ID:              groupID,
		Name:            "win-only-messages",
		Platform:        service.PlatformAnthropic,
		Status:          service.StatusActive,
		Hydrated:        true,
		AllowedClientOS: []string{service.ClientOSWindows},
	}

	spyCache := &spyConcurrencyCacheForClientOS{}
	schedulerSnapshot := service.NewSchedulerSnapshotService(&fakeSchedulerCache{}, nil, nil, nil, nil)
	gwSvc := service.NewGatewayService(
		nil, &fakeGroupRepo{group: group},
		nil, nil, nil, nil, nil, nil, nil,
		schedulerSnapshot, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
	)
	cfg := &config.Config{RunMode: config.RunModeSimple}
	billingCacheSvc := service.NewBillingCacheService(nil, nil, nil, nil, nil, nil, cfg, nil)
	defer billingCacheSvc.Stop()

	concurrencySvc := service.NewConcurrencyService(spyCache)
	h := &GatewayHandler{
		gatewayService:           gwSvc,
		billingCacheService:      billingCacheSvc,
		concurrencyHelper:        NewConcurrencyHelper(concurrencySvc, SSEPingFormatClaude, 0),
		maxAccountSwitches:       1,
		maxAccountSwitchesGemini: 1,
	}

	makeReq := func(stainless, ua, body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if stainless != "" {
			req.Header.Set("X-Stainless-OS", stainless)
		}
		if ua != "" {
			req.Header.Set("User-Agent", ua)
		}
		req = req.WithContext(context.WithValue(req.Context(), ctxkey.Group, group))
		c.Request = req
		c.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{
			ID:      77,
			UserID:  88,
			GroupID: &groupID,
			Group:   group,
			User:    &service.User{ID: 88, Concurrency: 5, Status: service.StatusActive},
		})
		c.Set(string(middleware2.ContextKeyUser), middleware2.AuthSubject{UserID: 88, Concurrency: 5})
		h.Messages(c)
		return rec
	}

	// Disallowed OS cases must return 403 permission_error with ZERO slot acquisitions.
	for _, tc := range []struct {
		name      string
		stainless string
		ua        string
		body      string
	}{
		{"macos", "MacOS", "", `{"model":"claude-sonnet-4-6","max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`},
		{"linux", "Linux", "", `{"model":"claude-sonnet-4-6","max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`},
		{"missing headers", "", "", `{"model":"claude-sonnet-4-6","max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`},
		{"conflicting unrecognized stainless", "FreeBSD", "Mozilla/5.0 (Windows NT 10.0; Win64; x64)", `{"model":"claude-sonnet-4-6","max_tokens":16,"system":"Platform: win32\n","messages":[{"role":"user","content":"hi"}]}`},
	} {
		t.Run("reject_"+tc.name, func(t *testing.T) {
			rec := makeReq(tc.stainless, tc.ua, tc.body)
			require.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
			require.Contains(t, rec.Body.String(), "permission_error")
			require.Contains(t, rec.Body.String(), "operating system")
			require.Zero(t, spyCache.userAcquireCalls, "must reject BEFORE acquiring user concurrency slot")
			require.Zero(t, spyCache.accountAcquireCalls, "must reject BEFORE acquiring account slot")
		})
	}

	// Allowed OS via body fallback passes the OS gate and proceeds to acquire user slot.
	rec := makeReq("", "claude-cli/2.1.7 (external, cli)", `{"model":"claude-sonnet-4-6","max_tokens":16,"system":"<system-reminder>\nPlatform: win32\n</system-reminder>","messages":[{"role":"user","content":"hi"}]}`)
	require.NotEqual(t, http.StatusForbidden, rec.Code, rec.Body.String())
	require.Positive(t, spyCache.userAcquireCalls, "allowed OS should pass OS gate and proceed to scheduling")
}

func TestGatewayHandlerCountTokens_ClientOSRestriction_RejectsBeforeAccountSelect(t *testing.T) {
	gin.SetMode(gin.TestMode)

	groupID := int64(5002)
	group := &service.Group{
		ID:              groupID,
		Name:            "mac-only-count-tokens",
		Platform:        service.PlatformAnthropic,
		Status:          service.StatusActive,
		Hydrated:        true,
		AllowedClientOS: []string{service.ClientOSMacOS},
	}

	h, cleanup := newTestGatewayHandler(t, group, nil)
	defer cleanup()

	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	req := httptest.NewRequest(http.MethodPost, "/v1/messages/count_tokens", strings.NewReader(`{"model":"claude-sonnet-4-6","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Stainless-OS", "Windows")
	req = req.WithContext(context.WithValue(req.Context(), ctxkey.Group, group))
	c.Request = req
	c.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{
		ID:      78,
		UserID:  89,
		GroupID: &groupID,
		Group:   group,
		User:    &service.User{ID: 89, Concurrency: 5, Status: service.StatusActive},
	})
	c.Set(string(middleware2.ContextKeyUser), middleware2.AuthSubject{UserID: 89, Concurrency: 5})
	h.CountTokens(c)

	require.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
	require.Contains(t, rec.Body.String(), "permission_error")
	require.Contains(t, rec.Body.String(), "operating system")
}
