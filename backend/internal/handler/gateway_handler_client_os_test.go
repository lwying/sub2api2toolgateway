//go:build unit

package handler

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/pkg/pagination"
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

type countingMultiGroupRepoForClientOS struct {
	mu    sync.Mutex
	byID  map[int64]*service.Group
	calls map[int64]int
}

func newCountingMultiGroupRepoForClientOS(byID map[int64]*service.Group) *countingMultiGroupRepoForClientOS {
	return &countingMultiGroupRepoForClientOS{
		byID:  byID,
		calls: make(map[int64]int),
	}
}

func (r *countingMultiGroupRepoForClientOS) recordAndGet(id int64) (*service.Group, error) {
	r.mu.Lock()
	r.calls[id]++
	g, ok := r.byID[id]
	r.mu.Unlock()
	if !ok || g == nil {
		return nil, service.ErrGroupNotFound
	}
	return g, nil
}

func (r *countingMultiGroupRepoForClientOS) callCount(id int64) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls[id]
}

func (r *countingMultiGroupRepoForClientOS) resetCounts() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = make(map[int64]int)
}

func (r *countingMultiGroupRepoForClientOS) Create(context.Context, *service.Group) error { return nil }
func (r *countingMultiGroupRepoForClientOS) GetByID(_ context.Context, id int64) (*service.Group, error) {
	return r.recordAndGet(id)
}
func (r *countingMultiGroupRepoForClientOS) GetByIDLite(_ context.Context, id int64) (*service.Group, error) {
	return r.recordAndGet(id)
}
func (r *countingMultiGroupRepoForClientOS) Update(context.Context, *service.Group) error { return nil }
func (r *countingMultiGroupRepoForClientOS) Delete(context.Context, int64) error          { return nil }
func (r *countingMultiGroupRepoForClientOS) DeleteCascade(context.Context, int64) ([]int64, error) {
	return nil, nil
}
func (r *countingMultiGroupRepoForClientOS) List(context.Context, pagination.PaginationParams) ([]service.Group, *pagination.PaginationResult, error) {
	return nil, nil, nil
}
func (r *countingMultiGroupRepoForClientOS) ListWithFilters(context.Context, pagination.PaginationParams, string, string, string, *bool) ([]service.Group, *pagination.PaginationResult, error) {
	return nil, nil, nil
}
func (r *countingMultiGroupRepoForClientOS) ListActive(context.Context) ([]service.Group, error) {
	return nil, nil
}
func (r *countingMultiGroupRepoForClientOS) ListActiveByPlatform(context.Context, string) ([]service.Group, error) {
	return nil, nil
}
func (r *countingMultiGroupRepoForClientOS) ExistsByName(context.Context, string) (bool, error) {
	return false, nil
}
func (r *countingMultiGroupRepoForClientOS) GetAccountCount(context.Context, int64) (int64, int64, error) {
	return 0, 0, nil
}
func (r *countingMultiGroupRepoForClientOS) DeleteAccountGroupsByGroupID(context.Context, int64) (int64, error) {
	return 0, nil
}
func (r *countingMultiGroupRepoForClientOS) GetAccountIDsByGroupIDs(context.Context, []int64) ([]int64, error) {
	return nil, nil
}
func (r *countingMultiGroupRepoForClientOS) BindAccountsToGroup(context.Context, int64, []int64) error {
	return nil
}
func (r *countingMultiGroupRepoForClientOS) UpdateSortOrders(context.Context, []service.GroupSortOrderUpdate) error {
	return nil
}

type groupAndPlatformScopedSchedulerCache struct {
	fakeSchedulerCache
	mu           sync.Mutex
	callsByGroup map[int64]int
}

func (f *groupAndPlatformScopedSchedulerCache) GetSnapshot(_ context.Context, bucket service.SchedulerBucket) ([]*service.Account, bool, error) {
	f.mu.Lock()
	if f.callsByGroup == nil {
		f.callsByGroup = make(map[int64]int)
	}
	f.callsByGroup[bucket.GroupID]++
	f.mu.Unlock()

	out := make([]*service.Account, 0, len(f.accounts))
	for _, acc := range f.accounts {
		if acc == nil || acc.Platform != bucket.Platform {
			continue
		}
		for _, gid := range acc.GroupIDs {
			if gid == bucket.GroupID {
				out = append(out, acc)
				break
			}
		}
	}
	return out, true, nil
}

func (f *groupAndPlatformScopedSchedulerCache) groupCalls(groupID int64) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.callsByGroup[groupID]
}

func (f *groupAndPlatformScopedSchedulerCache) resetCounts() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.callsByGroup = make(map[int64]int)
}

func TestGatewayHandlerMessages_InvalidRequestFallbackEnforcesFallbackGroupClientOS(t *testing.T) {
	gin.SetMode(gin.TestMode)

	primaryID := int64(6001)
	fallbackID := int64(6002)

	// Primary group is OS-unrestricted, so ingress GroupClientOS middleware passes it;
	// fallbackGroup restricts to macOS only.
	primaryGroup := &service.Group{
		ID:                              primaryID,
		Name:                            "ag-primary-unrestricted",
		Platform:                        service.PlatformAntigravity,
		SubscriptionType:                service.SubscriptionTypeStandard,
		Status:                          service.StatusActive,
		Hydrated:                        true,
		FallbackGroupIDOnInvalidRequest: &fallbackID,
	}
	fallbackGroup := &service.Group{
		ID:               fallbackID,
		Name:             "ant-fallback-macos-only",
		Platform:         service.PlatformAnthropic,
		SubscriptionType: service.SubscriptionTypeStandard,
		Status:           service.StatusActive,
		Hydrated:         true,
		AllowedClientOS:  []string{service.ClientOSMacOS},
	}

	agAcc := &service.Account{
		ID:          6101,
		Name:        "ag-primary-acc",
		Platform:    service.PlatformAntigravity,
		Type:        service.AccountTypeOAuth,
		Status:      service.StatusActive,
		Schedulable: true,
		Concurrency: 2,
		GroupIDs:    []int64{primaryID},
		Credentials: map[string]any{
			"access_token": "tok-ag",
			"project_id":   "proj-ag",
		},
	}
	fallbackAcc := &service.Account{
		ID:          6201,
		Name:        "ant-fallback-acc",
		Platform:    service.PlatformAnthropic,
		Type:        service.AccountTypeAPIKey,
		Status:      service.StatusActive,
		Schedulable: true,
		Concurrency: 2,
		GroupIDs:    []int64{fallbackID},
		Credentials: map[string]any{
			"api_key":  "sk-ant-fb",
			"base_url": "https://anthropic-fb.example",
		},
	}

	cfg := &config.Config{RunMode: config.RunModeSimple}
	cfg.Security = config.SecurityConfig{URLAllowlist: config.URLAllowlistConfig{Enabled: false}}

	agUpstream := &compositePoolFakeUpstream{
		respond: func(_ compositePoolUpstreamCall, _ int) *http.Response {
			return &http.Response{
				StatusCode: http.StatusBadRequest,
				Header:     http.Header{"X-Request-Id": []string{"req-ptl"}},
				Body:       io.NopCloser(strings.NewReader(`{"error":{"message":"Prompt is too long"}}`)),
			}
		},
	}
	gwUpstream := &compositePoolFakeUpstream{
		respond: func(_ compositePoolUpstreamCall, _ int) *http.Response {
			return anthropicMessagesOKResponse()
		},
	}

	groupRepo := newCountingMultiGroupRepoForClientOS(map[int64]*service.Group{
		primaryID:  primaryGroup,
		fallbackID: fallbackGroup,
	})
	schedCache := &groupAndPlatformScopedSchedulerCache{
		fakeSchedulerCache: fakeSchedulerCache{accounts: []*service.Account{agAcc, fallbackAcc}},
	}
	snap := service.NewSchedulerSnapshotService(schedCache, nil, nil, nil, nil)
	bs := service.NewBillingService(cfg, nil)
	usageRepo := &compositePoolUsageLogRepo{}

	gwSvc := service.NewGatewayService(
		nil, groupRepo, usageRepo, nil, nil, nil, nil, nil, cfg, snap, nil, bs, nil, nil, nil,
		gwUpstream, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
	)
	agSvc := service.NewAntigravityGatewayService(nil, nil, snap, &service.AntigravityTokenProvider{}, nil, agUpstream, nil, nil)
	billingCache := service.NewBillingCacheService(nil, nil, nil, nil, nil, nil, cfg, nil)
	t.Cleanup(billingCache.Stop)

	h := &GatewayHandler{
		gatewayService:            gwSvc,
		antigravityGatewayService: agSvc,
		billingCacheService:       billingCache,
		concurrencyHelper:         NewConcurrencyHelper(service.NewConcurrencyService(&fakeConcurrencyCache{}), SSEPingFormatClaude, 0),
		maxAccountSwitches:        2,
		cfg:                       cfg,
	}

	send := func(stainless, ua, body string) *httptest.ResponseRecorder {
		groupRepo.resetCounts()
		schedCache.resetCounts()
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewReader([]byte(body)))
		req.Header.Set("Content-Type", "application/json")
		if stainless != "" {
			req.Header.Set("X-Stainless-OS", stainless)
		}
		if ua != "" {
			req.Header.Set("User-Agent", ua)
		}
		req = req.WithContext(context.WithValue(req.Context(), ctxkey.Group, primaryGroup))
		c.Request = req
		apiKey := &service.APIKey{
			ID: 1, UserID: 1, GroupID: &primaryID, Group: primaryGroup,
			User: &service.User{ID: 1, Concurrency: 5, Status: service.StatusActive},
		}
		c.Set(string(middleware2.ContextKeyAPIKey), apiKey)
		c.Set(string(middleware2.ContextKeyUser), middleware2.AuthSubject{UserID: 1, Concurrency: 5})
		h.Messages(c)
		return rec
	}

	t.Run("disallowed Windows header rejected at fallback gate before fallback scheduling", func(t *testing.T) {
		rec := send("Windows", "", `{"model":"claude-sonnet-4-5","max_tokens":32,"messages":[{"role":"user","content":"hi"}]}`)
		require.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
		require.Contains(t, rec.Body.String(), "permission_error")
		require.Contains(t, rec.Body.String(), "operating system")
		// Resolved exactly once in PromptTooLong fallback handler (gateway_handler.go:1304)
		// and rejected immediately at gateway_handler.go:1321 without entering fallback retry selection.
		require.Equal(t, 1, groupRepo.callCount(fallbackID), "must reject at fallback OS gate before retry loop re-resolves fallback group")
		require.Zero(t, schedCache.groupCalls(fallbackID), "must not query scheduler snapshot for fallback group")
		require.Empty(t, gwUpstream.snapshot(), "must not forward to fallback upstream")
	})

	t.Run("disallowed OS-only-in-body win32 rejected at fallback gate before fallback scheduling", func(t *testing.T) {
		rec := send("", "custom-cli/1.0", `{"model":"claude-sonnet-4-5","max_tokens":32,"system":"<system-reminder>\nPlatform: win32\n</system-reminder>","messages":[{"role":"user","content":"hi"}]}`)
		require.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
		require.Contains(t, rec.Body.String(), "permission_error")
		require.Equal(t, 1, groupRepo.callCount(fallbackID))
		require.Zero(t, schedCache.groupCalls(fallbackID))
		require.Empty(t, gwUpstream.snapshot())
	})

	t.Run("allowed macOS falls back cleanly and succeeds", func(t *testing.T) {
		rec := send("", "custom-cli/1.0", `{"model":"claude-sonnet-4-5","max_tokens":32,"system":"<system-reminder>\nPlatform: darwin\n</system-reminder>","messages":[{"role":"user","content":"hi"}]}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		require.Positive(t, schedCache.groupCalls(fallbackID))
		require.Len(t, gwUpstream.snapshot(), 1)
	})
}

func TestGatewayHandler_ClaudeCodeOnlyFallbackEnforcesFallbackGroupClientOS(t *testing.T) {
	gin.SetMode(gin.TestMode)

	primaryID := int64(6301)
	fallbackID := int64(6302)

	// Primary group is OS-unrestricted with ClaudeCodeOnly=true -> non-Claude-Code requests
	// fall back to fallbackGroup which restricts AllowedClientOS to ["windows"].
	primaryGroup := &service.Group{
		ID:              primaryID,
		Name:            "cc-only-unrestricted-primary",
		Platform:        service.PlatformAnthropic,
		Status:          service.StatusActive,
		Hydrated:        true,
		ClaudeCodeOnly:  true,
		FallbackGroupID: &fallbackID,
	}
	fallbackGroup := &service.Group{
		ID:              fallbackID,
		Name:            "cc-fallback-windows-only",
		Platform:        service.PlatformAnthropic,
		Status:          service.StatusActive,
		Hydrated:        true,
		AllowedClientOS: []string{service.ClientOSWindows},
	}

	fallbackAcc := &service.Account{
		ID:          6310,
		Name:        "ant-win-fb-acc",
		Platform:    service.PlatformAnthropic,
		Type:        service.AccountTypeAPIKey,
		Status:      service.StatusActive,
		Schedulable: true,
		Concurrency: 2,
		GroupIDs:    []int64{fallbackID},
		Credentials: map[string]any{
			"api_key":  "sk-ant-win-fb",
			"base_url": "https://anthropic-win-fb.example",
		},
	}

	cfg := &config.Config{RunMode: config.RunModeSimple}
	cfg.Security = config.SecurityConfig{URLAllowlist: config.URLAllowlistConfig{Enabled: false}}

	gwUpstream := &compositePoolFakeUpstream{
		respond: func(call compositePoolUpstreamCall, _ int) *http.Response {
			if strings.Contains(call.Path, "count_tokens") {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"input_tokens":12}`)),
				}
			}
			return anthropicMessagesOKResponse()
		},
	}

	groupRepo := newCountingMultiGroupRepoForClientOS(map[int64]*service.Group{
		primaryID:  primaryGroup,
		fallbackID: fallbackGroup,
	})
	schedCache := &groupAndPlatformScopedSchedulerCache{
		fakeSchedulerCache: fakeSchedulerCache{accounts: []*service.Account{fallbackAcc}},
	}
	snap := service.NewSchedulerSnapshotService(schedCache, nil, nil, nil, nil)
	bs := service.NewBillingService(cfg, nil)
	usageRepo := &compositePoolUsageLogRepo{}

	gwSvc := service.NewGatewayService(
		nil, groupRepo, usageRepo, nil, nil, nil, nil, nil, cfg, snap, nil, bs, nil, nil, nil,
		gwUpstream, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
	)
	billingCache := service.NewBillingCacheService(nil, nil, nil, nil, nil, nil, cfg, nil)
	t.Cleanup(billingCache.Stop)

	h := &GatewayHandler{
		gatewayService:      gwSvc,
		billingCacheService: billingCache,
		concurrencyHelper:   NewConcurrencyHelper(service.NewConcurrencyService(&fakeConcurrencyCache{}), SSEPingFormatClaude, 0),
		maxAccountSwitches:  2,
		cfg:                 cfg,
	}

	invoke := func(path, stainless, ua, body string, fn func(*gin.Context)) *httptest.ResponseRecorder {
		schedCache.resetCounts()
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if stainless != "" {
			req.Header.Set("X-Stainless-OS", stainless)
		}
		if ua != "" {
			req.Header.Set("User-Agent", ua)
		}
		req = req.WithContext(context.WithValue(req.Context(), ctxkey.Group, primaryGroup))
		c.Request = req
		apiKey := &service.APIKey{
			ID: 2, UserID: 2, GroupID: &primaryID, Group: primaryGroup,
			User: &service.User{ID: 2, Concurrency: 5, Status: service.StatusActive},
		}
		c.Set(string(middleware2.ContextKeyAPIKey), apiKey)
		c.Set(string(middleware2.ContextKeyUser), middleware2.AuthSubject{UserID: 2, Concurrency: 5})
		fn(c)
		return rec
	}

	t.Run("Messages rejects disallowed header OS with 403 permission_error (not 503)", func(t *testing.T) {
		rec := invoke("/v1/messages", "MacOS", "curl/8.0", `{"model":"claude-sonnet-4-5","max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`, h.Messages)
		require.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
		require.Contains(t, rec.Body.String(), "permission_error")
		require.Zero(t, schedCache.groupCalls(fallbackID))
	})

	t.Run("Messages rejects disallowed OS-only-in-body when headers lack OS with 403", func(t *testing.T) {
		rec := invoke("/v1/messages", "", "custom-sdk/1.0", `{"model":"claude-sonnet-4-5","max_tokens":16,"system":"<env>\nPlatform: darwin\n</env>","messages":[{"role":"user","content":"hi"}]}`, h.Messages)
		require.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
		require.Contains(t, rec.Body.String(), "permission_error")
		require.Zero(t, schedCache.groupCalls(fallbackID))
	})

	t.Run("Messages allows matching OS-only-in-body on fallback group", func(t *testing.T) {
		rec := invoke("/v1/messages", "", "custom-sdk/1.0", `{"model":"claude-sonnet-4-5","max_tokens":16,"system":"<env>\nPlatform: win32\n</env>","messages":[{"role":"user","content":"hi"}]}`, h.Messages)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		require.Positive(t, schedCache.groupCalls(fallbackID))
	})

	t.Run("CountTokens rejects disallowed OS-only-in-body on fallback group with 403", func(t *testing.T) {
		rec := invoke("/v1/messages/count_tokens", "", "custom-sdk/1.0", `{"model":"claude-sonnet-4-5","system":"<env>\nPlatform: darwin\n</env>","messages":[{"role":"user","content":"hi"}]}`, h.CountTokens)
		require.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
		require.Contains(t, rec.Body.String(), "permission_error")
		require.Zero(t, schedCache.groupCalls(fallbackID))
	})

	t.Run("CountTokens allows matching OS-only-in-body on fallback group", func(t *testing.T) {
		rec := invoke("/v1/messages/count_tokens", "", "custom-sdk/1.0", `{"model":"claude-sonnet-4-5","system":"<env>\nPlatform: win32\n</env>","messages":[{"role":"user","content":"hi"}]}`, h.CountTokens)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		require.Contains(t, rec.Body.String(), `"input_tokens":12`)
	})
}
