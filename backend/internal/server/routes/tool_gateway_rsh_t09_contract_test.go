//go:build unit

package routes

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/handler"
	"github.com/Wei-Shaw/sub2api/internal/pkg/claude"
	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
	servermiddleware "github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

type rshT09ConcurrencyCache struct {
	service.ConcurrencyCache
	userAcquired    atomic.Int64
	userReleased    atomic.Int64
	accountAcquired atomic.Int64
	accountReleased atomic.Int64
}

func (c *rshT09ConcurrencyCache) AcquireUserSlot(context.Context, int64, int, string) (bool, error) {
	c.userAcquired.Add(1)
	return true, nil
}

func (c *rshT09ConcurrencyCache) ReleaseUserSlot(context.Context, int64, string) error {
	c.userReleased.Add(1)
	return nil
}

func (c *rshT09ConcurrencyCache) AcquireAccountSlot(context.Context, int64, int, string) (bool, error) {
	c.accountAcquired.Add(1)
	return true, nil
}

func (c *rshT09ConcurrencyCache) ReleaseAccountSlot(context.Context, int64, string) error {
	c.accountReleased.Add(1)
	return nil
}

func (c *rshT09ConcurrencyCache) GetAccountConcurrency(context.Context, int64) (int, error) {
	return 0, nil
}

func (c *rshT09ConcurrencyCache) GetAccountConcurrencyBatch(_ context.Context, ids []int64) (map[int64]int, error) {
	m := make(map[int64]int, len(ids))
	for _, id := range ids {
		m[id] = 0
	}
	return m, nil
}

func (c *rshT09ConcurrencyCache) IncrementAccountWaitCount(context.Context, int64, int) (bool, error) {
	return true, nil
}
func (c *rshT09ConcurrencyCache) DecrementAccountWaitCount(context.Context, int64) error { return nil }
func (c *rshT09ConcurrencyCache) GetAccountWaitingCount(context.Context, int64) (int, error) {
	return 0, nil
}
func (c *rshT09ConcurrencyCache) IncrementWaitCount(context.Context, int64, int) (bool, error) {
	return true, nil
}
func (c *rshT09ConcurrencyCache) DecrementWaitCount(context.Context, int64) error     { return nil }
func (c *rshT09ConcurrencyCache) GetUserConcurrency(context.Context, int64) (int, error) { return 0, nil }

type rshT09Hold struct {
	accountID     int64
	freshHold     bool
	acceptedOrder int64
	terminalSeen  bool
	toolWait      bool
}

type rshT09Post struct {
	accountID int64
	sessionID string
	ordinal   int64
	accepted  bool
}

type rshT09Waiter struct{}

func (rshT09Waiter) First(context.Context) (bool, error) { return true, nil }
func (rshT09Waiter) Wait(context.Context) error          { return nil }
func (rshT09Waiter) Close()                              {}

type rshT09CellPinStore struct {
	mu         sync.Mutex
	cellIDs    []int64
	nextOrd    int64
	beginCalls int
	holds      map[string]*rshT09Hold
	posts      map[string]*rshT09Post
	bindings   map[string]int64
}

func newRSHT09CellPinStore(ids ...int64) *rshT09CellPinStore {
	return &rshT09CellPinStore{
		cellIDs:  ids,
		holds:    make(map[string]*rshT09Hold),
		posts:    make(map[string]*rshT09Post),
		bindings: make(map[string]int64),
	}
}

func (s *rshT09CellPinStore) seedBoundIdle(sessionID string, accountID int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bindings[sessionID] = accountID
}

func (s *rshT09CellPinStore) seedBoundActiveParent(sessionID string, accountID int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bindings[sessionID] = accountID
	s.holds[sessionID] = &rshT09Hold{
		accountID:     accountID,
		freshHold:     false,
		acceptedOrder: 1,
		toolWait:      true,
	}
}

func (s *rshT09CellPinStore) GroupMode(context.Context, int64, string) (service.CellGroupMode, error) {
	return service.CellGroupDedicated, nil
}

func (s *rshT09CellPinStore) CellIDs(context.Context, int64) ([]int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]int64(nil), s.cellIDs...), nil
}

func (s *rshT09CellPinStore) Lookup(_ context.Context, k service.CellSessionKey) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bindings[k.ID], nil
}

func (s *rshT09CellPinStore) Admitted(context.Context, int64, [32]byte) (bool, error) {
	return true, nil
}

func (s *rshT09CellPinStore) Join(context.Context, int64, int) (service.CellWaiter, error) {
	return rshT09Waiter{}, nil
}

func (s *rshT09CellPinStore) Wake(context.Context, int64) error  { return nil }
func (s *rshT09CellPinStore) Prune(context.Context) error { return nil }

func (s *rshT09CellPinStore) Begin(_ context.Context, p *service.CellPost, _ bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.beginCalls++
	if p.CountOnly {
		return nil
	}
	s.nextOrd++
	h, exists := s.holds[p.Key.ID]
	if !exists {
		h = &rshT09Hold{accountID: p.Account, freshHold: true}
		s.holds[p.Key.ID] = h
		p.CreatedHold = true
	}
	s.posts[p.Fence] = &rshT09Post{
		accountID: p.Account,
		sessionID: p.Key.ID,
		ordinal:   s.nextOrd,
	}
	return nil
}

func (s *rshT09CellPinStore) Accept(_ context.Context, p service.CellPost) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p.CountOnly {
		return nil
	}
	if !p.SideRequest {
		s.bindings[p.Key.ID] = p.Account
	}
	post, ok := s.posts[p.Fence]
	if !ok {
		return nil
	}
	post.accepted = true
	if h, ok := s.holds[p.Key.ID]; ok && post.ordinal > h.acceptedOrder {
		h.acceptedOrder = post.ordinal
		h.freshHold = false
	}
	return nil
}

func (s *rshT09CellPinStore) Finish(_ context.Context, p service.CellPost, rejected bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	post, ok := s.posts[p.Fence]
	if !ok {
		return nil
	}
	delete(s.posts, p.Fence)
	h, ok := s.holds[p.Key.ID]
	if !ok {
		return nil
	}
	if !rejected && post.ordinal == h.acceptedOrder {
		h.terminalSeen = true
	}
	hasRemaining := false
	for _, other := range s.posts {
		if other.accountID == h.accountID && other.sessionID == p.Key.ID {
			hasRemaining = true
			break
		}
	}
	if (h.terminalSeen || (h.acceptedOrder == 0 && h.freshHold)) && !hasRemaining {
		delete(s.holds, p.Key.ID)
	}
	return nil
}

func (s *rshT09CellPinStore) Retain(_ context.Context, p service.CellPost) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.posts, p.Fence)
	return nil
}

func (s *rshT09CellPinStore) ToolWait(_ context.Context, p service.CellPost) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if post, ok := s.posts[p.Fence]; ok {
		delete(s.posts, p.Fence)
		if h, ok := s.holds[p.Key.ID]; ok && h.acceptedOrder == post.ordinal {
			h.toolWait = true
		}
	}
	return nil
}

func (s *rshT09CellPinStore) activeCounts() (begins, holds, posts, bindings int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.beginCalls, len(s.holds), len(s.posts), len(s.bindings)
}

type rshT09UpstreamFunc func(req *http.Request, body []byte, accountID int64) (*http.Response, error)

type rshT09Upstream struct {
	mu    sync.Mutex
	calls []rshT09CapturedCall
	fn    rshT09UpstreamFunc
}

type rshT09CapturedCall struct {
	accountID int64
	method    string
	url       string
	path      string
	rawQuery  string
	header    http.Header
	body      []byte
}

func (u *rshT09Upstream) Do(req *http.Request, _ string, accountID int64, _ int) (*http.Response, error) {
	return u.handle(req, accountID)
}

func (u *rshT09Upstream) DoWithTLS(req *http.Request, _ string, accountID int64, _ int, _ *tlsfingerprint.Profile) (*http.Response, error) {
	return u.handle(req, accountID)
}

func (u *rshT09Upstream) handle(req *http.Request, accountID int64) (*http.Response, error) {
	var body []byte
	if req.Body != nil {
		body, _ = io.ReadAll(req.Body)
	}
	u.mu.Lock()
	u.calls = append(u.calls, rshT09CapturedCall{
		accountID: accountID,
		method:    req.Method,
		url:       req.URL.String(),
		path:      req.URL.Path,
		rawQuery:  req.URL.RawQuery,
		header:    req.Header.Clone(),
		body:      body,
	})
	u.mu.Unlock()
	if u.fn != nil {
		return u.fn(req, body, accountID)
	}
	hdr := make(http.Header)
	hdr.Set("Content-Type", "application/json")
	hdr.Set("X-AGW-Operation-Id", "op-default-ok")
	hdr.Set("X-AGW-Segment-Outcome", "accepted")
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     hdr,
		Body:       io.NopCloser(strings.NewReader(`{"id":"msg_ok","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)),
	}, nil
}

func (u *rshT09Upstream) snapshot() []rshT09CapturedCall {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([]rshT09CapturedCall(nil), u.calls...)
}

const rshT09ValidCustomerKey = "sk-customer-valid-rsh-t09"

type rshT09Harness struct {
	router   *gin.Engine
	gw       *service.GatewayService
	pins     *rshT09CellPinStore
	slots    *rshT09ConcurrencyCache
	upstream *rshT09Upstream
}

func newRSHT09ToolGatewayAccount(id int64, groupID int64, priority int, authMode string, subType string, mapping map[string]any) service.Account {
	cellID := fmt.Sprintf("cell-%d", id)
	creds := map[string]any{
		"api_key":  "cell-key-" + cellID,
		"base_url": "https://node.example:8443",
	}
	if mapping != nil {
		creds["model_mapping"] = mapping
	}
	extra := map[string]any{
		"tool_gateway_mode": true,
		"cell_id":           cellID,
		"node_schedulable":  true,
	}
	if authMode != "" {
		extra["auth_mode"] = authMode
	}
	if subType != "" {
		extra["subscription_type"] = subType
	}
	return service.Account{
		ID:            id,
		Name:          "tg-" + cellID,
		Platform:      service.PlatformAnthropic,
		Type:          service.AccountTypeAPIKey,
		Status:        service.StatusActive,
		Schedulable:   true,
		Concurrency:   4,
		Priority:      priority,
		Credentials:   creds,
		Extra:         extra,
		GroupIDs:      []int64{groupID},
		AccountGroups: []service.AccountGroup{{AccountID: id, GroupID: groupID}},
	}
}

func newRSHT09Harness(t *testing.T, group *service.Group, accounts []service.Account, dedicatedPins bool, fn rshT09UpstreamFunc) *rshT09Harness {
	t.Helper()
	gin.SetMode(gin.TestMode)

	slots := &rshT09ConcurrencyCache{}
	upstream := &rshT09Upstream{fn: fn}
	repo := &compositeDispatchAccountRepo{accounts: accounts}
	groupRepo := &compositeDispatchGroupRepo{group: group}
	compositeResolver := service.NewCompositeRouteResolver(nil)

	cfg := &config.Config{RunMode: config.RunModeSimple}
	cfg.Gateway.MaxBodySize = 1024 * 1024
	cfg.Gateway.TextMaxBodySize = 1024 * 1024
	cfg.Gateway.MaxAccountSwitches = 3

	billingService := service.NewBillingService(cfg, nil)
	billingCache := service.NewBillingCacheService(nil, nil, nil, nil, nil, nil, cfg, nil)
	t.Cleanup(billingCache.Stop)
	concurrencyService := service.NewConcurrencyService(slots)
	deferred := &service.DeferredService{}

	gw := service.NewGatewayService(
		repo, groupRepo, nil, nil, nil, nil, nil, nil, cfg, nil,
		concurrencyService, billingService, nil, billingCache, nil,
		upstream, deferred, nil, nil, nil, nil, nil, nil, nil, nil,
		compositeResolver, nil, nil,
	)

	var pins *rshT09CellPinStore
	if dedicatedPins {
		cellIDs := make([]int64, 0, len(accounts))
		for _, a := range accounts {
			if a.IsToolGateway() {
				cellIDs = append(cellIDs, a.ID)
			}
		}
		pins = newRSHT09CellPinStore(cellIDs...)
		gw.SetCellPins(pins)
	}

	openAIGateway := service.NewOpenAIGatewayService(
		repo, nil, nil, nil, nil, nil, newStickyMemoryGatewayCache(), cfg, nil, concurrencyService,
		billingService, nil, billingCache, upstream, deferred,
		nil, nil, nil, nil, nil, nil, nil,
	)

	handlers := &handler.Handlers{
		Gateway: handler.NewGatewayHandler(
			gw, openAIGateway, nil, nil, nil,
			concurrencyService, billingCache, nil, nil, nil, nil, nil, nil,
			cfg, nil,
		),
		OpenAIGateway: handler.NewOpenAIGatewayHandler(
			openAIGateway, concurrencyService, billingCache, &service.APIKeyService{},
			nil, nil, nil, nil, cfg,
		),
		AsyncImage: handler.NewAsyncImageHandler(nil, nil),
	}

	router := gin.New()
	RegisterGatewayRoutes(
		router,
		handlers,
		servermiddleware.APIKeyAuthMiddleware(func(c *gin.Context) {
			key := strings.TrimSpace(c.GetHeader("X-Api-Key"))
			if key == "" {
				key = strings.TrimSpace(strings.TrimPrefix(c.GetHeader("Authorization"), "Bearer "))
			}
			if key != rshT09ValidCustomerKey {
				c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{
					"type": "error",
					"error": gin.H{
						"type":    "authentication_error",
						"message": "Invalid API key",
					},
				})
				return
			}
			gid := group.ID
			c.Set(string(servermiddleware.ContextKeyAPIKey), &service.APIKey{
				ID:      8801,
				UserID:  8802,
				GroupID: &gid,
				User:    &service.User{ID: 8802, Status: service.StatusActive, Balance: 100},
				Group:   group,
			})
			c.Set(string(servermiddleware.ContextKeyUser), servermiddleware.AuthSubject{UserID: 8802, Concurrency: 4})
			c.Next()
		}),
		nil, nil, nil, nil, compositeResolver, cfg,
	)

	return &rshT09Harness{
		router:   router,
		gw:       gw,
		pins:     pins,
		slots:    slots,
		upstream: upstream,
	}
}

func (h *rshT09Harness) do(method, target, body string, headers map[string]string) *httptest.ResponseRecorder {
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, target, reader)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Anthropic-Version", "2023-06-01")
	req.Header.Set("X-Api-Key", rshT09ValidCustomerKey)
	for k, v := range headers {
		if v == "" {
			req.Header.Del(k)
		} else {
			req.Header.Set(k, v)
		}
	}
	rec := httptest.NewRecorder()
	h.router.ServeHTTP(rec, req)
	return rec
}

func TestRSHT09_C1_ConstantsAndDefaultTestModel(t *testing.T) {
	require.Equal(t, "claude-sonnet-5-5", claude.DefaultTestModel)
	require.Equal(t, "2.1.352", claude.CLICurrentVersion)
	require.True(t, strings.HasPrefix(claude.DefaultHeaders()["User-Agent"], "claude-cli/2.1.352 "))
}

func TestRSHT09_C1_AllModeToolGatewaySonnet46Retirement(t *testing.T) {
	modes := []struct {
		name      string
		authMode  string
		subType   string
		mapping   map[string]any
		allowlist []string
	}{
		{
			name:     "login_pro",
			authMode: "login",
			subType:  "pro",
		},
		{
			name:     "login_max",
			authMode: "login",
			subType:  "max",
		},
		{
			name:     "env_unmapped",
			authMode: "env",
		},
		{
			name:     "explicit_model_mapping_with_allowlist",
			authMode: "env",
			mapping: map[string]any{
				"claude-sonnet-4-6":     "claude-sonnet-4-6",
				"claude-sonnet-4.6":     "claude-sonnet-4-6",
				"legacy-sonnet-46-map":  "claude-sonnet-4-6",
				"claude-sonnet-5-5":     "claude-sonnet-5-5",
			},
			allowlist: []string{"claude-sonnet-4-6", "claude-sonnet-5-5", "legacy-sonnet-46-map"},
		},
	}

	retiredModels := []string{
		"claude-sonnet-4-6",
		"claude-sonnet-4.6",
		"claude-sonnet-4-6[1m]",
		"claude-sonnet-4.6[1M]",
		"claude-sonnet-4-6-20260218",
		"claude-sonnet-4.6-20260218",
	}

	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			group := &service.Group{
				ID:             9801,
				Hydrated:       true,
				Platform:       service.PlatformAnthropic,
				Status:         service.StatusActive,
				RateMultiplier: 1,
			}
			if len(mode.allowlist) > 0 {
				group.ModelAllowlist = service.GroupModelAllowlist{
					Enabled: true,
					Models:  mode.allowlist,
				}
			}
			acct := newRSHT09ToolGatewayAccount(901, group.ID, 1, mode.authMode, mode.subType, mode.mapping)
			acct.SetUpstreamModelMetadataSnapshot(service.UpstreamModelMetadataSnapshot{
				Models: map[string]service.UpstreamModelMetadata{
					"claude-sonnet-4-6": {ContextWindow: 1_000_000},
					"claude-sonnet-5-5": {ContextWindow: 1_000_000},
				},
			})
			h := newRSHT09Harness(t, group, []service.Account{acct}, true, nil)

			// 1. GET /v1/models must omit claude-sonnet-4-6 and any mapped alias targeting it.
			modelsRec := h.do(http.MethodGet, "/v1/models", "", nil)
			require.Equal(t, http.StatusOK, modelsRec.Code, modelsRec.Body.String())
			var listResp struct {
				Data []struct {
					ID string `json:"id"`
				} `json:"data"`
			}
			require.NoError(t, json.Unmarshal(modelsRec.Body.Bytes(), &listResp))
			gotIDs := make([]string, 0, len(listResp.Data))
			for _, item := range listResp.Data {
				gotIDs = append(gotIDs, item.ID)
			}
			require.Contains(t, gotIDs, "claude-sonnet-5-5")
			for _, forbidden := range []string{"claude-sonnet-4-6", "claude-sonnet-4.6", "claude-sonnet-4-6[1m]", "legacy-sonnet-46-map"} {
				require.NotContains(t, gotIDs, forbidden)
			}

			// 2. POST /v1/messages, /v1/messages/count_tokens, and /v1/messages/evaluate_safeguards
			// must reject retired sonnet-4-6 variants with HTTP 400 BEFORE acquiring any hold or concurrency slot.
			modelsToReject := append([]string{}, retiredModels...)
			if mode.mapping != nil {
				modelsToReject = append(modelsToReject, "legacy-sonnet-46-map")
			}
			for _, retired := range modelsToReject {
				for _, path := range []string{"/v1/messages", "/v1/messages/count_tokens", "/v1/messages/evaluate_safeguards"} {
					groupNoAllowlist := *group
					groupNoAllowlist.ModelAllowlist = service.GroupModelAllowlist{}
					hReq := newRSHT09Harness(t, &groupNoAllowlist, []service.Account{acct}, true, nil)

					body := fmt.Sprintf(`{"model":%q,"max_tokens":64,"messages":[{"role":"user","content":"hello"}]}`, retired)
					rec := hReq.do(http.MethodPost, path, body, map[string]string{
						"X-Claude-Code-Session-Id": "sess-retired-check",
					})
					require.Equal(t, http.StatusBadRequest, rec.Code, "mode=%s path=%s model=%s body=%s", mode.name, path, retired, rec.Body.String())
					require.Equal(t, "invalid_request_error", gjson.GetBytes(rec.Body.Bytes(), "error.type").String())
					require.Empty(t, hReq.upstream.snapshot(), "retired model must never reach Cell")
					begins, holds, posts, bindings := hReq.pins.activeCounts()
					require.Zero(t, begins, "retired model must be rejected before CellPinStore.Begin")
					require.Zero(t, holds)
					require.Zero(t, posts)
					require.Zero(t, bindings)
					require.Zero(t, hReq.slots.userAcquired.Load(), "retired model must be rejected before user concurrency slot")
					require.Zero(t, hReq.slots.accountAcquired.Load(), "retired model must be rejected before account concurrency slot")
				}
			}
		})
	}

	t.Run("non_toolgateway_anthropic_passthrough_unaffected", func(t *testing.T) {
		group := &service.Group{
			ID:             9802,
			Hydrated:       true,
			Platform:       service.PlatformAnthropic,
			Status:         service.StatusActive,
			RateMultiplier: 1,
		}
		nonTG := service.Account{
			ID:          902,
			Name:        "ordinary-anthropic-key",
			Platform:    service.PlatformAnthropic,
			Type:        service.AccountTypeAPIKey,
			Status:      service.StatusActive,
			Schedulable: true,
			Concurrency: 4,
			Credentials: map[string]any{
				"api_key":  "sk-ant-api03-dummy",
				"base_url": "https://api.anthropic.com",
			},
			Extra: map[string]any{
				"anthropic_passthrough": true,
			},
			GroupIDs:      []int64{group.ID},
			AccountGroups: []service.AccountGroup{{AccountID: 902, GroupID: group.ID}},
		}
		h := newRSHT09Harness(t, group, []service.Account{nonTG}, false, func(_ *http.Request, _ []byte, _ int64) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"id":"msg_non_tg","type":"message","role":"assistant","model":"claude-sonnet-4-6","content":[{"type":"text","text":"still works"}],"stop_reason":"end_turn","usage":{"input_tokens":4,"output_tokens":2}}`)),
			}, nil
		})
		modelsRec := h.do(http.MethodGet, "/v1/models", "", nil)
		require.Equal(t, http.StatusOK, modelsRec.Code)
		require.Contains(t, modelsRec.Body.String(), `"claude-sonnet-4-6"`)

		msgRec := h.do(http.MethodPost, "/v1/messages", `{"model":"claude-sonnet-4-6","max_tokens":32,"messages":[{"role":"user","content":"hi"}]}`, nil)
		require.Equal(t, http.StatusOK, msgRec.Code, msgRec.Body.String())
		require.Len(t, h.upstream.snapshot(), 1)
	})
}

func TestRSHT09_C4_ReadOnlyCapabilityCheckAndVerbatimBodySHA256(t *testing.T) {
	group := &service.Group{
		ID:             9810,
		Hydrated:       true,
		Platform:       service.PlatformAnthropic,
		Status:         service.StatusActive,
		RateMultiplier: 1,
	}
	maxLoginCell := newRSHT09ToolGatewayAccount(910, group.ID, 1, "login", "max", nil)

	rejectedCases := []struct {
		name string
		body string
	}{
		{"opus_5_5_disabled", `{"model":"claude-opus-5-5","max_tokens":1024,"thinking":{"type":"disabled"},"messages":[{"role":"user","content":"hi"}]}`},
		{"opus_5.5_disabled", `{"model":"claude-opus-5.5","max_tokens":1024,"thinking":{"type":"disabled"},"messages":[{"role":"user","content":"hi"}]}`},
		{"sonnet_5_5_disabled", `{"model":"claude-sonnet-5-5","max_tokens":1024,"thinking":{"type":"disabled"},"messages":[{"role":"user","content":"hi"}]}`},
		{"sonnet_5.5_disabled", `{"model":"claude-sonnet-5.5","max_tokens":1024,"thinking":{"type":"disabled"},"messages":[{"role":"user","content":"hi"}]}`},
		{"haiku_5_5_disabled", `{"model":"claude-haiku-5-5","max_tokens":1024,"thinking":{"type":"disabled"},"messages":[{"role":"user","content":"hi"}]}`},
		{"haiku_5.5_disabled", `{"model":"claude-haiku-5.5","max_tokens":1024,"thinking":{"type":"disabled"},"messages":[{"role":"user","content":"hi"}]}`},
		{"fable_5_2_disabled", `{"model":"claude-fable-5-2","max_tokens":1024,"thinking":{"type":"disabled"},"messages":[{"role":"user","content":"hi"}]}`},
		{"fable_5.2_disabled", `{"model":"claude-fable-5.2","max_tokens":1024,"thinking":{"type":"disabled"},"messages":[{"role":"user","content":"hi"}]}`},
		{"fable_5_1_disabled", `{"model":"claude-fable-5-1","max_tokens":1024,"thinking":{"type":"disabled"},"messages":[{"role":"user","content":"hi"}]}`},
		{"fable_5.1_disabled", `{"model":"claude-fable-5.1","max_tokens":1024,"thinking":{"type":"disabled"},"messages":[{"role":"user","content":"hi"}]}`},
		{"fable_5_disabled", `{"model":"claude-fable-5","max_tokens":1024,"thinking":{"type":"disabled"},"messages":[{"role":"user","content":"hi"}]}`},
		{"opus_5_5_between_tools", `{"model":"claude-opus-5-5","max_tokens":1024,"thinking":{"type":"between_tools"},"messages":[{"role":"user","content":"hi"}]}`},
		{"haiku_5_5_between_tools", `{"model":"claude-haiku-5-5","max_tokens":1024,"thinking":{"type":"between_tools"},"messages":[{"role":"user","content":"hi"}]}`},
		{"sonnet_5_5_between_tools_xhigh", `{"model":"claude-sonnet-5-5","max_tokens":1024,"thinking":{"type":"between_tools"},"output_config":{"effort":"xhigh"},"messages":[{"role":"user","content":"hi"}]}`},
		{"opus_4_6_xhigh", `{"model":"claude-opus-4-6","max_tokens":1024,"output_config":{"effort":"xhigh"},"messages":[{"role":"user","content":"hi"}]}`},
		{"haiku_4_5_xhigh", `{"model":"claude-haiku-4-5-20251001","max_tokens":1024,"output_config":{"effort":"xhigh"},"messages":[{"role":"user","content":"hi"}]}`},
		{"sonnet_5_disabled_xhigh", `{"model":"claude-sonnet-5","max_tokens":1024,"thinking":{"type":"disabled"},"output_config":{"effort":"xhigh"},"messages":[{"role":"user","content":"hi"}]}`},
	}

	for _, tc := range rejectedCases {
		t.Run("reject_"+tc.name, func(t *testing.T) {
			h := newRSHT09Harness(t, group, []service.Account{maxLoginCell}, true, nil)
			rec := h.do(http.MethodPost, "/v1/messages", tc.body, map[string]string{
				"X-Claude-Code-Session-Id": "sess-cap-reject-" + tc.name,
			})
			require.Equal(t, http.StatusBadRequest, rec.Code, "case=%s body=%s", tc.name, rec.Body.String())
			require.Equal(t, "invalid_request_error", gjson.GetBytes(rec.Body.Bytes(), "error.type").String())
			require.Empty(t, h.upstream.snapshot(), "invalid capability request must not reach Cell")
			begins, holds, posts, _ := h.pins.activeCounts()
			require.Zero(t, begins)
			require.Zero(t, holds)
			require.Zero(t, posts)
			require.Zero(t, h.slots.userAcquired.Load())
			require.Zero(t, h.slots.accountAcquired.Load())
		})
	}

	// Also verify sonnet-4-5 / 4.5 xhigh rejection on env-mode ToolGateway Cell.
	t.Run("reject_sonnet_4_5_effort_on_env_cell", func(t *testing.T) {
		envCell := newRSHT09ToolGatewayAccount(911, group.ID, 1, "env", "", nil)
		for _, m := range []string{"claude-sonnet-4-5", "claude-sonnet-4.5", "claude-opus-4-5"} {
			h := newRSHT09Harness(t, group, []service.Account{envCell}, true, nil)
			body := fmt.Sprintf(`{"model":%q,"max_tokens":1024,"output_config":{"effort":"xhigh"},"messages":[{"role":"user","content":"hi"}]}`, m)
			rec := h.do(http.MethodPost, "/v1/messages", body, map[string]string{
				"X-Claude-Code-Session-Id": "sess-45-xhigh",
			})
			require.Equal(t, http.StatusBadRequest, rec.Code, "model=%s body=%s", m, rec.Body.String())
			require.Empty(t, h.upstream.snapshot())
		}
	})

	admittedXHighModels := []string{
		"claude-opus-5-5", "claude-opus-5.5",
		"claude-opus-5",
		"claude-opus-4-8", "claude-opus-4.8",
		"claude-opus-4-7",
		"claude-sonnet-5-5", "claude-sonnet-5.5",
		"claude-sonnet-5",
		"claude-haiku-5-5", "claude-haiku-5.5",
		"claude-fable-5-2", "claude-fable-5.2",
		"claude-fable-5-1", "claude-fable-5.1",
		"claude-fable-5",
	}

	for _, m := range admittedXHighModels {
		t.Run("admit_xhigh_"+m, func(t *testing.T) {
			h := newRSHT09Harness(t, group, []service.Account{maxLoginCell}, true, nil)
			// Deliberately eccentric whitespace & key order to prove zero JSON re-serialization!
			rawBody := "{\n  \"messages\" : [ { \"role\":\"user\", \"content\" : \"verify verbatim\" } ],\n  \"model\": \"" + m + "\",\n  \"thinking\": { \"type\": \"adaptive\", \"display\": \"updates\" },\n  \"output_config\": { \"effort\": \"xhigh\" },\n  \"max_tokens\": 128000\n}\n"
			rec := h.do(http.MethodPost, "/v1/messages", rawBody, map[string]string{
				"X-Claude-Code-Session-Id": "sess-xhigh-" + m,
			})
			require.Equal(t, http.StatusOK, rec.Code, "model=%s body=%s", m, rec.Body.String())
			calls := h.upstream.snapshot()
			require.Len(t, calls, 1)
			require.Equal(t, sha256.Sum256([]byte(rawBody)), sha256.Sum256(calls[0].body), "forwarded wire body SHA-256 must be 100%% unchanged")
		})
	}

	for _, m := range []string{"claude-sonnet-5-5", "claude-sonnet-5.5"} {
		t.Run("admit_between_tools_"+m, func(t *testing.T) {
			h := newRSHT09Harness(t, group, []service.Account{maxLoginCell}, true, nil)
			rawBody := "{ \"thinking\": {\"type\":\"between_tools\"}, \"output_config\":{\"effort\":\"medium\"}, \"model\":\"" + m + "\", \"max_tokens\": 4096, \"messages\":[{\"role\":\"user\",\"content\":\"hi\"}] }\n"
			rec := h.do(http.MethodPost, "/v1/messages", rawBody, map[string]string{
				"X-Claude-Code-Session-Id": "sess-bt-" + m,
			})
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			calls := h.upstream.snapshot()
			require.Len(t, calls, 1)
			require.Equal(t, sha256.Sum256([]byte(rawBody)), sha256.Sum256(calls[0].body))
		})
	}
}

func TestRSHT09_C3_MessagesSubpathAuthHeaderSanitizationAndFailover(t *testing.T) {
	group := &service.Group{
		ID:             9820,
		Hydrated:       true,
		Platform:       service.PlatformAnthropic,
		Status:         service.StatusActive,
		RateMultiplier: 1,
	}
	cellA := newRSHT09ToolGatewayAccount(921, group.ID, 1, "login", "max", nil)
	cellB := newRSHT09ToolGatewayAccount(922, group.ID, 2, "login", "max", nil)

	// 1. Unauthenticated / bad API Key on /v1/messages/* must return 401.
	t.Run("unauthenticated_subpaths_return_401", func(t *testing.T) {
		h := newRSHT09Harness(t, group, []service.Account{cellA, cellB}, true, nil)
		for _, path := range []string{
			"/v1/messages/evaluate_safeguards",
			"/v1/messages/threads/thr_01/messages",
			"/v1/messages/batches?beta=true",
		} {
			rec := h.do(http.MethodPost, path, `{"model":"claude-sonnet-5-5","messages":[{"role":"user","content":"hi"}]}`, map[string]string{
				"X-Api-Key": "invalid-customer-key",
			})
			require.Equal(t, http.StatusUnauthorized, rec.Code, "path=%s body=%s", path, rec.Body.String())
			require.Empty(t, h.upstream.snapshot())
		}
	})

	// 2. Path traversal / non-conforming subpaths must be blocked at edge with 404 before reaching Cells.
	t.Run("path_traversal_blocked_at_edge", func(t *testing.T) {
		h := newRSHT09Harness(t, group, []service.Account{cellA, cellB}, true, nil)
		for _, badPath := range []string{
			"/v1/messages/..%2fadmin",
			"/v1/messages/%2e%2e/admin",
			"/v1/messages//evaluate_safeguards",
			`/v1/messages/evaluate\..\..\admin`,
			"/v1/messages/evaluate_safeguards%2f..",
		} {
			rec := h.do(http.MethodPost, badPath, `{"model":"claude-sonnet-5-5"}`, nil)
			require.Equal(t, http.StatusNotFound, rec.Code, "path=%s body=%s", badPath, rec.Body.String())
			require.Empty(t, h.upstream.snapshot(), "path=%s must never reach Cell", badPath)
			begins, _, _, _ := h.pins.activeCounts()
			require.Zero(t, begins)
		}
	})

	// 3. Fresh turn-1 failover on 503 + refused_before_start -> Ready Cell B 400/404 + refused_before_start
	// with spoofed X-AGW-* request stripping, zero X-AGW-* response leak, verbatim body SHA-256, and atomic hold/slot release.
	subpaths := []struct {
		name       string
		target     string
		wantPath   string
		wantQuery  string
		cellBCode  int
		cellBBody  string
		sessionHdr string
		rawBody    string
	}{
		{
			name:       "evaluate_safeguards_400_with_session",
			target:     "/v1/messages/evaluate_safeguards?beta=true",
			wantPath:   "/v1/messages/evaluate_safeguards",
			wantQuery:  "beta=true",
			cellBCode:  http.StatusBadRequest,
			cellBBody:  `{"type":"error","error":{"type":"invalid_request_error","message":"evaluate_safeguards is not supported by this gateway"}}`,
			sessionHdr: "sess-subpath-eval-1",
			rawBody:    `{ "model":"claude-sonnet-5-5", "tool_name":"Bash", "input":{"command":"ls -la"} }` + "\n",
		},
		{
			name:       "threads_subpath_404_headerless_and_modelless",
			target:     "/v1/messages/threads/thr_abc123/messages?beta=true",
			wantPath:   "/v1/messages/threads/thr_abc123/messages",
			wantQuery:  "beta=true",
			cellBCode:  http.StatusNotFound,
			cellBBody:  `{"type":"error","error":{"type":"not_found_error","message":"unsupported_subpath"}}`,
			sessionHdr: "",
			rawBody:    `{"thread":{"type":"create"},"messages":[{"role":"user","content":"thread turn"}]}` + "\n",
		},
		{
			name:       "batches_subpath_400_with_model",
			target:     "/v1/messages/batches",
			wantPath:   "/v1/messages/batches",
			wantQuery:  "",
			cellBCode:  http.StatusBadRequest,
			cellBBody:  `{"type":"error","error":{"type":"invalid_request_error","message":"message batches are not supported"}}`,
			sessionHdr: "sess-subpath-batch-1",
			rawBody:    `{"model":"claude-sonnet-5-5","requests":[{"custom_id":"req-1"}]}` + "\n",
		},
	}

	for _, sp := range subpaths {
		t.Run(sp.name, func(t *testing.T) {
			h := newRSHT09Harness(t, group, []service.Account{cellA, cellB}, true, func(req *http.Request, _ []byte, accountID int64) (*http.Response, error) {
				if accountID == cellA.ID {
					// Cell A is !Ready -> returns 503 + refused_before_start
					hdr := make(http.Header)
					hdr.Set("Content-Type", "application/json")
					hdr.Set("X-AGW-Operation-Id", "op-cell-a-unready")
					hdr.Set("X-AGW-Segment-Outcome", "refused_before_start")
					return &http.Response{
						StatusCode: http.StatusServiceUnavailable,
						Header:     hdr,
						Body:       io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"api_error","message":"gateway_unready"}}`)),
					}, nil
				}
				// Cell B is Ready -> returns honest 400 or 404 + refused_before_start
				hdr := make(http.Header)
				hdr.Set("Content-Type", "application/json")
				hdr.Set("X-AGW-Operation-Id", "op-cell-b-ready")
				hdr.Set("X-AGW-Segment-Outcome", "refused_before_start")
				hdr.Set("X-AGW-Turn-Terminal", "true")
				return &http.Response{
					StatusCode: sp.cellBCode,
					Header:     hdr,
					Body:       io.NopCloser(strings.NewReader(sp.cellBBody)),
				}, nil
			})

			reqHeaders := map[string]string{
				// Spoofed internal X-AGW-* headers that MUST be stripped at ingress!
				"X-AGW-Segment-Outcome":        "accepted",
				"X-AGW-Turn-Terminal":          "true",
				"X-AGW-Operation-Id":           "spoofed-client-op",
				"X-AGW-Billable-Usage":         `{"input_tokens":9999,"output_tokens":9999}`,
				"X-AGW-Ingress-Auth-Refused":   "cell_key",
				"X-AGW-Internal-Search-Worker": "1",
				"X-Agw-Pinned-Cell":            "cell-999",
			}
			if sp.sessionHdr != "" {
				reqHeaders["X-Claude-Code-Session-Id"] = sp.sessionHdr
			}

			rec := h.do(http.MethodPost, sp.target, sp.rawBody, reqHeaders)
			require.Equal(t, sp.cellBCode, rec.Code, "body=%s", rec.Body.String())

			calls := h.upstream.snapshot()
			require.Len(t, calls, 2, "must fail over from !Ready Cell A to Ready Cell B")
			require.Equal(t, cellA.ID, calls[0].accountID)
			require.Equal(t, cellB.ID, calls[1].accountID)

			for idx, call := range calls {
				require.Equal(t, sp.wantPath, call.path, "hop=%d", idx)
				require.Equal(t, sp.wantQuery, call.rawQuery, "hop=%d", idx)
				require.Equal(t, sha256.Sum256([]byte(sp.rawBody)), sha256.Sum256(call.body), "hop=%d wire body SHA-256", idx)
				for k := range call.header {
					if strings.HasPrefix(strings.ToLower(k), "x-agw-") && !strings.EqualFold(k, "X-AGW-Branch") {
						t.Fatalf("hop=%d leaked spoofed request header %s=%v to Cell", idx, k, call.header.Values(k))
					}
				}
			}

			// External client response must contain zero X-AGW-* headers.
			for k := range rec.Header() {
				require.False(t, strings.HasPrefix(strings.ToLower(k), "x-agw-"), "response leaked internal header %s", k)
			}
			require.Equal(t, "req_op-cell-b-ready", rec.Header().Get("x-request-id"))

			// Both Cell A and Cell B provisional holds, run_posts, bindings, and concurrency slots must be 0.
			begins, holds, posts, bindings := h.pins.activeCounts()
			require.Equal(t, 2, begins)
			require.Zero(t, holds, "all provisional holds across Cell A and Cell B must be released")
			require.Zero(t, posts, "all run_posts across Cell A and Cell B must be released")
			require.Zero(t, bindings, "refused subpath must never pin session to Cell A or Cell B")
			require.Equal(t, h.slots.userAcquired.Load(), h.slots.userReleased.Load(), "user slot must be released")
			require.Equal(t, h.slots.accountAcquired.Load(), h.slots.accountReleased.Load(), "account slots must be released")

			// A subpath 404 must NOT poison claude-sonnet-5-5 in /v1/models!
			modelsRec := h.do(http.MethodGet, "/v1/models", "", nil)
			require.Equal(t, http.StatusOK, modelsRec.Code)
			require.Contains(t, modelsRec.Body.String(), `"claude-sonnet-5-5"`)
		})
	}

	// 4. Pinned existing session_id continuation on /v1/messages/<subpath> must NEVER hop across Cells.
	for _, activeParent := range []bool{false, true} {
		modeName := "pinned_idle"
		if activeParent {
			modeName = "pinned_active_parent"
		}
		t.Run("bound_session_never_hops_"+modeName, func(t *testing.T) {
			h := newRSHT09Harness(t, group, []service.Account{cellA, cellB}, true, func(_ *http.Request, _ []byte, _ int64) (*http.Response, error) {
				hdr := make(http.Header)
				hdr.Set("Content-Type", "application/json")
				hdr.Set("X-AGW-Segment-Outcome", "refused_before_start")
				return &http.Response{
					StatusCode: http.StatusServiceUnavailable,
					Header:     hdr,
					Body:       io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"api_error","message":"gateway_unready"}}`)),
				}, nil
			})
			if activeParent {
				h.pins.seedBoundActiveParent("pinned-sess-subpath", cellA.ID)
			} else {
				h.pins.seedBoundIdle("pinned-sess-subpath", cellA.ID)
			}

			rec := h.do(http.MethodPost, "/v1/messages/evaluate_safeguards", `{"model":"claude-sonnet-5-5","tool":"Bash"}`, map[string]string{
				"X-Claude-Code-Session-Id": "pinned-sess-subpath",
			})
			require.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())
			calls := h.upstream.snapshot()
			require.Len(t, calls, 1, "pinned session must never hop to Cell B")
			require.Equal(t, cellA.ID, calls[0].accountID)
			_, holds, posts, bindings := h.pins.activeCounts()
			require.Zero(t, posts)
			require.Equal(t, 1, bindings)
			if activeParent {
				require.Equal(t, 1, holds, "active parent run hold must survive subpath refusal")
			} else {
				require.Zero(t, holds, "temporary fresh hold on idle bound session must be released")
			}
		})
	}

	// 5. Coexistence with /v1/messages/count_tokens?beta=true.
	t.Run("count_tokens_coexists_cleanly", func(t *testing.T) {
		h := newRSHT09Harness(t, group, []service.Account{cellA}, true, func(_ *http.Request, _ []byte, _ int64) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"input_tokens":42}`)),
			}, nil
		})
		rec := h.do(http.MethodPost, "/v1/messages/count_tokens?beta=true", `{"model":"claude-sonnet-5-5","messages":[{"role":"user","content":"count me"}]}`, map[string]string{
			"X-Claude-Code-Session-Id": "sess-count-coexist",
		})
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		require.Equal(t, int64(42), gjson.GetBytes(rec.Body.Bytes(), "input_tokens").Int())
		calls := h.upstream.snapshot()
		require.Len(t, calls, 1)
		require.Equal(t, "/v1/messages/count_tokens", calls[0].path)
		require.Equal(t, "beta=true", calls[0].rawQuery)
	})

	// 6. Non-ToolGateway platforms reject non-count_tokens /v1/messages/* subpaths with 404 (never executing /v1/messages).
	t.Run("non_toolgateway_rejects_subpath_with_404", func(t *testing.T) {
		nonTGGroup := &service.Group{
			ID:             9821,
			Hydrated:       true,
			Platform:       service.PlatformAnthropic,
			Status:         service.StatusActive,
			RateMultiplier: 1,
		}
		nonTG := service.Account{
			ID:          929,
			Name:        "ordinary-anthropic-key",
			Platform:    service.PlatformAnthropic,
			Type:        service.AccountTypeAPIKey,
			Status:      service.StatusActive,
			Schedulable: true,
			Concurrency: 4,
			Credentials: map[string]any{"api_key": "sk-ant-api03-dummy", "base_url": "https://api.anthropic.com"},
			Extra:       map[string]any{"anthropic_passthrough": true},
			GroupIDs:    []int64{nonTGGroup.ID},
			AccountGroups: []service.AccountGroup{{AccountID: 929, GroupID: nonTGGroup.ID}},
		}
		h := newRSHT09Harness(t, nonTGGroup, []service.Account{nonTG}, false, nil)
		rec := h.do(http.MethodPost, "/v1/messages/evaluate_safeguards", `{"model":"claude-sonnet-5-5","messages":[{"role":"user","content":"hi"}]}`, nil)
		require.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
		require.Equal(t, "not_found_error", gjson.GetBytes(rec.Body.Bytes(), "error.type").String())
		require.Empty(t, h.upstream.snapshot())
	})

	// 7. Negotiable "speed":"fast" on /v1/messages: !Ready Cell A 503 + refused_before_start fails over
	// to Ready Cell B 400 + X-Should-Retry: false + refused_before_start, preserving verbatim body SHA-256
	// and releasing all holds/slots atomically.
	t.Run("speed_fast_negotiable_refusal_failover_and_preserve_400", func(t *testing.T) {
		rawSpeedBody := `{ "model": "claude-sonnet-5-5", "speed": "fast", "max_tokens": 1024, "messages": [{"role":"user","content":"fast turn"}] }` + "\n"
		h := newRSHT09Harness(t, group, []service.Account{cellA, cellB}, true, func(_ *http.Request, _ []byte, accountID int64) (*http.Response, error) {
			hdr := make(http.Header)
			hdr.Set("Content-Type", "application/json")
			hdr.Set("X-AGW-Segment-Outcome", "refused_before_start")
			if accountID == cellA.ID {
				hdr.Set("X-AGW-Operation-Id", "op-speed-unready")
				return &http.Response{
					StatusCode: http.StatusServiceUnavailable,
					Header:     hdr,
					Body:       io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"api_error","message":"gateway_unready"}}`)),
				}, nil
			}
			hdr.Set("X-AGW-Operation-Id", "op-speed-ready")
			hdr.Set("X-Should-Retry", "false")
			return &http.Response{
				StatusCode: http.StatusBadRequest,
				Header:     hdr,
				Body:       io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"invalid_request_error","message":"fast speed mode is not supported"}}`)),
			}, nil
		})
		rec := h.do(http.MethodPost, "/v1/messages", rawSpeedBody, map[string]string{
			"X-Claude-Code-Session-Id": "sess-speed-fast-1",
		})
		require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
		require.Equal(t, "false", rec.Header().Get("X-Should-Retry"))
		require.Equal(t, "invalid_request_error", gjson.GetBytes(rec.Body.Bytes(), "error.type").String())
		calls := h.upstream.snapshot()
		require.Len(t, calls, 2)
		require.Equal(t, sha256.Sum256([]byte(rawSpeedBody)), sha256.Sum256(calls[0].body))
		require.Equal(t, sha256.Sum256([]byte(rawSpeedBody)), sha256.Sum256(calls[1].body))
		begins, holds, posts, bindings := h.pins.activeCounts()
		require.Equal(t, 2, begins)
		require.Zero(t, holds)
		require.Zero(t, posts)
		require.Zero(t, bindings)
	})
}

type rshT09IdentityCache struct {
	fp       *service.Fingerprint
	maskedID string
}

func (c *rshT09IdentityCache) GetFingerprint(context.Context, int64) (*service.Fingerprint, error) {
	return c.fp, nil
}
func (c *rshT09IdentityCache) SetFingerprint(_ context.Context, _ int64, fp *service.Fingerprint) error {
	c.fp = fp
	return nil
}
func (c *rshT09IdentityCache) GetMaskedSessionID(context.Context, int64) (string, error) {
	return c.maskedID, nil
}
func (c *rshT09IdentityCache) SetMaskedSessionID(_ context.Context, _ int64, id string) error {
	c.maskedID = id
	return nil
}

func TestRSHT09_C2_OAuthMetadataUserIDPreservesCCEntrypoint(t *testing.T) {
	const (
		origDev  = "a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2"
		newDev   = "deadbeef00112233445566778899aabbccddeeff00112233445566778899aabb"
		origSess = "123e4567-e89b-12d3-a456-426614174000"
		newAcct  = "550e8400-e29b-41d4-a716-446655440000"
		ua       = "claude-cli/2.1.352 (external, sdk-cli)"
	)

	idSvc := service.NewIdentityService(&rshT09IdentityCache{})

	for _, entrypoint := range []string{"claude-desktop", "sdk-cli", "cli", "claude_code.v2-1", strings.Repeat("a", 64)} {
		for _, masking := range []bool{false, true} {
			t.Run(fmt.Sprintf("preserve_%s_masking_%t", entrypoint[:min(16, len(entrypoint))], masking), func(t *testing.T) {
				rawUID := fmt.Sprintf(`{"device_id":%q,"account_uuid":"","session_id":%q,"cc_entrypoint":%q}`, origDev, origSess, entrypoint)
				body, err := json.Marshal(map[string]any{
					"model":    "claude-sonnet-5-5",
					"metadata": map[string]any{"user_id": rawUID},
					"messages": []map[string]any{{"role": "user", "content": "hi"}},
				})
				require.NoError(t, err)

				acct := &service.Account{
					ID:       77,
					Platform: service.PlatformAnthropic,
					Type:     service.AccountTypeOAuth,
					Extra:    map[string]any{"session_id_masking_enabled": masking},
				}
				rewritten, err := idSvc.RewriteUserIDWithMasking(context.Background(), body, acct, newAcct, newDev, ua)
				require.NoError(t, err)

				gotUID := gjson.GetBytes(rewritten, "metadata.user_id").String()
				require.NotEmpty(t, gotUID)
				var decoded map[string]any
				require.NoError(t, json.Unmarshal([]byte(gotUID), &decoded))
				require.Len(t, decoded, 4, "rewritten JSON metadata.user_id must preserve 4th key cc_entrypoint: %s", gotUID)
				require.Equal(t, newDev, decoded["device_id"])
				require.Equal(t, newAcct, decoded["account_uuid"])
				require.NotEmpty(t, decoded["session_id"])
				require.NotEqual(t, origSess, decoded["session_id"])
				require.Equal(t, entrypoint, decoded["cc_entrypoint"])
			})
		}
	}

	malformedCases := []struct {
		name        string
		rawEntryVal string
	}{
		{"too_long_65", `"` + strings.Repeat("x", 65) + `"`},
		{"empty_string", `""`},
		{"contains_space", `"sdk cli"`},
		{"contains_slash", `"sdk/cli"`},
		{"contains_colon", `"sdk:cli"`},
		{"non_ascii", `"客户端"`},
		{"nested_object", `{"nested":"evil"}`},
		{"array_value", `["sdk-cli"]`},
		{"number_value", `12345`},
	}

	for _, tc := range malformedCases {
		t.Run("drop_malformed_"+tc.name, func(t *testing.T) {
			rawUID := fmt.Sprintf(`{"device_id":%q,"account_uuid":"","session_id":%q,"cc_entrypoint":%s,"extra_key":"drop_me"}`, origDev, origSess, tc.rawEntryVal)
			body, err := json.Marshal(map[string]any{
				"model":    "claude-sonnet-5-5",
				"metadata": map[string]any{"user_id": rawUID},
			})
			require.NoError(t, err)

			rewritten, err := idSvc.RewriteUserID(body, 77, newAcct, newDev, ua)
			require.NoError(t, err)

			gotUID := gjson.GetBytes(rewritten, "metadata.user_id").String()
			var decoded map[string]any
			require.NoError(t, json.Unmarshal([]byte(gotUID), &decoded))
			require.Len(t, decoded, 3, "malformed cc_entrypoint and unknown extra keys must be omitted: %s", gotUID)
			require.Equal(t, newDev, decoded["device_id"])
			require.Equal(t, newAcct, decoded["account_uuid"])
			require.NotContains(t, decoded, "cc_entrypoint")
			require.NotContains(t, decoded, "extra_key")
		})
	}
}
