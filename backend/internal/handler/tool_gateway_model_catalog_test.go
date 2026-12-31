//go:build unit

package handler

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/claude"
	middleware2 "github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type claudeCatalogModelItem struct {
	ID          string `json:"id"`
	Type        string `json:"type"`
	DisplayName string `json:"display_name"`
	CreatedAt   string `json:"created_at"`
}

type claudeCatalogListResponse struct {
	Object string                   `json:"object"`
	Data   []claudeCatalogModelItem `json:"data"`
}

func newToolGatewayAccountForCatalogTest(id int64, priority int, extra map[string]any, mapping map[string]any, groupID int64) service.Account {
	mergedExtra := map[string]any{
		"tool_gateway_mode": true,
		"cell_id":           "cell-" + string(rune('a'+id%26)),
		"node_schedulable":  true,
	}
	for k, v := range extra {
		mergedExtra[k] = v
	}
	creds := map[string]any{
		"api_key":  "cell-key-" + mergedExtra["cell_id"].(string),
		"base_url": "https://node.example:8443",
	}
	if mapping != nil {
		creds["model_mapping"] = mapping
	}
	return service.Account{
		ID:            id,
		Name:          "tg-" + mergedExtra["cell_id"].(string),
		Platform:      service.PlatformAnthropic,
		Type:          service.AccountTypeAPIKey,
		Status:        service.StatusActive,
		Schedulable:   true,
		Concurrency:   4,
		Priority:      priority,
		Credentials:   creds,
		Extra:         mergedExtra,
		AccountGroups: []service.AccountGroup{{AccountID: id, GroupID: groupID}},
	}
}

func callModelsEndpointForCatalogTest(t *testing.T, h *GatewayHandler, group *service.Group) claudeCatalogListResponse {
	t.Helper()
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	c.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{Group: group})
	h.Models(c)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var resp claudeCatalogListResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	return resp
}

func catalogItemIDs(items []claudeCatalogModelItem) []string {
	out := make([]string, 0, len(items))
	for _, item := range items {
		out = append(out, item.ID)
	}
	return out
}

func TestToolGatewayModels_ProCatalogPrunesAndPreservesDisplayMetadata(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const groupID int64 = 9501

	proCell := newToolGatewayAccountForCatalogTest(1, 1, map[string]any{
		"auth_mode":         "login",
		"subscription_type": "pro",
	}, nil, groupID)

	h := newGatewayModelsHandlerForTest(&gatewayModelsAccountRepoStub{
		byGroup: map[int64][]service.Account{groupID: {proCell}},
	})
	group := &service.Group{ID: groupID, Platform: service.PlatformAnthropic}

	resp := callModelsEndpointForCatalogTest(t, h, group)
	ids := catalogItemIDs(resp.Data)

	want := []string{
		"claude-opus-4-6",
		"claude-opus-4-7",
		"claude-opus-4-8",
		"claude-opus-5-6",
		"claude-opus-5-5",
		"claude-opus-5",
		"claude-sonnet-5-6",
		"claude-sonnet-5-5",
		"claude-sonnet-5",
		"claude-haiku-5-5",
	}
	require.Equal(t, want, ids)

	for _, forbidden := range []string{
		"claude-fable-5-2",
		"claude-fable-5-1",
		"claude-fable-5",
		"claude-mythos-5-2",
		"claude-opus-4-5-20251101",
		"claude-sonnet-4-5-20250929",
		"claude-haiku-4-5-20251001",
	} {
		require.NotContains(t, ids, forbidden)
	}

	defaultsByID := make(map[string]claude.Model, len(claude.DefaultModels))
	for _, m := range claude.DefaultModels {
		defaultsByID[m.ID] = m
	}
	for _, item := range resp.Data {
		expected := defaultsByID[item.ID]
		require.Equal(t, expected.DisplayName, item.DisplayName, "model=%s must keep DefaultModels display_name", item.ID)
		require.Equal(t, expected.CreatedAt, item.CreatedAt, "model=%s must keep DefaultModels created_at", item.ID)
	}
}

func TestToolGatewayModels_MaxExtraUsageAndMixedEnvCatalog(t *testing.T) {
	gin.SetMode(gin.TestMode)

	t.Run("max tier exposes Fable 5/5.1/5.2 in DefaultModels order and still hides Mythos and 4.5", func(t *testing.T) {
		const groupID int64 = 9502
		maxCell := newToolGatewayAccountForCatalogTest(2, 1, map[string]any{
			"auth_mode":         "login",
			"subscription_type": "max",
		}, nil, groupID)
		h := newGatewayModelsHandlerForTest(&gatewayModelsAccountRepoStub{
			byGroup: map[int64][]service.Account{groupID: {maxCell}},
		})
		resp := callModelsEndpointForCatalogTest(t, h, &service.Group{ID: groupID, Platform: service.PlatformAnthropic})
		want := []string{
			"claude-fable-5-2",
			"claude-fable-5-1",
			"claude-fable-5",
			"claude-opus-4-6",
			"claude-opus-4-7",
			"claude-opus-4-8",
			"claude-opus-5-6",
			"claude-opus-5-5",
			"claude-opus-5",
			"claude-sonnet-5-6",
			"claude-sonnet-5-5",
			"claude-sonnet-5",
			"claude-haiku-5-5",
		}
		require.Equal(t, want, catalogItemIDs(resp.Data))
	})

	t.Run("pro with extra_usage_enabled exposes Fable models", func(t *testing.T) {
		const groupID int64 = 9503
		proExtra := newToolGatewayAccountForCatalogTest(3, 1, map[string]any{
			"auth_mode":           "login",
			"subscription_type":   "pro",
			"extra_usage_enabled": true,
		}, nil, groupID)
		h := newGatewayModelsHandlerForTest(&gatewayModelsAccountRepoStub{
			byGroup: map[int64][]service.Account{groupID: {proExtra}},
		})
		resp := callModelsEndpointForCatalogTest(t, h, &service.Group{ID: groupID, Platform: service.PlatformAnthropic})
		ids := catalogItemIDs(resp.Data)
		require.Contains(t, ids, "claude-fable-5-2")
		require.Contains(t, ids, "claude-fable-5-1")
		require.Contains(t, ids, "claude-fable-5")
		require.NotContains(t, ids, "claude-mythos-5-2")
	})

	t.Run("pro cell plus unmapped env cell exposes non-retired default models", func(t *testing.T) {
		const groupID int64 = 9504
		proCell := newToolGatewayAccountForCatalogTest(4, 1, map[string]any{
			"auth_mode":         "login",
			"subscription_type": "pro",
		}, nil, groupID)
		envCell := newToolGatewayAccountForCatalogTest(5, 2, map[string]any{
			"auth_mode": "env",
		}, nil, groupID)
		h := newGatewayModelsHandlerForTest(&gatewayModelsAccountRepoStub{
			byGroup: map[int64][]service.Account{groupID: {proCell, envCell}},
		})
		resp := callModelsEndpointForCatalogTest(t, h, &service.Group{ID: groupID, Platform: service.PlatformAnthropic})
		want := make([]string, 0, len(claude.DefaultModels))
		for _, id := range claude.DefaultModelIDs() {
			if !service.IsRetiredToolGatewayModel(id) {
				want = append(want, id)
			}
		}
		require.Equal(t, want, catalogItemIDs(resp.Data))
	})

	t.Run("pro cell plus unmapped normal anthropic oauth does not swallow default 16 models", func(t *testing.T) {
		const groupID int64 = 9505
		proCell := newToolGatewayAccountForCatalogTest(6, 1, map[string]any{
			"auth_mode":         "login",
			"subscription_type": "pro",
		}, nil, groupID)
		normalOAuth := service.Account{
			ID:            7,
			Platform:      service.PlatformAnthropic,
			Type:          service.AccountTypeOAuth,
			Status:        service.StatusActive,
			Schedulable:   true,
			AccountGroups: []service.AccountGroup{{AccountID: 7, GroupID: groupID}},
		}
		h := newGatewayModelsHandlerForTest(&gatewayModelsAccountRepoStub{
			byGroup: map[int64][]service.Account{groupID: {proCell, normalOAuth}},
		})
		resp := callModelsEndpointForCatalogTest(t, h, &service.Group{ID: groupID, Platform: service.PlatformAnthropic})
		require.Equal(t, claude.DefaultModelIDs(), catalogItemIDs(resp.Data))
	})

	t.Run("pro cell with group ModelAllowlist does not resurrect Fable from fallback defaults", func(t *testing.T) {
		const groupID int64 = 9506
		proCell := newToolGatewayAccountForCatalogTest(8, 1, map[string]any{
			"auth_mode":         "login",
			"subscription_type": "pro",
		}, nil, groupID)
		h := newGatewayModelsHandlerForTest(&gatewayModelsAccountRepoStub{
			byGroup: map[int64][]service.Account{groupID: {proCell}},
		})
		group := &service.Group{
			ID:       groupID,
			Platform: service.PlatformAnthropic,
			ModelAllowlist: service.GroupModelAllowlist{
				Enabled: true,
				Models:  []string{"claude-fable-5-2", "claude-sonnet-5-5"},
			},
		}
		resp := callModelsEndpointForCatalogTest(t, h, group)
		require.Equal(t, []string{"claude-sonnet-5-5"}, catalogItemIDs(resp.Data))
		require.Equal(t, "Claude Sonnet 5.5", resp.Data[0].DisplayName)
	})

	t.Run("composite group prunes Pro ToolGateway models and keeps display_name", func(t *testing.T) {
		const groupID int64 = 9507
		proCell := newToolGatewayAccountForCatalogTest(9, 1, map[string]any{
			"auth_mode":         "login",
			"subscription_type": "pro",
		}, nil, groupID)
		openAI := service.Account{
			ID:          10,
			Platform:    service.PlatformOpenAI,
			Type:        service.AccountTypeAPIKey,
			Status:      service.StatusActive,
			Schedulable: true,
			Credentials: map[string]any{"model_mapping": map[string]any{"gpt-5.4": "gpt-5.4"}},
		}
		h := newGatewayModelsHandlerForTest(&gatewayModelsAccountRepoStub{
			byGroup: map[int64][]service.Account{groupID: {proCell, openAI}},
		})
		resp := callModelsEndpointForCatalogTest(t, h, &service.Group{ID: groupID, Platform: service.PlatformComposite})
		ids := catalogItemIDs(resp.Data)
		require.Contains(t, ids, "claude-sonnet-5-5")
		require.Contains(t, ids, "gpt-5.4")
		require.NotContains(t, ids, "claude-fable-5-2")
		require.NotContains(t, ids, "claude-mythos-5-2")
		require.NotContains(t, ids, "claude-haiku-4-5-20251001")
		for _, item := range resp.Data {
			if item.ID == "claude-sonnet-5-5" {
				require.Equal(t, "Claude Sonnet 5.5", item.DisplayName)
			}
		}
	})
}

func newCellRoutingTestHandler(t *testing.T, group *service.Group, accounts []*service.Account, ledger cellgateway.CellLedgerPort, reply func(*http.Request) (*http.Response, error)) (*GatewayHandler, *service.APIKey) {
	t.Helper()
	cfg := &config.Config{}
	snap := service.NewSchedulerSnapshotService(&fakeSchedulerCache{accounts: accounts}, nil, nil, nil, nil)
	usage := &openAIWSUsageHandlerUsageLogRepoStub{created: make(chan *service.UsageLog, 10)}
	charges := &compatStreamUsageBillingRepo{}
	slots := service.NewConcurrencyService(&fakeConcurrencyCache{})
	gw := service.NewGatewayService(
		nil, &fakeGroupRepo{group: group}, usage, charges, nil, nil, nil, &stickyWritebackCache{},
		cfg, snap, slots, service.NewBillingService(cfg, nil), nil, nil, nil,
		nodeIngressStub{reply}, &service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
	)
	if ledger != nil {
		gw.SetCellLedger(ledger)
	}
	cache := service.NewBillingCacheService(newHandlerInflightCache(100), nil, nil, nil, nil, nil, cfg, nil)
	t.Cleanup(cache.Stop)
	h := &GatewayHandler{
		gatewayService:      gw,
		billingCacheService: cache,
		cfg:                 cfg,
		maxAccountSwitches:  1,
		concurrencyHelper:   NewConcurrencyHelper(slots, SSEPingFormatClaude, 0),
	}
	key := &service.APIKey{
		ID:      9600,
		UserID:  9601,
		GroupID: &group.ID,
		Group:   group,
		User:    &service.User{ID: 9601, Balance: 100},
	}
	return h, key
}

func postCellMessagesForCatalogTest(h *GatewayHandler, key *service.APIKey, sessionID, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body))
	c.Request.Header = http.Header{
		"Content-Type":             {"application/json"},
		"X-Claude-Code-Session-Id": {sessionID},
		"Anthropic-Version":        {"2023-06-01"},
	}
	c.Set(string(middleware2.ContextKeyAPIKey), key)
	c.Set(string(middleware2.ContextKeyUser), middleware2.AuthSubject{UserID: key.UserID, Concurrency: 4})
	h.Messages(c)
	return w
}

func TestToolGatewayMessages_MixedGroupSkipsProForFableEvenWithPriorityAndAffinity(t *testing.T) {
	gin.SetMode(gin.TestMode)
	group := &service.Group{ID: 9610, Hydrated: true, Platform: service.PlatformAnthropic, Status: service.StatusActive, RateMultiplier: 1}
	proCell := newToolGatewayAccountForCatalogTest(9101, 1, map[string]any{
		"cell_id":           "cell-pro",
		"auth_mode":         "login",
		"subscription_type": "pro",
	}, nil, group.ID)
	maxCell := newToolGatewayAccountForCatalogTest(9102, 10, map[string]any{
		"cell_id":           "cell-max",
		"auth_mode":         "login",
		"subscription_type": "max",
	}, nil, group.ID)

	for _, model := range []string{"claude-fable-5-2", "claude-fable-5-2[1m]"} {
		t.Run(model, func(t *testing.T) {
			var hitKeys []string
			ledger := newAdmittedMemLedger(t, group, &proCell, &maxCell)
			// Strong tenant affinity toward Pro must still be skipped when requesting Fable!
			ledger.SeedSessionBinding(group.ID, 9601, "prior-pro-affinity", proCell.ID)
			h, key := newCellRoutingTestHandler(t, group, []*service.Account{&proCell, &maxCell}, ledger, func(r *http.Request) (*http.Response, error) {
				hitKeys = append(hitKeys, r.Header.Get("X-Api-Key"))
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"id":"msg_max","type":"message","role":"assistant","model":"claude-fable-5-2","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)),
				}, nil
			})
			body := `{"model":"` + model + `","max_tokens":64,"messages":[{"role":"user","content":"hello"}]}`
			w := postCellMessagesForCatalogTest(h, key, "sess-fable-"+model, body)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			require.Equal(t, []string{"cell-key-cell-max"}, hitKeys, "Fable must 100%% skip Pro and route to Max")
		})
	}
}

func TestToolGatewayMessages_PureProRejectsFableMythosAndAdmitsBackgroundHaiku45(t *testing.T) {
	gin.SetMode(gin.TestMode)
	group := &service.Group{ID: 9611, Hydrated: true, Platform: service.PlatformAnthropic, Status: service.StatusActive, RateMultiplier: 1}
	proCell := newToolGatewayAccountForCatalogTest(9111, 1, map[string]any{
		"cell_id":           "cell-pro-only",
		"auth_mode":         "login",
		"subscription_type": "pro",
	}, nil, group.ID)

	for _, rejected := range []string{"claude-fable-5-2", "claude-fable-5-2[1m]", "claude-mythos-5-2"} {
		t.Run("reject "+rejected, func(t *testing.T) {
			upstreamCalls := 0
			ledger := newAdmittedMemLedger(t, group, &proCell)
			h, key := newCellRoutingTestHandler(t, group, []*service.Account{&proCell}, ledger, func(*http.Request) (*http.Response, error) {
				upstreamCalls++
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"id":"msg_unexpected","type":"message","role":"assistant","content":[],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)),
				}, nil
			})
			body := `{"model":"` + rejected + `","max_tokens":64,"messages":[{"role":"user","content":"hello"}]}`
			w := postCellMessagesForCatalogTest(h, key, "sess-reject-"+rejected, body)
			require.NotEqual(t, http.StatusOK, w.Code, "Pro-only group must reject %s", rejected)
			require.Zero(t, upstreamCalls, "Pro Cell must receive 0 upstream requests for %s", rejected)
		})
	}

	for _, haiku := range []string{"claude-haiku-4-5-20251001", "claude-haiku-4-5"} {
		t.Run("admit implicit background "+haiku, func(t *testing.T) {
			upstreamCalls := 0
			ledger := newAdmittedMemLedger(t, group, &proCell)
			h, key := newCellRoutingTestHandler(t, group, []*service.Account{&proCell}, ledger, func(*http.Request) (*http.Response, error) {
				upstreamCalls++
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"id":"msg_haiku","type":"message","role":"assistant","model":"claude-haiku-4-5-20251001","content":[{"type":"text","text":"title"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)),
				}, nil
			})
			body := `{"model":"` + haiku + `","max_tokens":64,"messages":[{"role":"user","content":"Generate a short title"}]}`
			w := postCellMessagesForCatalogTest(h, key, "sess-haiku-"+haiku, body)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			require.Equal(t, 1, upstreamCalls)
		})
	}
}

func TestToolGatewayMessages_BoundCellContinuationNotCutOffBySubscriptionCatalog(t *testing.T) {
	gin.SetMode(gin.TestMode)
	group := &service.Group{ID: 9612, Hydrated: true, Platform: service.PlatformAnthropic, Status: service.StatusActive, RateMultiplier: 1}
	proCell := newToolGatewayAccountForCatalogTest(9121, 1, map[string]any{
		"cell_id":           "cell-bound-pro",
		"auth_mode":         "login",
		"subscription_type": "pro",
	}, nil, group.ID)

	upstreamCalls := 0
	ledger := newAdmittedMemLedger(t, group, &proCell)
	ledger.SeedSessionBinding(group.ID, 9601, "sess-existing-fable", proCell.ID)
	h, key := newCellRoutingTestHandler(t, group, []*service.Account{&proCell}, ledger, func(*http.Request) (*http.Response, error) {
		upstreamCalls++
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"id":"msg_cont","type":"message","role":"assistant","model":"claude-fable-5-2","content":[{"type":"text","text":"continued"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)),
		}, nil
	})
	body := `{"model":"claude-fable-5-2","max_tokens":64,"messages":[{"role":"user","content":"turn 1"},{"role":"assistant","content":"reply 1"},{"role":"user","content":"turn 2"}]}`
	w := postCellMessagesForCatalogTest(h, key, "sess-existing-fable", body)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, 1, upstreamCalls)
}

func TestToolGatewayModels_Sonnet46CutoffAndCodexModelsAndLongContextExpansion(t *testing.T) {
	gin.SetMode(gin.TestMode)

	t.Run("GET /v1/models permanently omits claude-sonnet-4-6 on ToolGateway", func(t *testing.T) {
		const groupID int64 = 9508
		proCell := newToolGatewayAccountForCatalogTest(11, 1, map[string]any{
			"auth_mode":         "login",
			"subscription_type": "pro",
		}, nil, groupID)
		h := newGatewayModelsHandlerForTest(&gatewayModelsAccountRepoStub{
			byGroup: map[int64][]service.Account{groupID: {proCell}},
		})
		resp := callModelsEndpointForCatalogTest(t, h, &service.Group{ID: groupID, Platform: service.PlatformAnthropic})
		ids := catalogItemIDs(resp.Data)
		require.NotContains(t, ids, "claude-sonnet-4-6")
		require.Contains(t, ids, "claude-opus-5-6")
		require.Contains(t, ids, "claude-sonnet-5-6")
		require.Contains(t, ids, "claude-sonnet-5-5")
		require.Len(t, ids, 10)
	})

	t.Run("CodexModels prunes Pro ToolGateway catalog and respects ModelAllowlist", func(t *testing.T) {
		const groupID int64 = 9509
		proCell := newToolGatewayAccountForCatalogTest(12, 1, map[string]any{
			"auth_mode":         "login",
			"subscription_type": "pro",
		}, nil, groupID)
		h := newGatewayModelsHandlerForTest(&gatewayModelsAccountRepoStub{
			byGroup: map[int64][]service.Account{groupID: {proCell}},
		})
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodGet, "/models?client_version=0.147.0", nil)
		c.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{
			Group: &service.Group{
				ID:       groupID,
				Platform: service.PlatformAnthropic,
				ModelAllowlist: service.GroupModelAllowlist{
					Enabled: true,
					Models:  []string{"claude-fable-5-2", "claude-sonnet-5-5"},
				},
			},
		})
		h.CodexModels(c)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var got codexModelsResponseForTest
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
		require.Equal(t, []string{"claude-sonnet-5-5"}, codexModelSlugsForTest(got.Models))
	})

	// CEA-T01 migration note: previously this test asserted ToolGateway Pro Cells
	// synthetically expanded "claude-sonnet-5-5[1m]". Per CEA-01 / CEA-T01, ToolGateway
	// GET /v1/models MUST NOT emit synthetic *[1m] variants (even with persisted 1M
	// upstream_model_metadata snapshots), matching official Anthropic /v1/models.
	t.Run("CEA-T01 ExpandAnthropicLongContextModels emits zero synthetic 1m variants for ToolGateway cells", func(t *testing.T) {
		const groupID int64 = 9510
		proCell := newToolGatewayAccountForCatalogTest(13, 1, map[string]any{
			"auth_mode":         "login",
			"subscription_type": "pro",
		}, nil, groupID)
		proCell.SetUpstreamModelMetadataSnapshot(service.UpstreamModelMetadataSnapshot{
			Models: map[string]service.UpstreamModelMetadata{
				"claude-sonnet-5-5": {ContextWindow: 1_000_000, MaxOutputTokens: 128_000},
				"claude-opus-5-6":   {ContextWindow: 1_000_000, MaxOutputTokens: 128_000},
				"claude-haiku-5-5":  {ContextWindow: 1_000_000, MaxOutputTokens: 128_000},
				"claude-fable-5-2":  {ContextWindow: 1_000_000, MaxOutputTokens: 128_000},
				// Legacy mislabeled snapshot from pre-CEA-T01 sync:
				"claude-haiku-4-5": {ContextWindow: 1_000_000, MaxOutputTokens: 128_000},
			},
		})
		h := newGatewayModelsHandlerForTest(&gatewayModelsAccountRepoStub{
			byGroup: map[int64][]service.Account{groupID: {proCell}},
		})
		resp := callModelsEndpointForCatalogTest(t, h, &service.Group{ID: groupID, Platform: service.PlatformAnthropic})
		ids := catalogItemIDs(resp.Data)
		require.Contains(t, ids, "claude-sonnet-5-5")
		require.Contains(t, ids, "claude-opus-5-6")
		require.Contains(t, ids, "claude-haiku-5-5")
		for _, id := range ids {
			require.False(t, strings.HasSuffix(strings.ToLower(id), "[1m]"),
				"ToolGateway GET /v1/models must not emit synthetic [1m] variant: got %q", id)
		}
		require.NotContains(t, ids, "claude-fable-5-2")
	})

	t.Run("CEA-T01 env ToolGateway cell with legacy 1M metadata snapshot emits zero synthetic 1m variants", func(t *testing.T) {
		const groupID int64 = 9511
		envCell := newToolGatewayAccountForCatalogTest(14, 1, map[string]any{
			"auth_mode": "env",
		}, nil, groupID)
		envCell.SetUpstreamModelMetadataSnapshot(service.UpstreamModelMetadataSnapshot{
			Models: map[string]service.UpstreamModelMetadata{
				"claude-opus-5-6":            {ContextWindow: 1_000_000, MaxOutputTokens: 128_000},
				"claude-sonnet-5-6":          {ContextWindow: 1_000_000, MaxOutputTokens: 128_000},
				"claude-haiku-5-5":           {ContextWindow: 1_000_000, MaxOutputTokens: 128_000},
				"claude-haiku-4-5-20251001":  {ContextWindow: 1_000_000, MaxOutputTokens: 128_000},
				"claude-sonnet-4-5-20250929": {ContextWindow: 1_000_000, MaxOutputTokens: 128_000},
				"claude-opus-4-5-20251101":   {ContextWindow: 1_000_000, MaxOutputTokens: 128_000},
			},
		})
		h := newGatewayModelsHandlerForTest(&gatewayModelsAccountRepoStub{
			byGroup: map[int64][]service.Account{groupID: {envCell}},
		})
		resp := callModelsEndpointForCatalogTest(t, h, &service.Group{ID: groupID, Platform: service.PlatformAnthropic})
		ids := catalogItemIDs(resp.Data)
		require.Contains(t, ids, "claude-opus-5-6")
		require.Contains(t, ids, "claude-haiku-4-5-20251001")
		for _, id := range ids {
			require.False(t, strings.HasSuffix(strings.ToLower(id), "[1m]"),
				"env ToolGateway GET /v1/models must not emit synthetic [1m] variant: got %q", id)
		}
	})

	t.Run("CEA-T01 mixed group skips ToolGateway 1m expansion while preserving non-ToolGateway 1m and explicit static mapping", func(t *testing.T) {
		const groupID int64 = 9512
		tgCell := newToolGatewayAccountForCatalogTest(15, 1, map[string]any{
			"auth_mode":         "login",
			"subscription_type": "pro",
		}, map[string]any{
			"claude-opus-5-6":           "claude-opus-5-6",
			"claude-haiku-5-5":          "claude-haiku-5-5",
			"claude-explicit-alias[1m]": "claude-opus-5-6",
		}, groupID)
		tgCell.SetUpstreamModelMetadataSnapshot(service.UpstreamModelMetadataSnapshot{
			Models: map[string]service.UpstreamModelMetadata{
				"claude-opus-5-6":  {ContextWindow: 1_000_000, MaxOutputTokens: 128_000},
				"claude-haiku-5-5": {ContextWindow: 1_000_000, MaxOutputTokens: 128_000},
			},
		})
		customOAuth := service.Account{
			ID:          16,
			Platform:    service.PlatformAnthropic,
			Type:        service.AccountTypeOAuth,
			Status:      service.StatusActive,
			Schedulable: true,
			Credentials: map[string]any{
				"model_mapping": map[string]any{
					"custom-long-claude": "upstream-long-claude",
				},
			},
			AccountGroups: []service.AccountGroup{{AccountID: 16, GroupID: groupID}},
		}
		customOAuth.SetUpstreamModelMetadataSnapshot(service.UpstreamModelMetadataSnapshot{
			Models: map[string]service.UpstreamModelMetadata{
				"upstream-long-claude": {ContextWindow: 1_000_000, MaxOutputTokens: 128_000},
			},
		})
		h := newGatewayModelsHandlerForTest(&gatewayModelsAccountRepoStub{
			byGroup: map[int64][]service.Account{groupID: {tgCell, customOAuth}},
		})
		resp := callModelsEndpointForCatalogTest(t, h, &service.Group{ID: groupID, Platform: service.PlatformAnthropic})
		ids := catalogItemIDs(resp.Data)
		// ToolGateway-only models must NOT get synthetic [1m].
		require.Contains(t, ids, "claude-opus-5-6")
		require.NotContains(t, ids, "claude-opus-5-6[1m]")
		require.NotContains(t, ids, "claude-haiku-5-5[1m]")
		// Explicit static literal [1m] key configured by admin is preserved.
		require.Contains(t, ids, "claude-explicit-alias[1m]")
		// Non-ToolGateway >= 900k custom mapped model continues to expand [1m].
		require.Contains(t, ids, "custom-long-claude")
		require.Contains(t, ids, "custom-long-claude[1m]")
	})
}

type leaseCountingCellLedger struct {
	*cellgateway.MemCellLedgerAdapter
	leaseCalls atomic.Int32
}

func (l *leaseCountingCellLedger) SelectAndLease(
	ctx context.Context,
	req cellgateway.LeaseRequest,
	fn func(ctx context.Context, seg *cellgateway.ProvisionalSegment) (cellgateway.LeaseDisposition, error),
) error {
	l.leaseCalls.Add(1)
	return l.MemCellLedgerAdapter.SelectAndLease(ctx, req, fn)
}

func TestToolGatewayMessages_PreSelectionB1B2B3AndOrdinaryChannelIsolation(t *testing.T) {
	gin.SetMode(gin.TestMode)
	group := &service.Group{ID: 9620, Hydrated: true, Platform: service.PlatformAnthropic, Status: service.StatusActive, RateMultiplier: 1}
	envCell := newToolGatewayAccountForCatalogTest(9201, 1, map[string]any{
		"cell_id":   "cell-env-b123",
		"auth_mode": "env",
	}, nil, group.ID)

	runPost := func(t *testing.T, sess, body string) (*httptest.ResponseRecorder, int, int) {
		t.Helper()
		upstreamCalls := 0
		ledger := &leaseCountingCellLedger{
			MemCellLedgerAdapter: newAdmittedMemLedger(t, group, &envCell),
		}
		h, key := newCellRoutingTestHandler(t, group, []*service.Account{&envCell}, ledger, func(*http.Request) (*http.Response, error) {
			upstreamCalls++
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"id":"msg_ok","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)),
			}, nil
		})
		w := postCellMessagesForCatalogTest(h, key, sess, body)
		return w, int(ledger.leaseCalls.Load()), upstreamCalls
	}

	t.Run("B2 opus 4.6 enabled and adaptive budget_tokens return 400 with zero Cell lease or upstream call", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			body string
		}{
			{"enabled", `{"model":"claude-opus-4-6","max_tokens":32000,"thinking":{"type":"enabled","budget_tokens":8000},"messages":[{"role":"user","content":"hi"}]}`},
			{"dated_enabled", `{"model":"claude-opus-4-6-20260206","max_tokens":32000,"thinking":{"type":"enabled","budget_tokens":8000},"messages":[{"role":"user","content":"hi"}]}`},
			{"adaptive_budget", `{"model":"claude-opus-4-6","max_tokens":32000,"thinking":{"type":"adaptive","budget_tokens":8000},"messages":[{"role":"user","content":"hi"}]}`},
			{"xhigh", `{"model":"claude-opus-4-6","max_tokens":32000,"output_config":{"effort":"xhigh"},"messages":[{"role":"user","content":"hi"}]}`},
		} {
			w, begins, upstream := runPost(t, "sess-b2-"+tc.name, tc.body)
			require.Equal(t, http.StatusBadRequest, w.Code, "%s: body=%s", tc.name, w.Body.String())
			require.Zero(t, begins, "%s: must allocate 0 Cell leases before rejection", tc.name)
			require.Zero(t, upstream, "%s: must make 0 upstream calls", tc.name)
		}
		w, begins, upstream := runPost(t, "sess-b2-ok", `{"model":"claude-opus-4-6","max_tokens":32000,"thinking":{"type":"adaptive"},"output_config":{"effort":"max"},"messages":[{"role":"user","content":"hi"}]}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, 1, begins)
		require.Equal(t, 1, upstream)
	})

	t.Run("B1 sonnet 5.5 between_tools rejects xhigh max display budget_tokens block_binding pre-selection", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			body string
		}{
			{"xhigh", `{"model":"claude-sonnet-5-5","max_tokens":4096,"thinking":{"type":"between_tools"},"output_config":{"effort":"xhigh"},"messages":[{"role":"user","content":"hi"}]}`},
			{"dotted_xhigh", `{"model":"claude-sonnet-5.5","max_tokens":4096,"thinking":{"type":"between_tools"},"output_config":{"effort":"xhigh"},"messages":[{"role":"user","content":"hi"}]}`},
			{"max", `{"model":"claude-sonnet-5-5","max_tokens":4096,"thinking":{"type":"between_tools"},"output_config":{"effort":"max"},"messages":[{"role":"user","content":"hi"}]}`},
			{"display", `{"model":"claude-sonnet-5-5","max_tokens":4096,"thinking":{"type":"between_tools","display":"updates"},"messages":[{"role":"user","content":"hi"}]}`},
			{"budget", `{"model":"claude-sonnet-5-5","max_tokens":4096,"thinking":{"type":"between_tools","budget_tokens":1024},"messages":[{"role":"user","content":"hi"}]}`},
			{"block_binding", `{"model":"claude-sonnet-5-5","max_tokens":4096,"thinking":{"type":"between_tools","block_binding":"strict"},"messages":[{"role":"user","content":"hi"}]}`},
		} {
			w, begins, upstream := runPost(t, "sess-b1-"+tc.name, tc.body)
			require.Equal(t, http.StatusBadRequest, w.Code, "%s: body=%s", tc.name, w.Body.String())
			require.Zero(t, begins, "%s: must allocate 0 Cell leases", tc.name)
			require.Zero(t, upstream, "%s: must make 0 upstream calls", tc.name)
		}
		w, _, upstream := runPost(t, "sess-b1-ok", `{"model":"claude-sonnet-5.5","max_tokens":4096,"thinking":{"type":"between_tools"},"output_config":{"effort":"high"},"messages":[{"role":"user","content":"hi"}]}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, 1, upstream)
	})

	t.Run("B3 opus-4-5 mythos unlisted claude fail-closed and retired sonnet-4-6", func(t *testing.T) {
		rejects := []struct {
			name string
			body string
		}{
			{"opus45_max", `{"model":"claude-opus-4-5-20251101","max_tokens":4096,"output_config":{"effort":"max"},"messages":[{"role":"user","content":"hi"}]}`},
			{"opus45_adaptive", `{"model":"claude-opus-4-5","max_tokens":4096,"thinking":{"type":"adaptive"},"messages":[{"role":"user","content":"hi"}]}`},
			{"sonnet45_effort", `{"model":"claude-sonnet-4-5-20250929","max_tokens":4096,"output_config":{"effort":"low"},"messages":[{"role":"user","content":"hi"}]}`},
			{"mythos52_disabled", `{"model":"claude-mythos-5-2","max_tokens":4096,"thinking":{"type":"disabled"},"messages":[{"role":"user","content":"hi"}]}`},
			{"mythos_preview_enabled", `{"model":"claude-mythos-preview","max_tokens":32000,"thinking":{"type":"enabled","budget_tokens":8000},"messages":[{"role":"user","content":"hi"}]}`},
			{"mythos_preview_xhigh", `{"model":"claude-mythos-preview","max_tokens":4096,"output_config":{"effort":"xhigh"},"messages":[{"role":"user","content":"hi"}]}`},
			{"unlisted_effort", `{"model":"claude-unknown-9","max_tokens":4096,"output_config":{"effort":"high"},"messages":[{"role":"user","content":"hi"}]}`},
			{"unlisted_disabled", `{"model":"claude-unknown-9","max_tokens":4096,"thinking":{"type":"disabled"},"messages":[{"role":"user","content":"hi"}]}`},
			{"unlisted_enabled", `{"model":"claude-unknown-9","max_tokens":32000,"thinking":{"type":"enabled","budget_tokens":8000},"messages":[{"role":"user","content":"hi"}]}`},
			{"unlisted_adaptive", `{"model":"claude-unknown-9","max_tokens":4096,"thinking":{"type":"adaptive"},"messages":[{"role":"user","content":"hi"}]}`},
			{"unverified_dotted_opus47_xhigh", `{"model":"claude-opus-4.7","max_tokens":4096,"output_config":{"effort":"xhigh"},"messages":[{"role":"user","content":"hi"}]}`},
			{"unverified_dotted_opus46_adaptive", `{"model":"claude-opus-4.6","max_tokens":4096,"thinking":{"type":"adaptive"},"messages":[{"role":"user","content":"hi"}]}`},
			{"unverified_dotted_mythos52_adaptive", `{"model":"claude-mythos-5.2","max_tokens":4096,"thinking":{"type":"adaptive"},"messages":[{"role":"user","content":"hi"}]}`},
			{"unverified_suffix_thinking", `{"model":"claude-opus-5-5-thinking","max_tokens":4096,"thinking":{"type":"adaptive"},"messages":[{"role":"user","content":"hi"}]}`},
			{"adaptive_block_binding", `{"model":"claude-opus-4-6","max_tokens":4096,"thinking":{"type":"adaptive","block_binding":"strict"},"messages":[{"role":"user","content":"hi"}]}`},
			{"adaptive_unknown_field", `{"model":"claude-sonnet-5-5","max_tokens":4096,"thinking":{"type":"adaptive","extra":1},"messages":[{"role":"user","content":"hi"}]}`},
			{"adaptive_invalid_display", `{"model":"claude-sonnet-5-5","max_tokens":4096,"thinking":{"type":"adaptive","display":"verbose"},"messages":[{"role":"user","content":"hi"}]}`},
			{"enabled_missing_budget", `{"model":"claude-haiku-4-5-20251001","max_tokens":32000,"thinking":{"type":"enabled"},"messages":[{"role":"user","content":"hi"}]}`},
			{"enabled_budget_below_min", `{"model":"claude-haiku-4-5-20251001","max_tokens":32000,"thinking":{"type":"enabled","budget_tokens":1023},"messages":[{"role":"user","content":"hi"}]}`},
			{"enabled_budget_ge_max_tokens", `{"model":"claude-haiku-4-5-20251001","max_tokens":8000,"thinking":{"type":"enabled","budget_tokens":8000},"messages":[{"role":"user","content":"hi"}]}`},
			{"enabled_missing_max_tokens", `{"model":"claude-haiku-4-5-20251001","thinking":{"type":"enabled","budget_tokens":8000},"messages":[{"role":"user","content":"hi"}]}`},
			{"retired_sonnet46", `{"model":"claude-sonnet-4-6","max_tokens":4096,"messages":[{"role":"user","content":"hi"}]}`},
		}
		for _, tc := range rejects {
			w, begins, upstream := runPost(t, "sess-b3-"+tc.name, tc.body)
			require.Equal(t, http.StatusBadRequest, w.Code, "%s: body=%s", tc.name, w.Body.String())
			require.Zero(t, begins, "%s: must allocate 0 Cell leases", tc.name)
			require.Zero(t, upstream, "%s: must make 0 upstream calls", tc.name)
		}

		admits := []struct {
			name string
			body string
		}{
			{"opus45_high", `{"model":"claude-opus-4-5-20251101","max_tokens":32000,"thinking":{"type":"enabled","budget_tokens":8000},"output_config":{"effort":"high"},"messages":[{"role":"user","content":"hi"}]}`},
			{"mythos52_xhigh", `{"model":"claude-mythos-5-2","max_tokens":4096,"thinking":{"type":"adaptive"},"output_config":{"effort":"xhigh"},"messages":[{"role":"user","content":"hi"}]}`},
			{"mythos_preview_max", `{"model":"claude-mythos-preview","max_tokens":4096,"thinking":{"type":"adaptive"},"output_config":{"effort":"max"},"messages":[{"role":"user","content":"hi"}]}`},
			{"short_alias_sonnet", `{"model":"sonnet","max_tokens":4096,"thinking":{"type":"adaptive"},"output_config":{"effort":"high"},"messages":[{"role":"user","content":"hi"}]}`},
		}
		for _, tc := range admits {
			w, _, upstream := runPost(t, "sess-b3-ok-"+tc.name, tc.body)
			require.Equal(t, http.StatusOK, w.Code, "%s: body=%s", tc.name, w.Body.String())
			require.Equal(t, 1, upstream, tc.name)
		}
	})

	t.Run("login-mode Pro and Max Cells admit dated -YYYYMMDD snapshots and tier-eligible short aliases", func(t *testing.T) {
		loginGroup := &service.Group{ID: 9621, Hydrated: true, Platform: service.PlatformAnthropic, Status: service.StatusActive, RateMultiplier: 1}
		proCell := newToolGatewayAccountForCatalogTest(9211, 1, map[string]any{
			"cell_id":           "cell-login-pro",
			"auth_mode":         "login",
			"subscription_type": "pro",
		}, nil, loginGroup.ID)
		maxCell := newToolGatewayAccountForCatalogTest(9212, 10, map[string]any{
			"cell_id":           "cell-login-max",
			"auth_mode":         "login",
			"subscription_type": "max",
		}, nil, loginGroup.ID)

		runLoginPost := func(t *testing.T, accounts []*service.Account, sess, body string) (*httptest.ResponseRecorder, []string) {
			t.Helper()
			var hitKeys []string
			ledger := newAdmittedMemLedger(t, loginGroup, accounts...)
			h, key := newCellRoutingTestHandler(t, loginGroup, accounts, ledger, func(r *http.Request) (*http.Response, error) {
				hitKeys = append(hitKeys, r.Header.Get("X-Api-Key"))
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"id":"msg_login_ok","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`)),
				}, nil
			})
			w := postCellMessagesForCatalogTest(h, key, sess, body)
			return w, hitKeys
		}

		for _, tc := range []struct {
			name string
			body string
		}{
			{"pro_dated_sonnet55", `{"model":"claude-sonnet-5-5-20260928","max_tokens":4096,"thinking":{"type":"adaptive"},"output_config":{"effort":"xhigh"},"messages":[{"role":"user","content":"hi"}]}`},
			{"pro_dated_opus46", `{"model":"claude-opus-4-6-20260206","max_tokens":4096,"thinking":{"type":"adaptive"},"output_config":{"effort":"max"},"messages":[{"role":"user","content":"hi"}]}`},
			{"pro_short_sonnet", `{"model":"sonnet","max_tokens":4096,"thinking":{"type":"adaptive"},"output_config":{"effort":"high"},"messages":[{"role":"user","content":"hi"}]}`},
			{"pro_short_opus", `{"model":"opus","max_tokens":4096,"thinking":{"type":"adaptive"},"output_config":{"effort":"high"},"messages":[{"role":"user","content":"hi"}]}`},
			{"pro_short_haiku", `{"model":"haiku","max_tokens":4096,"messages":[{"role":"user","content":"hi"}]}`},
		} {
			w, hits := runLoginPost(t, []*service.Account{&proCell}, "sess-login-"+tc.name, tc.body)
			require.Equal(t, http.StatusOK, w.Code, "%s: body=%s", tc.name, w.Body.String())
			require.Equal(t, []string{"cell-key-cell-login-pro"}, hits, tc.name)
		}

		// Pro-only login group rejects fable short alias and dated fable snapshot.
		for _, tc := range []struct {
			name string
			body string
		}{
			{"pro_reject_short_fable", `{"model":"fable","max_tokens":4096,"messages":[{"role":"user","content":"hi"}]}`},
			{"pro_reject_dated_fable52", `{"model":"claude-fable-5-2-20261109","max_tokens":4096,"messages":[{"role":"user","content":"hi"}]}`},
		} {
			w, hits := runLoginPost(t, []*service.Account{&proCell}, "sess-login-"+tc.name, tc.body)
			require.NotEqual(t, http.StatusOK, w.Code, "%s: Pro must not serve fable", tc.name)
			require.Empty(t, hits, tc.name)
		}

		// Mixed Pro + Max login group routes dated fable-5-2 and short alias fable to Max.
		for _, tc := range []struct {
			name string
			body string
		}{
			{"max_short_fable", `{"model":"fable","max_tokens":4096,"thinking":{"type":"adaptive"},"output_config":{"effort":"high"},"messages":[{"role":"user","content":"hi"}]}`},
			{"max_dated_fable52", `{"model":"claude-fable-5-2-20261109","max_tokens":4096,"thinking":{"type":"adaptive"},"output_config":{"effort":"xhigh"},"messages":[{"role":"user","content":"hi"}]}`},
		} {
			w, hits := runLoginPost(t, []*service.Account{&proCell, &maxCell}, "sess-login-"+tc.name, tc.body)
			require.Equal(t, http.StatusOK, w.Code, "%s: body=%s", tc.name, w.Body.String())
			require.Equal(t, []string{"cell-key-cell-login-max"}, hits, tc.name)
		}
	})

	t.Run("US-15 ordinary non-ToolGateway channels preserve claude-sonnet-4-6 support", func(t *testing.T) {
		normalOAuth := service.Account{
			ID:          9299,
			Platform:    service.PlatformAnthropic,
			Type:        service.AccountTypeOAuth,
			Status:      service.StatusActive,
			Schedulable: true,
		}
		require.True(t, normalOAuth.IsModelSupported("claude-sonnet-4-6"))
		require.Equal(t, []string{"low", "medium", "high", "max"}, claude.EffortLevelsForModel("claude-sonnet-4-6"))
		require.Contains(t, claude.DefaultModelIDs(), "claude-sonnet-4-6")
	})

	t.Run("OBS-C1 strict outer JSON syntax and case parity rejects 400 pre-selection with zero Cell lease", func(t *testing.T) {
		rejects := []struct {
			name string
			body string
		}{
			{"effort_uppercase_HIGH", `{"model":"claude-sonnet-5-5","max_tokens":4096,"output_config":{"effort":"HIGH"},"messages":[{"role":"user","content":"hi"}]}`},
			{"effort_padded_high", `{"model":"claude-sonnet-5-5","max_tokens":4096,"output_config":{"effort":" high "},"messages":[{"role":"user","content":"hi"}]}`},
			{"thinking_type_uppercase_ADAPTIVE", `{"model":"claude-sonnet-5-5","max_tokens":4096,"thinking":{"type":"ADAPTIVE"},"messages":[{"role":"user","content":"hi"}]}`},
			{"thinking_type_padded_adaptive", `{"model":"claude-sonnet-5-5","max_tokens":4096,"thinking":{"type":" adaptive "},"messages":[{"role":"user","content":"hi"}]}`},
			{"output_config_non_object_string", `{"model":"claude-sonnet-5-5","max_tokens":4096,"output_config":"bad","messages":[{"role":"user","content":"hi"}]}`},
			{"output_config_non_object_array", `{"model":"claude-sonnet-5-5","max_tokens":4096,"output_config":[],"messages":[{"role":"user","content":"hi"}]}`},
			{"output_config_unknown_key", `{"model":"claude-sonnet-5-5","max_tokens":4096,"output_config":{"effort":"high","unknown":1},"messages":[{"role":"user","content":"hi"}]}`},
			{"output_config_format_unsupported_type", `{"model":"claude-sonnet-5-5","max_tokens":4096,"output_config":{"format":{"type":"regex","schema":{}}},"messages":[{"role":"user","content":"hi"}]}`},
			{"output_config_format_non_object", `{"model":"claude-sonnet-5-5","max_tokens":4096,"output_config":{"format":"json"},"messages":[{"role":"user","content":"hi"}]}`},
			{"thinking_non_object_string", `{"model":"claude-sonnet-5-5","max_tokens":4096,"thinking":"bad","messages":[{"role":"user","content":"hi"}]}`},
			{"thinking_non_object_array", `{"model":"claude-sonnet-5-5","max_tokens":4096,"thinking":[],"messages":[{"role":"user","content":"hi"}]}`},
		}
		for _, tc := range rejects {
			t.Run(tc.name, func(t *testing.T) {
				w, begins, upstream := runPost(t, "sess-obs-c1-"+tc.name, tc.body)
				require.Equal(t, http.StatusBadRequest, w.Code, "%s: body=%s", tc.name, w.Body.String())
				require.Zero(t, begins, "%s: must allocate 0 provisional Cell leases", tc.name)
				require.Zero(t, upstream, "%s: must make 0 upstream calls", tc.name)
			})
		}
	})
}

func TestDPRT01ToolGatewayModelsMetadataAndSingleModelParity(t *testing.T) {
	gin.SetMode(gin.TestMode)

	callRawList := func(t *testing.T, h *GatewayHandler, group *service.Group) map[string]map[string]any {
		t.Helper()
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		c.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{Group: group})
		h.Models(c)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var payload struct {
			Data []map[string]any `json:"data"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &payload))
		out := make(map[string]map[string]any, len(payload.Data))
		for _, item := range payload.Data {
			id, _ := item["id"].(string)
			require.False(t, strings.HasSuffix(strings.ToLower(id), "[1m]"),
				"ToolGateway GET /v1/models must not emit synthetic [1m] variant: %q", id)
			out[id] = item
		}
		return out
	}

	callRawSingle := func(t *testing.T, h *GatewayHandler, group *service.Group, modelID string) *httptest.ResponseRecorder {
		t.Helper()
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Params = gin.Params{{Key: "model", Value: modelID}}
		c.Request = httptest.NewRequest(http.MethodGet, "/v1/models/"+modelID, nil)
		c.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{Group: group})
		h.Models(c)
		return rec
	}

	assertItemLimits := func(t *testing.T, item map[string]any, wantIn, wantOut int) {
		t.Helper()
		require.NotNil(t, item, "expected model item to be present")
		require.Contains(t, item, "max_input_tokens")
		require.Contains(t, item, "max_tokens")
		require.Equal(t, float64(wantIn), item["max_input_tokens"])
		require.Equal(t, float64(wantOut), item["max_tokens"])
	}

	tiers := []struct {
		name  string
		extra map[string]any
		check map[string][2]int
	}{
		{
			name:  "pro",
			extra: map[string]any{"auth_mode": "login", "subscription_type": "pro"},
			check: map[string][2]int{
				"claude-opus-5-6":   {1000000, 128000},
				"claude-sonnet-5-5": {1000000, 128000},
				"claude-haiku-5-5":  {1000000, 128000},
				"claude-opus-4-6":   {1000000, 128000},
			},
		},
		{
			name:  "max",
			extra: map[string]any{"auth_mode": "login", "subscription_type": "max"},
			check: map[string][2]int{
				"claude-opus-5-6":  {1000000, 128000},
				"claude-fable-5-2": {1000000, 128000},
				"claude-fable-5-1": {1000000, 128000},
				"claude-haiku-5-5": {1000000, 128000},
			},
		},
		{
			name:  "env",
			extra: map[string]any{"auth_mode": "env"},
			check: map[string][2]int{
				"claude-opus-5-6":            {1000000, 128000},
				"claude-mythos-5-2":          {1000000, 128000},
				"claude-haiku-4-5-20251001":  {200000, 64000},
				"claude-sonnet-4-5-20250929": {200000, 64000},
				"claude-opus-4-5-20251101":   {200000, 64000},
			},
		},
	}

	for idx, tier := range tiers {
		t.Run("tier_"+tier.name, func(t *testing.T) {
			groupID := int64(9700 + idx)
			cell := newToolGatewayAccountForCatalogTest(int64(9710+idx), 1, tier.extra, nil, groupID)
			h := newGatewayModelsHandlerForTest(&gatewayModelsAccountRepoStub{
				byGroup: map[int64][]service.Account{groupID: {cell}},
			})
			group := &service.Group{ID: groupID, Platform: service.PlatformAnthropic}
			byID := callRawList(t, h, group)
			for modelID, limits := range tier.check {
				assertItemLimits(t, byID[modelID], limits[0], limits[1])

				singleRec := callRawSingle(t, h, group, modelID)
				require.Equal(t, http.StatusOK, singleRec.Code, singleRec.Body.String())
				var singleItem map[string]any
				require.NoError(t, json.Unmarshal(singleRec.Body.Bytes(), &singleItem))
				require.Equal(t, modelID, singleItem["id"])
				assertItemLimits(t, singleItem, limits[0], limits[1])
			}
		})
	}

	t.Run("legacy opus-4-1 gets 200k/32k and non-claude composite entries omit claude limits", func(t *testing.T) {
		const groupID int64 = 9720
		legacyCell := newToolGatewayAccountForCatalogTest(9721, 1, map[string]any{
			"auth_mode": "env",
		}, map[string]any{
			"claude-opus-4-1-20250805": "claude-opus-4-1-20250805",
			"claude-opus-5-6":          "claude-opus-5-6",
		}, groupID)
		openAI := service.Account{
			ID:          9722,
			Platform:    service.PlatformOpenAI,
			Type:        service.AccountTypeAPIKey,
			Status:      service.StatusActive,
			Schedulable: true,
			Credentials: map[string]any{"model_mapping": map[string]any{"gpt-5.4": "gpt-5.4"}},
		}
		h := newGatewayModelsHandlerForTest(&gatewayModelsAccountRepoStub{
			byGroup: map[int64][]service.Account{groupID: {legacyCell, openAI}},
		})
		group := &service.Group{ID: groupID, Platform: service.PlatformComposite}
		byID := callRawList(t, h, group)
		assertItemLimits(t, byID["claude-opus-4-1-20250805"], 200000, 32000)
		assertItemLimits(t, byID["claude-opus-5-6"], 1000000, 128000)
		require.NotNil(t, byID["gpt-5.4"])
		require.NotContains(t, byID["gpt-5.4"], "max_input_tokens")
		require.NotContains(t, byID["gpt-5.4"], "max_tokens")
	})

	t.Run("GET /api/oauth/usage stays 404 on gateway router", func(t *testing.T) {
		r := gin.New()
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/oauth/usage", nil))
		require.Equal(t, http.StatusNotFound, rec.Code)
	})
}
