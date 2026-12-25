//go:build unit

package handler

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	adminhandler "github.com/Wei-Shaw/sub2api/internal/handler/admin"
	"github.com/Wei-Shaw/sub2api/internal/repository"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type csrT07LiveLedgerAccountRepo struct {
	service.AccountRepository
	ledger *cellgateway.MemCellLedgerAdapter
}

func (r *csrT07LiveLedgerAccountRepo) GetByID(ctx context.Context, id int64) (*service.Account, error) {
	ca, err := r.ledger.GetAccount(ctx, id)
	if err != nil || ca == nil {
		return nil, service.ErrAccountNotFound
	}
	return sqdT06CellAccountToService(ca), nil
}

type csrT07SlotConcurrencyCache struct {
	fakeConcurrencyCache
	mu      sync.Mutex
	active  map[int64]int
	maxSeen int
}

func (c *csrT07SlotConcurrencyCache) AcquireAccountSlot(_ context.Context, accountID int64, maxConcurrency int, _ string) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.active == nil {
		c.active = make(map[int64]int)
	}
	if maxConcurrency > c.maxSeen {
		c.maxSeen = maxConcurrency
	}
	if c.active[accountID] >= maxConcurrency {
		return false, nil
	}
	c.active[accountID]++
	return true, nil
}

func (c *csrT07SlotConcurrencyCache) ReleaseAccountSlot(_ context.Context, accountID int64, _ string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.active[accountID] > 0 {
		c.active[accountID]--
	}
	return nil
}

func (c *csrT07SlotConcurrencyCache) GetAccountConcurrency(_ context.Context, accountID int64) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.active[accountID], nil
}

func (c *csrT07SlotConcurrencyCache) GetAccountConcurrencyBatch(_ context.Context, accountIDs []int64) (map[int64]int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[int64]int, len(accountIDs))
	for _, id := range accountIDs {
		out[id] = c.active[id]
	}
	return out, nil
}

// TestCSRT07_CrossRepoRealTLSPoolStormHeaderTimeoutAndZeroEvictionSeal wires
// the real Admin sync handler, real repository.NewHTTPUpstream TLS connection
// pool, real GatewayHandler, and real AccountTestService against a live TLS
// mock Node Ingress/Cell server to prove:
//  1. Sync payload {concurrency:3, max_scopes:9, max_main_sessions:3} yields
//     accounts.concurrency == 3 and ToolGateway transport pool == 36 with
//     1900s ResponseHeaderTimeout (not cut off by generic 1s timeout).
//  2. While 3 slow streams hold live TCP sockets, 4+ concurrent subagents,
//     health probes, and /v1/models sync complete smoothly with ZERO TCP
//     head-of-line starvation and 100% X-AGW-* header stripping.
//  3. A 4th concurrent distinct fresh main session is still strictly gated by
//     Account.Concurrency == 3.
func TestCSRT07_CrossRepoRealTLSPoolStormHeaderTimeoutAndZeroEvictionSeal(t *testing.T) {
	gin.SetMode(gin.TestMode)

	releaseSlow := make(chan struct{})
	var releaseOnce sync.Once
	closeSlow := func() { releaseOnce.Do(func() { close(releaseSlow) }) }
	defer closeSlow()

	var slowMainsEntered atomic.Int32
	allThreeMainsEntered := make(chan struct{})
	var blockBoundMain atomic.Bool

	cellServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/models":
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-AGW-Operation-Id", "op-tls-models")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"data":[{"id":"claude-sonnet-5-5"}]}`)
		case "/v1/messages":
			sid := r.Header.Get(cellgateway.ClaudeCodeSessionHeader)
			agentID := r.Header.Get("X-Claude-Code-Agent-Id")
			// Simulate queued subagent waiting 1.15s for headers (exceeds generic 1s ResponseHeaderTimeout;
			// must succeed because ToolGateway profile aligns ResponseHeaderTimeout to 1900s).
			if agentID == "sub-1-slow-header" {
				select {
				case <-r.Context().Done():
					return
				case <-time.After(1150 * time.Millisecond):
				}
			}
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set(cellgateway.SegmentOutcomeHeader, "accepted")
			w.Header().Set(cellgateway.TurnTerminalHeader, "true")
			w.Header().Set(cellgateway.OperationIDHeader, "op-tls-"+sid+"-"+agentID)
			w.Header().Set(cellgateway.BillableUsageHeader, `{"input_tokens":10,"output_tokens":5}`)
			w.WriteHeader(http.StatusOK)
			flusher, _ := w.(http.Flusher)

			isBusyMain := agentID == "" && (strings.HasPrefix(sid, "tls-main-busy-") || (sid == "tls-main-bound" && blockBoundMain.Load()))
			if isBusyMain {
				_, _ = io.WriteString(w, ": keepalive\n\n")
				if flusher != nil {
					flusher.Flush()
				}
				if slowMainsEntered.Add(1) == 3 {
					close(allThreeMainsEntered)
				}
				select {
				case <-releaseSlow:
				case <-r.Context().Done():
					return
				}
			}
			_, _ = io.WriteString(w,
				"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_tls\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude-sonnet-5-5\",\"content\":[],\"stop_reason\":null,\"usage\":{\"input_tokens\":10,\"output_tokens\":1}}}\n\n"+
					"event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n"+
					"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"OK\"}}\n\n"+
					"event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n"+
					": agw-billable-usage {\"input_tokens\":10,\"output_tokens\":5}\n\n"+
					"event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\",\"stop_sequence\":null},\"usage\":{\"output_tokens\":5}}\n\n"+
					"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
			)
			if flusher != nil {
				flusher.Flush()
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer cellServer.Close()

	// Write the TLS server's ephemeral CA certificate so real repository.NewHTTPUpstream trusts it.
	caPath := filepath.Join(t.TempDir(), "cell-ca.pem")
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cellServer.Certificate().Raw})
	require.NoError(t, os.WriteFile(caPath, caPEM, 0o600))

	const (
		groupID int64 = 980
		userID  int64 = 981
	)
	cfg := &config.Config{}
	cfg.RunMode = config.RunModeSimple
	cfg.Default.RateMultiplier = 1
	cfg.Totp.EncryptionKey = strings.Repeat("42", 32)
	cfg.Totp.EncryptionKeyConfigured = true
	cfg.Gateway.ConnectionPoolIsolation = config.ConnectionPoolIsolationAccountProxy
	cfg.Gateway.MaxConnsPerHost = 1024
	cfg.Gateway.ResponseHeaderTimeout = 1 // Generic 1s timeout; ToolGateway profile must enforce 1900s!
	cfg.Gateway.ToolGatewayCAFile = caPath
	cfg.Security.URLAllowlist = config.URLAllowlistConfig{
		Enabled:           true,
		AllowPrivateHosts: true,
		UpstreamHosts:     []string{"127.0.0.1"},
	}

	group := &service.Group{
		ID:             groupID,
		Hydrated:       true,
		Name:           "tg-csr-t07-tls",
		Platform:       service.PlatformAnthropic,
		Status:         service.StatusActive,
		RateMultiplier: 1,
	}
	ledger := cellgateway.NewMemCellLedgerAdapter()
	ledger.PutGroup(cellgateway.MemGroup{ID: group.ID, Name: group.Name, Platform: group.Platform})
	cg := cellgateway.New(cfg, ledger, nil)

	httpUpstream := repository.NewHTTPUpstream(cfg)
	slotCache := &csrT07SlotConcurrencyCache{}
	slots := service.NewConcurrencyService(slotCache)

	adminSvc := service.NewAdminService(
		cfg, nil, &sqdT06AdminGroupRepo{group: group}, nil, nil, nil, nil, nil,
		nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
	)
	adminSvc.(interface{ SetCellGateway(cellgateway.Turnstile) }).SetCellGateway(cg)
	adminH := adminhandler.NewAccountHandler(adminSvc, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)

	snap := service.NewSchedulerSnapshotService(&sqdT06LiveLedgerSchedulerCache{ledger: ledger, groupID: group.ID}, nil, nil, nil, nil)
	usage := &openAIWSUsageHandlerUsageLogRepoStub{created: make(chan *service.UsageLog, 32)}
	charges := &compatStreamUsageBillingRepo{}
	gwSvc := service.NewGatewayService(
		nil, &fakeGroupRepo{group: group}, usage, charges, nil, nil, nil, &stickyWritebackCache{},
		cfg, snap, slots, service.NewBillingService(cfg, nil), nil, nil, nil,
		httpUpstream, &service.DeferredService{}, nil, nil, nil, nil, nil,
		nil, nil, nil, nil, nil, nil,
	)
	gwSvc.SetCellGateway(cg)
	gwSvc.SetCellLedger(ledger)

	testSvc := service.NewAccountTestService(&csrT07LiveLedgerAccountRepo{ledger: ledger}, nil, nil, nil, nil, httpUpstream, cfg, nil)

	billingCache := service.NewBillingCacheService(newHandlerInflightCache(100), nil, nil, nil, nil, nil, cfg, nil)
	t.Cleanup(billingCache.Stop)

	gwH := &GatewayHandler{
		gatewayService:      gwSvc,
		billingCacheService: billingCache,
		cfg:                 cfg,
		maxAccountSwitches:  1,
		concurrencyHelper:   NewConcurrencyHelper(slots, SSEPingFormatClaude, 0),
	}
	key := &service.APIKey{
		ID:      982,
		UserID:  userID,
		Name:    "csr-t07-key",
		Key:     "sk-test-csr-t07-982",
		GroupID: &group.ID,
		Group:   group,
		User:    &service.User{ID: userID, Email: "csr-t07@example.com", Balance: 100},
	}

	router := gin.New()
	router.POST("/api/v1/admin/tool-gateway/cells/sync", adminH.SyncToolGatewayCells)
	v1 := router.Group("/")
	v1.Use(func(c *gin.Context) {
		c.Set(string(middleware.ContextKeyAPIKey), key)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: key.UserID, Concurrency: 16})
		c.Next()
	})
	v1.POST("/v1/messages", gwH.Messages)

	// Step 1: Sync exact Node Admin JSON payload {concurrency:3, max_scopes:9, max_main_sessions:3}.
	syncPayload := fmt.Sprintf(`{
		"schema_version": 1,
		"node_id": "node-csr-t07-tls",
		"ingress_base_url": %q,
		"target_group_id": %d,
		"cells": [{
			"cell_id": "cell-tls-01",
			"name": "node-csr-t07-tls/cell-tls-01",
			"api_key": "agw_csr_t07_tls_secret",
			"fresh_empty_volume": true,
			"concurrency": 3,
			"max_scopes": 9,
			"max_main_sessions": 3,
			"auth_mode": "login",
			"schedulable": true,
			"node_schedulable": true,
			"reason": "ready",
			"node_reason": "ready"
		}]
	}`, cellServer.URL, groupID)
	syncRec := httptest.NewRecorder()
	syncReq := httptest.NewRequest(http.MethodPost, "/api/v1/admin/tool-gateway/cells/sync", strings.NewReader(syncPayload))
	syncReq.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(syncRec, syncReq)
	require.Equal(t, http.StatusOK, syncRec.Code, "sync body=%s", syncRec.Body.String())

	var syncResp struct {
		Code int `json:"code"`
		Data struct {
			Items []struct {
				AccountID int64 `json:"account_id"`
				Admitted  bool  `json:"admitted"`
			} `json:"items"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(syncRec.Body.Bytes(), &syncResp))
	require.Len(t, syncResp.Data.Items, 1)
	accountID := syncResp.Data.Items[0].AccountID
	require.True(t, syncResp.Data.Items[0].Admitted)

	syncedAcc, err := ledger.GetAccount(context.Background(), accountID)
	require.NoError(t, err)
	require.Equal(t, 3, syncedAcc.Concurrency)
	svcAcc := sqdT06CellAccountToService(syncedAcc)
	require.Equal(t, 36, svcAcc.ToolGatewayTransportConcurrency())

	postMsg := func(ctx context.Context, sid, agentID string) *httptest.ResponseRecorder {
		body := `{"model":"claude-sonnet-5-5","max_tokens":64,"stream":true,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"ping"}]}`
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body)).WithContext(ctx)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Anthropic-Version", "2023-06-01")
		req.Header.Set(cellgateway.ClaudeCodeSessionHeader, sid)
		if agentID != "" {
			req.Header.Set("X-Claude-Code-Agent-Id", agentID)
		}
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}

	// Step 2: Bind primary main session first.
	bindRec := postMsg(context.Background(), "tls-main-bound", "")
	require.Equal(t, http.StatusOK, bindRec.Code, "bind body=%s", bindRec.Body.String())
	for name := range bindRec.Header() {
		require.False(t, strings.HasPrefix(strings.ToLower(name), "x-agw-"), "leaked header %s", name)
	}

	// Step 3: Hold 3 concurrent slow main sessions over REAL TLS sockets.
	blockBoundMain.Store(true)
	var mainWG sync.WaitGroup
	for _, sid := range []string{"tls-main-bound", "tls-main-busy-1", "tls-main-busy-2"} {
		mainWG.Add(1)
		go func(sessionID string) {
			defer mainWG.Done()
			rec := postMsg(context.Background(), sessionID, "")
			if rec.Code != http.StatusOK {
				t.Errorf("main session %s status=%d body=%s", sessionID, rec.Code, rec.Body.String())
			}
		}(sid)
	}
	select {
	case <-allThreeMainsEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for 3 slow TLS main sessions")
	}

	// Step 4: Verify 4th distinct fresh main session is gated by Concurrency=3.
	ctx4, cancel4 := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel4()
	rec4 := postMsg(ctx4, "tls-main-busy-4", "")
	require.NotEqual(t, http.StatusOK, rec4.Code, "4th distinct fresh main session must be gated at Concurrency=3")

	// Step 5: While all 3 TCP sockets are occupied by slow main streams, launch
	// 6 concurrent subagents (including sub-1-slow-header waiting 1.15s > generic 1s
	// ResponseHeaderTimeout) + health test probe + /v1/models catalog sync over REAL TLS!
	var stormWG sync.WaitGroup
	errCh := make(chan error, 10)
	subagentIDs := []string{"sub-1-slow-header", "sub-2", "sub-3", "sub-4", "sub-5", "sub-6"}
	for _, aid := range subagentIDs {
		stormWG.Add(1)
		go func(agentID string) {
			defer stormWG.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			rec := postMsg(ctx, "tls-main-bound", agentID)
			if rec.Code != http.StatusOK {
				errCh <- fmt.Errorf("subagent %s starved/failed: status=%d body=%s", agentID, rec.Code, rec.Body.String())
				return
			}
			for name := range rec.Header() {
				if strings.HasPrefix(strings.ToLower(name), "x-agw-") {
					errCh <- fmt.Errorf("subagent %s leaked %s", agentID, name)
					return
				}
			}
			if strings.Contains(rec.Body.String(), "agw-billable-usage") {
				errCh <- fmt.Errorf("subagent %s leaked internal SSE comment", agentID)
			}
		}(aid)
	}
	stormWG.Add(2)
	go func() {
		defer stormWG.Done()
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/test", nil)
		if err := testSvc.TestAccountConnection(c, accountID, "claude-sonnet-5-5", "Reply OK", ""); err != nil {
			errCh <- fmt.Errorf("TestAccountConnection: %w", err)
		}
	}()
	go func() {
		defer stormWG.Done()
		models, err := testSvc.FetchUpstreamSupportedModels(context.Background(), svcAcc)
		if err != nil || len(models) == 0 {
			errCh <- fmt.Errorf("FetchUpstreamSupportedModels models=%v err=%v", models, err)
		}
	}()

	stormWG.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}

	closeSlow()
	mainWG.Wait()

	slotCache.mu.Lock()
	maxCap := slotCache.maxSeen
	slotCache.mu.Unlock()
	require.LessOrEqual(t, maxCap, 3, "Turnstile AcquireAccountSlot cap must stay strictly <= 3")
}
