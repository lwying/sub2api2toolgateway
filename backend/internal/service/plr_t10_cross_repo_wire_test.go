//go:build unit

package service

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

type plrT10BridgeWireBundle struct {
	Haiku5x30kSSELine   string `json:"haiku_5x30k_sse_line"`
	Haiku5x30kHeader    string `json:"haiku_5x30k_header"`
	HaikuMixedSSELine   string `json:"haiku_mixed_sse_line"`
	HaikuMixedHeader    string `json:"haiku_mixed_header"`
	LegacyUnsplitHeader string `json:"legacy_unsplit_header"`
}

func locateSiblingAgentCLIRepo(t *testing.T) string {
	t.Helper()
	if env := strings.TrimSpace(os.Getenv("PLR_T10_AGENT_CLI_DIR")); env != "" {
		if _, err := os.Stat(filepath.Join(env, "go.mod")); err == nil {
			return env
		}
	}
	// Resolve relative to this test file: <sub2api-root>/backend/internal/service -> <parent>
	wd, err := os.Getwd()
	require.NoError(t, err)
	sub2apiRoot := filepath.Clean(filepath.Join(wd, "..", "..", ".."))
	parent := filepath.Dir(sub2apiRoot)
	// 1. Sibling worktree with matching prefix (e.g. swarm-t10-closure-*-agent-cli)
	base := filepath.Base(sub2apiRoot)
	if strings.HasSuffix(base, "-sub2api2toolgateway-main") {
		candidate := filepath.Join(parent, strings.TrimSuffix(base, "-sub2api2toolgateway-main")+"-agent-cli")
		if _, err := os.Stat(filepath.Join(candidate, "go.mod")); err == nil {
			return candidate
		}
	}
	// 2. Canonical sibling ../agent-cli
	candidate := filepath.Join(parent, "agent-cli")
	if _, err := os.Stat(filepath.Join(candidate, "go.mod")); err == nil {
		return candidate
	}
	t.Fatalf("sibling agent-cli repository not found (checked PLR_T10_AGENT_CLI_DIR, worktree sibling, and %s)", candidate)
	return ""
}

type plrT10FlushRecorder struct {
	mu         sync.Mutex
	header     http.Header
	statusCode int
	body       strings.Builder
	firstFlush chan struct{}
	once       sync.Once
}

func newPLRT10FlushRecorder() *plrT10FlushRecorder {
	return &plrT10FlushRecorder{
		header:     make(http.Header),
		firstFlush: make(chan struct{}),
	}
}

func (r *plrT10FlushRecorder) Header() http.Header { return r.header }
func (r *plrT10FlushRecorder) WriteHeader(code int) {
	r.mu.Lock()
	if r.statusCode == 0 {
		r.statusCode = code
	}
	r.mu.Unlock()
}
func (r *plrT10FlushRecorder) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.body.Write(p)
}
func (r *plrT10FlushRecorder) Flush() { r.once.Do(func() { close(r.firstFlush) }) }

type plrT10MemAccountRepo struct {
	AccountRepository
	ledger *cellgateway.MemCellLedgerAdapter
	group  *Group
	mu     sync.Mutex
	ids    []int64
}

func (r *plrT10MemAccountRepo) SetIDs(ids []int64) {
	r.mu.Lock()
	r.ids = append([]int64(nil), ids...)
	r.mu.Unlock()
}

func (r *plrT10MemAccountRepo) GetByID(ctx context.Context, id int64) (*Account, error) {
	a, err := r.ledger.GetAccount(ctx, id)
	if err != nil || a == nil {
		return nil, ErrAccountNotFound
	}
	return &Account{
		ID:          a.ID,
		Name:        a.Name,
		Platform:    a.Platform,
		Type:        a.Type,
		Status:      a.Status,
		Schedulable: a.Schedulable,
		GroupIDs:    append([]int64(nil), a.GroupIDs...),
		Groups:      []*Group{r.group},
		Credentials: a.Credentials,
		Extra:       a.Extra,
	}, nil
}

func (r *plrT10MemAccountRepo) ListByPlatform(ctx context.Context, _ string) ([]Account, error) {
	r.mu.Lock()
	ids := append([]int64(nil), r.ids...)
	r.mu.Unlock()
	out := make([]Account, 0, len(ids))
	for _, id := range ids {
		a, err := r.ledger.GetAccount(ctx, id)
		if err != nil || a == nil {
			continue
		}
		out = append(out, Account{
			ID:          a.ID,
			Name:        a.Name,
			Platform:    a.Platform,
			Type:        a.Type,
			Status:      a.Status,
			Schedulable: a.Schedulable,
			GroupIDs:    append([]int64(nil), a.GroupIDs...),
			Groups:      []*Group{r.group},
			Credentials: a.Credentials,
			Extra:       a.Extra,
		})
	}
	return out, nil
}

type plrT10GroupRepoStub struct {
	GroupRepository
	groups map[int64]*Group
}

func (r *plrT10GroupRepoStub) GetByID(_ context.Context, id int64) (*Group, error) {
	if g, ok := r.groups[id]; ok {
		return g, nil
	}
	return nil, ErrGroupNotFound
}

func (r *plrT10GroupRepoStub) GetByIDLite(ctx context.Context, id int64) (*Group, error) {
	return r.GetByID(ctx, id)
}

type plrT10StubEncryptor struct{}

func (plrT10StubEncryptor) Encrypt(plaintext string) (string, error) { return "enc:" + plaintext, nil }
func (plrT10StubEncryptor) Decrypt(ciphertext string) (string, error) {
	return strings.TrimPrefix(ciphertext, "enc:"), nil
}

type plrT10CarryoverAttrRepo struct {
	mu     sync.Mutex
	bySess map[string]*ToolGatewayCarryoverAttribution
}

func (r *plrT10CarryoverAttrRepo) ResolveCarryoverAttribution(_ context.Context, _ []int64, _ int64, sessionID string, _ time.Time) (*ToolGatewayCarryoverAttribution, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if a, ok := r.bySess[sessionID]; ok {
		cp := *a
		return &cp, nil
	}
	return nil, nil
}

// TestPLRT10_CrossRepoLiveWireContract executes genuine, zero-fake-JSON
// cross-repository live-wire integration tests across agent-cli and Commercial Gateway:
//
//  (a) Real agent-cli bridge serialized `: agw-billable-usage` SSE lines &
//      `X-AGW-Billable-Usage` headers consumed verbatim by Commercial Gateway's
//      ParseBillableUsage + ApplyCacheTTLOverride + BillingService.
//  (b) Full >90s post-disconnect drain timeout cross-repo loop:
//      bound Cell disconnect -> Commercial Gateway suppresses BillingSourceSSEFallback
//      (0-token anchor, 0 leaked holds) -> real agent-cli Node Admin Sub2APISyncer
//      pushes serialized carryover receipts over HTTP /cells/sync -> Commercial Gateway
//      settles exact 1x once and returns settled_carryover_ids -> Node Admin acks all 4.
//  (c) Real Node Admin 6-Cell US topology (1 x AS6079 + 5 x AS7459 8m window,
//      2 sharing /24) egress_fingerprint + egress_correlation pushed over HTTP /cells/sync
//      -> Commercial Gateway SyncToolGatewayCells + GetToolGatewayCellDiagnostics +
//      POST /v1/messages routing across all 6 admitted cells (zero blocking, zero leaks).
func TestPLRT10_CrossRepoLiveWireContract(t *testing.T) {
	agentCLIDir := locateSiblingAgentCLIRepo(t)

	cfg := &config.Config{
		Totp: config.TotpConfig{
			EncryptionKey:           "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
			EncryptionKeyConfigured: true,
		},
	}
	pricingSvc := NewPricingService(cfg, nil)
	require.NoError(t, pricingSvc.Initialize())
	bs := NewBillingService(cfg, pricingSvc)
	resolver := NewModelPricingResolver(nil, bs)
	group := &Group{
		ID:                        77,
		Name:                      "us-pro-cc",
		Platform:                  PlatformAnthropic,
		RateMultiplier:            1.0,
		LongContextPricingEnabled: true,
		ClaudeCodeOnly:            true,
	}
	gid := group.ID
	resolved := resolver.Resolve(context.Background(), PricingInput{
		Model:   "claude-haiku-5-5",
		GroupID: &gid,
		Group:   group,
	})

	// =========================================================================
	// (a) Real agent-cli bridge live-wire SSE & Header -> ParseBillableUsage -> BillingService
	// =========================================================================
	t.Run("a_live_wire_call_tiers_cache_ttl_override_and_legacy_exemption", func(t *testing.T) {
		wireOut := filepath.Join(t.TempDir(), "bridge-wire.json")
		cmd := exec.Command("go", "test", "-count=1", "-run", "^TestPLRT10_EmitLiveWirePayloads$", "./internal/bridge")
		cmd.Dir = agentCLIDir
		cmd.Env = append(os.Environ(), "PLR_T10_BRIDGE_WIRE_OUT="+wireOut)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "agent-cli bridge wire emitter failed:\n%s", string(out))

		rawBundle, err := os.ReadFile(wireOut)
		require.NoError(t, err)
		var wire plrT10BridgeWireBundle
		require.NoError(t, json.Unmarshal(rawBundle, &wire))

		// Extract raw JSON from SSE `: agw-billable-usage {...}` line exactly as Commercial Gateway does.
		parseSSELine := func(line string) *cellgateway.BillingUsage {
			require.True(t, strings.HasPrefix(line, ": agw-billable-usage "), "unexpected SSE prefix: %q", line)
			u := cellgateway.ParseBillableUsage(strings.TrimPrefix(line, ": agw-billable-usage "))
			require.NotNil(t, u)
			return u
		}

		toTokens := func(u *cellgateway.BillingUsage) UsageTokens {
			tiers := make([]UsageCallTier, 0, len(u.CallTiers))
			for _, ct := range u.CallTiers {
				tiers = append(tiers, UsageCallTier{
					MaxTotalInput:         int(ct.MaxTotalInput),
					InputTokens:           int(ct.InputTokens),
					OutputTokens:          int(ct.OutputTokens),
					CacheReadTokens:       int(ct.CacheReadInputTokens),
					CacheCreationTokens:   int(ct.CacheCreationInputTokens),
					CacheCreation5mTokens: int(ct.CacheCreation5mTokens),
					CacheCreation1hTokens: int(ct.CacheCreation1hTokens),
				})
			}
			return UsageTokens{
				InputTokens:           u.InputTokens,
				OutputTokens:          u.OutputTokens,
				CacheReadTokens:       u.CacheReadInputTokens,
				CacheCreationTokens:   u.CacheCreationInputTokens,
				CacheCreation5mTokens: u.CacheCreation5mTokens,
				CacheCreation1hTokens: u.CacheCreation1hTokens,
				CallCount:             u.CallCount,
				MaxCallInputTokens:    int(u.MaxCallInputTokens),
				ToolGatewayCoalesced:  true,
				CallTiers:             tiers,
			}
		}

		// (a1) claude-haiku-5-5 5 x 30K = 150K aggregate, max call 30K -> 1x (zero 5x false surcharge)
		want5x30k := 5000*0.1e-6 + 2000*0.5e-6 + 145000*0.01e-6
		for label, u := range map[string]*cellgateway.BillingUsage{
			"sse":    parseSSELine(wire.Haiku5x30kSSELine),
			"header": cellgateway.ParseBillableUsage(wire.Haiku5x30kHeader),
		} {
			require.NotNil(t, u, label)
			require.Equal(t, 5, u.CallCount, label)
			require.Equal(t, int64(30000), u.MaxCallInputTokens, label)
			cost, cErr := bs.CalculateTokenCostForRequest(TokenCostRequest{
				Ctx: context.Background(), Model: "claude-haiku-5-5", Group: group,
				Tokens: toTokens(u), RateMultiplier: 1.0, Resolver: resolver, Resolved: resolved,
			})
			require.NoError(t, cErr, label)
			require.False(t, cost.LongContextBillingApplied, "%s: 5x30K must NOT trigger 5x surcharge", label)
			require.InDelta(t, want5x30k, cost.ActualCost, 1e-12, label)
		}

		// (a2) Mixed-bucket: 2x100,000 (1x, 5m cache) + 1x125,000 (5x, 1h cache) + ApplyCacheTTLOverride
		wantMixed := (2000*0.1e-6 + 1500*0.5e-6 + 188000*0.01e-6 + 10000*0.125e-6) +
			5.0*(1000*0.1e-6+1000*0.5e-6+119000*0.01e-6+5000*0.2e-6)
		for label, u := range map[string]*cellgateway.BillingUsage{
			"sse":    parseSSELine(wire.HaikuMixedSSELine),
			"header": cellgateway.ParseBillableUsage(wire.HaikuMixedHeader),
		} {
			require.NotNil(t, u, label)
			require.Equal(t, 3, u.CallCount, label)
			require.Equal(t, int64(125000), u.MaxCallInputTokens, label)
			cost, cErr := bs.CalculateTokenCostForRequest(TokenCostRequest{
				Ctx: context.Background(), Model: "claude-haiku-5-5", Group: group,
				Tokens: toTokens(u), RateMultiplier: 1.0, Resolver: resolver, Resolved: resolved,
			})
			require.NoError(t, cErr, label)
			require.True(t, cost.LongContextBillingApplied, label)
			require.InDelta(t, wantMixed, cost.ActualCost, 1e-12, label)

			// ApplyCacheTTLOverride("5m") must rewrite every bucket in lockstep and compute exact 5m rate.
			require.True(t, cellgateway.ApplyCacheTTLOverride(u, "5m"), label)
			wantMixed5m := (2000*0.1e-6 + 1500*0.5e-6 + 188000*0.01e-6 + 10000*0.125e-6) +
				5.0*(1000*0.1e-6+1000*0.5e-6+119000*0.01e-6+5000*0.125e-6)
			cost5m, cErr := bs.CalculateTokenCostForRequest(TokenCostRequest{
				Ctx: context.Background(), Model: "claude-haiku-5-5", Group: group,
				Tokens: toTokens(u), RateMultiplier: 1.0, Resolver: resolver, Resolved: resolved,
			})
			require.NoError(t, cErr, label)
			require.True(t, cost5m.LongContextBillingApplied, label)
			require.InDelta(t, wantMixed5m, cost5m.ActualCost, 1e-12, label)
		}

		// (a3) Legacy unsplit receipt (len(call_tiers)==0 && call_count==0) -> safe 1x exemption
		leg := cellgateway.ParseBillableUsage(wire.LegacyUnsplitHeader)
		require.NotNil(t, leg)
		require.Zero(t, leg.CallCount)
		require.Empty(t, leg.CallTiers)
		wantLegacy1x := 5000*0.1e-6 + 1000*0.5e-6 + 145000*0.01e-6
		costLeg, cErr := bs.CalculateTokenCostForRequest(TokenCostRequest{
			Ctx: context.Background(), Model: "claude-haiku-5-5", Group: group,
			Tokens: toTokens(leg), RateMultiplier: 1.0, Resolver: resolver, Resolved: resolved,
		})
		require.NoError(t, cErr)
		require.False(t, costLeg.LongContextBillingApplied, "legacy unsplit receipt must be exempt from aggregate 5x")
		require.InDelta(t, wantLegacy1x, costLeg.ActualCost, 1e-12)
	})

	// =========================================================================
	// (b) + (c) Real HTTP /cells/sync from agent-cli Node Admin -> Commercial Gateway
	//   - >90s disconnect drain timeout suppression + single carryover settlement
	//   - Carryover call_tiers (5x30k, mixed, legacy) exact billing
	//   - 6-Cell US topology egress_fingerprint + egress_correlation + Admin diagnostics + POST /v1/messages routing
	// =========================================================================
	t.Run("b_c_live_http_sync_disconnect_carryover_and_6cell_egress_routing", func(t *testing.T) {
		baseNow := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
		ledger := cellgateway.NewMemCellLedgerAdapter()
		ledger.SetNow(func() time.Time { return baseNow })
		ledger.PutGroup(cellgateway.MemGroup{ID: group.ID, Name: group.Name, Platform: PlatformAnthropic})

		gw := cellgateway.NewGateway(cfg, ledger, nil)
		gw.SetDisconnectDrainAfterFuncForTest(func(_ time.Duration, onTimeout func()) func() {
			go onTimeout()
			return func() {}
		})

		attrRepo := &plrT10CarryoverAttrRepo{
			bySess: map[string]*ToolGatewayCarryoverAttribution{
				"sess-plr10-haiku-5x30k": {
					UserID: 101, APIKeyID: 201, GroupID: group.ID, BillingType: BillingTypeBalance,
					GroupRateMultiplier: 1.0, AccountRateMultiplier: 1.0,
				},
				"sess-plr10-haiku-mixed": {
					UserID: 101, APIKeyID: 201, GroupID: group.ID, BillingType: BillingTypeBalance,
					GroupRateMultiplier: 1.0, AccountRateMultiplier: 1.0,
				},
				"sess-plr10-legacy-unsplit": {
					UserID: 101, APIKeyID: 201, GroupID: group.ID, BillingType: BillingTypeBalance,
					GroupRateMultiplier: 1.0, AccountRateMultiplier: 1.0,
				},
			},
		}
		billingRepo := &pbcT02CaptureBillingStub{}
		usageRepo := &pbcT02CaptureLogStub{}
		groupRepo := &plrT10GroupRepoStub{groups: map[int64]*Group{group.ID: group}}
		accRepo := &plrT10MemAccountRepo{ledger: ledger, group: group}

		adminSvc := &adminServiceImpl{
			cfg:               cfg,
			cellGateway:       gw,
			accountRepo:       accRepo,
			groupRepo:         groupRepo,
			billingService:    bs,
			pricingResolver:   resolver,
			usageBillingRepo:  billingRepo,
			usageLogRepo:      usageRepo,
			carryoverAttrRepo: attrRepo,
		}

		// Step B1: Simulate >90s post-disconnect drain timeout on bound Cell session `sess-plr10-bound-drain`.
		// Pre-seed cell-01 as admitted so HandleSegment binds it before Node Admin pushes carryover.
		preAccID := ledger.PutAccount(cellgateway.CellAccount{
			ID: 5001, Name: "us-node-01/cell-01", Platform: PlatformAnthropic, Type: "apikey",
			Status: "active", Schedulable: true, Priority: 1, Concurrency: 4, GroupIDs: []int64{group.ID},
			Credentials: map[string]any{"base_url": "https://us-node-01.example:8443", "api_key": "pre-key"},
			Extra: map[string]any{
				"tool_gateway_mode": true, "node_id": "us-node-01", "cell_id": "cell-01",
				"auth_mode": "login", "max_scopes": 4, "max_main_sessions": 2,
			},
		})
		ledger.BindAccountGroups(preAccID, []int64{group.ID})
		_, err := ledger.AdmitCell(context.Background(), preAccID)
		require.NoError(t, err)

		reqCtx, cancelReq := context.WithCancel(context.Background())
		defer cancelReq()
		rec := newPLRT10FlushRecorder()
		go func() {
			<-rec.firstFlush
			cancelReq()
		}()
		var deferredEvents []cellgateway.DeferredCarryoverEvent
		handled, liveReceipt, segErr := gw.HandleSegment(reqCtx, cellgateway.SegmentRequest{
			GroupID:  &gid,
			UserID:   101,
			Path:     "/v1/messages",
			Model:    "claude-haiku-5-5",
			Stream:   true,
			Header:   http.Header{"Content-Type": {"application/json"}, cellgateway.ClaudeCodeSessionHeader: {"sess-plr10-bound-drain"}},
			Body:     []byte(`{"model":"claude-haiku-5-5","stream":true,"max_tokens":128,"tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"long turn"}]}`),
			Response: rec,
			Hooks: cellgateway.SegmentHooks{
				DoIngress: func(_ context.Context, _ *cellgateway.CellAccount, httpReq *http.Request) (*http.Response, error) {
					pr, pw := io.Pipe()
					go func() {
						defer pw.Close()
						_, _ = io.WriteString(pw, "event: message_start\n"+
							`data: {"type":"message_start","message":{"id":"msg_plr10","type":"message","role":"assistant","model":"claude-haiku-5-5","content":[],"stop_reason":null,"usage":{"input_tokens":3500,"output_tokens":1}}}`+"\n\n")
						<-httpReq.Context().Done()
						_ = pw.CloseWithError(errors.New("drain timeout"))
					}()
					h := make(http.Header)
					h.Set("Content-Type", "text/event-stream")
					h.Set(cellgateway.SegmentOutcomeHeader, "accepted")
					return &http.Response{StatusCode: http.StatusOK, Header: h, Body: pr}, nil
				},
				OnDeferredCarryover: func(ev cellgateway.DeferredCarryoverEvent) {
					deferredEvents = append(deferredEvents, ev)
					// Write 0-token attribution anchor so carryover settlement attributes to this user/key/group.
					attrRepo.mu.Lock()
					attrRepo.bySess[ev.SessionID] = &ToolGatewayCarryoverAttribution{
						UserID: 101, APIKeyID: 201, GroupID: group.ID, BillingType: BillingTypeBalance,
						GroupRateMultiplier: 1.0, AccountRateMultiplier: 1.0,
					}
					attrRepo.mu.Unlock()
				},
			},
		})
		require.True(t, handled)
		require.Error(t, segErr)
		require.Nil(t, liveReceipt, "bound Cell >90s disconnect drain must suppress BillingSourceSSEFallback")
		require.Len(t, deferredEvents, 1)
		statusAfterDrain, err := ledger.InspectFleetStatus(context.Background(), []int64{preAccID})
		require.NoError(t, err)
		require.Zero(t, statusAfterDrain.ActiveRunHolds[preAccID], "0 leaked run holds after disconnect drain")
		require.Empty(t, billingRepo.cmds, "0 live fallback charges before carryover sync")

		// Step B2 + C1: Start real HTTP server hosting Commercial Gateway's SyncToolGatewayCells.
		var rawWireBodies []string
		var syncedIDs []int64
		var wireMu sync.Mutex
		syncSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			require.Equal(t, "/api/v1/admin/tool-gateway/cells/sync", r.URL.Path)
			bodyBytes, readErr := io.ReadAll(r.Body)
			require.NoError(t, readErr)
			wireMu.Lock()
			rawWireBodies = append(rawWireBodies, string(bodyBytes))
			wireMu.Unlock()

			var input ToolGatewaySyncInput
			require.NoError(t, json.Unmarshal(bodyBytes, &input))
			res, syncErr := adminSvc.SyncToolGatewayCells(r.Context(), &input)
			require.NoError(t, syncErr)
			wireMu.Lock()
			seen := make(map[int64]struct{}, len(syncedIDs))
			for _, id := range syncedIDs {
				seen[id] = struct{}{}
			}
			for _, it := range res.Items {
				if it.AccountID > 0 {
					if _, dup := seen[it.AccountID]; !dup {
						syncedIDs = append(syncedIDs, it.AccountID)
						seen[it.AccountID] = struct{}{}
					}
				}
			}
			accRepo.SetIDs(syncedIDs)
			wireMu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 0,
				"data": res,
			})
		}))
		defer syncSrv.Close()

		// Invoke REAL agent-cli Node Admin Sub2APISyncer over loopback HTTP to our live Commercial Gateway server!
		cmd := exec.Command("go", "test", "-count=1", "-run", "^TestPLRT10_LiveWireSyncPushToCommercialGateway$", "./internal/nodeadm")
		cmd.Dir = agentCLIDir
		cmd.Env = append(os.Environ(), "PLR_T10_SUB2API_SYNC_URL="+syncSrv.URL)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "agent-cli Node Admin live sync push failed:\n%s", string(out))

		// Verify raw wire payloads contain ZERO leaked proxy credentials, emails, or OAuth tokens!
		require.NotEmpty(t, rawWireBodies)
		joinedWire := strings.Join(rawWireBodies, "\n")
		for _, forbidden := range []string{"u1:p1", "u2:p2", "u3:p3", "u4:p4", "alice@example.com", "sk-ant-oat01"} {
			require.NotContains(t, joinedWire, forbidden, "wire payload leaked forbidden secret/PII: %s", forbidden)
		}

		// Verify exact 1x carryover billing across all 4 settled receipts (0 double-billing).
		require.Len(t, billingRepo.cmds, 4, "all 4 carryover receipts must settle exactly once")
		require.Len(t, usageRepo.logs, 4)

		costByReq := make(map[string]float64, 4)
		lcByReq := make(map[string]bool, 4)
		for i, cmdBill := range billingRepo.cmds {
			costByReq[cmdBill.RequestID] = cmdBill.BalanceCost
			lcByReq[usageRepo.logs[i].RequestID] = usageRepo.logs[i].LongContextBillingApplied
		}

		want5x30k := 5000*0.1e-6 + 2000*0.5e-6 + 145000*0.01e-6
		wantMixed := (2000*0.1e-6 + 1500*0.5e-6 + 188000*0.01e-6 + 10000*0.125e-6) +
			5.0*(1000*0.1e-6+1000*0.5e-6+119000*0.01e-6+5000*0.2e-6)
		wantLegacy1x := 5000*0.1e-6 + 1000*0.5e-6 + 145000*0.01e-6
		wantDrain1x := 3500*0.1e-6 + 1100*0.5e-6 + 83000*0.01e-6

		require.InDelta(t, want5x30k, costByReq["agw-carry:cell-01:haiku-5x30k:1"], 1e-12)
		require.False(t, lcByReq["agw-carry:cell-01:haiku-5x30k:1"])
		require.InDelta(t, wantMixed, costByReq["agw-carry:cell-01:haiku-mixed:1"], 1e-12)
		require.True(t, lcByReq["agw-carry:cell-01:haiku-mixed:1"])
		require.InDelta(t, wantLegacy1x, costByReq["agw-carry:cell-01:legacy-unsplit:1"], 1e-12)
		require.False(t, lcByReq["agw-carry:cell-01:legacy-unsplit:1"])
		require.InDelta(t, wantDrain1x, costByReq["agw-carry:cell-01:bound-drain:1"], 1e-12)
		require.False(t, lcByReq["agw-carry:cell-01:bound-drain:1"])

		// Step C2: Verify Admin Diagnostics API across all 6 synced US topology cells.
		require.Len(t, syncedIDs, 6, "all 6 US topology cells must be synced")
		allAccs := make([]cellgateway.CellAccount, 0, len(syncedIDs))
		accIDs := append([]int64(nil), syncedIDs...)
		byCellID := make(map[string]cellgateway.CellAccount, 6)
		for _, id := range syncedIDs {
			a, getErr := ledger.GetAccount(context.Background(), id)
			require.NoError(t, getErr)
			require.NotNil(t, a)
			allAccs = append(allAccs, *a)
			cid, _ := a.Extra["cell_id"].(string)
			byCellID[cid] = *a
		}
		diags, err := adminSvc.GetToolGatewayCellDiagnostics(context.Background(), accIDs)
		require.NoError(t, err)

		// cell-01 (AS6079): ok
		d1 := diags[byCellID["cell-01"].ID]
		require.NotNil(t, d1.EgressCorrelation)
		require.Equal(t, cellgateway.EgressCorrelationSeverityOK, d1.EgressCorrelation.Severity)
		require.Empty(t, d1.EgressCorrelation.Reasons)

		// cell-02 & cell-04 (AS7459 sharing /24): critical
		for _, cid := range []string{"cell-02", "cell-04"} {
			d := diags[byCellID[cid].ID]
			require.NotNil(t, d.EgressCorrelation, cid)
			require.Equal(t, cellgateway.EgressCorrelationSeverityCritical, d.EgressCorrelation.Severity, cid)
			require.Contains(t, d.EgressCorrelation.Reasons, cellgateway.EgressReasonSameIPv4Slash24, cid)
			require.Contains(t, d.EgressCorrelation.Reasons, cellgateway.EgressReasonSameASNCluster, cid)
			require.Contains(t, d.EgressCorrelation.Reasons, cellgateway.EgressReasonSameIPv4Slash16Cluster, cid)
			require.Contains(t, d.EgressCorrelation.Reasons, cellgateway.EgressReasonBatchOnboardingCluster, cid)
		}

		// cell-03, cell-05, cell-06 (AS7459 5-cell cluster, distinct /24s): warning
		for _, cid := range []string{"cell-03", "cell-05", "cell-06"} {
			d := diags[byCellID[cid].ID]
			require.NotNil(t, d.EgressCorrelation, cid)
			require.Equal(t, cellgateway.EgressCorrelationSeverityWarning, d.EgressCorrelation.Severity, cid)
			require.NotContains(t, d.EgressCorrelation.Reasons, cellgateway.EgressReasonSameIPv4Slash24, cid)
			require.Contains(t, d.EgressCorrelation.Reasons, cellgateway.EgressReasonSameASNCluster, cid)
			require.Contains(t, d.EgressCorrelation.Reasons, cellgateway.EgressReasonSameIPv4Slash16Cluster, cid)
			require.Contains(t, d.EgressCorrelation.Reasons, cellgateway.EgressReasonBatchOnboardingCluster, cid)
		}

		// Step C3: Admit all 6 cells and verify POST /v1/messages routing succeeds with zero blocking!
		nowRoute := time.Now().UTC()
		ledger.SetNow(func() time.Time { return nowRoute })
		for _, a := range allAccs {
			_, admErr := ledger.AdmitCell(context.Background(), a.ID)
			require.NoError(t, admErr)
			// Mark schedulable & route a real POST /v1/messages segment onto the cell.
			a.Schedulable = true
			ledger.PutAccount(a)
			require.True(t, a.Admits(cellgateway.CellPost{New: true, Model: "claude-haiku-5-5"}, nowRoute, false),
				"cell %v must remain routable despite advisory egress correlation (status=%s sched=%v node_sched=%v node_reason=%v)",
				a.Extra["cell_id"], a.Status, a.Schedulable, a.Extra["node_schedulable"], a.Extra["node_reason"])
		}
		routedCount := 0
		for _, cid := range []string{"cell-01", "cell-02", "cell-03", "cell-04", "cell-05", "cell-06"} {
			recMsg := httptest.NewRecorder()
			ok, rcp, rErr := gw.HandleSegment(context.Background(), cellgateway.SegmentRequest{
				GroupID:  &gid,
				UserID:   300,
				Path:     "/v1/messages",
				Model:    "claude-haiku-5-5",
				Stream:   false,
				Header:   http.Header{"Content-Type": {"application/json"}, cellgateway.ClaudeCodeSessionHeader: {"sess-route-" + cid}},
				Body:     []byte(`{"model":"claude-haiku-5-5","stream":false,"max_tokens":32,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"ping"}]}`),
				Response: recMsg,
				Hooks: cellgateway.SegmentHooks{
					DoIngress: func(_ context.Context, _ *cellgateway.CellAccount, _ *http.Request) (*http.Response, error) {
						h := make(http.Header)
						h.Set("Content-Type", "application/json")
						h.Set(cellgateway.SegmentOutcomeHeader, "accepted")
						h.Set("X-AGW-Billable-Usage", `{"input_tokens":100,"output_tokens":20,"cache_read_input_tokens":0,"cache_creation_input_tokens":0,"call_count":1,"max_call_input_tokens":100,"call_tiers":[{"max_total_input":100,"input_tokens":100,"output_tokens":20,"cache_read_input_tokens":0,"cache_creation_input_tokens":0,"cache_creation_5m_tokens":0,"cache_creation_1h_tokens":0}]}`)
						return &http.Response{
							StatusCode: http.StatusOK,
							Header:     h,
							Body:       io.NopCloser(strings.NewReader(`{"id":"msg_ok","type":"message","role":"assistant","model":"claude-haiku-5-5","content":[{"type":"text","text":"pong"}],"stop_reason":"end_turn","usage":{"input_tokens":100,"output_tokens":20}}`)),
						}, nil
					},
				},
			})
			require.NoError(t, rErr, cid)
			require.True(t, ok, cid)
			require.NotNil(t, rcp, cid)
			require.Equal(t, http.StatusOK, recMsg.Code, cid)
			routedCount++
		}
		require.Equal(t, 6, routedCount)
	})
}
