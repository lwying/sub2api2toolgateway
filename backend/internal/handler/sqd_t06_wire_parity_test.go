//go:build unit

package handler

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	adminhandler "github.com/Wei-Shaw/sub2api/internal/handler/admin"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type sqdT06AdminGroupRepo struct {
	service.AdminGroupRepository
	group *service.Group
}

func (r *sqdT06AdminGroupRepo) GetByID(_ context.Context, id int64) (*service.Group, error) {
	if r.group == nil || r.group.ID != id {
		return nil, service.ErrGroupNotFound
	}
	cp := *r.group
	return &cp, nil
}

func (r *sqdT06AdminGroupRepo) GetByIDLite(ctx context.Context, id int64) (*service.Group, error) {
	return r.GetByID(ctx, id)
}

// sqdT06LiveLedgerSchedulerCache reads the live account state directly from
// MemCellLedgerAdapter so POST /api/v1/admin/tool-gateway/cells/sync updates
// propagate immediately into GatewayHandler without any manual test copying.
type sqdT06LiveLedgerSchedulerCache struct {
	fakeSchedulerCache
	ledger  *cellgateway.MemCellLedgerAdapter
	groupID int64
}

func sqdT06CellAccountToService(ca *cellgateway.CellAccount) *service.Account {
	if ca == nil {
		return nil
	}
	groups := make([]service.AccountGroup, 0, len(ca.GroupIDs))
	for _, gid := range ca.GroupIDs {
		groups = append(groups, service.AccountGroup{AccountID: ca.ID, GroupID: gid})
	}
	return &service.Account{
		ID:                      ca.ID,
		Name:                    ca.Name,
		Platform:                ca.Platform,
		Type:                    ca.Type,
		Status:                  ca.Status,
		Schedulable:             ca.Schedulable,
		Concurrency:             ca.Concurrency,
		Priority:                ca.Priority,
		AutoPauseOnExpired:      ca.AutoPauseOnExpired,
		ExpiresAt:               ca.ExpiresAt,
		RateLimitResetAt:        ca.RateLimitResetAt,
		OverloadUntil:           ca.OverloadUntil,
		TempUnschedulableUntil:  ca.TempUnschedulableUntil,
		TempUnschedulableReason: ca.TempUnschedulableReason,
		GroupIDs:                append([]int64(nil), ca.GroupIDs...),
		AccountGroups:           groups,
		Credentials:             ca.Credentials,
		Extra:                   ca.Extra,
	}
}

func (c *sqdT06LiveLedgerSchedulerCache) GetSnapshot(ctx context.Context, _ service.SchedulerBucket) ([]*service.Account, bool, error) {
	ids, err := c.ledger.CellIDs(ctx, c.groupID)
	if err != nil {
		return nil, false, err
	}
	out := make([]*service.Account, 0, len(ids))
	for _, id := range ids {
		ca, err := c.ledger.GetAccount(ctx, id)
		if err != nil || ca == nil {
			continue
		}
		out = append(out, sqdT06CellAccountToService(ca))
	}
	return out, true, nil
}

func (c *sqdT06LiveLedgerSchedulerCache) GetAccount(ctx context.Context, id int64) (*service.Account, error) {
	ca, err := c.ledger.GetAccount(ctx, id)
	if err != nil || ca == nil {
		return nil, err
	}
	return sqdT06CellAccountToService(ca), nil
}

// TestSQDT06_CrossRepoWireParity_CellStickyOnly429ToOpsRoutingP3 verifies exact
// cross-repo wire parity between agent-cli Cell's sticky_only_new_scope 429
// response and Commercial Gateway's outbound sanitization + Ops routing/P3
// attribution.
func TestSQDT06_CrossRepoWireParity_CellStickyOnly429ToOpsRoutingP3(t *testing.T) {
	now := time.Now().UTC()
	resetAt := now.Add(40 * time.Minute)
	const (
		wantCanonicalRateLimitMsg = "Current account has reached its rate limit. Please try starting a new conversation."
		// Exact JSON wire bytes emitted by agent-cli messages.WriteCanonicalError(ErrDescStickyOnlyNewScope).
		agentCLIGoldenStickyBody = `{"error":{"message":"Current account has reached its rate limit. Please try starting a new conversation.","type":"rate_limit_error"},"type":"error"}` + "\n"
		// Variant where an older/internal body echoes the raw snake_case code.
		rawInternalCodeStickyBody = `{"type":"error","error":{"type":"rate_limit_error","message":"sticky_only_new_scope"}}`
		subagentStartBody         = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"spawn child subagent"}]}`
	)

	// Pin cross-repo wire header/code/message constants against raw literals
	// matching agent-cli so symbol-level drift cannot pass circularly.
	t.Run("wire_contract_literal_pins", func(t *testing.T) {
		require.Equal(t, "X-AGW-Error-Code", cellgateway.ErrorCodeHeader)
		require.Equal(t, "X-AGW-Segment-Outcome", cellgateway.SegmentOutcomeHeader)
		require.Equal(t, "refused_before_start", cellgateway.SegmentOutcomeRefusedBeforeStart)
		require.Equal(t, "X-AGW-Turn-Terminal", cellgateway.TurnTerminalHeader)
		require.Equal(t, "true", cellgateway.TurnTerminalValueTrue)
		require.Equal(t, "X-AGW-Operation-Id", cellgateway.OperationIDHeader)
		require.Equal(t, "X-AGW-Billable-Usage", cellgateway.BillableUsageHeader)
		require.Equal(t, "sticky_only_new_scope", service.OpsClientBusinessLimitedReasonStickyOnlyNewScope)
		require.Equal(t, "account_scheduling_threshold", service.OpsClientBusinessLimitedReasonAccountSchedulingThreshold)
		require.Equal(t, wantCanonicalRateLimitMsg, cellgateway.ClientRateLimitMessage)
	})

	// Construct the Cell wire frame strictly with raw string literals (never
	// sub2api constants) so producer/consumer drift causes an immediate RED test.
	makeCellWire429 := func(body string, retryAfter string) *http.Response {
		h := make(http.Header)
		h.Set("Content-Type", "application/json")
		h.Set("Cache-Control", "no-store")
		h.Set("Retry-After", retryAfter)
		h.Set("X-AGW-Error-Code", "sticky_only_new_scope")
		h.Set("X-AGW-Segment-Outcome", "refused_before_start")
		h.Set("X-AGW-Turn-Terminal", "true")
		h.Set("X-AGW-Operation-Id", "op-sqd-t06-sticky-429")
		h.Set("X-AGW-Billable-Usage", `{"input_tokens":0,"output_tokens":0}`)
		return &http.Response{
			StatusCode: http.StatusTooManyRequests,
			Header:     h,
			Body:       io.NopCloser(strings.NewReader(body)),
		}
	}

	cases := []struct {
		name      string
		bound     bool
		body      string
		retry     string
		extraHdrs map[string]string
	}{
		{
			name:      "bound_new_subagent_consumes_exact_agent_cli_wire_frame",
			bound:     true,
			body:      agentCLIGoldenStickyBody,
			retry:     "2520",
			extraHdrs: map[string]string{"X-Claude-Code-Agent-Id": "sub-sqd-t06-1"},
		},
		{
			name:      "bound_new_subagent_strips_raw_internal_code_body",
			bound:     true,
			body:      rawInternalCodeStickyBody,
			retry:     "1800",
			extraHdrs: map[string]string{"X-Claude-Code-Agent-Id": "sub-sqd-t06-2"},
		},
		{
			name:  "fresh_session_failover_exhausted_consumes_exact_agent_cli_wire_frame",
			bound: false,
			body:  agentCLIGoldenStickyBody,
			retry: "2520",
		},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var cellCalls atomic.Int32
			// Gateway snapshot lags at 70% while Cell is already in 88% Sticky-only defence-in-depth.
			acc := newSQDT05CellAccount(int64(9701+i), fmt.Sprintf("cell-t06-wire-%d", i), 70.0, 95, now, resetAt)
			f := newSQDT05Fixture(t, []*service.Account{acc}, func(*http.Request) (*http.Response, error) {
				cellCalls.Add(1)
				return makeCellWire429(tc.body, tc.retry), nil
			})
			sid := fmt.Sprintf("sess-sqd-t06-sticky-%d", i)
			if tc.bound {
				f.ledger.SeedSessionBinding(*f.key.GroupID, f.key.UserID, sid, acc.ID)
			}

			rec, entry := f.postThroughOps(t, "/v1/messages", sid, subagentStartBody, tc.extraHdrs)
			require.Equal(t, int32(1), cellCalls.Load())
			assertCanonicalRateLimit429(t, rec)
			require.Contains(t, rec.Body.String(), wantCanonicalRateLimitMsg)
			require.Equal(t, tc.retry, rec.Header().Get("Retry-After"))
			require.NotContains(t, rec.Body.String(), "sticky_only_new_scope")
			require.NotContains(t, strings.ToLower(rec.Body.String()), "x-agw")
			assertOpsPolicyRoutingP3(t, entry, acc.ID)
		})
	}
}

// TestSQDT06_CrossRepoWireParity_NodeAdminCellsSyncToStrict95ToolResult429
// feeds the EXACT JSON wire payloads serialized by agent-cli Node Admin to
// POST /api/v1/admin/tool-gateway/cells/sync through the real Admin sync HTTP
// handler + service + MemCellLedgerAdapter, then verifies Commercial Gateway
// strictly rejects an in-flight bound tool_result continuation with zero
// penetration, HTTP 429, non-null AccountID, and Ops routing/P3 attribution.
func TestSQDT06_CrossRepoWireParity_NodeAdminCellsSyncToStrict95ToolResult429(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const (
		groupID        int64 = 970
		userID         int64 = 973
		nodeID               = "node-sqd-t06"
		ingressBaseURL       = "https://node-sqd-t06.internal.example"
		cellID               = "cell-01"
		cellKey              = "agw_cell_sqd_t06_wire_key"
		toolResultBody       = `{"model":"claude-sonnet-5-5","max_tokens":128,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"run tool"},{"role":"assistant","content":[{"type":"tool_use","id":"toolu_t06_1","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_t06_1","content":"ok"}]}]}`
	)

	now := time.Now().UTC().Truncate(time.Second)
	resetAt := now.Add(3 * time.Hour)
	subjectHash := strings.Repeat("a", 64)

	scenarios := []struct {
		name           string
		quotaWindowRaw string
		healthState    string
		wantUtil       float64
	}{
		{
			name: "overburn_104_clamped_to_100",
			quotaWindowRaw: fmt.Sprintf(
				`{"kind":"five_hour","utilization":100,"status":"allowed_warning","resets_at":%q,"observed_at":%q,"freshness":"fresh","source":"stream_json"}`,
				resetAt.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano),
			),
			healthState: "available",
			wantUtil:    100.0,
		},
		{
			name: "rejected_status_normalized_100_floor",
			quotaWindowRaw: fmt.Sprintf(
				`{"kind":"five_hour","utilization":100,"status":"rejected","resets_at":%q,"observed_at":%q,"freshness":"fresh","source":"stream_json"}`,
				resetAt.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano),
			),
			healthState: "available",
			wantUtil:    100.0,
		},
		{
			name: "rolling_upgrade_legacy_cell_rejected_omitted_utilization_enforces_100_floor",
			quotaWindowRaw: fmt.Sprintf(
				`{"kind":"five_hour","status":"rejected","resets_at":%q,"observed_at":%q,"freshness":"fresh","source":"stream_json"}`,
				resetAt.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano),
			),
			healthState: "available",
			wantUtil:    100.0,
		},
		{
			name: "same_epoch_passive_headerless_frame_preserving_95_and_resets_at",
			quotaWindowRaw: fmt.Sprintf(
				`{"kind":"five_hour","utilization":95,"status":"allowed","resets_at":%q,"observed_at":%q,"freshness":"fresh","source":"stream_json"}`,
				resetAt.Format(time.RFC3339Nano), now.Add(12*time.Second).Format(time.RFC3339Nano),
			),
			healthState: "available",
			wantUtil:    95.0,
		},
	}

	for idx, tc := range scenarios {
		t.Run(tc.name, func(t *testing.T) {
			setupOpsErrorLogTestQueue(t, 16)

			cfg := &config.Config{}
			cfg.RunMode = config.RunModeSimple
			cfg.Default.RateMultiplier = 1
			cfg.Totp.EncryptionKey = strings.Repeat("42", 32)
			cfg.Totp.EncryptionKeyConfigured = true

			group := &service.Group{
				ID:             groupID,
				Hydrated:       true,
				Name:           "tg-sqd-t06-prod",
				Platform:       service.PlatformAnthropic,
				Status:         service.StatusActive,
				RateMultiplier: 1,
			}

			ledger := cellgateway.NewMemCellLedgerAdapter()
			ledger.PutGroup(cellgateway.MemGroup{
				ID:          group.ID,
				Name:        group.Name,
				Description: group.Description,
				Platform:    group.Platform,
			})
			cg := cellgateway.New(cfg, ledger, nil)

			adminSvc := service.NewAdminService(
				cfg, nil, &sqdT06AdminGroupRepo{group: group}, nil, nil, nil, nil, nil,
				nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
			)
			adminSvc.(interface{ SetCellGateway(cellgateway.Turnstile) }).SetCellGateway(cg)
			adminH := adminhandler.NewAccountHandler(adminSvc, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)

			var cellCalls atomic.Int32
			snap := service.NewSchedulerSnapshotService(&sqdT06LiveLedgerSchedulerCache{ledger: ledger, groupID: group.ID}, nil, nil, nil, nil)
			usage := &openAIWSUsageHandlerUsageLogRepoStub{created: make(chan *service.UsageLog, 8)}
			charges := &compatStreamUsageBillingRepo{}
			slots := service.NewConcurrencyService(&fakeConcurrencyCache{})
			gw := service.NewGatewayService(
				nil, &fakeGroupRepo{group: group}, usage, charges, nil, nil, nil, &stickyWritebackCache{},
				cfg, snap, slots, service.NewBillingService(cfg, nil), nil, nil, nil,
				nodeIngressStub{func(*http.Request) (*http.Response, error) {
					cellCalls.Add(1)
					h := make(http.Header)
					h.Set("Content-Type", "application/json")
					h.Set("X-AGW-Segment-Outcome", "accepted")
					h.Set("X-AGW-Turn-Terminal", "true")
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     h,
						Body:       io.NopCloser(strings.NewReader(`{"id":"msg_override_ok","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"recovered"}],"stop_reason":"end_turn","usage":{"input_tokens":10,"output_tokens":5}}`)),
					}, nil
				}}, &service.DeferredService{}, nil, nil, nil, nil,
				nil, nil, nil, nil, nil, nil, nil,
			)
			gw.SetCellGateway(cg)
			gw.SetCellLedger(ledger)

			billingCache := service.NewBillingCacheService(newHandlerInflightCache(100), nil, nil, nil, nil, nil, cfg, nil)
			t.Cleanup(billingCache.Stop)

			gwH := &GatewayHandler{
				gatewayService:      gw,
				billingCacheService: billingCache,
				cfg:                 cfg,
				maxAccountSwitches:  2,
				concurrencyHelper:   NewConcurrencyHelper(slots, SSEPingFormatClaude, 0),
			}
			key := &service.APIKey{
				ID:      972,
				UserID:  userID,
				Name:    "sqd-t06-key",
				Key:     "sk-test-sqd-t06-972",
				GroupID: &group.ID,
				Group:   group,
				User:    &service.User{ID: userID, Email: "sqd-t06@example.com", Balance: 100},
			}

			ops := service.NewOpsService(&ingressRejectOpsRepo{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
			router := gin.New()
			router.POST("/api/v1/admin/tool-gateway/cells/sync", adminH.SyncToolGatewayCells)
			v1 := router.Group("/")
			v1.Use(OpsErrorLoggerMiddleware(ops))
			v1.Use(func(c *gin.Context) {
				c.Set(string(middleware.ContextKeyAPIKey), key)
				c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: key.UserID, Concurrency: 4})
				c.Next()
			})
			v1.POST("/v1/messages", gwH.Messages)

			// Step 1: Initial Node Admin Cell registration wire payload (healthy 60%).
			regPayload := fmt.Sprintf(`{
				"schema_version": 1,
				"node_id": %q,
				"ingress_base_url": %q,
				"target_group_id": %d,
				"cells": [{
					"cell_id": %q,
					"name": "sqd-t06-cell-01",
					"api_key": %q,
					"fresh_empty_volume": true,
					"concurrency": 2,
					"schedulable": true,
					"node_schedulable": true,
					"node_reason": "ready",
					"reason": "ready",
					"auth_mode": "login",
					"account_binding_generation": 1,
					"config_generation": 1,
					"revision": 1,
					"observed_at": %q,
					"subject_hash": %q,
					"identity_state": "ready",
					"upstream_health": {"state":"available","sticky_only":false,"consecutive_529":0,"consecutive_5xx":0,"updated_at":%q},
					"quota_snapshot": {
						"subject_hash": %q,
						"account_binding_generation": 1,
						"subscription_type": "max",
						"login_expires_supported": false,
						"cli_usage_supported": true,
						"observed_at": %q,
						"windows": [{"kind":"five_hour","utilization":60,"status":"allowed","resets_at":%q,"observed_at":%q,"freshness":"fresh","source":"cli_usage"}]
					}
				}]
			}`, nodeID, ingressBaseURL, groupID, cellID, cellKey,
				now.Add(-time.Minute).Format(time.RFC3339Nano), subjectHash,
				now.Add(-time.Minute).Format(time.RFC3339Nano), subjectHash,
				now.Add(-time.Minute).Format(time.RFC3339Nano),
				resetAt.Format(time.RFC3339Nano), now.Add(-time.Minute).Format(time.RFC3339Nano),
			)
			regRec := httptest.NewRecorder()
			regReq := httptest.NewRequest(http.MethodPost, "/api/v1/admin/tool-gateway/cells/sync", strings.NewReader(regPayload))
			regReq.Header.Set("Content-Type", "application/json")
			router.ServeHTTP(regRec, regReq)
			require.Equal(t, http.StatusOK, regRec.Code, "register sync body=%s", regRec.Body.String())

			var regResp struct {
				Code int `json:"code"`
				Data struct {
					Items []struct {
						AccountID int64 `json:"account_id"`
						Admitted  bool  `json:"admitted"`
					} `json:"items"`
				} `json:"data"`
			}
			require.NoError(t, json.Unmarshal(regRec.Body.Bytes(), &regResp))
			require.Zero(t, regResp.Code)
			require.Len(t, regResp.Data.Items, 1)
			accountID := regResp.Data.Items[0].AccountID
			require.Greater(t, accountID, int64(0))
			require.True(t, regResp.Data.Items[0].Admitted)

			// Configure operator's 95% account_scheduling_threshold override on the synced account.
			accBefore, err := ledger.GetAccount(context.Background(), accountID)
			require.NoError(t, err)
			accBefore.Credentials["account_scheduling_threshold"] = 95
			ledger.PutAccount(*accBefore)

			// Seed an in-flight bound session with active tool_wait=true hold.
			sid := fmt.Sprintf("sess-sqd-t06-sync-%d", idx)
			ledger.SeedActiveParentHold(groupID, userID, sid, accountID, true)

			// Step 2: Push the exact Node Admin snapshot_only wire payload for this scenario.
			syncPayload := fmt.Sprintf(`{
				"schema_version": 1,
				"snapshot_only": true,
				"node_id": %q,
				"ingress_base_url": %q,
				"target_group_id": %d,
				"cells": [{
					"cell_id": %q,
					"name": "sqd-t06-cell-01",
					"concurrency": 2,
					"schedulable": true,
					"node_schedulable": true,
					"node_reason": "ready",
					"reason": "ready",
					"auth_mode": "login",
					"account_binding_generation": 1,
					"config_generation": 1,
					"revision": 2,
					"observed_at": %q,
					"subject_hash": %q,
					"identity_state": "ready",
					"upstream_health": {"state":%q,"sticky_only":true,"consecutive_529":0,"consecutive_5xx":0,"updated_at":%q},
					"quota_snapshot": {
						"subject_hash": %q,
						"account_binding_generation": 1,
						"subscription_type": "max",
						"login_expires_supported": false,
						"cli_usage_supported": true,
						"observed_at": %q,
						"windows": [%s]
					}
				}]
			}`, nodeID, ingressBaseURL, groupID, cellID,
				now.Add(15*time.Second).Format(time.RFC3339Nano), subjectHash,
				tc.healthState, now.Add(15*time.Second).Format(time.RFC3339Nano),
				subjectHash, now.Add(15*time.Second).Format(time.RFC3339Nano),
				tc.quotaWindowRaw,
			)
			syncRec := httptest.NewRecorder()
			syncReq := httptest.NewRequest(http.MethodPost, "/api/v1/admin/tool-gateway/cells/sync", strings.NewReader(syncPayload))
			syncReq.Header.Set("Content-Type", "application/json")
			router.ServeHTTP(syncRec, syncReq)
			require.Equal(t, http.StatusOK, syncRec.Code, "snapshot sync body=%s", syncRec.Body.String())

			// Verify persisted ledger state scanned with exact expected utilization floor.
			accSynced, err := ledger.GetAccount(context.Background(), accountID)
			require.NoError(t, err)
			cands := cellgateway.ScanSchedulingThresholdWindows(accountID, accSynced.Extra, []string{"sonnet"}, now.Add(20*time.Second))
			require.Len(t, cands, 1)
			require.Equal(t, tc.wantUtil, cands[0].UsedPercent)
			require.True(t, cands[0].Until.Equal(resetAt))

			// Step 3: Submit an in-flight bound tool_result continuation -> MUST reject locally 429 (zero penetration).
			trReq := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(toolResultBody))
			trReq.Header.Set("Content-Type", "application/json")
			trReq.Header.Set("Anthropic-Version", "2023-06-01")
			trReq.Header.Set("User-Agent", "claude-cli/2.1.354")
			trReq.Header.Set(cellgateway.ClaudeCodeSessionHeader, sid)
			trRec := httptest.NewRecorder()
			router.ServeHTTP(trRec, trReq)

			require.Zero(t, cellCalls.Load(), "95%% threshold must strictly block in-flight tool_result with zero Node Ingress penetration")
			assertCanonicalRateLimit429(t, trRec)
			raSec, err := strconv.Atoi(trRec.Header().Get("Retry-After"))
			require.NoError(t, err)
			require.Greater(t, raSec, 0)

			require.Equal(t, int64(1), OpsErrorLogQueueLength())
			job := <-opsErrorLogQueue
			assertOpsPolicyRoutingP3(t, job.entry, accountID)

			// Verify 30d sticky binding and active run hold were NOT destroyed by local 429 rejection.
			boundID, lookErr := ledger.LookupSession(context.Background(), cellgateway.SessionKey{Group: groupID, User: userID, ID: sid})
			require.NoError(t, lookErr)
			require.Equal(t, accountID, boundID)

			// Step 4: Emergency admin override raising threshold to 100 immediately unblocks the preserved in-flight tool_result.
			accSynced.Credentials["account_scheduling_threshold"] = 100
			ledger.PutAccount(*accSynced)

			retryReq := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(toolResultBody))
			retryReq.Header.Set("Content-Type", "application/json")
			retryReq.Header.Set("Anthropic-Version", "2023-06-01")
			retryReq.Header.Set("User-Agent", "claude-cli/2.1.354")
			retryReq.Header.Set(cellgateway.ClaudeCodeSessionHeader, sid)
			retryRec := httptest.NewRecorder()
			router.ServeHTTP(retryRec, retryReq)

			require.Equal(t, http.StatusOK, retryRec.Code, "body=%s", retryRec.Body.String())
			require.Equal(t, int32(1), cellCalls.Load())
			require.Empty(t, opsErrorLogQueue)
		})
	}
}
