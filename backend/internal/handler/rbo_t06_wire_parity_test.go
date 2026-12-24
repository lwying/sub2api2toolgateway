//go:build unit

package handler

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestRBOT06_CrossRepoWireParity_EndToEnd(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const (
		groupID int64 = 9860
		userID  int64 = 98600
	)
	gid := groupID

	newCell := func(id int64, cellID string) cellgateway.CellAccount {
		return cellgateway.CellAccount{
			ID:          id,
			Name:        cellID,
			Platform:    service.PlatformAnthropic,
			Type:        service.AccountTypeAPIKey,
			Status:      "active",
			Schedulable: true,
			Concurrency: 4,
			Credentials: map[string]any{
				"api_key":  "secret-" + cellID,
				"base_url": "https://" + cellID + ".internal:8443",
			},
			Extra: map[string]any{
				"tool_gateway_mode": true,
				"cell_id":           cellID,
				"auth_mode":         "env",
				"max_scopes":        4,
				"max_main_sessions": 4,
			},
			GroupIDs: []int64{groupID},
		}
	}

	newFixture := func(t *testing.T, accounts ...cellgateway.CellAccount) (*cellgateway.Gateway, *cellgateway.MemCellLedgerAdapter) {
		t.Helper()
		ledger := cellgateway.NewMemCellLedgerAdapter()
		ledger.PutGroup(cellgateway.MemGroup{ID: groupID, Name: "tg-rbo-t06", Platform: service.PlatformAnthropic})
		for _, acc := range accounts {
			ledger.PutAccount(acc)
			ledger.BindAccountGroups(acc.ID, []int64{groupID})
			_, err := ledger.AdmitCell(context.Background(), acc.ID)
			require.NoError(t, err)
		}
		return cellgateway.NewGateway(&config.Config{}, ledger, nil), ledger
	}

	assertZeroAGWHeaders := func(t *testing.T, h http.Header) {
		t.Helper()
		for k := range h {
			require.False(t, strings.HasPrefix(strings.ToLower(k), "x-agw-"), "leaked %s", k)
		}
	}

	makeHeader := func(kv ...string) http.Header {
		h := make(http.Header, len(kv)/2)
		for i := 0; i+1 < len(kv); i += 2 {
			h.Set(kv[i], kv[i+1])
		}
		return h
	}

	t.Run("agent-cli BillableWireCounts model on 503 aligns UpstreamResponseModel and dual-column upstream_request_id", func(t *testing.T) {
		setupOpsErrorLogTestQueue(t, 4)
		ops := service.NewOpsService(&ingressRejectOpsRepo{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		gwSvc := &service.GatewayService{}
		cell1 := newCell(98601, "cell-01")
		gw, ledger := newFixture(t, cell1)

		// Exact JSON wire format produced by agent-cli ResponseUsage.BillableWireCounts().
		const cellBillableWire = `{"cache_creation_input_tokens":0,"cache_read_input_tokens":5000,"duration_ms":37100,"input_tokens":12434,"model":"claude-opus-5-6","output_tokens":4}`

		var gotReceipt *cellgateway.BillingReceipt
		router := gin.New()
		router.Use(OpsErrorLoggerMiddleware(ops))
		router.POST("/v1/messages", func(c *gin.Context) {
			srvHooks := gwSvc.BuildCellSegmentHooks(c, nil, service.CellSegmentCallbacks{}, nil)
			hooks := cellgateway.SegmentHooks{
				OnUpstreamError: srvHooks.OnUpstreamError,
				DoIngress: func(_ context.Context, _ *cellgateway.CellAccount, _ *http.Request) (*http.Response, error) {
					return &http.Response{
						StatusCode: http.StatusServiceUnavailable,
						Header: makeHeader(
							"Content-Type", "application/json",
							cellgateway.SegmentOutcomeHeader, "accepted",
							cellgateway.TurnTerminalHeader, "state_committed",
							cellgateway.OperationIDHeader, "op-wire-503",
							cellgateway.BillableUsageHeader, cellBillableWire,
						),
						Body: io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"api_error","message":"Service temporarily unavailable"}}`)),
					}, nil
				},
			}
			_, receipt, _ := gw.HandleSegment(c.Request.Context(), cellgateway.SegmentRequest{
				GroupID:  &gid,
				UserID:   userID,
				Path:     "/v1/messages",
				Model:    "claude-haiku-5-5",
				Header:   c.Request.Header.Clone(),
				Body:     []byte(`{"model":"claude-haiku-5-5","max_tokens":64,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"probe"}]}`),
				Response: c.Writer,
				Hooks:    hooks,
			})
			gotReceipt = receipt
		})

		req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(cellgateway.ClaudeCodeSessionHeader, "sess-rbo-t06-503")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		require.Equal(t, http.StatusServiceUnavailable, rec.Code)
		assertZeroAGWHeaders(t, rec.Header())
		require.Equal(t, 0, ledger.TotalActiveHolds())
		require.NotNil(t, gotReceipt)
		require.Equal(t, "claude-opus-5-6", gotReceipt.UpstreamResponseModel)
		require.Equal(t, "op-wire-503", gotReceipt.RequestID)
		require.GreaterOrEqual(t, gotReceipt.Duration, 37100*time.Millisecond)

		tgAcc := &service.Account{
			ID:       cell1.ID,
			Platform: service.PlatformAnthropic,
			Type:     service.AccountTypeAPIKey,
			Extra:    map[string]any{"tool_gateway_mode": true},
		}
		usageUpstreamReqID := service.UpstreamRequestIDFromHeaders(tgAcc, gotReceipt.UpstreamHeaders)
		require.Equal(t, "op-wire-503", usageUpstreamReqID)

		require.Equal(t, int64(1), OpsErrorLogQueueLength())
		job := <-opsErrorLogQueue
		require.NotNil(t, job.entry.UpstreamErrorsJSON)
		events, err := service.ParseOpsUpstreamErrors(*job.entry.UpstreamErrorsJSON)
		require.NoError(t, err)
		require.Len(t, events, 1)
		require.Equal(t, usageUpstreamReqID, events[0].UpstreamRequestID, "usage_logs.upstream_request_id MUST match ops_error_logs.upstream_request_id")
	})

	t.Run("all agent-cli negotiable 400 wire shapes pass through Gateway + OpsErrorLoggerMiddleware as request/client", func(t *testing.T) {
		for _, field := range []string{"safeguards", "speed"} {
			t.Run(field, func(t *testing.T) {
				setupOpsErrorLogTestQueue(t, 4)
				ops := service.NewOpsService(&ingressRejectOpsRepo{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
				gwSvc := &service.GatewayService{}
				cell1 := newCell(98602, "cell-01")
				gw, ledger := newFixture(t, cell1)

				router := gin.New()
				router.Use(OpsErrorLoggerMiddleware(ops))
				router.POST("/v1/messages", func(c *gin.Context) {
					srvHooks := gwSvc.BuildCellSegmentHooks(c, nil, service.CellSegmentCallbacks{}, nil)
					hooks := cellgateway.SegmentHooks{
						OnUpstreamError: srvHooks.OnUpstreamError,
						DoIngress: func(_ context.Context, _ *cellgateway.CellAccount, _ *http.Request) (*http.Response, error) {
							return &http.Response{
								StatusCode: http.StatusBadRequest,
								Header: makeHeader(
									"Content-Type", "application/json",
									"X-Should-Retry", "false",
									cellgateway.SegmentOutcomeHeader, "refused_before_start",
									cellgateway.ErrorCodeHeader, "negotiable_capability_rejected",
									cellgateway.OperationIDHeader, "op-wire-neg-"+field,
								),
								Body: io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"invalid_request_error","message":"unsupported request field: ` + field + `"}}`)),
							}, nil
						},
					}
					_, _, _ = gw.HandleSegment(c.Request.Context(), cellgateway.SegmentRequest{
						GroupID:  &gid,
						UserID:   userID,
						Path:     "/v1/messages",
						Model:    "claude-opus-5-6",
						Header:   c.Request.Header.Clone(),
						Body:     []byte(`{"model":"claude-opus-5-6","max_tokens":64,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hi"}]}`),
						Response: c.Writer,
						Hooks:    hooks,
					})
				})

				req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set(cellgateway.ClaudeCodeSessionHeader, "sess-rbo-t06-neg-"+field)
				rec := httptest.NewRecorder()
				router.ServeHTTP(rec, req)

				require.Equal(t, http.StatusBadRequest, rec.Code)
				require.Contains(t, rec.Body.String(), "unsupported request field: "+field)
				require.Equal(t, "false", rec.Header().Get("X-Should-Retry"))
				assertZeroAGWHeaders(t, rec.Header())
				require.Equal(t, 0, ledger.TotalActiveHolds())

				require.Equal(t, int64(1), OpsErrorLogQueueLength())
				job := <-opsErrorLogQueue
				require.Equal(t, "request", job.entry.ErrorPhase)
				require.Equal(t, "client", job.entry.ErrorOwner)
				require.Nil(t, job.entry.UpstreamErrorsJSON)
			})
		}
	})

	t.Run("production multi-hop fork-A 409 + stream disconnect release hold keep 30d sticky and route fork-B to same Cell", func(t *testing.T) {
		cell1 := newCell(98611, "cell-01")
		cell2 := newCell(98612, "cell-02")
		gw, ledger := newFixture(t, cell1, cell2)
		const sid = "sess-rbo-t06-prod-drama"
		const toolReq = `{"model":"claude-opus-5-6","max_tokens":1024,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"run"}]}`
		const streamReq = `{"model":"claude-opus-5-6","max_tokens":1024,"stream":true,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"run"}]}`

		// Step 1: Initial turn pins session to a Cell and enters tool_wait hold.
		var pinnedID int64
		w1 := httptest.NewRecorder()
		handled, _, err := gw.HandleSegment(context.Background(), cellgateway.SegmentRequest{
			GroupID:            &gid,
			UserID:             userID,
			Path:               "/v1/messages",
			Model:              "claude-opus-5-6",
			MaxAccountSwitches: 3,
			Header: http.Header{
				"Content-Type":                      {"application/json"},
				cellgateway.ClaudeCodeSessionHeader: {sid},
			},
			Body:     []byte(toolReq),
			Response: w1,
			Hooks: cellgateway.SegmentHooks{
				DoIngress: func(_ context.Context, acc *cellgateway.CellAccount, _ *http.Request) (*http.Response, error) {
					pinnedID = acc.ID
					return &http.Response{
						StatusCode: http.StatusOK,
						Header: makeHeader(
							"Content-Type", "application/json",
							cellgateway.SegmentOutcomeHeader, "accepted",
							cellgateway.BillableUsageHeader, `{"input_tokens":0,"output_tokens":0}`,
						),
						Body: io.NopCloser(strings.NewReader(`{"id":"msg_t1","type":"message","role":"assistant","model":"claude-opus-5-6","content":[{"type":"tool_use","id":"toolu_1","name":"Read","input":{}}],"stop_reason":"tool_use","usage":{"input_tokens":100,"output_tokens":50}}`)),
					}, nil
				},
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, http.StatusOK, w1.Code)
		require.Equal(t, 1, ledger.TotalActiveHolds(), "tool_use boundary must hold slot")

		// Step 2: Main-session continuation hits 409 tool_delivery_unknown with state_committed + 37.1s Opus billable usage
		// (real Agent Desktop sends only X-Claude-Code-Session-Id while Cell internally resolves fork-A / fork-B).
		w2 := httptest.NewRecorder()
		handled, rec2, err := gw.HandleSegment(context.Background(), cellgateway.SegmentRequest{
			GroupID:            &gid,
			UserID:             userID,
			Path:               "/v1/messages",
			Model:              "claude-opus-5-6",
			MaxAccountSwitches: 3,
			Header: http.Header{
				"Content-Type":                      {"application/json"},
				cellgateway.ClaudeCodeSessionHeader: {sid},
			},
			Body:     []byte(toolReq),
			Response: w2,
			Hooks: cellgateway.SegmentHooks{
				DoIngress: func(_ context.Context, acc *cellgateway.CellAccount, _ *http.Request) (*http.Response, error) {
					require.Equal(t, pinnedID, acc.ID)
					return &http.Response{
						StatusCode: http.StatusConflict,
						Header: makeHeader(
							"Content-Type", "application/json",
							cellgateway.SegmentOutcomeHeader, "accepted",
							cellgateway.TurnTerminalHeader, "state_committed",
							cellgateway.OperationIDHeader, "op-forkA-409",
							cellgateway.BillableUsageHeader, `{"input_tokens":18000,"output_tokens":420,"cache_read_input_tokens":120000,"duration_ms":37100,"model":"claude-opus-5-6"}`,
						),
						Body: io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"conflict_error","message":"Tool delivery or execution outcome could not be confirmed."}}`)),
					}, nil
				},
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, http.StatusConflict, w2.Code)
		assertZeroAGWHeaders(t, w2.Header())
		require.Equal(t, 0, ledger.TotalActiveHolds(), "409 state_committed must immediately release hold")
		require.NotNil(t, rec2)
		require.Equal(t, 18000, rec2.Usage.InputTokens)
		require.Equal(t, "claude-opus-5-6", rec2.UpstreamResponseModel)
		boundAcc, bound := ledger.InspectBinding(groupID, sid)
		require.True(t, bound)
		require.Equal(t, pinnedID, boundAcc)

		// Step 3: Main-session SSE disconnects right after : agw-turn-terminal true before event: error.
		w3 := httptest.NewRecorder()
		handled, rec3, err3 := gw.HandleSegment(context.Background(), cellgateway.SegmentRequest{
			GroupID: &gid,
			UserID:  userID,
			Path:    "/v1/messages",
			Model:   "claude-opus-5-6",
			Stream:  true,
			Header: http.Header{
				"Content-Type":                      {"application/json"},
				cellgateway.ClaudeCodeSessionHeader: {sid},
			},
			Body:     []byte(streamReq),
			Response: w3,
			Hooks: cellgateway.SegmentHooks{
				DoIngress: func(_ context.Context, acc *cellgateway.CellAccount, _ *http.Request) (*http.Response, error) {
					require.Equal(t, pinnedID, acc.ID)
					return &http.Response{
						StatusCode: http.StatusOK,
						Header: makeHeader(
							"Content-Type", "text/event-stream",
							cellgateway.SegmentOutcomeHeader, "accepted",
							cellgateway.OperationIDHeader, "op-forkA-stream-disc",
						),
						Body: io.NopCloser(strings.NewReader(": agw-billable-usage {\"input_tokens\":500,\"output_tokens\":20,\"model\":\"claude-opus-5-6\"}\n\n: agw-turn-terminal true\n\n")),
					}, nil
				},
			},
		})
		require.Error(t, err3)
		require.True(t, handled)
		require.Equal(t, 0, ledger.TotalActiveHolds(), "stream disconnect after : agw-turn-terminal true must release hold")
		require.NotNil(t, rec3)
		require.Equal(t, "claude-opus-5-6", rec3.UpstreamResponseModel)

		// Step 4: Recovery turn lands on the exact SAME pinned Cell, succeeds 200 OK, and settles carried-over tokens!
		w4 := httptest.NewRecorder()
		handled, rec4, err4 := gw.HandleSegment(context.Background(), cellgateway.SegmentRequest{
			GroupID: &gid,
			UserID:  userID,
			Path:    "/v1/messages",
			Model:   "claude-opus-5-6",
			Header: http.Header{
				"Content-Type":                      {"application/json"},
				cellgateway.ClaudeCodeSessionHeader: {sid},
			},
			Body:     []byte(toolReq),
			Response: w4,
			Hooks: cellgateway.SegmentHooks{
				DoIngress: func(_ context.Context, acc *cellgateway.CellAccount, _ *http.Request) (*http.Response, error) {
					require.Equal(t, pinnedID, acc.ID, "recovery turn must stay pinned to original Cell")
					return &http.Response{
						StatusCode: http.StatusOK,
						Header: makeHeader(
							"Content-Type", "application/json",
							cellgateway.SegmentOutcomeHeader, "accepted",
							cellgateway.BillableUsageHeader, `{"input_tokens":1900,"output_tokens":95,"model":"claude-opus-5-6"}`,
						),
						Body: io.NopCloser(strings.NewReader(`{"id":"msg_fB","type":"message","role":"assistant","model":"claude-opus-5-6","content":[{"type":"text","text":"recovered"}],"stop_reason":"end_turn","usage":{"input_tokens":100,"output_tokens":15}}`)),
					}, nil
				},
			},
		})
		require.NoError(t, err4)
		require.True(t, handled)
		require.Equal(t, http.StatusOK, w4.Code)
		require.Equal(t, 0, ledger.TotalActiveHolds())
		require.NotNil(t, rec4)
		require.Equal(t, 1900, rec4.Usage.InputTokens)
		require.Equal(t, 95, rec4.Usage.OutputTokens)
		require.Equal(t, "claude-opus-5-6", rec4.UpstreamResponseModel)
	})
}
