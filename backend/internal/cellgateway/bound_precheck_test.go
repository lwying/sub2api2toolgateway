//go:build unit

package cellgateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/domain"
	"github.com/stretchr/testify/require"
)

func TestPrecheckBoundCooldown_ReadOnlyGatesAndSecurityBoundaries(t *testing.T) {
	baseNow := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	gid := int64(8801)
	userA := int64(501)
	userB := int64(502)

	setup := func(t *testing.T, mutate func(*CellAccount)) (*Gateway, *MemCellLedgerAdapter, CellAccount) {
		t.Helper()
		ledger := NewMemCellLedgerAdapter()
		ledger.SetNow(func() time.Time { return baseNow })
		ledger.PutGroup(MemGroup{ID: gid, Name: "precheck-group", Platform: domain.PlatformAnthropic})
		acc := CellAccount{
			ID:          701,
			Name:        "cell-precheck",
			Platform:    domain.PlatformAnthropic,
			Type:        AccountTypeAPIKey,
			Status:      StatusActive,
			Schedulable: true,
			Concurrency: 1,
			GroupIDs:    []int64{gid},
			Credentials: map[string]any{
				"api_key":  "cell-key-precheck",
				"base_url": "https://cell.example:8443",
			},
			Extra: map[string]any{
				"tool_gateway_mode": true,
				"cell_id":           "cell-precheck",
				"auth_mode":         "login",
			},
		}
		if mutate != nil {
			mutate(&acc)
		}
		ledger.PutAccount(acc)
		ledger.BindAccountGroups(acc.ID, []int64{gid})
		_, err := ledger.AdmitCell(context.Background(), acc.ID)
		require.NoError(t, err)
		return NewGateway(&config.Config{}, ledger, nil), ledger, acc
	}

	makeReq := func(userID int64, sessionID, body string, countOnly bool) SegmentRequest {
		hdr := http.Header{
			"Content-Type":      {"application/json"},
			"Anthropic-Version": {"2023-06-01"},
		}
		if sessionID != "" {
			hdr.Set(ClaudeCodeSessionHeader, sessionID)
		}
		return SegmentRequest{
			GroupID:   &gid,
			UserID:    userID,
			Path:      "/v1/messages",
			Header:    hdr,
			Body:      []byte(body),
			Model:     "claude-sonnet-4-5",
			CountOnly: countOnly,
			Response:  httptest.NewRecorder(),
		}
	}

	const normalBody = `{"model":"claude-sonnet-4-5","max_tokens":64,"messages":[{"role":"user","content":"hello"}]}`
	const toolResultBody = `{"model":"claude-sonnet-4-5","max_tokens":64,"messages":[{"role":"user","content":"hi"},{"role":"assistant","content":[{"type":"tool_use","id":"t1","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"ok"}]}]}`

	t.Run("bound account above account_scheduling_threshold triggers even on tool_result", func(t *testing.T) {
		gw, ledger, acc := setup(t, func(a *CellAccount) {
			a.Credentials["account_scheduling_threshold"] = 90
			a.Extra["quota_snapshot"] = map[string]any{
				"windows": []any{
					map[string]any{
						"kind":        "five_hour",
						"utilization": 96.0,
						"freshness":   "fresh",
						"observed_at": baseNow.Format(time.RFC3339Nano),
						"resets_at":   baseNow.Add(15 * time.Minute).Format(time.RFC3339Nano),
					},
				},
			}
		})
		ledger.SeedSessionBinding(gid, userA, "sess-thresh", acc.ID)

		req := makeReq(userA, "sess-thresh", toolResultBody, false)
		cdErr, gotAcc, reason := gw.PrecheckBoundCooldown(context.Background(), req)
		require.NotNil(t, cdErr)
		require.Equal(t, "rate_limited", cdErr.State)
		require.Equal(t, "account_scheduling_threshold", reason)
		require.NotNil(t, gotAcc)
		require.Equal(t, acc.ID, gotAcc.ID)

		var selectedID int64
		var limitedReason string
		req.Hooks.OnAccountSelected = func(a *CellAccount) { selectedID = a.ID }
		req.Hooks.OnClientBusinessLimited = func(r string) { limitedReason = r }
		rec := req.Response.(*httptest.ResponseRecorder)
		gw.WriteBoundCooldownReject(req, cdErr, gotAcc, reason)
		require.Equal(t, http.StatusTooManyRequests, rec.Code)
		require.Contains(t, rec.Body.String(), ClientRateLimitMessage)
		require.Equal(t, "300", rec.Header().Get("Retry-After"))
		require.Equal(t, acc.ID, selectedID)
		require.Equal(t, "account_scheduling_threshold", limitedReason)
	})

	t.Run("bound account in base hard cooldown rejects normal request but allows tool_result exemption", func(t *testing.T) {
		gw, ledger, acc := setup(t, func(a *CellAccount) {
			a.Extra["upstream_health"] = map[string]any{
				"state": "rate_limited",
				"until": baseNow.Add(2 * time.Minute).Format(time.RFC3339Nano),
			}
		})
		ledger.SeedSessionBinding(gid, userA, "sess-base", acc.ID)

		cdErr, gotAcc, reason := gw.PrecheckBoundCooldown(context.Background(), makeReq(userA, "sess-base", normalBody, false))
		require.NotNil(t, cdErr)
		require.Equal(t, "rate_limited", cdErr.State)
		require.Empty(t, reason)
		require.NotNil(t, gotAcc)

		// tool_result may penetrate transient base cooldown via ADR-0010 -> must NOT precheck-reject.
		cdErrTool, gotAccTool, reasonTool := gw.PrecheckBoundCooldown(context.Background(), makeReq(userA, "sess-base", toolResultBody, false))
		require.Nil(t, cdErrTool)
		require.Nil(t, gotAccTool)
		require.Empty(t, reasonTool)
	})

	t.Run("cross-user probe, unbound session, CountOnly, and action_required return nil", func(t *testing.T) {
		gw, ledger, acc := setup(t, func(a *CellAccount) {
			a.Extra["upstream_health"] = map[string]any{
				"state": "rate_limited",
				"until": baseNow.Add(5 * time.Minute).Format(time.RFC3339Nano),
			}
		})
		ledger.SeedSessionBinding(gid, userA, "sess-owned-a", acc.ID)

		// Cross-user probe
		cdErr, _, _ := gw.PrecheckBoundCooldown(context.Background(), makeReq(userB, "sess-owned-a", normalBody, false))
		require.Nil(t, cdErr)

		// Unbound session
		cdErr, _, _ = gw.PrecheckBoundCooldown(context.Background(), makeReq(userA, "sess-unbound", normalBody, false))
		require.Nil(t, cdErr)

		// CountOnly
		cdErr, _, _ = gw.PrecheckBoundCooldown(context.Background(), makeReq(userA, "sess-owned-a", normalBody, true))
		require.Nil(t, cdErr)

		// Structurally ineligible (action_required -> 503, not 429)
		acc.Extra["upstream_health"] = map[string]any{"state": "action_required"}
		ledger.SyncAccountState(acc)
		cdErr, _, _ = gw.PrecheckBoundCooldown(context.Background(), makeReq(userA, "sess-owned-a", normalBody, false))
		require.Nil(t, cdErr)
	})
}
