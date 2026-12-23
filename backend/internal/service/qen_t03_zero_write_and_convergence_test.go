//go:build unit

package service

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
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestQENT03_ToolGatewayZeroWriteIsolation_ReadOnlyDiagnostics_AndQuotaExceeded(t *testing.T) {
	accountSchedulingThresholdsSF.Forget(SettingKeyAccountSchedulingThresholds)
	accountSchedulingThresholdsCache.Store(&cachedAccountSchedulingThresholds{})

	settingsRepo := newMockSettingRepo()
	settingsRepo.data[SettingKeyAccountSchedulingThresholds] = `{"anthropic":95}`
	settingSvc := NewSettingService(settingsRepo, &config.Config{})

	accountRepo := &rateLimitAccountRepoStub{}
	rl := NewRateLimitService(accountRepo, nil, &config.Config{}, nil, nil)
	rl.SetSettingService(settingSvc)

	now := time.Now().UTC()
	resetAt := now.Add(2 * time.Hour)

	acc := newAnthropicAPIKeyAccountForTest()
	acc.ID = 8801
	acc.Schedulable = true
	acc.Credentials["account_scheduling_threshold"] = 95
	acc.Extra = map[string]any{
		"tool_gateway_mode": true,
		"cell_id":           "cell-qen-t03",
		"auth_mode":         "login",
		"quota_snapshot": map[string]any{
			"windows": []any{
				map[string]any{
					"kind":        "five_hour",
					"utilization": 96.0,
					"freshness":   "fresh",
					"observed_at": now.Format(time.RFC3339Nano),
					"resets_at":   resetAt.Format(time.RFC3339Nano),
				},
			},
		},
	}

	// 1. Read-only diagnostic evaluator MUST report ShouldPause == true for ToolGateway quota_snapshot.windows.
	dec := EvaluateAccountSchedulingThreshold(acc, map[string]int{PlatformAnthropic: 95}, now)
	require.True(t, dec.ShouldPause, "read-only EvaluateAccountSchedulingThreshold must recognize ToolGateway quota_snapshot.windows")
	require.Equal(t, "5h", dec.Window)
	require.Equal(t, 95, dec.ThresholdPercent)
	require.Equal(t, 96.0, dec.UsedPercent)
	require.NotNil(t, dec.Until)
	require.Equal(t, resetAt, *dec.Until)

	// 2. ApplyAccountSchedulingThreshold MUST return false with ZERO DB/Redis writes for ToolGateway Cell accounts,
	// including when platform-level threshold (e.g. 80%) is below sticky-only (85%) so acc.IsSchedulable() == true!
	blocked := rl.ApplyAccountSchedulingThreshold(context.Background(), acc)
	require.False(t, blocked, "ApplyAccountSchedulingThreshold must never block/write temp_unschedulable_until for ToolGateway Cells")
	require.Zero(t, accountRepo.tempCalls, "must make zero SetTempUnschedulable DB writes for ToolGateway Cells")
	require.Nil(t, acc.TempUnschedulableUntil)
	require.Empty(t, acc.TempUnschedulableReason)

	settingsRepo.data[SettingKeyAccountSchedulingThresholds] = `{"anthropic":80}`
	accountSchedulingThresholdsSF.Forget(SettingKeyAccountSchedulingThresholds)
	accountSchedulingThresholdsCache.Store(&cachedAccountSchedulingThresholds{})
	accPlat := newAnthropicAPIKeyAccountForTest()
	accPlat.ID = 8809
	accPlat.Schedulable = true
	accPlat.Extra = map[string]any{
		"tool_gateway_mode": true,
		"cell_id":           "cell-qen-t03-plat",
		"auth_mode":         "login",
		"quota_snapshot": map[string]any{
			"windows": []any{
				map[string]any{
					"kind":        "five_hour",
					"utilization": 82.0,
					"freshness":   "fresh",
					"observed_at": now.Format(time.RFC3339Nano),
					"resets_at":   resetAt.Format(time.RFC3339Nano),
				},
			},
		},
	}
	require.True(t, accPlat.IsSchedulable(), "below 85%% sticky-only with platform-only threshold, IsSchedulable() is true so IsToolGateway() guard is load-bearing")
	require.False(t, rl.ApplyAccountSchedulingThreshold(context.Background(), accPlat), "platform-threshold breach must still not write temp_unschedulable_until for ToolGateway Cell")
	require.Zero(t, accountRepo.tempCalls, "must still make zero SetTempUnschedulable DB writes")
	require.Nil(t, accPlat.TempUnschedulableUntil)
	settingsRepo.data[SettingKeyAccountSchedulingThresholds] = `{"anthropic":95}`
	accountSchedulingThresholdsSF.Forget(SettingKeyAccountSchedulingThresholds)
	accountSchedulingThresholdsCache.Store(&cachedAccountSchedulingThresholds{})

	// 3. GatewayService.isAccountBlockedBySchedulingThreshold & isCellHostEligible must NOT short-circuit to 503.
	svc := &GatewayService{
		cfg:              &config.Config{},
		rateLimitService: rl,
		settingService:   settingSvc,
	}
	require.False(t, svc.isAccountBlockedBySchedulingThreshold(context.Background(), acc))
	acc.GroupIDs = []int64{77}
	require.True(t, svc.isCellHostEligible(context.Background(), acc, 77, "claude-sonnet-5-5"),
		"isCellHostEligible must not short-circuit ToolGateway Cell at 96% into 503")

	// 4. Service CellAdmitsWithGroupLatch converges onto cellgateway while preserving SupportsAccountQuota() && IsQuotaExceeded()!
	accClean := newAnthropicAPIKeyAccountForTest()
	accClean.ID = 8802
	accClean.Schedulable = true
	accClean.Extra = map[string]any{
		"tool_gateway_mode": true,
		"cell_id":           "cell-quota-dollar",
		"auth_mode":         "env",
		"quota_limit":       10.0,
		"quota_used":        12.0,
	}
	require.True(t, accClean.SupportsAccountQuota() && accClean.IsQuotaExceeded())
	require.False(t, accClean.CellAdmitsWithGroupLatch(CellPost{Model: "claude-sonnet-5-5"}, now, false),
		"converged service admission must still enforce SupportsAccountQuota && IsQuotaExceeded")

	// 5. TempUnschedulableReason survives toCellGatewayAccount -> accountFromCellGateway round-trip.
	accClean.TempUnschedulableReason = `{"source":"account_scheduling_threshold","platform":"anthropic"}`
	ca := accClean.toCellGatewayAccount()
	require.Equal(t, accClean.TempUnschedulableReason, ca.TempUnschedulableReason)
	require.True(t, ca.QuotaExceeded)
	roundTrip := accountFromCellGateway(ca)
	require.Equal(t, accClean.TempUnschedulableReason, roundTrip.TempUnschedulableReason)
}

func TestQENT03_BuildCellSegmentHooks_PlatformThresholdAndZeroWriteBound429(t *testing.T) {
	accountSchedulingThresholdsSF.Forget(SettingKeyAccountSchedulingThresholds)
	accountSchedulingThresholdsCache.Store(&cachedAccountSchedulingThresholds{})

	settingsRepo := newMockSettingRepo()
	settingsRepo.data[SettingKeyAccountSchedulingThresholds] = `{"anthropic":95}`
	settingSvc := NewSettingService(settingsRepo, &config.Config{})

	accountRepo := &rateLimitAccountRepoStub{}
	rl := NewRateLimitService(accountRepo, nil, &config.Config{}, nil, nil)
	rl.SetSettingService(settingSvc)

	now := time.Now().UTC()
	resetAt := now.Add(90 * time.Minute)
	var groupID int64 = 9935

	acc := newAnthropicAPIKeyAccountForTest()
	acc.ID = 99351
	acc.Schedulable = true
	acc.GroupIDs = []int64{groupID}
	acc.Extra = map[string]any{
		"tool_gateway_mode": true,
		"cell_id":           "cell-host-hook",
		"auth_mode":         "login",
		"quota_snapshot": map[string]any{
			"windows": []any{
				map[string]any{
					"kind":        "five_hour",
					"utilization": 50.0,
					"freshness":   "fresh",
					"observed_at": now.Format(time.RFC3339Nano),
					"resets_at":   resetAt.Format(time.RFC3339Nano),
				},
			},
		},
	}

	ledger := cellgateway.NewMemCellLedgerAdapter()
	ledger.PutGroup(cellgateway.MemGroup{ID: groupID, Name: "tg-qen-t03-svc", Platform: PlatformAnthropic})
	ledger.PutAccount(*acc.toCellGatewayAccount())
	ledger.BindAccountGroups(acc.ID, []int64{groupID})
	_, err := ledger.AdmitCell(context.Background(), acc.ID)
	require.NoError(t, err)

	svc := &GatewayService{
		cfg:              &config.Config{},
		rateLimitService: rl,
		settingService:   settingSvc,
		httpUpstream: &anthropicHTTPUpstreamRecorder{resp: &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"application/json"}, "X-Agw-Segment-Outcome": {"accepted"}, "X-Agw-Turn-Terminal": {"true"}},
			Body:       io.NopCloser(strings.NewReader(`{"id":"msg_1","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)),
		}},
	}
	wireServiceTestTurnstile(svc, ledger, acc)

	reqBody := []byte(`{"model":"claude-sonnet-5-5","max_tokens":64,"stream":false,"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hi"}]}`)

	// 1. Pin session at 50%.
	rec1 := httptest.NewRecorder()
	c1, _ := gin.CreateTestContext(rec1)
	c1.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	c1.Request.Header.Set(claudeCodeSessionHeader, "sess-svc-t03")
	key := &APIKey{UserID: 1001, GroupID: &groupID, Group: &Group{ID: groupID, Platform: PlatformAnthropic}}
	handled, _, _, err := runServiceTurnstile(context.Background(), svc, c1, key, reqBody, "claude-sonnet-5-5", false, false, 0)
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, http.StatusOK, rec1.Code)

	// 2. Push utilization to 96% (only platform threshold 95% configured; no per-account threshold).
	acc.Extra["quota_snapshot"] = map[string]any{
		"windows": []any{
			map[string]any{
				"kind":        "five_hour",
				"utilization": 96.0,
				"freshness":   "fresh",
				"observed_at": now.Format(time.RFC3339Nano),
				"resets_at":   resetAt.Format(time.RFC3339Nano),
			},
		},
	}
	ledger.PutAccount(*acc.toCellGatewayAccount())

	// BuildCellSegmentHooks passes PlatformSchedulingThreshold -> bound session returns 429 (NOT 503!) and zero DB writes!
	rec2 := httptest.NewRecorder()
	c2, _ := gin.CreateTestContext(rec2)
	c2.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	c2.Request.Header.Set(claudeCodeSessionHeader, "sess-svc-t03")
	handled, _, _, _ = runServiceTurnstile(context.Background(), svc, c2, key, reqBody, "claude-sonnet-5-5", false, false, 0)
	require.True(t, handled)
	require.Equal(t, http.StatusTooManyRequests, rec2.Code, rec2.Body.String())
	require.NotEmpty(t, rec2.Header().Get("Retry-After"))
	require.Contains(t, rec2.Body.String(), cellgateway.ClientRateLimitMessage)
	require.Zero(t, accountRepo.tempCalls, "must never write temp_unschedulable_until for ToolGateway account")
}
