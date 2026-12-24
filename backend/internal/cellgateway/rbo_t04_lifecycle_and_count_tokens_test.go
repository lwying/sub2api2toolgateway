//go:build unit

package cellgateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

type countingLeaseLedger struct {
	*MemCellLedgerAdapter
	selectAndLeaseCalls atomic.Int32
}

func (c *countingLeaseLedger) SelectAndLease(
	ctx context.Context,
	req LeaseRequest,
	fn func(ctx context.Context, seg *ProvisionalSegment) (LeaseDisposition, error),
) error {
	c.selectAndLeaseCalls.Add(1)
	return c.MemCellLedgerAdapter.SelectAndLease(ctx, req, fn)
}

func assertNoDuplicateLifecycleTokens(t *testing.T, state string) {
	t.Helper()
	seen := make(map[string]struct{})
	for _, tok := range strings.Split(state, "+") {
		_, dup := seen[tok]
		require.False(t, dup, "LifecycleState %q contains duplicate token %q", state, tok)
		seen[tok] = struct{}{}
	}
}

func TestRBOT04_LifecycleState_TokenDeduplication_ExpiredCooldown_And_PrimaryReasonPreservation(t *testing.T) {
	now := time.Date(2026, 12, 24, 15, 0, 0, 0, time.UTC)
	obs := now.Add(-1 * time.Minute).Format(time.RFC3339Nano)
	futureReset := now.Add(2 * time.Hour).Format(time.RFC3339Nano)
	activeUntil := now.Add(30 * time.Minute).Format(time.RFC3339Nano)
	expiredUntil := now.Add(-10 * time.Minute).Format(time.RFC3339Nano)

	t.Run("expired cooldown with sticky_only never produces sticky_only+cooldown+sticky_only", func(t *testing.T) {
		extra := map[string]any{
			"auth_mode":        "login",
			"node_schedulable": true,
			"upstream_health": map[string]any{
				"state":       "cooldown",
				"reason_code": "rate_limit",
				"until":       expiredUntil,
				"sticky_only": true,
				"updated_at":  obs,
			},
			"quota_snapshot": map[string]any{
				"observed_at": obs,
				"windows": []any{
					map[string]any{
						"kind":        "five_hour",
						"utilization": 92.0,
						"freshness":   "fresh",
						"observed_at": obs,
						"resets_at":   futureReset,
					},
				},
			},
		}
		state, reason := LifecycleState(7, extra, now)
		assertNoDuplicateLifecycleTokens(t, state)
		require.Equal(t, "sticky_only", state, "expired cooldown must not produce ghost cooldown or duplicate sticky_only")
		require.Equal(t, "sticky_only", reason)
	})

	t.Run("expired cooldown with node_unschedulable never produces node_unschedulable+cooldown+node_unschedulable", func(t *testing.T) {
		extra := map[string]any{
			"auth_mode":        "login",
			"node_schedulable": false,
			"node_reason":      "gateway_unready",
			"upstream_health": map[string]any{
				"state":       "cooldown",
				"reason_code": "rate_limit",
				"until":       expiredUntil,
			},
		}
		state, reason := LifecycleState(7, extra, now)
		assertNoDuplicateLifecycleTokens(t, state)
		require.Equal(t, "node_unschedulable", state)
		require.Equal(t, "gateway_unready", reason)
	})

	t.Run("active cooldown with sticky_only and node_unschedulable has unique tokens and preserves primary reason", func(t *testing.T) {
		extra := map[string]any{
			"auth_mode":        "login",
			"node_schedulable": false,
			"node_reason":      "draining_inflight",
			"upstream_health": map[string]any{
				"state":       "cooldown",
				"reason_code": "upstream_rate_limited",
				"until":       activeUntil,
				"sticky_only": true,
				"updated_at":  obs,
				"model_cooldowns": map[string]any{
					"claude-opus-5-6":   map[string]any{"state": "cooldown", "until": activeUntil},
					"claude-sonnet-5-5": map[string]any{"state": "cooldown", "until": activeUntil},
				},
			},
		}
		state, reason := LifecycleState(7, extra, now)
		assertNoDuplicateLifecycleTokens(t, state)
		require.Equal(t, "cooldown+node_unschedulable+sticky_only+model_cooldown", state)
		require.Equal(t, "upstream_rate_limited claude-opus-5-6,claude-sonnet-5-5", reason, "primary cooldown reason must not be overwritten by node_reason")
	})

	t.Run("non_residential_test_blocked with action_required and !NodeSchedulable never duplicates node_unschedulable or overwrites high-priority reason", func(t *testing.T) {
		extra := map[string]any{
			"auth_mode":                    "login",
			"non_residential_test_blocked": true,
			"node_schedulable":             false,
			"node_reason":                  "gateway_unready",
			"upstream_health": map[string]any{
				"state":       "action_required",
				"reason_code": "reauth",
			},
		}
		state, reason := LifecycleState(7, extra, now)
		assertNoDuplicateLifecycleTokens(t, state)
		require.Equal(t, "node_unschedulable+action_required", state)
		require.Equal(t, NonResidentialTestProdReason, reason, "non_residential_test_blocked primary reason must not be overwritten by node_reason")
	})

	t.Run("route_auth_failed with !NodeSchedulable preserves cell_key primary reason", func(t *testing.T) {
		extra := map[string]any{
			"route_auth_failed": true,
			"node_schedulable":  false,
			"node_reason":       "gateway_unready",
		}
		state, reason := LifecycleState(7, extra, now)
		assertNoDuplicateLifecycleTokens(t, state)
		require.Equal(t, "route_auth_failed+node_unschedulable", state)
		require.Equal(t, "cell_key", reason)
	})
}

func TestRBOT04_CountTokens_SubscriptionCellShortCircuitsPreLease_EnvForwards_AndGatesHold(t *testing.T) {
	const (
		groupID int64 = 9840
		userID  int64 = 98400
		validCT       = `{"model":"claude-opus-5-6","messages":[{"role":"user","content":"count me"}]}`
	)
	gid := groupID

	newCell := func(id int64, cellID, authMode string) CellAccount {
		return CellAccount{
			ID:          id,
			Name:        cellID,
			Platform:    "anthropic",
			Type:        "apikey",
			Status:      "active",
			Schedulable: true,
			Concurrency: 4,
			Credentials: map[string]any{
				"api_key":  "key-" + cellID,
				"base_url": "https://" + cellID + ".internal:8443",
			},
			Extra: map[string]any{
				"tool_gateway_mode": true,
				"cell_id":           cellID,
				"auth_mode":         authMode,
				"max_scopes":        4,
				"max_main_sessions": 4,
			},
			GroupIDs: []int64{groupID},
		}
	}

	setup := func(t *testing.T, acc CellAccount, admit bool) (*Gateway, *countingLeaseLedger) {
		t.Helper()
		mem := NewMemCellLedgerAdapter()
		mem.PutGroup(MemGroup{ID: groupID, Name: "tg-ct", Platform: "anthropic"})
		mem.PutAccount(acc)
		mem.BindAccountGroups(acc.ID, []int64{groupID})
		if admit {
			_, err := mem.AdmitCell(context.Background(), acc.ID)
			require.NoError(t, err)
		}
		wrapped := &countingLeaseLedger{MemCellLedgerAdapter: mem}
		return NewGateway(&config.Config{}, wrapped, nil), wrapped
	}

	t.Run("fresh subscription login Cell short-circuits before SelectAndLease with zero holds and zero ingress calls", func(t *testing.T) {
		gw, ledger := setup(t, newCell(98401, "cell-sub-fresh", "login"), true)
		var ingressCalls, selectedCalls atomic.Int32

		w := httptest.NewRecorder()
		handled, receipt, err := gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID:   &gid,
			UserID:    userID,
			Path:      "/v1/messages/count_tokens",
			Model:     "claude-opus-5-6",
			CountOnly: true,
			Header: http.Header{
				"Content-Type":          {"application/json"},
				"Anthropic-Version":     {"2023-06-01"},
				ClaudeCodeSessionHeader: {"sess-ct-sub-fresh"},
			},
			Body:     []byte(validCT),
			Response: w,
			Hooks: SegmentHooks{
				OnAccountSelected: func(*CellAccount) { selectedCalls.Add(1) },
				DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
					ingressCalls.Add(1)
					return nil, errors.New("must not reach ingress")
				},
				EstimateCountTokens: func(body []byte) (int, error) {
					return 321, nil
				},
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.Nil(t, receipt)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.JSONEq(t, `{"input_tokens":321}`, w.Body.String())
		require.Zero(t, ingressCalls.Load(), "subscription Cell count_tokens must never hit DoIngress")
		require.Zero(t, ledger.selectAndLeaseCalls.Load(), "subscription Cell count_tokens must short-circuit BEFORE SelectAndLease")
		require.Zero(t, ledger.TotalActiveHolds())
		require.Equal(t, int32(1), selectedCalls.Load(), "OnAccountSelected must still fire")
		assertRBOT01NoAGWHeaders(t, w.Header())
	})

	t.Run("bound subscription login Cell short-circuits before SelectAndLease with zero holds and zero ingress calls", func(t *testing.T) {
		acc := newCell(98402, "cell-sub-bound", "login")
		gw, ledger := setup(t, acc, true)
		const sid = "sess-ct-sub-bound"
		ledger.SeedSessionBinding(groupID, userID, sid, acc.ID)

		var ingressCalls, selectedCalls atomic.Int32
		w := httptest.NewRecorder()
		handled, receipt, err := gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID:   &gid,
			UserID:    userID,
			Path:      "/v1/messages/count_tokens",
			Model:     "claude-opus-5-6",
			CountOnly: true,
			Header: http.Header{
				"Content-Type":          {"application/json"},
				"Anthropic-Version":     {"2023-06-01"},
				ClaudeCodeSessionHeader: {sid},
			},
			Body:     []byte(validCT),
			Response: w,
			Hooks: SegmentHooks{
				OnAccountSelected: func(*CellAccount) { selectedCalls.Add(1) },
				DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
					ingressCalls.Add(1)
					return nil, errors.New("must not reach ingress")
				},
				EstimateCountTokens: func(body []byte) (int, error) {
					return 654, nil
				},
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.Nil(t, receipt)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.JSONEq(t, `{"input_tokens":654}`, w.Body.String())
		require.Zero(t, ingressCalls.Load())
		require.Zero(t, ledger.selectAndLeaseCalls.Load(), "bound subscription Cell count_tokens must short-circuit BEFORE SelectAndLease")
		require.Zero(t, ledger.TotalActiveHolds())
		require.Equal(t, int32(1), selectedCalls.Load())
	})

	t.Run("env auth_mode Cell continues forwarding count_tokens to DoIngress", func(t *testing.T) {
		gw, ledger := setup(t, newCell(98403, "cell-env-ct", "env"), true)
		var ingressCalls atomic.Int32

		w := httptest.NewRecorder()
		handled, _, err := gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID:   &gid,
			UserID:    userID,
			Path:      "/v1/messages/count_tokens",
			Model:     "claude-opus-5-6",
			CountOnly: true,
			Header: http.Header{
				"Content-Type":          {"application/json"},
				"Anthropic-Version":     {"2023-06-01"},
				ClaudeCodeSessionHeader: {"sess-ct-env"},
			},
			Body:     []byte(validCT),
			Response: w,
			Hooks: SegmentHooks{
				DoIngress: func(_ context.Context, _ *CellAccount, _ *http.Request) (*http.Response, error) {
					ingressCalls.Add(1)
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     makeRBOT01Header("Content-Type", "application/json", SegmentOutcomeHeader, "accepted"),
						Body:       io.NopCloser(strings.NewReader(`{"input_tokens":999}`)),
					}, nil
				},
				EstimateCountTokens: func([]byte) (int, error) {
					return 111, nil
				},
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, http.StatusOK, w.Code)
		require.JSONEq(t, `{"input_tokens":999}`, w.Body.String())
		require.Equal(t, int32(1), ingressCalls.Load())
		require.Equal(t, int32(1), ledger.selectAndLeaseCalls.Load())
	})

	t.Run("malformed JSON missing messages unadmitted Cell and ValidateAccountRequest failures are rejected before short-circuit", func(t *testing.T) {
		// 1. Malformed JSON -> 400, never 200.
		gw, ledger := setup(t, newCell(98404, "cell-sub-badjson", "login"), true)
		var estimateCalls atomic.Int32
		w := httptest.NewRecorder()
		handled, _, err := gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID:   &gid,
			UserID:    userID,
			Path:      "/v1/messages/count_tokens",
			Model:     "claude-opus-5-6",
			CountOnly: true,
			Header:    http.Header{"Content-Type": {"application/json"}, ClaudeCodeSessionHeader: {"sess-bad-json"}},
			Body:      []byte(`{broken json`),
			Response:  w,
			Hooks: SegmentHooks{
				EstimateCountTokens: func([]byte) (int, error) {
					estimateCalls.Add(1)
					return 10, nil
				},
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, http.StatusBadRequest, w.Code)
		require.Zero(t, estimateCalls.Load())
		require.Zero(t, ledger.selectAndLeaseCalls.Load())

		// 2. Missing messages array -> 400, never 200.
		wNoMsgs := httptest.NewRecorder()
		handled, _, err = gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID:   &gid,
			UserID:    userID,
			Path:      "/v1/messages/count_tokens",
			Model:     "claude-opus-5-6",
			CountOnly: true,
			Header:    http.Header{"Content-Type": {"application/json"}, ClaudeCodeSessionHeader: {"sess-no-msgs"}},
			Body:      []byte(`{"model":"claude-opus-5-6"}`),
			Response:  wNoMsgs,
			Hooks: SegmentHooks{
				EstimateCountTokens: func([]byte) (int, error) {
					estimateCalls.Add(1)
					return 10, nil
				},
			},
		})
		require.NoError(t, err)
		require.True(t, handled)
		require.Equal(t, http.StatusBadRequest, wNoMsgs.Code)
		require.Zero(t, estimateCalls.Load())

		// 3. Unadmitted subscription Cell -> 503, never 200.
		gwUnadm, _ := setup(t, newCell(98405, "cell-sub-unadm", "login"), false)
		wUnadm := httptest.NewRecorder()
		handled, _, _ = gwUnadm.HandleSegment(context.Background(), SegmentRequest{
			GroupID:   &gid,
			UserID:    userID,
			Path:      "/v1/messages/count_tokens",
			Model:     "claude-opus-5-6",
			CountOnly: true,
			Header:    http.Header{"Content-Type": {"application/json"}, ClaudeCodeSessionHeader: {"sess-unadm"}},
			Body:      []byte(validCT),
			Response:  wUnadm,
			Hooks: SegmentHooks{
				EstimateCountTokens: func([]byte) (int, error) {
					estimateCalls.Add(1)
					return 10, nil
				},
			},
		})
		require.True(t, handled)
		require.Equal(t, http.StatusServiceUnavailable, wUnadm.Code)
		require.Zero(t, estimateCalls.Load())

		// 4. ValidateAccountRequest failure (e.g., unsupported fast speed on login Cell or retired model) -> rejected before EstimateCountTokens!
		accRetired := newCell(98406, "cell-sub-retired", "login")
		gwRet, _ := setup(t, accRetired, true)
		wRet := httptest.NewRecorder()
		bodyRetired := `{"model":"claude-3-5-sonnet-20240620","messages":[{"role":"user","content":"hi"}]}`
		handled, _, _ = gwRet.HandleSegment(context.Background(), SegmentRequest{
			GroupID:   &gid,
			UserID:    userID,
			Path:      "/v1/messages/count_tokens",
			Model:     "claude-3-5-sonnet-20240620",
			CountOnly: true,
			Header:    http.Header{"Content-Type": {"application/json"}, ClaudeCodeSessionHeader: {"sess-retired"}},
			Body:      []byte(bodyRetired),
			Response:  wRet,
			Hooks: SegmentHooks{
				EstimateCountTokens: func([]byte) (int, error) {
					estimateCalls.Add(1)
					return 10, nil
				},
			},
		})
		require.True(t, handled)
		require.NotEqual(t, http.StatusOK, wRet.Code)
		require.Zero(t, estimateCalls.Load())

		// 5. Moderation or profit veto blocks before short-circuit.
		wVeto := httptest.NewRecorder()
		handled, _, _ = gw.HandleSegment(context.Background(), SegmentRequest{
			GroupID:   &gid,
			UserID:    userID,
			Path:      "/v1/messages/count_tokens",
			Model:     "claude-opus-5-6",
			CountOnly: true,
			Header:    http.Header{"Content-Type": {"application/json"}, ClaudeCodeSessionHeader: {"sess-veto"}},
			Body:      []byte(validCT),
			Response:  wVeto,
			Hooks: SegmentHooks{
				CheckProfitVeto: func(context.Context, int64) (bool, string) {
					return true, "profit_floor"
				},
				EstimateCountTokens: func([]byte) (int, error) {
					estimateCalls.Add(1)
					return 10, nil
				},
			},
		})
		require.True(t, handled)
		require.Equal(t, http.StatusServiceUnavailable, wVeto.Code)
		require.Zero(t, estimateCalls.Load())

		_ = json.Valid([]byte(validCT))
	})
}
