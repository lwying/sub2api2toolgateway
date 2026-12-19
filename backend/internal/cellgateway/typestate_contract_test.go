//go:build unit

package cellgateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/domain"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/Wei-Shaw/sub2api/internal/pkg/secretbox"
	"github.com/stretchr/testify/require"
)

func TestMemCellLedgerAdapterContractSuite(t *testing.T) {
	enc, err := secretbox.New(strings.Repeat("42", 32))
	require.NoError(t, err)

	RunCellLedgerContractSuite(t, func(t *testing.T) CellLedgerContractHarness {
		t.Helper()
		mem := NewMemCellLedgerAdapter()
		return CellLedgerContractHarness{
			Ledger: mem,
			Cipher: enc,
			CreateGroup: func(_ context.Context, name, description, platform string) int64 {
				return mem.PutGroup(MemGroup{Name: name, Description: description, Platform: platform})
			},
			BindAccountGroups: func(_ context.Context, accountID int64, groupIDs []int64) {
				mem.BindAccountGroups(accountID, groupIDs)
			},
			SetGroupStickyJSON: func(_ context.Context, rawJSON string) {
				mem.SetGroupStickyPoliciesJSON(rawJSON)
			},
			InspectHold: func(_ context.Context, accountID int64, sessionID string) LedgerHoldView {
				exists, prov, fence, order, term, wait := mem.InspectHoldView(accountID, sessionID)
				return LedgerHoldView{
					Exists:        exists,
					Provisional:   prov,
					Fence:         fence,
					AcceptedOrder: order,
					TerminalSeen:  term,
					ToolWait:      wait,
				}
			},
			CountPosts: func(_ context.Context, accountID int64, sessionID string) int {
				return mem.CountSessionPosts(accountID, sessionID)
			},
			InspectPin: func(_ context.Context, groupID int64, sessionID string) (int64, bool) {
				return mem.InspectBinding(groupID, sessionID)
			},
			InjectLegacyStickyKeys: func(_ context.Context, accountID int64, enter, exit float64, adminSource bool) {
				mem.InjectLegacyStickyExtra(accountID, enter, exit, adminSource)
			},
		}
	})
}

func TestGatewayTypedReverseControlAndIdempotencyKey(t *testing.T) {
	_, err := NewIdempotencyKey("   ")
	require.ErrorIs(t, err, ErrIdempotencyKeyRequired)
	_, err = NewIdempotencyKey("bad\nkey")
	require.ErrorIs(t, err, ErrIdempotencyKeyRequired)
	validKey, err := NewIdempotencyKey("  op-redeem-001  ")
	require.NoError(t, err)
	require.Equal(t, IdempotencyKey("op-redeem-001"), validKey)

	var lastMethod, lastPath, lastIdem, lastBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastMethod = r.Method
		lastPath = r.URL.Path
		lastIdem = r.Header.Get("Idempotency-Key")
		raw, _ := io.ReadAll(r.Body)
		lastBody = string(raw)
		switch {
		case strings.HasSuffix(r.URL.Path, "/refresh-usage"):
			fmt.Fprint(w, `{"quota_snapshot":{"windows":[{"kind":"five_hour","utilization":31}],"email":"pii@example.com"}}`)
		case strings.HasSuffix(r.URL.Path, "/reset-credits"):
			fmt.Fprint(w, `{"state":"redeemable","held_count":1,"available_count":1,"credits":[{"state":"available","grant_id":"secret"}]}`)
		case strings.HasSuffix(r.URL.Path, "/reset-credits/redeem"):
			w.Header().Set("X-Nodeadm-Audit-ID", "audit-redeem-1")
			fmt.Fprint(w, `{"status":"completed","credits":{"state":"confirmed_zero","held_count":0},"grant_id":"secret"}`)
		case strings.HasSuffix(r.URL.Path, "/clear-upstream-state"):
			fmt.Fprint(w, `{"upstream_health":{"state":"available"}}`)
		}
	}))
	defer srv.Close()

	mem := NewMemCellLedgerAdapter()
	gid := mem.PutGroup(MemGroup{Name: "tg-ctrl-test", Description: "[non-prod]", Platform: domain.PlatformAnthropic})
	accID := mem.PutAccount(CellAccount{
		Name:        "node-1/cell-01",
		Platform:    domain.PlatformAnthropic,
		Type:        AccountTypeAPIKey,
		Status:      StatusActive,
		Schedulable: true,
		GroupIDs:    []int64{gid},
		Credentials: map[string]any{
			"base_url":           "https://node.example",
			"api_key":            "agw_key",
			"control_base_url":   srv.URL,
			"node_control_token": "ctrl-secret",
		},
		Extra: map[string]any{
			"tool_gateway_mode":          true,
			"node_id":                    "node-1",
			"cell_id":                    "cell-01",
			"account_binding_generation": int64(2),
			"route_auth_failed":          true,
		},
	})

	gw := New(&config.Config{}, mem, NewHTTPTransport())

	// 1. RefreshUsage (with force=true context)
	resUsage, handled, err := gw.RefreshUsage(WithForceRefreshUsage(t.Context(), true), accID)
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, http.MethodPost, lastMethod)
	require.Equal(t, "/api/v1/node-control/cells/cell-01/refresh-usage", lastPath)
	require.JSONEq(t, `{"force":true}`, lastBody)
	rawUsage, _ := json.Marshal(resUsage)
	require.NotContains(t, string(rawUsage), "pii@example.com")

	// 2. InspectResetCredits
	resCredits, handled, err := gw.InspectResetCredits(t.Context(), accID)
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, http.MethodGet, lastMethod)
	require.Equal(t, "redeemable", resCredits["state"])

	// 3. RedeemResetCredit rejects bypassed zero IdempotencyKey and succeeds with valid key
	_, handled, err = gw.RedeemResetCredit(t.Context(), accID, IdempotencyKey(""))
	require.True(t, handled)
	require.ErrorIs(t, err, ErrIdempotencyKeyRequired)

	resRedeem, handled, err := gw.RedeemResetCredit(t.Context(), accID, validKey)
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, "op-redeem-001", lastIdem)
	require.Equal(t, "reset", resRedeem["outcome"])

	// Confirmed redemption survives local projection write failure
	mem.SetUpdateProjectionError(errors.New("transient db timeout"))
	resRedeem2, handled, err := gw.RedeemResetCredit(t.Context(), accID, validKey)
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, "reset", resRedeem2["outcome"])
	mem.SetUpdateProjectionError(nil)

	// 4. ClearUpstreamState enforces callerHasRecoverPerm
	handled, err = gw.ClearUpstreamState(t.Context(), accID, false)
	require.True(t, handled)
	require.Equal(t, http.StatusForbidden, infraerrors.Code(err))

	handled, err = gw.ClearUpstreamState(t.Context(), accID, true)
	require.NoError(t, err)
	require.True(t, handled)
	updatedAcc, err := mem.GetAccount(t.Context(), accID)
	require.NoError(t, err)
	require.False(t, ExtraBool(updatedAcc.Extra, "route_auth_failed"))
}
