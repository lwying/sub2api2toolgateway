//go:build unit

package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func parseCellControlOrigin(raw string) (*url.URL, error) {
	return cellgateway.ParseControlOrigin(raw)
}

type memBackedAccountRepoStub struct {
	AccountRepository
	ledger *cellgateway.MemCellLedgerAdapter
}

func (r *memBackedAccountRepoStub) GetByID(ctx context.Context, id int64) (*Account, error) {
	ca, err := r.ledger.GetAccount(ctx, id)
	if err != nil {
		return nil, err
	}
	a := &Account{}
	a.applyCellGatewayAccount(ca)
	return a, nil
}

func seedControlTestCell(a *Account) (*adminServiceImpl, *cellgateway.MemCellLedgerAdapter) {
	if a.ID <= 0 {
		a.ID = 101
	}
	ledger := cellgateway.NewMemCellLedgerAdapter()
	ledger.PutAccount(*a.toCellGatewayAccount())
	repo := &memBackedAccountRepoStub{ledger: ledger}
	admin := &adminServiceImpl{accountRepo: repo}
	admin.SetCellGateway(cellgateway.New(&config.Config{}, ledger, cellgateway.NewHTTPTransport()))
	return admin, ledger
}

func TestCellControlActionsAndProjection(t *testing.T) {
	for _, tc := range []struct {
		action, method, state, response string
	}{
		{CellRefreshUsage, http.MethodPost, "", `{"quota_snapshot":{"windows":[{"kind":"five_hour","utilization":42}],"email":"private@example.com"}}`},
		{CellClearUpstream, http.MethodPost, "", `{"upstream_health":{"state":"available"}}`},
		{CellRedeemCredit, http.MethodPost, "", `{"status":"completed","credits":{"state":"confirmed_zero","held_count":0},"grant_id":"secret"}`},
		{CellResetCredits, http.MethodGet, "not_applicable", ""},
		{CellResetCredits, http.MethodGet, "unsupported", ""},
		{CellResetCredits, http.MethodGet, "unknown", ""},
		{CellResetCredits, http.MethodGet, "confirmed_zero", ""},
		{CellResetCredits, http.MethodGet, "held_not_redeemable", ""},
		{CellResetCredits, http.MethodGet, "redeemable", ""},
	} {
		t.Run(tc.action+tc.state, func(t *testing.T) {
			var path, method, auth, key, body string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				path, method = r.URL.Path, r.Method
				auth, key = r.Header.Get("Authorization"), r.Header.Get("Idempotency-Key")
				raw, _ := io.ReadAll(r.Body)
				body = string(raw)
				if tc.state != "" {
					fmt.Fprintf(w, `{"state":%q,"held_count":1,"available_count":0,"credits":[{"state":"held","grant_id":"secret","email":"private@example.com"}]}`, tc.state)
				} else {
					fmt.Fprint(w, tc.response)
				}
			}))
			defer server.Close()

			a := lifecycleTestAccount()
			a.Credentials["control_base_url"] = server.URL
			a.Credentials["node_control_token"] = "node-secret"
			admin, ledger := seedControlTestCell(a)

			var (
				result map[string]any
				err    error
			)
			switch tc.action {
			case CellRefreshUsage:
				result, _, err = admin.RefreshCellUsage(t.Context(), a.ID, true)
			case CellResetCredits:
				result, _, err = admin.InspectCellResetCredits(t.Context(), a.ID)
			case CellRedeemCredit:
				idemKey, kErr := cellgateway.NewIdempotencyKey("operation-one")
				require.NoError(t, kErr)
				result, _, err = admin.RedeemCellResetCredit(t.Context(), a.ID, idemKey)
			case CellClearUpstream:
				_, err = admin.ClearCellUpstreamState(t.Context(), a.ID)
			}
			require.NoError(t, err)
			require.Equal(t, "/api/v1/node-control/cells/cell-01/"+tc.action, path)
			require.Equal(t, tc.method, method)
			require.Equal(t, "Bearer node-secret", auth)

			updated, err := ledger.GetAccount(t.Context(), a.ID)
			require.NoError(t, err)

			if tc.action == CellRedeemCredit {
				require.Equal(t, "operation-one", key)
				require.Empty(t, body)
				require.Equal(t, "completed", result["status"])
				require.Equal(t, "reset", result["outcome"])
				require.Equal(t, result["reset_credits"], updated.Extra["reset_credits"])
			} else {
				require.Empty(t, key)
			}
			if tc.action == CellRefreshUsage {
				require.JSONEq(t, `{"force":true}`, body)
				require.NotNil(t, updated.Extra["quota_snapshot"])
			}
			if tc.action == CellClearUpstream {
				require.Equal(t, false, updated.Extra["route_auth_failed"])
				require.Equal(t, "available", updated.Extra["upstream_health"].(map[string]any)["state"])
			}
			if tc.action == CellResetCredits {
				require.Equal(t, tc.state, result["state"])
				require.Equal(t, result, updated.Extra["reset_credits"])
			}
			if result != nil {
				raw, err := json.Marshal(result)
				require.NoError(t, err)
				require.NotContains(t, string(raw), "secret")
				require.NotContains(t, string(raw), "private@example.com")
			}
		})
	}
}

func TestCellControlRejectsRedirect(t *testing.T) {
	destination := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
		t.Error("control redirect was followed")
	}))
	defer destination.Close()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, destination.URL, http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	a := lifecycleTestAccount()
	a.Credentials["control_base_url"] = server.URL
	a.Credentials["node_control_token"] = "node-secret"
	admin, ledger := seedControlTestCell(a)
	_, _, err := admin.InspectCellResetCredits(t.Context(), a.ID)
	require.Error(t, err)
	updated, getErr := ledger.GetAccount(t.Context(), a.ID)
	require.NoError(t, getErr)
	require.Nil(t, updated.Extra["reset_credits"])
}

func TestCellConfirmedRedemptionSurvivesProjectionWriteFailure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-Nodeadm-Audit-ID", "receipt-1")
		fmt.Fprint(w, `{"status":"completed","credits":{"state":"confirmed_zero"}}`)
	}))
	defer server.Close()
	a := lifecycleTestAccount()
	a.Credentials["control_base_url"] = server.URL
	a.Credentials["node_control_token"] = "node-secret"
	admin, ledger := seedControlTestCell(a)
	ledger.SetUpdateProjectionError(errors.New("projection changed"))
	idemKey, err := cellgateway.NewIdempotencyKey("operation-one")
	require.NoError(t, err)
	result, _, err := admin.RedeemCellResetCredit(t.Context(), a.ID, idemKey)
	require.NoError(t, err)
	require.Equal(t, "completed", result["status"])
	require.Equal(t, "reset", result["outcome"])
}

func TestCellControlOriginAllowsHTTPSAndInternalHTTP(t *testing.T) {
	for _, origin := range []string{
		"http://node.example", "http://localhost.example", "http://8.8.8.8", "http://[2001:4860:4860::8888]",
		"http://[::]", "http://134744072", "http://172.32.0.1", "http://100.128.0.1",
	} {
		_, err := parseCellControlOrigin(origin)
		require.Error(t, err, origin)
	}
	for _, origin := range []string{
		"https://node.example", "http://127.0.0.1:8080", "http://localhost", "http://[::1]",
		"http://10.1.2.3", "http://172.16.0.1", "http://192.168.1.5", "http://100.64.1.1", "http://[fd12::1]",
		"http://nodeadm:9090",
	} {
		_, err := parseCellControlOrigin(origin)
		require.NoError(t, err, origin)
	}
}

func TestCellRedemptionNormalizesNodeStatus(t *testing.T) {
	for status, outcome := range map[string]string{"completed": "reset", "redeemed_pending_refresh": "redeemed_pending_refresh", "not_redeemable": "not_redeemable", "unrecognized": "unknown", "": "unknown"} {
		t.Run(status, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				fmt.Fprintf(w, `{"status":%q,"outcome":"unknown"}`, status)
			}))
			defer server.Close()
			a := lifecycleTestAccount()
			a.Credentials["control_base_url"] = server.URL
			a.Credentials["node_control_token"] = "node-secret"
			admin, _ := seedControlTestCell(a)
			idemKey, err := cellgateway.NewIdempotencyKey("operation-one")
			require.NoError(t, err)
			result, _, err := admin.RedeemCellResetCredit(t.Context(), a.ID, idemKey)
			require.NoError(t, err)
			require.Equal(t, outcome, result["outcome"])
		})
	}
}

func TestCellExplicitClearResumesRouteAuth(t *testing.T) {
	a := lifecycleTestAccount()
	a.Extra["route_auth_failed"] = true
	admin, ledger := seedControlTestCell(a)
	_, handled, err := admin.ControlCell(context.Background(), a.ID, CellClearUpstream, "")
	require.NoError(t, err)
	require.True(t, handled)
	updated, err := ledger.GetAccount(t.Context(), a.ID)
	require.NoError(t, err)
	require.Equal(t, false, updated.Extra["route_auth_failed"])
}
