//go:build unit

package service

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/pkg/adminaccess"
	"github.com/stretchr/testify/require"
)

type ashT07AccountRepo struct {
	mockAccountRepoForGemini
	mu       sync.Mutex
	accounts map[int64]*Account
}

func (r *ashT07AccountRepo) GetByID(_ context.Context, id int64) (*Account, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	a, ok := r.accounts[id]
	if !ok {
		return nil, errors.New("not found")
	}
	return a, nil
}

func newASHT07TestAccount(id int64, nodeID, cellID, ctrlURL string) *Account {
	return &Account{
		ID:       id,
		Platform: PlatformAnthropic,
		Type:     AccountTypeAPIKey,
		Status:   StatusActive,
		GroupIDs: []int64{1},
		Credentials: map[string]any{
			"control_base_url":   ctrlURL,
			"node_control_token": "tok-ash-t07-012345",
		},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"node_id":           nodeID,
			"cell_id":           cellID,
			"observed_at":       "2026-12-28T05:00:00Z",
		},
	}
}

func TestASHT07RBACReadOnlyAdminBlockedOnWriteAndBatch(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
	}))
	defer srv.Close()

	acc := newASHT07TestAccount(1, "node-1", "cell-01", srv.URL)
	repo := &ashT07AccountRepo{accounts: map[int64]*Account{1: acc}}
	ledger := cellgateway.NewMemCellLedgerAdapter()
	ledger.PutAccount(cellgateway.CellAccount{
		ID:          1,
		Platform:    PlatformAnthropic,
		Type:        AccountTypeAPIKey,
		Status:      StatusActive,
		GroupIDs:    []int64{1},
		Credentials: acc.Credentials,
		Extra:       acc.Extra,
	})
	gw := cellgateway.NewGateway(nil, ledger, cellgateway.NewHTTPTransportWithTimeouts(time.Second, 2*time.Second))
	svc := &adminServiceImpl{accountRepo: repo, cellGateway: gw}

	readOnlyCtx := adminaccess.WithPrincipal(context.Background(), &adminaccess.Principal{
		Policy: adminaccess.Policy{
			Rules: []adminaccess.Rule{{
				Permissions:  []string{"accounts.read"},
				GroupIDs:     []int64{1},
				AccountTypes: []string{AccountTypeAPIKey},
				Platforms:    []string{PlatformAnthropic},
			}},
		},
	})

	// Read-only endpoints succeed.
	_, handled, err := svc.GetCellHealthDetail(readOnlyCtx, 1)
	require.NoError(t, err)
	require.True(t, handled)
	_, handled, err = svc.GetCellSelfHealPolicy(readOnlyCtx, 1)
	require.NoError(t, err)
	require.True(t, handled)

	// ALL mutating endpoints MUST return 403 FORBIDDEN.
	_, _, err = svc.ReconcileCellHistory(readOnlyCtx, 1, "")
	require.Error(t, err)
	require.Contains(t, err.Error(), "FORBIDDEN")

	_, _, err = svc.RecoverCell(readOnlyCtx, 1, cellgateway.CellRecoverRequest{}, "")
	require.Error(t, err)

	_, _, err = svc.ResetCellLedger(readOnlyCtx, 1, cellgateway.CellResetLedgerRequest{}, "")
	require.Error(t, err)

	_, _, err = svc.StopCellRun(readOnlyCtx, 1, map[string]any{})
	require.Error(t, err)

	_, _, err = svc.SetCellSelfHealPolicy(readOnlyCtx, 1, map[string]any{"auto_recover_enabled": false})
	require.Error(t, err)

	_, err = svc.BatchCellControl(readOnlyCtx, BatchCellControlRequest{AccountIDs: []int64{1}, Action: "recover"})
	require.Error(t, err)
}

func TestASHT07BatchLimitsAndPerNodeConcurrency(t *testing.T) {
	var globalInFlight, maxGlobal atomic.Int32
	var mu sync.Mutex
	nodeInFlight := map[string]int{}
	maxNodeInFlight := map[string]int{}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		node := r.URL.Path
		g := globalInFlight.Add(1)
		for {
			cur := maxGlobal.Load()
			if g <= cur || maxGlobal.CompareAndSwap(cur, g) {
				break
			}
		}
		// Extract cell id to infer node bucket in test server.
		bucket := "other"
		if strings.Contains(node, "/cell-a") {
			bucket = "node-a"
		}
		mu.Lock()
		nodeInFlight[bucket]++
		if nodeInFlight[bucket] > maxNodeInFlight[bucket] {
			maxNodeInFlight[bucket] = nodeInFlight[bucket]
		}
		mu.Unlock()
		time.Sleep(40 * time.Millisecond)
		mu.Lock()
		nodeInFlight[bucket]--
		mu.Unlock()
		globalInFlight.Add(-1)
		if r.URL.Path == "/api/v1/node-control/cells/cell-fail/recover" {
			w.WriteHeader(http.StatusBadGateway)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": "boom"})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
	}))
	defer srv.Close()

	repo := &ashT07AccountRepo{accounts: map[int64]*Account{}}
	ledger := cellgateway.NewMemCellLedgerAdapter()
	add := func(id int64, nodeID, cellID string) {
		acc := newASHT07TestAccount(id, nodeID, cellID, srv.URL)
		repo.accounts[id] = acc
		ledger.PutAccount(cellgateway.CellAccount{
			ID:          id,
			Platform:    PlatformAnthropic,
			Type:        AccountTypeAPIKey,
			Status:      StatusActive,
			GroupIDs:    []int64{1},
			Credentials: acc.Credentials,
			Extra:       acc.Extra,
		})
	}
	gw := cellgateway.NewGateway(nil, ledger, cellgateway.NewHTTPTransportWithTimeouts(time.Second, 2*time.Second))
	svc := &adminServiceImpl{accountRepo: repo, cellGateway: gw}

	// 1. >50 IDs returns 400.
	over := make([]int64, 51)
	for i := range over {
		over[i] = int64(i + 1)
	}
	_, err := svc.BatchCellControl(context.Background(), BatchCellControlRequest{AccountIDs: over, Action: "recover"})
	require.Error(t, err)
	require.Contains(t, err.Error(), "50")

	// 2. 6 distinct nodes -> global concurrency <= 4; partial failure does not abort siblings.
	var ids []int64
	for i := int64(1); i <= 6; i++ {
		cellID := "cell-0" + string(rune('0'+i))
		if i == 6 {
			cellID = "cell-fail"
		}
		add(i, "node-"+string(rune('0'+i)), cellID)
		ids = append(ids, i)
	}
	receipt, err := svc.BatchCellControl(context.Background(), BatchCellControlRequest{AccountIDs: ids, Action: "recover"})
	require.NoError(t, err)
	require.Equal(t, 5, receipt.Succeeded)
	require.Equal(t, 1, receipt.Failed)
	require.LessOrEqual(t, maxGlobal.Load(), int32(4))

	// 3. 4 Cells on same node_id="node-a" -> strictly serialized (max per-node concurrency == 1).
	var sameNodeIDs []int64
	for i := int64(10); i <= 13; i++ {
		add(i, "node-a", "cell-a"+string(rune('0'+i-9)))
		sameNodeIDs = append(sameNodeIDs, i)
	}
	receipt2, err := svc.BatchCellControl(context.Background(), BatchCellControlRequest{AccountIDs: sameNodeIDs, Action: "recover"})
	require.NoError(t, err)
	require.Equal(t, 4, receipt2.Succeeded)
	mu.Lock()
	maxNodeA := maxNodeInFlight["node-a"]
	mu.Unlock()
	require.Equal(t, 1, maxNodeA, "same node_id must be serialized to concurrency 1")
}

func TestASHT07BatchDeduplicatesAccountIDs(t *testing.T) {
	var mu sync.Mutex
	calls := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls[r.URL.Path]++
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
	}))
	defer srv.Close()

	repo := &ashT07AccountRepo{accounts: map[int64]*Account{}}
	ledger := cellgateway.NewMemCellLedgerAdapter()
	for _, id := range []int64{1, 2} {
		cellID := "cell-0" + string(rune('0'+id))
		acc := newASHT07TestAccount(id, "node-1", cellID, srv.URL)
		repo.accounts[id] = acc
		ledger.PutAccount(cellgateway.CellAccount{
			ID:          id,
			Platform:    PlatformAnthropic,
			Type:        AccountTypeAPIKey,
			Status:      StatusActive,
			GroupIDs:    []int64{1},
			Credentials: acc.Credentials,
			Extra:       acc.Extra,
		})
	}
	gw := cellgateway.NewGateway(nil, ledger, cellgateway.NewHTTPTransportWithTimeouts(time.Second, 2*time.Second))
	svc := &adminServiceImpl{accountRepo: repo, cellGateway: gw}

	receipt, err := svc.BatchCellControl(context.Background(), BatchCellControlRequest{
		AccountIDs: []int64{1, 1, 2, 1},
		Action:     "recover",
	})
	require.NoError(t, err)
	require.Equal(t, 2, receipt.Total)
	require.Equal(t, 2, receipt.Succeeded)
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, 1, calls["/api/v1/node-control/cells/cell-01/recover"])
	require.Equal(t, 1, calls["/api/v1/node-control/cells/cell-02/recover"])
}

func TestASHT07BatchControlSanitizesApplicationErrorWithoutStructDump(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(`{"error":"upstream_down"}`))
	}))
	defer srv.Close()

	acc1 := newASHT07TestAccount(1, "node-1", "cell-01", srv.URL)
	acc2 := newASHT07TestAccount(2, "node-1", "cell-02", srv.URL)
	acc2.GroupIDs = []int64{99} // outside scoped admin's allowed group 1
	repo := &ashT07AccountRepo{accounts: map[int64]*Account{1: acc1, 2: acc2}}
	ledger := cellgateway.NewMemCellLedgerAdapter()
	for _, a := range []*Account{acc1, acc2} {
		ledger.PutAccount(cellgateway.CellAccount{
			ID:          a.ID,
			Platform:    PlatformAnthropic,
			Type:        AccountTypeAPIKey,
			Status:      StatusActive,
			GroupIDs:    a.GroupIDs,
			Credentials: a.Credentials,
			Extra:       a.Extra,
		})
	}
	gw := cellgateway.NewGateway(nil, ledger, cellgateway.NewHTTPTransportWithTimeouts(time.Second, 2*time.Second))
	svc := &adminServiceImpl{accountRepo: repo, cellGateway: gw}

	// Admin has accounts.recover for group 1 only -> account 2 (group 99) hits preErr (ApplicationError 404), account 1 hits opErr (502 CELL_CONTROL_FAILED).
	ctx := adminaccess.WithPrincipal(context.Background(), &adminaccess.Principal{
		Policy: adminaccess.Policy{
			Rules: []adminaccess.Rule{{
				Permissions:  []string{"accounts.read", "accounts.recover"},
				GroupIDs:     []int64{1},
				AccountTypes: []string{AccountTypeAPIKey},
				Platforms:    []string{PlatformAnthropic},
			}},
		},
	})

	receipt, err := svc.BatchCellControl(ctx, BatchCellControlRequest{
		AccountIDs: []int64{1, 2},
		Action:     "recover",
	})
	require.NoError(t, err)
	require.Len(t, receipt.Items, 2)
	for _, item := range receipt.Items {
		require.NotEmpty(t, item.Error)
		require.NotContains(t, item.Error, "metadata=map[]", "item %d leaked ApplicationError struct dump: %q", item.AccountID, item.Error)
		require.NotContains(t, item.Error, "error: code=", "item %d leaked ApplicationError prefix: %q", item.AccountID, item.Error)
	}
	require.Equal(t, "Cell control request failed: upstream_down", receipt.Items[0].Error)
}
