//go:build unit

package service

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

type cellRouteTestPins struct {
	boundCellPinStoreStub
	lookup       func() (int64, error)
	joins        int
	reservations []CellPost
}

func (*cellRouteTestPins) GroupMode(context.Context, int64, string) (CellGroupMode, error) {
	return CellGroupDedicated, nil
}

func (p *cellRouteTestPins) Lookup(context.Context, CellSessionKey) (int64, error) {
	return p.lookup()
}

func (p *cellRouteTestPins) Join(context.Context, int64, int) (CellWaiter, error) {
	p.joins++
	return readyCellWaiter{}, nil
}

func (*cellRouteTestPins) Admitted(context.Context, int64, [32]byte) (bool, error) {
	return true, nil
}

func (p *cellRouteTestPins) Begin(_ context.Context, post *CellPost, _ bool) error {
	p.reservations = append(p.reservations, *post)
	return nil
}

type readyCellWaiter struct{ CellWaiter }

func (readyCellWaiter) First(context.Context) (bool, error) { return true, nil }
func (readyCellWaiter) Close()                              {}

func cellRouteTestService(pins *cellRouteTestPins) (*GatewayService, *APIKey, context.Context) {
	groupID := int64(910)
	account := newAnthropicAPIKeyAccountForTest()
	account.Status = StatusActive
	account.Schedulable = true
	account.Extra = map[string]any{"tool_gateway_mode": true, "cell_id": "cell-03"}
	account.AccountGroups = []AccountGroup{{AccountID: account.ID, GroupID: groupID}}
	svc := &GatewayService{
		cfg: testConfig(),
		accountRepo: &mockAccountRepoForPlatform{
			accounts:     []Account{*account},
			accountsByID: map[int64]*Account{account.ID: account},
		},
		concurrencyService: NewConcurrencyService(boundCellConcurrencyStub{}),
		cellPins:           pins,
	}
	key := &APIKey{GroupID: &groupID, UserID: 1}
	return svc, key, context.WithValue(context.Background(), ctxkey.ForcePlatform, PlatformAnthropic)
}

func TestRouteCellSyntheticSideSession(t *testing.T) {
	pins := &cellRouteTestPins{}
	svc, key, ctx := cellRouteTestService(pins)
	const model = "claude-sonnet-5-5"
	body := []byte(`{"messages":[{"role":"user","content":"suggest a title"}]}`)
	for range 2 {
		route, err := svc.RouteCell(ctx, key, nil, body, "", model, false)
		require.NoError(t, err)
		defer svc.CloseCellRoute(ctx, route)
		require.True(t, route.syntheticSession)
		require.True(t, route.post.New)
		require.True(t, route.post.SideRequest)
		require.Equal(t, key.UserID, route.post.Key.User)
		id, ok := strings.CutPrefix(route.Key.ID, "agw-side-")
		require.True(t, ok)
		_, err = uuid.Parse(id)
		require.NoError(t, err)

		req := &ParsedRequest{CellRoute: route}
		account := route.Selection.Account
		require.NoError(t, svc.validateCellDispatch(req, account, nil, false))
		for _, value := range []string{"", route.Key.ID, "some-other-session"} {
			h := http.Header{}
			h.Set(claudeCodeSessionHeader, value)
			require.ErrorIs(t, svc.validateCellDispatch(req, account, h, false), ErrCellUnavailable)
		}
	}
	require.Len(t, pins.reservations, 2)
	require.NotEqual(t, pins.reservations[0].Key.ID, pins.reservations[1].Key.ID)

	for _, invalid := range []string{
		`{"messages":[{"role":"user"}]}`,
		`{"messages":[{"role":"user","content":"hi"},null,{"role":"user","content":"next"}]}`,
		`{"messages":[{"role":"user","content":[null]}]}`,
	} {
		_, err := svc.RouteCell(ctx, key, nil, []byte(invalid), "", model, false)
		require.ErrorIs(t, err, ErrInvalidCellSession, invalid)
	}
	require.Equal(t, 2, pins.joins)

	key.UserID = 0
	_, err := svc.RouteCell(ctx, key, nil, body, "", model, false)
	require.ErrorIs(t, err, ErrInvalidCellSession)
}

func TestRouteCellCountWaitsOutsideAdmissionQueue(t *testing.T) {
	for _, tc := range []struct {
		name   string
		winner int64
	}{
		{"bound", newAnthropicAPIKeyAccountForTest().ID},
		{"rolled back", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			pins := &cellRouteTestPins{lookup: func() (int64, error) {
				calls++
				if calls <= 2 {
					return 0, ErrCellBusy
				}
				return tc.winner, nil
			}}
			svc, key, ctx := cellRouteTestService(pins)
			h := http.Header{}
			h.Set(claudeCodeSessionHeader, "provisional-session")
			body := []byte(`{"messages":[{"role":"user","content":"hi"},{"role":"assistant","content":"hello"},{"role":"user","content":"next"}]}`)
			route, err := svc.RouteCell(ctx, key, h, body, "", "claude-sonnet-5-5", true)
			require.Equal(t, 3, calls)
			require.Zero(t, pins.joins)
			if tc.winner == 0 {
				require.ErrorIs(t, err, ErrCellSessionOwner)
				require.Empty(t, pins.reservations)
				return
			}
			require.NoError(t, err)
			defer svc.CloseCellRoute(ctx, route)
			require.Equal(t, tc.winner, route.post.Account)
			require.False(t, route.post.New)
			require.True(t, route.post.CountOnly)
			require.True(t, route.post.Continuation)
		})
	}
}
