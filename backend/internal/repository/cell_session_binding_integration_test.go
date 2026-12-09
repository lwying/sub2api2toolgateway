//go:build integration

package repository

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/google/uuid"

	"github.com/stretchr/testify/require"
)

func admitFixtureCell(t *testing.T, id int64) {
	t.Helper()
	_, err := integrationDB.Exec(`INSERT INTO tool_gateway_cell_admissions(account_id,target_digest) SELECT id,tool_gateway_target_digest(credentials,extra) FROM accounts WHERE id=$1`, id)
	require.NoError(t, err)
}

// A cache eviction must not reassign the session. Neither a different customer
// nor an obsolete account may extend the winner's lifetime.
func TestCellSessionPersistentWinner(t *testing.T) {
	l := newCellRoutingLab(t)
	ctx := context.Background()
	s := NewCellPinStore(integrationDB, integrationRedis)
	k := service.CellSessionKey{Group: l.group, User: l.key.UserID, ID: uuid.NewString()}
	cacheKey := pinKey(k)
	// Race two different physical cells for one session. No durable owner or
	// hot route is published by a provisional attempt. Exactly one may dispatch.
	posts := make([]service.CellPost, 8)
	for i := range posts {
		id := l.ids[i%2]
		var hash []byte
		require.NoError(t, integrationDB.QueryRow(`SELECT target_digest FROM tool_gateway_cell_admissions WHERE account_id=$1`, id).Scan(&hash))
		posts[i] = service.CellPost{Key: k, Account: id, Target: [32]byte(hash), Fence: uuid.NewString(), New: true}
	}
	var wg sync.WaitGroup
	errs := make([]error, len(posts))
	for i := range posts {
		wg.Add(1)
		go func() { defer wg.Done(); errs[i] = s.Begin(ctx, &posts[i], false) }()
	}
	wg.Wait()
	var p service.CellPost
	wins := 0
	for i, err := range errs {
		if err == nil {
			wins++
			p = posts[i]
		} else {
			require.ErrorIs(t, err, service.ErrCellBusy)
		}
	}
	require.Equal(t, 1, wins)
	require.Zero(t, integrationRedis.Exists(ctx, cacheKey).Val())
	require.NoError(t, s.Accept(ctx, p))
	require.NoError(t, s.Finish(ctx, p, false))
	winner := p.Account
	get := func() time.Time {
		var exp time.Time
		require.NoError(t, integrationDB.QueryRow(`SELECT expires_at FROM tool_gateway_session_bindings WHERE group_id=$1 AND session_id=$2`, k.Group, k.ID).Scan(&exp))
		return exp
	}
	first := get()
	require.WithinDuration(t, time.Now().Add(720*time.Hour), first, 5*time.Second)
	require.InDelta(t, (720 * time.Hour).Seconds(), integrationRedis.PTTL(ctx, cacheKey).Val().Seconds(), 5)
	for _, cold := range []bool{false, true} {
		if cold {
			require.NoError(t, integrationRedis.Del(ctx, cacheKey).Err())
		}
		other := p
		other.Key.User++
		other.New = false
		other.Fence = uuid.NewString()
		id, err := s.Lookup(ctx, other.Key)
		require.ErrorIs(t, err, service.ErrCellSessionOwner)
		require.Zero(t, id)
		require.ErrorIs(t, s.Begin(ctx, &other, true), service.ErrCellSessionOwner)
		require.Equal(t, first, get())
		id, err = s.Lookup(ctx, k)
		require.NoError(t, err)
		require.Equal(t, winner, id)
		require.EqualValues(t, 1, integrationRedis.Exists(ctx, cacheKey).Val())
	}
	p.New = false
	p.Fence = uuid.NewString()
	require.NoError(t, s.Begin(ctx, &p, true))
	require.NoError(t, s.Accept(ctx, p))
	require.True(t, get().After(first))
	require.NoError(t, s.Finish(ctx, p, false))
	require.NoError(t, integrationRedis.Del(ctx, cacheKey).Err())
	_, err := integrationDB.Exec(`UPDATE tool_gateway_session_bindings SET expires_at=now()-interval '1 second' WHERE group_id=$1 AND session_id=$2`, k.Group, k.ID)
	require.NoError(t, err)
	id, err := s.Lookup(ctx, k)
	require.NoError(t, err)
	require.Zero(t, id)
	require.NoError(t, s.Prune(ctx))
	var n int
	require.NoError(t, integrationDB.QueryRow(`SELECT count(*) FROM tool_gateway_session_bindings WHERE group_id=$1 AND session_id=$2`, k.Group, k.ID).Scan(&n))
	require.Zero(t, n)
}

// A clean installation must be able to persist the first route, reject a second
// winner for the same group/session, and independently bind that ID in another group.
func TestCellSessionBindingMigration(t *testing.T) {
	ctx := context.Background()
	tx, err := integrationDB.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback()
	const insert = `INSERT INTO tool_gateway_session_bindings(group_id,session_id,user_id,account_id,expires_at) VALUES ($1,'fixture',73, $2, now()+interval '30 days') ON CONFLICT(group_id, session_id) DO NOTHING`
	for _, v := range []struct{ group, account, rows int64 }{{901, 111, 1}, {901, 112, 0}, {902, 112, 1}} {
		r, e := tx.ExecContext(ctx, insert, v.group, v.account)
		require.NoError(t, e)
		n, e := r.RowsAffected()
		require.NoError(t, e)
		require.Equal(t, v.rows, n)
	}
	var account int64
	var created, updated, expires time.Time
	require.NoError(t, tx.QueryRowContext(ctx, `SELECT account_id,created_at,updated_at,expires_at FROM tool_gateway_session_bindings WHERE group_id=901 AND session_id='fixture'`).Scan(&account, &created, &updated, &expires))
	require.EqualValues(t, 111, account)
	require.Equal(t, created, updated)
	require.Equal(t, 30*24*time.Hour, expires.Sub(created))
	var idx bool
	require.NoError(t, tx.QueryRowContext(ctx, `SELECT to_regclass('idx_tool_gateway_session_bindings_expires_at') IS NOT NULL`).Scan(&idx))
	require.True(t, idx)
}
