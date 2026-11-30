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

// A cache eviction must not reassign the session. Neither a different customer
// nor an obsolete account may extend the winner's lifetime.
func TestCellSessionPersistentWinner(t *testing.T) {
	ctx := context.Background()
	s := NewCellPinStore(integrationDB, integrationRedis)
	k := service.CellSessionKey{Group: 42, User: 73, ID: uuid.NewString()}
	cacheKey := "tg_pin:42:" + k.ID
	var wg sync.WaitGroup
	winners := make(chan int64, 8)
	errs := make(chan error, 8)
	for i := range 8 {
		wg.Add(1)
		go func() { defer wg.Done(); id, err := s.Claim(ctx, k, int64(200+i)); winners <- id; errs <- err }()
	}
	wg.Wait()
	close(winners)
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	var winner int64
	for id := range winners {
		if winner == 0 {
			winner = id
		}
		require.Equal(t, winner, id)
	}
	require.Positive(t, winner)
	pTTL, err := integrationRedis.PTTL(ctx, cacheKey).Result()
	require.NoError(t, err)
	require.InDelta(t, (30 * 24 * time.Hour).Seconds(), pTTL.Seconds(), 5)
	require.Error(t, s.Renew(ctx, k, winner+1000))
	get := func() time.Time {
		var exp time.Time
		require.NoError(t, integrationDB.QueryRow(`SELECT expires_at FROM tool_gateway_session_bindings WHERE group_id=$1 AND session_id=$2`, k.Group, k.ID).Scan(&exp))
		return exp
	}
	first := get()
	require.WithinDuration(t, time.Now().Add(30*24*time.Hour), first, 5*time.Second)
	for _, cold := range []bool{false, true} {
		if cold {
			require.NoError(t, integrationRedis.Del(ctx, cacheKey).Err())
		}
		other := k
		other.User++
		id, err := s.Lookup(ctx, other)
		require.ErrorIs(t, err, service.ErrCellSessionOwner)
		require.Zero(t, id)
		_, err = s.Claim(ctx, other, 333)
		require.ErrorIs(t, err, service.ErrCellSessionOwner)
		require.Error(t, s.Renew(ctx, other, winner))
		require.Equal(t, first, get())
		id, err = s.Lookup(ctx, k)
		require.NoError(t, err)
		require.Equal(t, winner, id)
		require.EqualValues(t, 1, integrationRedis.Exists(ctx, cacheKey).Val())
	}
	require.NoError(t, s.Renew(ctx, k, winner))
	require.True(t, get().After(first))
	require.NoError(t, integrationRedis.Del(ctx, cacheKey).Err())
	_, err = integrationDB.Exec(`UPDATE tool_gateway_session_bindings SET expires_at=now()-interval '1 second' WHERE group_id=$1 AND session_id=$2`, k.Group, k.ID)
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
