package repository

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/redis/go-redis/v9"
)

type cellPinStore struct {
	db    *sql.DB
	redis *redis.Client
}

func NewCellPinStore(db *sql.DB, rdb *redis.Client) service.CellPinStore {
	return &cellPinStore{db, rdb}
}
func pinKey(k service.CellSessionKey) string {
	return "tg_pin:" + strconv.FormatInt(k.Group, 10) + ":" + k.ID
}

// Set an absolute expiry derived from Postgres, never a fresh 30d TTL on a cache fill.
// A delayed fill cannot outlive the database row or overwrite a newer lease.
var cacheCellPin = redis.NewScript(`
local exp=tonumber(ARGV[2]); local now=redis.call('TIME'); if exp <= tonumber(now[1])*1000+math.floor(tonumber(now[2])/1000) then return 0 end
local old=redis.call('GET',KEYS[1]); if old then local expiry=tonumber(string.match(old,':(%d+)$')); if expiry and expiry>exp then return 0 end end
redis.call('SET',KEYS[1],ARGV[1]); redis.call('PEXPIREAT',KEYS[1],ARGV[2]); return 1`)

func (s *cellPinStore) cache(ctx context.Context, k service.CellSessionKey, id int64, exp time.Time) error {
	ms := exp.UnixMilli()
	return cacheCellPin.Run(ctx, s.redis, []string{pinKey(k)}, fmt.Sprintf("%d:%d:%d", k.User, id, ms), ms).Err()
}
func (s *cellPinStore) Lookup(ctx context.Context, k service.CellSessionKey) (int64, error) {
	v, err := s.redis.Get(ctx, pinKey(k)).Result()
	if err == nil {
		p := strings.Split(v, ":")
		if len(p) == 3 {
			owner, e1 := strconv.ParseInt(p[0], 10, 64)
			id, e2 := strconv.ParseInt(p[1], 10, 64)
			expiry, e3 := strconv.ParseInt(p[2], 10, 64)
			if e1 == nil && e2 == nil && e3 == nil && id > 0 && owner > 0 && time.Now().UnixMilli() < expiry {
				if owner != k.User {
					return 0, service.ErrCellSessionOwner
				}
				return id, nil
			}
		}
	} else if !errors.Is(err, redis.Nil) {
		return 0, err
	}
	digest := sha256.Sum256([]byte(k.ID))
	var owner int64
	var route, exp sql.NullInt64
	err = s.db.QueryRowContext(ctx, `SELECT o.user_id,b.account_id,floor(extract(epoch FROM b.expires_at)*1000)::bigint
		FROM tool_gateway_session_owners o LEFT JOIN tool_gateway_session_bindings b
		ON b.group_id=$1 AND b.session_id=$2 AND b.user_id=o.user_id AND b.expires_at>clock_timestamp()
		WHERE o.session_digest=$3`, k.Group, k.ID, digest[:]).Scan(&owner, &route, &exp)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if owner != k.User {
		return 0, service.ErrCellSessionOwner
	}
	if !route.Valid {
		return 0, nil
	}
	if err = s.cache(ctx, k, route.Int64, time.UnixMilli(exp.Int64)); err != nil {
		return 0, err
	}
	return route.Int64, nil
}
func (s *cellPinStore) Claim(ctx context.Context, k service.CellSessionKey, candidate int64) (int64, error) {
	// Commit global ownership and the group route together *before* forwarding.
	// A cache write is only a projection; it cannot pick a different winner.
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	digest := sha256.Sum256([]byte(k.ID))
	if _, err = tx.ExecContext(ctx, `INSERT INTO tool_gateway_session_owners(session_digest,user_id) VALUES($1,$2) ON CONFLICT DO NOTHING`, digest[:], k.User); err != nil {
		return 0, err
	}
	var owner int64
	if err = tx.QueryRowContext(ctx, `SELECT user_id FROM tool_gateway_session_owners WHERE session_digest=$1`, digest[:]).Scan(&owner); err != nil {
		return 0, err
	}
	if owner != k.User {
		return 0, service.ErrCellSessionOwner
	}
	var exp time.Time
	winner := candidate
	err = tx.QueryRowContext(ctx, `INSERT INTO tool_gateway_session_bindings AS b(group_id,session_id,user_id,account_id,expires_at)
		VALUES($1,$2,$3,$4,clock_timestamp()+interval '720 hours') ON CONFLICT(group_id,session_id) DO UPDATE
		SET account_id=excluded.account_id, expires_at=excluded.expires_at,created_at=now(),updated_at=now()
		WHERE b.user_id=excluded.user_id AND b.expires_at<=clock_timestamp() RETURNING expires_at`, k.Group, k.ID, k.User, candidate).Scan(&exp)
	if errors.Is(err, sql.ErrNoRows) {
		err = tx.QueryRowContext(ctx, `SELECT account_id,expires_at FROM tool_gateway_session_bindings WHERE group_id=$1 AND session_id=$2 AND user_id=$3 AND expires_at>clock_timestamp()`, k.Group, k.ID, k.User).Scan(&winner, &exp)
	}
	if err != nil {
		return 0, err
	}
	if err = tx.Commit(); err != nil {
		return 0, err
	}
	if err = s.cache(ctx, k, winner, exp); err != nil {
		return 0, err
	}
	return winner, nil
}
func (s *cellPinStore) Renew(ctx context.Context, k service.CellSessionKey, id int64) error {
	var exp time.Time
	err := s.db.QueryRowContext(ctx, `UPDATE tool_gateway_session_bindings SET expires_at=clock_timestamp()+interval '720 hours',updated_at=clock_timestamp() WHERE group_id=$1 AND session_id=$2 AND user_id=$3 AND account_id=$4 AND expires_at>clock_timestamp() RETURNING expires_at`, k.Group, k.ID, k.User, id).Scan(&exp)
	if err != nil {
		return err
	}
	return s.cache(ctx, k, id, exp)
}
func (s *cellPinStore) IsCellGroup(ctx context.Context, group int64) (bool, error) {
	var yes bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM account_groups ag JOIN accounts a ON ag.account_id=a.id WHERE ag.group_id=$1 AND a.deleted_at IS NULL AND a.platform='anthropic' AND a.type='apikey' AND a.extra @> '{"tool_gateway_mode":true}'::jsonb) OR EXISTS(SELECT 1 FROM tool_gateway_session_bindings WHERE group_id=$1 AND expires_at>now())`, group).Scan(&yes)
	return yes, err
}
func (s *cellPinStore) Prune(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM tool_gateway_session_bindings WHERE ctid IN (SELECT ctid FROM tool_gateway_session_bindings WHERE expires_at<=now() ORDER BY expires_at LIMIT 1000 FOR UPDATE SKIP LOCKED)`)
	return err
}
