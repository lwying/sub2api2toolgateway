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

// Lookup returns a confirmed route. A provisional hold reports busy, never a
// reusable binding, until first response acceptance or explicit reconciliation.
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
		// A first POST in another group may still be in flight (no permanent
		// owner yet). Do not allocate or resend while its outcome is unknown.
		err = s.db.QueryRowContext(ctx, `SELECT user_id FROM tool_gateway_run_holds WHERE session_digest=$1`, digest[:]).Scan(&owner)
		if errors.Is(err, sql.ErrNoRows) {
			return 0, nil
		}
		if err != nil {
			return 0, err
		}
		if owner != k.User {
			return 0, service.ErrCellSessionOwner
		}
		return 0, service.ErrCellBusy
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

// Reuse one predicate in both mode detection and ordinary-candidate exclusions.
// Keep its bool/Anthropic/API-key semantics identical to Account.IsToolGateway.
const sqlCellMember = `(a.platform='anthropic' AND a.type='apikey' AND COALESCE(a.extra @> '{"tool_gateway_mode":true}'::jsonb,false))`

func (s *cellPinStore) GroupMode(ctx context.Context, group int64, session string) (service.CellGroupMode, error) {
	var cells, ordinary, route bool
	err := s.db.QueryRowContext(ctx, `WITH members AS (SELECT `+sqlCellMember+` AS cell FROM accounts a JOIN account_groups g ON g.account_id=a.id WHERE g.group_id=$1 AND a.deleted_at IS NULL)
 SELECT EXISTS(SELECT 1 FROM members WHERE cell),EXISTS(SELECT 1 FROM members WHERE NOT cell), EXISTS(SELECT 1 FROM tool_gateway_session_bindings WHERE group_id=$1 AND session_id=$2 AND expires_at>now()) OR EXISTS(SELECT 1 FROM tool_gateway_run_holds WHERE group_id=$1 AND session_digest=sha256(convert_to($2,'UTF8')))`, group, session).Scan(&cells, &ordinary, &route)
	if err != nil {
		return 0, err
	}
	if route || cells && !ordinary {
		return service.CellGroupDedicated, nil
	}
	if cells {
		return service.CellGroupMixed, nil
	}
	return service.CellGroupOrdinary, nil
}
func (s *cellPinStore) CellIDs(ctx context.Context, group int64) ([]int64, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT a.id FROM accounts a WHERE ($1::bigint=0 OR EXISTS (SELECT 1 FROM account_groups g WHERE g.group_id=$1 AND g.account_id=a.id)) AND a.deleted_at IS NULL AND `+sqlCellMember, group)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}
func (s *cellPinStore) Prune(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM tool_gateway_session_bindings WHERE ctid IN (SELECT ctid FROM tool_gateway_session_bindings WHERE expires_at<=now() ORDER BY expires_at LIMIT 1000 FOR UPDATE SKIP LOCKED)`)
	return err
}
