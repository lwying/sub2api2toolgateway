package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// All gateway instances see the same FIFO. Expired heads are removed by the next
// arrival/check, so a crashed subscriber cannot permanently block the group.
var cellFIFO = redis.NewScript(`
local t=redis.call('TIME'); local now=tonumber(t[1])*1000+math.floor(tonumber(t[2])/1000)
local dead=redis.call('ZRANGEBYSCORE',KEYS[2],'-inf',now)
for _,member in ipairs(dead) do redis.call('ZREM',KEYS[1],member);redis.call('ZREM',KEYS[2],member) end
if ARGV[2]=='join' then
 if redis.call('ZCARD',KEYS[1])>=tonumber(ARGV[3]) then return -2 end
 local order=redis.call('INCR',KEYS[3]);redis.call('ZADD',KEYS[1],order,ARGV[1]);redis.call('ZADD',KEYS[2],now+31000,ARGV[1]);for _,k in ipairs(KEYS) do redis.call('EXPIRE',k,62) end
end
local rank=redis.call('ZRANK',KEYS[1],ARGV[1]);if not rank then return -1 end;return rank`)
var leaveCellFIFO = redis.NewScript(`redis.call('ZREM',KEYS[1],ARGV[1]);redis.call('ZREM',KEYS[2],ARGV[1]);redis.call('PUBLISH',ARGV[2],'wake');return 1`)

type cellWaiter struct {
	store     *cellPinStore
	keys      []string
	id, topic string
	sub       *redis.PubSub
	events    <-chan *redis.Message
}

func cellTopic(group int64) string { return fmt.Sprintf("tg_wait:{%d}:wake", group) }
func (s *cellPinStore) Wake(ctx context.Context, group int64) error {
	return s.redis.Publish(ctx, cellTopic(group), "wake").Err()
}
func (s *cellPinStore) Join(ctx context.Context, group int64, capacity int) (service.CellWaiter, error) {
	prefix := fmt.Sprintf("tg_wait:{%d}", group)
	w := &cellWaiter{store: s, keys: []string{prefix + ":fifo", prefix + ":deadlines", prefix + ":seq"}, id: uuid.NewString(), topic: cellTopic(group)}
	// Bound the queue before allocating a dedicated subscription. The first
	// rank and slot check after SUBSCRIBE covers releases in between.
	rank, err := cellFIFO.Run(ctx, s.redis, w.keys, w.id, "join", capacity).Int64()
	if err != nil {
		return nil, err
	}
	if rank < 0 {
		return nil, service.ErrCellBusy
	}
	w.sub = s.redis.Subscribe(ctx, w.topic)
	if _, err := w.sub.Receive(ctx); err != nil {
		w.Close()
		return nil, err
	}
	w.events = w.sub.Channel()
	return w, nil
}
func (w *cellWaiter) First(ctx context.Context) (bool, error) {
	r, err := cellFIFO.Run(ctx, w.store.redis, w.keys, w.id, "rank").Int64()
	if err != nil {
		return false, err
	}
	if r < 0 {
		return false, service.ErrCellBusy
	}
	return r == 0, nil
}
func (w *cellWaiter) Wait(ctx context.Context) error {
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case _, ok := <-w.events:
		if !ok {
			return service.ErrCellUnavailable
		}
	case <-timer.C: // Recheck a missed notification, expired holder, or another group's shared Cell.
	}
	return nil
}
func (w *cellWaiter) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = leaveCellFIFO.Run(ctx, w.store.redis, w.keys[:2], w.id, w.topic).Err()
	_ = w.sub.Close()
}
