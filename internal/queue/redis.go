package queue

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"gitlab.com/mohsenemne/sms-gateway/internal/store"
)

/*
Redis key layout:

sms:<lane>:<client>        → per-client message stream
sms:<lane>:active          → fair scheduling ring (ZSET)
sms:<lane>:processing      → leased clients (ZSET)
*/

type RedisQueue struct {
	rdb *redis.Client
}

func NewRedis(rdb *redis.Client) *RedisQueue {
	return &RedisQueue{rdb: rdb}
}

var pushScript = redis.NewScript(`
redis.call("XADD", KEYS[1], "*", "id", ARGV[1])
redis.call("ZADD", KEYS[2], "NX", 0, ARGV[2])
return 1
`)

func (q *RedisQueue) Push(ctx context.Context, lane store.MessageLane, clientID, msgID string) error {
	stream := fmt.Sprintf("sms:%d:%s", lane, clientID)
	active := fmt.Sprintf("sms:%d:active", lane)

	_, err := pushScript.Run(ctx, q.rdb,
		[]string{stream, active},
		msgID, clientID,
	).Result()

	return err
}

var leaseScript = redis.NewScript(`
local cid = redis.call("ZRANGE", KEYS[1], 0, 0)[1]
if not cid then return nil end
redis.call("ZREM", KEYS[1], cid)
redis.call("ZADD", KEYS[2], ARGV[1], cid)
return cid
`)

func (q *RedisQueue) LeaseClient(ctx context.Context, lane store.MessageLane) (string, error) {
	active := fmt.Sprintf("sms:%d:active", lane)
	processing := fmt.Sprintf("sms:%d:processing", lane)

	res, err := leaseScript.Run(ctx, q.rdb,
		[]string{active, processing},
		time.Now().UnixNano(),
	).Result()

	if res == nil || err != nil {
		return "", err
	}
	return res.(string), nil
}

func (q *RedisQueue) PopFromClient(ctx context.Context, lane store.MessageLane, clientID string, n int64) ([]string, error) {
	stream := fmt.Sprintf("sms:%d:%s", lane, clientID)

	entries, err := q.rdb.XRangeN(ctx, stream, "-", "+", n).Result()
	if err != nil || len(entries) == 0 {
		return nil, err
	}

	var ids []string
	for _, e := range entries {
		ids = append(ids, e.Values["id"].(string))
		q.rdb.XDel(ctx, stream, e.ID)
	}
	return ids, nil
}

var releaseScript = redis.NewScript(`
redis.call("ZREM", KEYS[1], ARGV[1])
redis.call("ZADD", KEYS[2], ARGV[2], ARGV[1])
return 1
`)

func (q *RedisQueue) ReleaseClient(ctx context.Context, lane store.MessageLane, clientID string) error {
	processing := fmt.Sprintf("sms:%d:processing", lane)
	active := fmt.Sprintf("sms:%d:active", lane)

	_, err := releaseScript.Run(ctx, q.rdb,
		[]string{processing, active},
		clientID,
		time.Now().UnixNano(),
	).Result()

	return err
}

func (q *RedisQueue) RemoveClient(ctx context.Context, lane store.MessageLane, clientID string) {
	processing := fmt.Sprintf("sms:%d:processing", lane)
	q.rdb.ZRem(ctx, processing, clientID)
}

var requeueStaleScript = redis.NewScript(`
local expired = redis.call("ZRANGEBYSCORE", KEYS[1], "0", ARGV[1])
for _, cid in ipairs(expired) do
	redis.call("ZREM", KEYS[1], cid)
	redis.call("ZADD", KEYS[2], ARGV[2], cid)
end
return #expired
`)

func (q *RedisQueue) RequeueStale(ctx context.Context, lane store.MessageLane, ttl time.Duration) error {
	processing := fmt.Sprintf("sms:%d:processing", lane)
	active := fmt.Sprintf("sms:%d:active", lane)

	expireBefore := time.Now().UnixNano() - int64(ttl)

	_, err := requeueStaleScript.Run(ctx, q.rdb,
		[]string{processing, active},
		expireBefore,
		time.Now().UnixNano(),
	).Result()

	return err
}

func (q *RedisQueue) HasMore(ctx context.Context, lane store.MessageLane, clientID string) bool {
	stream := fmt.Sprintf("sms:%d:%s", lane, clientID)
	n, _ := q.rdb.XLen(ctx, stream).Result()
	return n > 0
}
