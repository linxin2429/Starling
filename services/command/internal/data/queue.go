package data

import (
	"context"
	_ "embed"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

//go:embed queue.lua
var enqueueLua string

//go:embed numeric_id.lua
var numericLua string

const cacheTimeout = 200 * time.Millisecond

// Queue 是按设备同槽的离线队列与数字标识分配器。
type Queue struct {
	client       *cache.Client
	clock        clock.Clock
	add, numeric *redis.Script
	broadcasts   ratelimit.Limiter
	limit        ratelimit.Limit
}

// NewQueue 广播限流只用共享配额，Valkey 出错时不降级到本地限流器。
func NewQueue(c *cache.Client, clk clock.Clock, rate int) *Queue {
	return &Queue{
		client: c, clock: clk, add: redis.NewScript(enqueueLua), numeric: redis.NewScript(numericLua),
		broadcasts: ratelimit.NewValkey(c, ratelimit.WithKeyPrefix("iot:rl:command:")),
		limit:      ratelimit.Limit{Rate: rate, Burst: 1, Period: time.Second},
	}
}

func queueKey(device biz.Key) string {
	return "iot:cq:" + idgen.Compact(device.TenantID) + ":{" + idgen.Compact(device.ID) + "}"
}

// NumericID 在设备键上原子分配 1 至 4294967295 的 ID。
func (q *Queue) NumericID(ctx context.Context, device biz.Key) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, cacheTimeout)
	defer cancel()
	id, err := q.numeric.Run(ctx, q.client, []string{queueKey(device) + ":nid"}, q.clock.Now().Unix()).Int64()
	return id, cache.MapError(err)
}

// Add 正常入队时报告是否成功；容量为零时从 PG 幂等补齐，报告本次是否新增。
func (q *Queue) Add(ctx context.Context, c biz.Command, capacity int) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, cacheTimeout)
	defer cancel()
	key := queueKey(biz.Key{TenantID: c.TenantID, ID: c.DeviceID})
	n, err := q.add.Run(ctx, q.client, []string{key}, idgen.Compact(c.ID), capacity,
		c.CreatedAt.UnixMilli(), c.Deadline.Add(time.Hour).UnixMilli()).Int64()
	return n == 1 || (capacity > 0 && n == 2), cache.MapError(err)
}

// Members 读取当前索引。成员非法时不信任该索引，交给报警与重建流程。
func (q *Queue) Members(ctx context.Context, device biz.Key) ([]uuid.UUID, error) {
	ctx, cancel := context.WithTimeout(ctx, cacheTimeout)
	defer cancel()
	members, err := q.client.ZRange(ctx, queueKey(device), 0, -1).Result()
	if err != nil {
		return nil, cache.MapError(err)
	}
	ids := make([]uuid.UUID, len(members))
	for i, s := range members {
		id, parseErr := idgen.FromCompact(s)
		if parseErr != nil {
			return nil, biz.ErrUnavailable.WithCause(parseErr)
		}
		ids[i] = id
	}
	return ids, nil
}

// Remove 按 mid 幂等删除索引成员。
func (q *Queue) Remove(ctx context.Context, device biz.Key, ids []uuid.UUID) error {
	if len(ids) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, cacheTimeout)
	defer cancel()
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = idgen.Compact(id)
	}
	return cache.MapError(q.client.ZRem(ctx, queueKey(device), args...).Err())
}

// LimitBroadcast 以租户与产品标识作联合键。
func (q *Queue) LimitBroadcast(ctx context.Context, product biz.Key) error {
	ctx, cancel := context.WithTimeout(ctx, cacheTimeout)
	defer cancel()
	key := "bc:" + idgen.Compact(product.TenantID) + ":" + idgen.Compact(product.ID)
	result, err := q.broadcasts.AllowN(ctx, key, q.limit, 1)
	if err != nil {
		return cache.MapError(err)
	}
	if !result.Allowed {
		return biz.RateLimited(result.RetryAfter)
	}
	return nil
}
