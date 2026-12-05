//go:build integration

package data_test

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
	"github.com/linxin2429/Starling/services/apigw/internal/data"
)

// 幂等记录与预算的集成测试（设计第 16 节 data 集成测试）：Lua acquire / complete / mark_unknown / release 与 owner 校验、
// 租期到期、预算的 n = 0 查询与按大小扣费。记录键带随机租户，同一逻辑库中的用例互不影响；全局预算的用例独占逻辑库。

func newIdemKey() biz.IdempotencyKey {
	return biz.IdempotencyKey{Tenant: idgen.Compact(idgen.New()), Hash: idgen.Compact(idgen.New())}
}

func newIdemStore(t *testing.T, rdb *redis.Client) *data.IdempotencyStore {
	t.Helper()
	m, _ := newMetrics(t)
	s, err := data.NewIdempotencyStore(rdb, m)
	require.NoError(t, err)
	return s
}

func TestIdempotencyStoreLifecycle(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rdb := newRequestClient(t)
	s := newIdemStore(t, rdb)

	t.Run("占位、冲突与可回放的完成", func(t *testing.T) {
		key := newIdemKey()
		_, acquired, err := s.Acquire(ctx, key, "o1", "d1", 10*time.Second)
		require.NoError(t, err)
		require.True(t, acquired)
		pttl := rdb.PTTL(ctx, data.IdempotencyRecordKey(key)).Val()
		assert.InDelta(t, 10*time.Second, pttl, float64(time.Second), "租期")

		rec, acquired, err := s.Acquire(ctx, key, "o2", "d2", 10*time.Second)
		require.NoError(t, err)
		assert.False(t, acquired)
		assert.Equal(t, biz.IdempotencyRecord{State: biz.IdempotencyPending, Digest: "d1"}, rec)

		resp := &biz.StoredResponse{Status: 201, ContentType: "application/json", Body: []byte("{\"a\":\"\x00\xff\"}")}
		done, err := s.Complete(ctx, key, "o2", resp, time.Hour)
		require.NoError(t, err)
		assert.False(t, done, "owner 不一致时不修改")
		done, err = s.Complete(ctx, key, "o1", resp, time.Hour)
		require.NoError(t, err)
		assert.True(t, done)
		assert.InDelta(t, time.Hour, rdb.PTTL(ctx, data.IdempotencyRecordKey(key)).Val(), float64(time.Minute))

		rec, acquired, err = s.Acquire(ctx, key, "o3", "d1", time.Second)
		require.NoError(t, err)
		assert.False(t, acquired)
		assert.Equal(t, biz.IdempotencyRecord{
			State: biz.IdempotencyDone, Digest: "d1", Replayable: true, Response: *resp,
		}, rec, "响应体按原始字节回放")
		done, err = s.Release(ctx, key, "o3")
		require.NoError(t, err)
		assert.False(t, done, "已完成的记录不会被其他 owner 删除")
	})

	t.Run("不可回放的完成只记摘要", func(t *testing.T) {
		key := newIdemKey()
		_, _, err := s.Acquire(ctx, key, "o1", "d1", 10*time.Second)
		require.NoError(t, err)
		done, err := s.Complete(ctx, key, "o1", nil, time.Hour)
		require.NoError(t, err)
		require.True(t, done)
		rec, _, err := s.Acquire(ctx, key, "o2", "d1", time.Second)
		require.NoError(t, err)
		assert.Equal(t, biz.IdempotencyRecord{State: biz.IdempotencyDone, Digest: "d1"}, rec)
		fields := rdb.HKeys(ctx, data.IdempotencyRecordKey(key)).Val()
		assert.NotContains(t, fields, "body")
	})

	t.Run("结果未知", func(t *testing.T) {
		key := newIdemKey()
		_, _, err := s.Acquire(ctx, key, "o1", "d1", 10*time.Second)
		require.NoError(t, err)
		done, err := s.MarkUnknown(ctx, key, "o2", time.Hour)
		require.NoError(t, err)
		assert.False(t, done)
		done, err = s.MarkUnknown(ctx, key, "o1", time.Hour)
		require.NoError(t, err)
		require.True(t, done)
		assert.InDelta(t, time.Hour, rdb.PTTL(ctx, data.IdempotencyRecordKey(key)).Val(), float64(time.Minute))
		rec, _, err := s.Acquire(ctx, key, "o2", "d1", time.Second)
		require.NoError(t, err)
		assert.Equal(t, biz.IdempotencyRecord{State: biz.IdempotencyUnsure, Digest: "d1"}, rec)
	})

	t.Run("释放后可重新占位", func(t *testing.T) {
		key := newIdemKey()
		_, _, err := s.Acquire(ctx, key, "o1", "d1", 10*time.Second)
		require.NoError(t, err)
		done, err := s.Release(ctx, key, "o2")
		require.NoError(t, err)
		assert.False(t, done)
		done, err = s.Release(ctx, key, "o1")
		require.NoError(t, err)
		assert.True(t, done)
		assert.Zero(t, rdb.Exists(ctx, data.IdempotencyRecordKey(key)).Val())
		_, acquired, err := s.Acquire(ctx, key, "o2", "d2", time.Second)
		require.NoError(t, err)
		assert.True(t, acquired)
	})

	t.Run("租期到期后被重新占位，原请求不能覆盖", func(t *testing.T) {
		key := newIdemKey()
		_, _, err := s.Acquire(ctx, key, "o1", "d1", 50*time.Millisecond)
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			_, acquired, err := s.Acquire(ctx, key, "o2", "d2", 10*time.Second)
			return err == nil && acquired
		}, 5*time.Second, 20*time.Millisecond)
		done, err := s.Complete(ctx, key, "o1", &biz.StoredResponse{Status: 200}, time.Hour)
		require.NoError(t, err)
		assert.False(t, done)
		done, err = s.MarkUnknown(ctx, key, "o1", time.Hour)
		require.NoError(t, err)
		assert.False(t, done)
		rec, _, err := s.Acquire(ctx, key, "o3", "d2", time.Second)
		require.NoError(t, err)
		assert.Equal(t, biz.IdempotencyRecord{State: biz.IdempotencyPending, Digest: "d2"}, rec)
	})

	t.Run("记录损坏时按存储不可用处理", func(t *testing.T) {
		for name, fields := range map[string][]any{
			"状态非法":  {"state", "x", "digest", "d"},
			"状态码非法": {"state", "d", "digest", "d", "replayable", "1", "status", "abc"},
		} {
			key := newIdemKey()
			require.NoError(t, rdb.HSet(ctx, data.IdempotencyRecordKey(key), fields...).Err())
			_, _, err := s.Acquire(ctx, key, "o", "d", time.Second)
			require.ErrorIs(t, err, biz.ErrStateUnavailable, name)
		}
	})
}

func newBudget(t *testing.T, rdb *redis.Client, tenantKiB, globalKiB int64, ttl time.Duration) *data.IdempotencyBudget {
	t.Helper()
	m, _ := newMetrics(t)
	b, err := data.NewIdempotencyBudget(rdb, m, data.IdempotencyBudgetConfig{
		TenantBytes: tenantKiB * 1024, GlobalBytes: globalKiB * 1024, TTL: ttl,
	})
	require.NoError(t, err)
	return b
}

// remaining 以 n = 0 查询键的剩余量（KiB）。
func remaining(t *testing.T, rdb *redis.Client, key string, kib int, ttl time.Duration) int {
	t.Helper()
	res, err := ratelimit.NewValkey(rdb, ratelimit.WithKeyPrefix(data.RateLimitKeyPrefix)).AllowN(context.Background(),
		key, ratelimit.Limit{Rate: kib, Burst: kib, Period: ttl}, 0)
	require.NoError(t, err)
	return res.Remaining
}

func TestIdempotencyBudgetValkey(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rdb := newRequestClient(t) // 独占逻辑库：全局预算键 idem:all 在库内共享
	const ttl = 24 * time.Hour // 发射间隔约 84 秒 / KiB，测试期间不会恢复
	b := newBudget(t, rdb, 1024, 2048, ttl)
	t1, t2 := idgen.Compact(idgen.New()), idgen.Compact(idgen.New())

	// 查询不消耗
	for range 3 {
		_, ok, err := b.Check(ctx, t1)
		require.NoError(t, err)
		require.True(t, ok)
	}
	assert.Zero(t, rdb.Exists(ctx, "iot:rl:apigw:idem:"+t1, "iot:rl:apigw:idem:all").Val(), "n = 0 不写入")

	// 按大小扣费：两级各扣 n KiB
	ok, err := b.Charge(ctx, t1, 300)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, 1024-300, remaining(t, rdb, data.IdempotencyBudgetTenantKey(t1), 1024, ttl))
	assert.Equal(t, 2048-300, remaining(t, rdb, data.IdempotencyBudgetGlobalKey, 2048, ttl))

	// 超过突发上限的扣费按不足处理
	ok, err = b.Charge(ctx, t1, 1025)
	require.NoError(t, err)
	assert.False(t, ok)

	// 租户预算耗尽：该租户 Check 返回耗尽与恢复 1 KiB 的等待时长，其他租户不受影响
	ok, err = b.Charge(ctx, t1, 1024-300)
	require.NoError(t, err)
	require.True(t, ok)
	wait, ok, err := b.Check(ctx, t1)
	require.NoError(t, err)
	assert.False(t, ok)
	interval := ttl / 1024
	assert.Greater(t, wait, interval-5*time.Second)
	assert.LessOrEqual(t, wait, interval)
	ok, err = b.Charge(ctx, t1, 1)
	require.NoError(t, err)
	assert.False(t, ok, "租户级不足")
	_, ok, err = b.Check(ctx, t2)
	require.NoError(t, err)
	assert.True(t, ok)

	// 全局预算由全部租户共享：耗尽后任何租户都被拒（t1 已用 1024 KiB）
	ok, err = b.Charge(ctx, t2, 1000)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, 2048-1024-1000, remaining(t, rdb, data.IdempotencyBudgetGlobalKey, 2048, ttl))
	t3 := idgen.Compact(idgen.New())
	ok, err = b.Charge(ctx, t3, 25)
	require.NoError(t, err)
	assert.False(t, ok, "全局级不足")
	assert.Equal(t, 1024-25, remaining(t, rdb, data.IdempotencyBudgetTenantKey(t3), 1024, ttl),
		"租户级已扣减，不回滚")
	ok, err = b.Charge(ctx, t3, 24)
	require.NoError(t, err)
	require.True(t, ok)
	_, ok, err = b.Check(ctx, t2)
	require.NoError(t, err)
	assert.False(t, ok, "全局预算耗尽时其他租户同样被拒")
}

// TestRateLimitsValkey：各层的计数在 Valkey 中（前缀 iot:rl:apigw:<层>:），多个副本共享，Valkey 正常时不降级。
func TestRateLimitsValkey(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rdb := newRequestClient(t)
	m, reg := newMetrics(t)
	rl, err := ratelimit.NewMetrics(reg)
	require.NoError(t, err)
	a, err := data.NewRateLimits(rdb, rl, m, clock.Real(), testLayerConfig)
	require.NoError(t, err)
	b, err := data.NewRateLimits(rdb, rl, m, clock.Real(), testLayerConfig)
	require.NoError(t, err)
	limit := biz.Limit{Rate: 1, Burst: 2, Period: time.Minute}
	for _, layer := range biz.RateLimitLayers {
		key := string(layer) + ":" + idgen.Compact(idgen.New())
		require.NoError(t, a.Allow(ctx, layer, key, limit))
		require.NoError(t, b.Allow(ctx, layer, key, limit))
		err := a.Allow(ctx, layer, key, limit)
		require.Error(t, err, "%s：两个副本共享计数", layer)
		assert.Equal(t, "RATE_LIMITED", errorx.From(err).Reason())
		assert.Equal(t, int64(1), rdb.Exists(ctx, data.RateLimitKeyPrefix+key).Val(), key)
	}
	assert.Zero(t, metricValue(t, reg, "iot_apigw_ratelimit_fallbacks_total", nil), "Valkey 正常时不降级")
}
