//go:build integration

package inbox

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/dengxinlin/iot-platform/pkg/db"
	"github.com/dengxinlin/iot-platform/pkg/mq/outbox"
	"github.com/dengxinlin/iot-platform/pkg/testutil/mqtest"
)

// TestIntegrationValkey 在真实的 valkey:8.1.11 上验证 Lua 原子登记脚本的「处理中 / 已完成」语义、续期与过期。
func TestIntegrationValkey(t *testing.T) {
	opts, err := redis.ParseURL(mqtest.StartValkey(t))
	require.NoError(t, err)
	var client redis.UniversalClient = redis.NewClient(opts)
	t.Cleanup(func() { _ = client.Close() })
	v := NewValkey(client, "iot:ib:it:")
	ctx := t.Context()

	acquired, remaining, err := v.Acquire(ctx, "k1", time.Minute)
	require.NoError(t, err)
	assert.True(t, acquired)
	assert.Zero(t, remaining)
	acquired, remaining, err = v.Acquire(ctx, "k1", time.Minute)
	require.NoError(t, err)
	assert.False(t, acquired)
	assert.Greater(t, remaining, 50*time.Second, "处理中：返回剩余租期")
	assert.LessOrEqual(t, remaining, time.Minute)

	require.NoError(t, v.Complete(ctx, "k1", 24*time.Hour))
	pttl, err := client.PTTL(ctx, "iot:ib:it:k1").Result()
	require.NoError(t, err)
	assert.Greater(t, pttl, 23*time.Hour, "Complete 续期到去重期")
	acquired, remaining, err = v.Acquire(ctx, "k1", time.Minute)
	require.NoError(t, err)
	assert.False(t, acquired)
	assert.Zero(t, remaining, "已完成：不把保留期当作剩余租期")
	pttl, err = client.PTTL(ctx, "iot:ib:it:k1").Result()
	require.NoError(t, err)
	assert.Greater(t, pttl, 23*time.Hour, "Acquire 不改变已完成记录")

	// 并发登记同一键：脚本原子执行，只有一方取得租约，其余都看到「处理中」。
	var wins, busy atomic.Int32
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			a, r, err := v.Acquire(ctx, "k-concurrent", time.Minute)
			if err != nil {
				return
			}
			if a {
				wins.Add(1)
			} else if r > 0 {
				busy.Add(1)
			}
		})
	}
	wg.Wait()
	assert.Equal(t, int32(1), wins.Load())
	assert.Equal(t, int32(15), busy.Load())

	require.NoError(t, v.Release(ctx, "k1"))
	acquired, _, err = v.Acquire(ctx, "k1", 100*time.Millisecond)
	require.NoError(t, err)
	assert.True(t, acquired)
	require.Eventually(t, func() bool {
		a, _, err := v.Acquire(ctx, "k1", time.Minute)
		return err == nil && a
	}, 5*time.Second, 20*time.Millisecond, "租期到期后可再次登记")
}

// TestIntegrationMarkTx 在真实的 postgres:17.11 上验证事务内去重：回滚不留登记，提交后重复登记返回 false。
func TestIntegrationMarkTx(t *testing.T) {
	cfg := db.DefaultConfig("inbox-it")
	cfg.DSN = mqtest.StartPostgres(t)
	d, err := db.Open(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(d.Close)
	conn := d.Gorm().WithContext(t.Context())
	require.NoError(t, conn.Exec(outbox.SchemaUp).Error)
	mid := uuid.Must(uuid.NewV7())

	tx := conn.Begin()
	require.NoError(t, tx.Error)
	first, err := MarkTx(t.Context(), tx, "notify-send", mid)
	require.NoError(t, err)
	assert.True(t, first)
	require.NoError(t, tx.Rollback().Error)

	for i, want := range []bool{true, false} {
		require.NoError(t, conn.Transaction(func(tx *gorm.DB) error {
			first, err := MarkTx(t.Context(), tx, "notify-send", mid)
			assert.Equal(t, want, first, "第 %d 次", i+1)
			return err
		}))
	}
	require.NoError(t, conn.Transaction(func(tx *gorm.DB) error {
		first, err := MarkTx(t.Context(), tx, "other-consumer", mid)
		assert.True(t, first, "不同 consumer 各自去重")
		return err
	}))
}
