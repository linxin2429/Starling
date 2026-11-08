//go:build integration

package ratelimit

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/testutil"
)

// vk 由 TestMain 启动的容器提供，全部测试共用；每个测试使用独立的 key 前缀（TEST-26）。
var vk *testutil.Valkey

func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	vk, err = testutil.StartValkey(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "启动 Valkey 容器失败: %v\n", err)
		os.Exit(1)
	}
	code := m.Run()
	if err := vk.Terminate(); err != nil {
		fmt.Fprintf(os.Stderr, "停止 Valkey 容器失败: %v\n", err)
	}
	os.Exit(code)
}

func newValkey(t *testing.T) (*Valkey, string) {
	t.Helper()
	prefix := "test:" + strings.ReplaceAll(t.Name(), "/", "_") + ":"
	return NewValkey(vk.NewClient(t), WithKeyPrefix(prefix)), prefix
}

// hourly 的发射间隔为 6 分钟，测试执行期间的真实时间流逝可以忽略。
var hourly = Limit{Rate: 10, Burst: 10, Period: time.Hour}

func TestValkeyBurstAndDeny(t *testing.T) {
	t.Parallel()
	v, _ := newValkey(t)
	ctx := t.Context()
	for i := range 10 {
		res, err := Allow(ctx, v, "k", hourly)
		require.NoError(t, err)
		assert.True(t, res.Allowed, "第 %d 次", i+1)
		assert.Equal(t, 9-i, res.Remaining)
		assert.Zero(t, res.RetryAfter)
		assert.InDelta(t, float64(time.Duration(i+1)*6*time.Minute), float64(res.ResetAfter), float64(time.Second))
	}
	res, err := Allow(ctx, v, "k", hourly)
	require.NoError(t, err)
	assert.False(t, res.Allowed)
	assert.Equal(t, 0, res.Remaining)
	assert.InDelta(t, float64(6*time.Minute), float64(res.RetryAfter), float64(time.Second))
	assert.InDelta(t, float64(time.Hour), float64(res.ResetAfter), float64(time.Second))
	require.ErrorIs(t, res.Err(), ErrRateLimited)

	res, err = Allow(ctx, v, "other", hourly)
	require.NoError(t, err)
	assert.True(t, res.Allowed, "不同 key 独立计数")
}

func TestValkeyAllowNAndPeek(t *testing.T) {
	t.Parallel()
	v, prefix := newValkey(t)
	ctx := t.Context()
	l := Limit{Rate: 5, Burst: 5, Period: time.Hour}

	res, err := v.AllowN(ctx, "k", l, 0)
	require.NoError(t, err)
	assert.True(t, res.Allowed)
	assert.Equal(t, 5, res.Remaining)
	n, err := v.client.Exists(ctx, prefix+"k").Result()
	require.NoError(t, err)
	assert.Zero(t, n, "只查询不写入")

	res, err = v.AllowN(ctx, "k", l, 3)
	require.NoError(t, err)
	assert.True(t, res.Allowed)
	assert.Equal(t, 2, res.Remaining)

	res, err = v.AllowN(ctx, "k", l, 3)
	require.NoError(t, err)
	assert.False(t, res.Allowed, "剩余不足时整体拒绝")
	assert.Equal(t, 2, res.Remaining, "拒绝不消耗配额")
	assert.InDelta(t, float64(12*time.Minute), float64(res.RetryAfter), float64(time.Second))

	res, err = v.AllowN(ctx, "k", l, 2)
	require.NoError(t, err)
	assert.True(t, res.Allowed)
	assert.Equal(t, 0, res.Remaining)

	ttl, err := v.client.PTTL(ctx, prefix+"k").Result()
	require.NoError(t, err)
	assert.InDelta(t, float64(time.Hour), float64(ttl), float64(2*time.Second), "TTL 等于完全恢复时间")
}

func TestValkeyRefillAndExpire(t *testing.T) {
	t.Parallel()
	v, prefix := newValkey(t)
	ctx := t.Context()
	l := Limit{Rate: 20, Burst: 1, Period: time.Second} // 每 50ms 恢复一次

	res, err := Allow(ctx, v, "k", l)
	require.NoError(t, err)
	require.True(t, res.Allowed)
	res, err = Allow(ctx, v, "k", l)
	require.NoError(t, err)
	require.False(t, res.Allowed)
	assert.LessOrEqual(t, res.RetryAfter, 50*time.Millisecond)

	require.Eventually(t, func() bool {
		r, err := Allow(ctx, v, "k", l)
		return err == nil && r.Allowed
	}, 5*time.Second, 5*time.Millisecond, "按速率恢复")

	require.Eventually(t, func() bool {
		n, err := v.client.Exists(ctx, prefix+"k").Result()
		return err == nil && n == 0
	}, 5*time.Second, 5*time.Millisecond, "完全恢复后 key 自动过期")
}

// TestValkeyDistributed 验证多个实例（各自的连接）并发访问同一个 key 时，总放行次数恰好等于突发量。
func TestValkeyDistributed(t *testing.T) {
	t.Parallel()
	prefix := "test:" + t.Name() + ":"
	l := Limit{Rate: 50, Burst: 50, Period: time.Hour}
	var allowed, total atomic.Int64
	var wg sync.WaitGroup
	for range 4 {
		inst := NewValkey(vk.NewClient(t), WithKeyPrefix(prefix))
		wg.Go(func() {
			for range 40 {
				res, err := Allow(context.Background(), inst, "shared", l)
				if err != nil {
					continue
				}
				total.Add(1)
				if res.Allowed {
					allowed.Add(1)
				}
			}
		})
	}
	wg.Wait()
	assert.Equal(t, int64(160), total.Load())
	assert.Equal(t, int64(50), allowed.Load())
}

func TestValkeyScriptReload(t *testing.T) {
	t.Parallel()
	v, _ := newValkey(t)
	ctx := t.Context()
	_, err := Allow(ctx, v, "k", hourly)
	require.NoError(t, err)
	require.NoError(t, v.client.ScriptFlush(ctx).Err())
	res, err := Allow(ctx, v, "k", hourly)
	require.NoError(t, err, "脚本缓存被清空后自动重新加载")
	assert.Equal(t, 8, res.Remaining)
}

func TestValkeyWithFallback(t *testing.T) {
	t.Parallel()
	v, _ := newValkey(t)
	var fellBack bool
	f := Fallback(v, NewLocal(10), func(context.Context, error) { fellBack = true })
	res, err := Allow(t.Context(), f, "k", hourly)
	require.NoError(t, err)
	assert.True(t, res.Allowed)
	assert.False(t, fellBack, "Valkey 正常时不降级")
}
