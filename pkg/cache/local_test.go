package cache

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

var errNotFound = errorx.NotFound("PRODUCT_NOT_FOUND", "产品不存在")

func newTestLocal(t *testing.T, mutate func(o *LocalOptions)) (*Local[string, int], *clock.Fake) {
	t.Helper()
	clk := clock.NewFake(time.Date(2026, 11, 8, 0, 0, 0, 0, time.UTC))
	o := LocalOptions{Name: "test", MaxSize: 100, TTL: time.Minute, Clock: clk}
	if mutate != nil {
		mutate(&o)
	}
	l, err := NewLocal[string, int](o)
	require.NoError(t, err)
	t.Cleanup(l.Close)
	return l, clk
}

func TestLocalOptionsValidate(t *testing.T) {
	tests := []struct {
		name string
		opts LocalOptions
		want string
	}{
		{"no name", LocalOptions{MaxSize: 1, TTL: time.Second}, "name"},
		{"no size", LocalOptions{Name: "a", TTL: time.Second}, "max_size"},
		{"no ttl", LocalOptions{Name: "a", MaxSize: 1}, "ttl 必须大于 0"},
		{"negative ttl too long", LocalOptions{Name: "a", MaxSize: 1, TTL: time.Second, NegativeTTL: time.Minute}, "negative_ttl"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := NewLocal[string, int](tt.opts)
			require.ErrorContains(t, err, tt.want)
		})
	}
}

func TestLocalGetSetExpire(t *testing.T) {
	t.Parallel()
	l, clk := newTestLocal(t, nil)
	_, ok := l.Get("a")
	assert.False(t, ok)
	l.Set("a", 1)
	l.Set("b", 2)
	v, ok := l.Get("a")
	require.True(t, ok)
	assert.Equal(t, 1, v)
	assert.Equal(t, 2, l.Len())

	clk.Advance(59 * time.Second)
	_, ok = l.Get("a")
	assert.True(t, ok)
	clk.Advance(2 * time.Second)
	_, ok = l.Get("a")
	assert.False(t, ok, "超过 TTL 后应过期")

	l.Set("c", 3)
	l.Invalidate("c")
	_, ok = l.Get("c")
	assert.False(t, ok)
	l.Set("d", 4)
	l.InvalidateAll()
	_, ok = l.Get("d")
	assert.False(t, ok)
}

func TestLocalGetOrLoad(t *testing.T) {
	t.Parallel()
	l, _ := newTestLocal(t, nil)
	var loads atomic.Int32
	load := func(_ context.Context, k string) (int, error) {
		loads.Add(1)
		return len(k), nil
	}
	v, err := l.GetOrLoad(t.Context(), "abc", load)
	require.NoError(t, err)
	assert.Equal(t, 3, v)
	v, err = l.GetOrLoad(t.Context(), "abc", load)
	require.NoError(t, err)
	assert.Equal(t, 3, v)
	assert.Equal(t, int32(1), loads.Load())

	boom := errors.New("db down")
	_, err = l.GetOrLoad(t.Context(), "x", func(context.Context, string) (int, error) { return 0, boom })
	require.ErrorIs(t, err, boom)
	_, err = l.GetOrLoad(t.Context(), "x", func(context.Context, string) (int, error) { return 7, nil })
	require.NoError(t, err, "普通错误不应被缓存")
}

// waitMisses 等待缓存累计记录 n 次未命中：调用方在 Get 中先记录未命中、再加入（或发起）回源，
// 因此在回源被阻塞期间达到 n 次，说明 n 个调用方都已在回源完成前进入 GetOrLoad 并未命中。
func waitMisses(t *testing.T, l *Local[string, int], n uint64) {
	t.Helper()
	require.Eventually(t, func() bool { return l.stats.Snapshot().Misses >= n }, 5*time.Second, time.Millisecond)
}

func TestLocalGetOrLoadSingleflight(t *testing.T) {
	t.Parallel()
	l, _ := newTestLocal(t, nil)
	var loads atomic.Int32
	release := make(chan struct{})
	load := func(context.Context, string) (int, error) {
		loads.Add(1)
		<-release
		return 42, nil
	}
	const n = 8
	var wg sync.WaitGroup
	results := make(chan int, n)
	for range n {
		wg.Go(func() {
			v, err := l.GetOrLoad(t.Context(), "k", load)
			assert.NoError(t, err)
			results <- v
		})
	}
	// 屏障：全部调用方都已未命中后才放行回源，确保它们是并发未命中而不是回源完成后的普通命中。
	waitMisses(t, l, n)
	close(release)
	wg.Wait()
	close(results)
	for v := range results {
		assert.Equal(t, 42, v)
	}
	assert.Equal(t, int32(1), loads.Load(), "并发未命中只应回源一次")
	assert.Equal(t, uint64(n), l.stats.Snapshot().Misses)
}

// 发起回源的调用方 ctx 被取消时，ctx 仍有效的等待者不受连累：重新回源并拿到结果。
func TestLocalGetOrLoadOwnerCanceled(t *testing.T) {
	t.Parallel()
	l, _ := newTestLocal(t, nil)
	var loads atomic.Int32
	entered := make(chan struct{})
	load := func(ctx context.Context, _ string) (int, error) {
		if loads.Add(1) == 1 {
			close(entered)
			<-ctx.Done()
			return 0, ctx.Err()
		}
		return 42, nil
	}
	ownerCtx, cancelOwner := context.WithCancel(t.Context())
	ownerErr := make(chan error, 1)
	go func() {
		_, err := l.GetOrLoad(ownerCtx, "k", load)
		ownerErr <- err
	}()
	<-entered
	type result struct {
		v   int
		err error
	}
	waiter := make(chan result, 1)
	go func() {
		v, err := l.GetOrLoad(t.Context(), "k", load)
		waiter <- result{v, err}
	}()
	waitMisses(t, l, 2)
	cancelOwner()

	require.ErrorIs(t, <-ownerErr, context.Canceled)
	got := <-waiter
	require.NoError(t, got.err, "等待者不应收到发起者的取消错误")
	assert.Equal(t, 42, got.v)
	assert.Equal(t, int32(2), loads.Load(), "发起者取消后由等待者重新回源")
	v, ok := l.Get("k")
	assert.True(t, ok)
	assert.Equal(t, 42, v)
}

// 等待者自己的 ctx 结束时立即返回，不影响正在进行的回源。
func TestLocalGetOrLoadWaiterCanceled(t *testing.T) {
	t.Parallel()
	l, _ := newTestLocal(t, nil)
	entered := make(chan struct{})
	release := make(chan struct{})
	load := func(context.Context, string) (int, error) {
		close(entered)
		<-release
		return 42, nil
	}
	ownerVal := make(chan int, 1)
	go func() {
		v, err := l.GetOrLoad(t.Context(), "k", load)
		assert.NoError(t, err)
		ownerVal <- v
	}()
	<-entered
	waiterCtx, cancelWaiter := context.WithCancel(t.Context())
	waiterErr := make(chan error, 1)
	go func() {
		_, err := l.GetOrLoad(waiterCtx, "k", load)
		waiterErr <- err
	}()
	waitMisses(t, l, 2)
	cancelWaiter()
	require.ErrorIs(t, <-waiterErr, context.Canceled)
	close(release)
	assert.Equal(t, 42, <-ownerVal)
}

func TestLocalNegativeCache(t *testing.T) {
	t.Parallel()
	l, clk := newTestLocal(t, func(o *LocalOptions) { o.NegativeTTL = 10 * time.Second })
	var loads atomic.Int32
	load := func(context.Context, string) (int, error) {
		loads.Add(1)
		return 0, errNotFound
	}
	for range 3 {
		_, err := l.GetOrLoad(t.Context(), "missing", load)
		require.ErrorIs(t, err, errNotFound)
	}
	assert.Equal(t, int32(1), loads.Load(), "NotFound 应被负缓存")
	_, ok := l.Get("missing")
	assert.False(t, ok, "负缓存对 Get 表现为不存在")

	clk.Advance(11 * time.Second)
	_, err := l.GetOrLoad(t.Context(), "missing", load)
	require.ErrorIs(t, err, errNotFound)
	assert.Equal(t, int32(2), loads.Load(), "负缓存过期后应重新回源")

	l.Set("missing", 9)
	v, err := l.GetOrLoad(t.Context(), "missing", load)
	require.NoError(t, err)
	assert.Equal(t, 9, v, "Set 覆盖负缓存")
}

func TestLocalNegativeCacheDisabledAndCustomMatcher(t *testing.T) {
	t.Parallel()
	l, _ := newTestLocal(t, nil)
	var loads atomic.Int32
	load := func(context.Context, string) (int, error) {
		loads.Add(1)
		return 0, errNotFound
	}
	_, _ = l.GetOrLoad(t.Context(), "m", load)
	_, _ = l.GetOrLoad(t.Context(), "m", load)
	assert.Equal(t, int32(2), loads.Load(), "未开启负缓存时每次都回源")

	custom := errors.New("gone")
	l2, _ := newTestLocal(t, func(o *LocalOptions) {
		o.NegativeTTL = time.Second
		o.IsNotFound = func(err error) bool { return errors.Is(err, custom) }
	})
	loads.Store(0)
	for range 2 {
		_, err := l2.GetOrLoad(t.Context(), "m", func(context.Context, string) (int, error) {
			loads.Add(1)
			return 0, custom
		})
		require.ErrorIs(t, err, custom)
	}
	assert.Equal(t, int32(1), loads.Load())
}

func TestLocalMetrics(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	l, _ := newTestLocal(t, func(o *LocalOptions) { o.Registerer = reg; o.Name = "product" })
	l.Set("a", 1)
	_, _ = l.Get("a")
	_, _ = l.Get("b")
	_, err := l.GetOrLoad(t.Context(), "c", func(context.Context, string) (int, error) { return 3, nil })
	require.NoError(t, err)
	err = testutil.GatherAndCompare(reg, strings.NewReader(`
# HELP iot_cache_local_hits_total 本地缓存命中次数（含负缓存命中）。
# TYPE iot_cache_local_hits_total counter
iot_cache_local_hits_total{cache="product"} 1
# HELP iot_cache_local_misses_total 本地缓存未命中次数。
# TYPE iot_cache_local_misses_total counter
iot_cache_local_misses_total{cache="product"} 2
# HELP iot_cache_local_load_successes_total GetOrLoad 回源成功次数（含负缓存写入）。
# TYPE iot_cache_local_load_successes_total counter
iot_cache_local_load_successes_total{cache="product"} 1
# HELP iot_cache_local_hit_ratio 进程启动以来的命中率（hits / (hits + misses)），无请求时为 1。
# TYPE iot_cache_local_hit_ratio gauge
iot_cache_local_hit_ratio{cache="product"} 0.3333333333333333
`), "iot_cache_local_hits_total", "iot_cache_local_misses_total", "iot_cache_local_load_successes_total",
		"iot_cache_local_hit_ratio")
	require.NoError(t, err)
	n, err := testutil.GatherAndCount(reg)
	require.NoError(t, err)
	assert.Equal(t, 8, n)

	_, err = NewLocal[string, int](LocalOptions{Name: "product", MaxSize: 1, TTL: time.Second, Registerer: reg})
	require.ErrorContains(t, err, "注册本地缓存 product 的指标")
}

func TestLocalWithRealClock(t *testing.T) {
	t.Parallel()
	l, err := NewLocal[int, string](LocalOptions{Name: "real", MaxSize: 10, TTL: time.Hour})
	require.NoError(t, err)
	defer l.Close()
	l.Set(1, "x")
	v, ok := l.Get(1)
	assert.True(t, ok)
	assert.Equal(t, "x", v)
	assert.Nil(t, otterClock{c: clock.Real()}.Tick(time.Second))
}
