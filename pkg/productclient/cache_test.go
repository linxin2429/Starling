package productclient

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
)

const pkA = "a1B2c3D4e5F"

var (
	keyA    = ByProductKey(pkA)
	idKeyA  = ByID(tenantA, productA)
	testNow = time.Date(2026, 12, 6, 8, 0, 0, 0, time.UTC)
	errDown = errorx.Unavailable(errorx.ReasonUnavailable, "product 不可用")
)

// 变化类别的简写。
const (
	changeCreated = productv1.ProductChangedPayload_CHANGE_CREATED
	changeUpdated = productv1.ProductChangedPayload_CHANGE_UPDATED
	changeDeleted = productv1.ProductChangedPayload_CHANGE_DELETED
)

func notFound() error { return errorx.NotFound(reasonProductNotFound, "产品不存在") }

func cfgAt(revision int64) *productv1.ProductConfig {
	return &productv1.ProductConfig{
		TenantId: tenantA.String(), ProductId: productA.String(), ProductKey: pkA, Revision: revision,
	}
}

// fakeResolver 按键返回预先排好的结果（每次回源取下一个，最后一个重复），并记录回源次数。
// gate 非 nil 时回源先通知 started 再等待 gate，用于构造「回源在途」的交错。
type fakeResolver struct {
	mu      sync.Mutex
	results map[Key][]func() (*productv1.ProductConfig, error)
	calls   map[Key]int
	gate    chan struct{}
	started chan Key

	models     func(ctx context.Context, version int64) (*productv1.ResolveThingModelResponse, error)
	modelCalls int
}

func newFakeResolver() *fakeResolver {
	return &fakeResolver{results: map[Key][]func() (*productv1.ProductConfig, error){}, calls: map[Key]int{}}
}

// returns 设置 key 依次回源的结果：*productv1.ProductConfig 或 error。
func (f *fakeResolver) returns(key Key, results ...any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fns := make([]func() (*productv1.ProductConfig, error), len(results))
	for i, r := range results {
		switch v := r.(type) {
		case *productv1.ProductConfig:
			fns[i] = func() (*productv1.ProductConfig, error) { return v, nil }
		case error:
			fns[i] = func() (*productv1.ProductConfig, error) { return nil, v }
		default:
			panic("不支持的结果类型")
		}
	}
	f.results[key] = fns
}

func (f *fakeResolver) count(key Key) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[key]
}

func (f *fakeResolver) ResolveProductConfig(ctx context.Context, key Key) (*productv1.ProductConfig, error) {
	f.mu.Lock()
	n := f.calls[key]
	f.calls[key] = n + 1
	fns := f.results[key]
	gate, started := f.gate, f.started
	f.mu.Unlock()
	if gate != nil {
		started <- key
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if len(fns) == 0 {
		return nil, errors.New("未设置回源结果")
	}
	return fns[min(n, len(fns)-1)]()
}

func (f *fakeResolver) ResolveThingModel(ctx context.Context, _, _ uuid.UUID, version int64,
) (*productv1.ResolveThingModelResponse, error) {
	f.mu.Lock()
	f.modelCalls++
	fn := f.models
	f.mu.Unlock()
	return fn(ctx, version)
}

// hold 使之后的回源在途等待，返回释放函数。释放之前再次 hold 时，之后的回源改为等待新的 gate（逐次控制重新回源）。
func (f *fakeResolver) hold() (started chan Key, release func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gate, f.started = make(chan struct{}), make(chan Key, 16)
	gate := f.gate
	return f.started, func() {
		f.mu.Lock()
		if f.gate == gate {
			f.gate = nil
		}
		f.mu.Unlock()
		close(gate)
	}
}

type cacheEnv struct {
	res   *fakeResolver
	clk   *clock.Fake
	reg   *prometheus.Registry
	cache *Cache
}

func newCacheEnv(t *testing.T, mutate ...func(o *Options)) *cacheEnv {
	t.Helper()
	e := &cacheEnv{res: newFakeResolver(), clk: clock.NewFake(testNow), reg: prometheus.NewRegistry()}
	opts := DefaultOptions()
	opts.Clock, opts.Registerer = e.clk, e.reg
	for _, m := range mutate {
		m(&opts)
	}
	c, err := NewCache(e.res, opts)
	require.NoError(t, err)
	c.jitter = func() float64 { return 0.5 } // TTL 恰为 DefaultTTL
	e.cache = c
	return e
}

func (e *cacheEnv) config(t *testing.T, key Key) (*productv1.ProductConfig, error) {
	t.Helper()
	return e.cache.Config(context.Background(), key)
}

func (e *cacheEnv) revision(t *testing.T, key Key) int64 {
	t.Helper()
	cfg, err := e.config(t, key)
	require.NoError(t, err)
	return cfg.GetRevision()
}

func (e *cacheEnv) regressions(t *testing.T) float64 {
	t.Helper()
	return testutil.ToFloat64(e.cache.regressions)
}

func (e *cacheEnv) observe(revision int64, change productv1.ProductChangedPayload_Change) bool {
	return e.cache.observe(tenantA, productA, pkA, revision, change)
}

// observed 返回 key 的已观测 revision（没有记录时为 0）。
func (e *cacheEnv) observed(key Key) int64 {
	e.cache.mu.Lock()
	defer e.cache.mu.Unlock()
	obs, _ := e.cache.observed.peek(key)
	return obs.revision
}

func (e *cacheEnv) refreshes(t *testing.T, result string) float64 {
	t.Helper()
	return testutil.ToFloat64(e.cache.refreshes.WithLabelValues(result))
}

func TestCacheHitAndTTL(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t)
	e.res.returns(keyA, cfgAt(3), cfgAt(4))
	assert.Equal(t, int64(3), e.revision(t, keyA))
	assert.Equal(t, int64(3), e.revision(t, keyA))
	assert.Equal(t, 1, e.res.count(keyA), "命中缓存")

	e.clk.Advance(DefaultTTL - time.Nanosecond)
	assert.Equal(t, int64(3), e.revision(t, keyA))
	e.clk.Advance(time.Nanosecond)
	assert.Equal(t, int64(4), e.revision(t, keyA), "TTL 到期后回源")
	assert.Equal(t, 2, e.res.count(keyA))
}

func TestCacheTTLJitter(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		random float64
		ttl    time.Duration
	}{
		{"下限", 0, DefaultTTL * 9 / 10},
		{"中值", 0.5, DefaultTTL},
		{"接近上限", 0.999, DefaultTTL*11/10 - DefaultTTL/5000}, // TTL × (1 + 0.1 × 0.998)
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newCacheEnv(t)
			e.cache.jitter = func() float64 { return tt.random }
			e.res.returns(keyA, cfgAt(1), cfgAt(2))
			e.revision(t, keyA)
			e.clk.Advance(tt.ttl - time.Millisecond)
			assert.Equal(t, int64(1), e.revision(t, keyA), "到期之前命中")
			e.clk.Advance(time.Millisecond)
			assert.Equal(t, int64(2), e.revision(t, keyA), "到期之后回源")
		})
	}
	// 默认随机源的取值落在 TTL × (1 ± 10%) 内
	c, err := NewCache(newFakeResolver(), DefaultOptions())
	require.NoError(t, err)
	for range 100 {
		d := c.ttl()
		assert.GreaterOrEqual(t, d, DefaultTTL*9/10)
		assert.Less(t, d, DefaultTTL*11/10)
	}
}

func TestCacheBroadcastInvalidates(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t)
	e.res.returns(keyA, cfgAt(3), cfgAt(4))
	e.res.returns(idKeyA, cfgAt(3), cfgAt(4))
	assert.Equal(t, int64(3), e.revision(t, keyA))
	assert.Equal(t, int64(3), e.revision(t, idKeyA))

	assert.True(t, e.observe(4, changeUpdated))
	assert.Equal(t, int64(4), e.revision(t, keyA), "两种键都失效")
	assert.Equal(t, int64(4), e.revision(t, idKeyA))
	assert.Equal(t, 2, e.res.count(keyA))

	assert.False(t, e.observe(4, changeUpdated), "重复的广播")
	assert.False(t, e.observe(2, changeUpdated), "乱序的旧广播")
	assert.Equal(t, int64(4), e.revision(t, keyA))
	assert.Equal(t, 2, e.res.count(keyA), "未失效")
}

// TestCacheInFlightNoStaleBackfill：广播先于在途回源完成到达时，在途回源的旧结果不写入缓存，重新回源取得新值。
func TestCacheInFlightNoStaleBackfill(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t)
	e.res.returns(keyA, cfgAt(3), cfgAt(4))
	started, release := e.res.hold()
	done := make(chan int64, 1)
	go func() {
		cfg, err := e.cache.Config(context.Background(), keyA)
		if !assert.NoError(t, err) {
			done <- -1
			return
		}
		done <- cfg.GetRevision()
	}()
	<-started
	assert.True(t, e.observe(4, changeUpdated))
	release()
	assert.Equal(t, int64(4), <-done)
	assert.Equal(t, 2, e.res.count(keyA), "旧结果被拒后重新回源一次")
	assert.Equal(t, int64(4), e.revision(t, keyA))
	assert.Equal(t, 2, e.res.count(keyA), "新值已写入缓存")
	assert.Zero(t, e.regressions(t))
}

func TestCacheBroadcastBeforeFirstLoad(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t)
	assert.True(t, e.observe(5, changeUpdated), "缓存中还没有条目时广播到达")
	e.res.returns(keyA, cfgAt(4), cfgAt(5))
	assert.Equal(t, int64(5), e.revision(t, keyA))
	assert.Equal(t, 2, e.res.count(keyA))
	assert.Zero(t, e.regressions(t))
}

// TestCacheRevisionRegression：两次回源都小于已观测值（权威库回退或伪造广播）时以权威结果为准、计数并恢复可用。
func TestCacheRevisionRegression(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t)
	assert.True(t, e.observe(9, changeUpdated))
	e.res.returns(keyA, cfgAt(4), cfgAt(4), cfgAt(6))
	assert.Equal(t, int64(4), e.revision(t, keyA))
	assert.InDelta(t, 1, e.regressions(t), 0)
	assert.Equal(t, int64(4), e.revision(t, keyA), "以权威结果写入缓存，之后命中")
	assert.Equal(t, 2, e.res.count(keyA))

	// 已观测值已重置为 4：之后正常的广播照常失效
	assert.True(t, e.observe(6, changeUpdated))
	assert.Equal(t, int64(6), e.revision(t, keyA))
	assert.InDelta(t, 1, e.regressions(t), 0)
}

// TestCacheBroadcastDuringRetry：每次回源在途时都到达一条广播（连续写入）。只有重新回源的结果小于「该次回源开始时」的
// 已观测值才是权威回退；结果不小于它、只是又被更大的广播超过时按在途竞态处理：不写入、不调低已观测值、不计数。
func TestCacheBroadcastDuringRetry(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// results 为依次回源的结果，during 为第 i 次回源在途时到达的广播。
		results, during []int64
		want            int64
		calls           int
		regressions     float64
		observed        int64
		cached          bool // 结果是否写入缓存（否则下一次读取重新回源，取得 results 的最后一个）
	}{
		{"重新回源期间到达更大的广播", []int64{3, 4, 5}, []int64{4, 5}, 5, 3, 0, 5, true},
		{"连续写入超过回源次数上限", []int64{3, 4, 5, 6}, []int64{4, 5, 6}, 5, 3, 0, 6, false},
		{"重新回源期间到达伪造的超大 revision", []int64{3, 4, 4}, []int64{4, 9}, 4, 3, 1, 4, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newCacheEnv(t)
			results := make([]any, len(tt.results))
			for i, r := range tt.results {
				results[i] = cfgAt(r)
			}
			e.res.returns(keyA, results...)
			started, release := e.res.hold()
			done := make(chan int64, 1)
			go func() {
				cfg, err := e.cache.Config(context.Background(), keyA)
				if !assert.NoError(t, err) {
					done <- -1
					return
				}
				done <- cfg.GetRevision()
			}()
			for i, rev := range tt.during {
				<-started
				assert.True(t, e.observe(rev, changeUpdated))
				if i < len(tt.during)-1 {
					next, nextRelease := e.res.hold()
					release()
					started, release = next, nextRelease
				} else {
					release()
				}
			}
			assert.Equal(t, tt.want, <-done)
			assert.Equal(t, tt.calls, e.res.count(keyA))
			assert.InDelta(t, tt.regressions, e.regressions(t), 0)
			assert.Equal(t, tt.observed, e.observed(keyA), "已观测值")
			if tt.cached {
				assert.Equal(t, tt.want, e.revision(t, keyA))
				assert.Equal(t, tt.calls, e.res.count(keyA), "命中缓存")
			} else {
				assert.Equal(t, tt.results[len(tt.results)-1], e.revision(t, keyA), "未写入缓存，重新回源")
				assert.Equal(t, tt.calls+1, e.res.count(keyA))
			}
		})
	}
}

func TestCacheNegative(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t)
	e.res.returns(keyA, notFound(), notFound(), cfgAt(1))

	_, err := e.config(t, keyA)
	assert.Equal(t, reasonProductNotFound, errorx.ReasonOf(err))
	_, err = e.config(t, keyA)
	assert.Equal(t, reasonProductNotFound, errorx.ReasonOf(err))
	assert.Equal(t, 1, e.res.count(keyA), "负缓存命中")

	e.clk.Advance(DefaultNegativeTTL)
	_, err = e.config(t, keyA)
	assert.Equal(t, reasonProductNotFound, errorx.ReasonOf(err))
	assert.Equal(t, 2, e.res.count(keyA), "负缓存到期后回源")

	// CHANGE_CREATED 清除负缓存
	assert.True(t, e.observe(1, changeCreated))
	assert.Equal(t, int64(1), e.revision(t, keyA))
	assert.Equal(t, 3, e.res.count(keyA))
}

// TestCacheNegativeRaceWithCreated：创建广播先于 NOT_FOUND 的回源完成到达时不写负缓存；最近变化为删除时照常写负缓存。
func TestCacheNegativeRaceWithCreated(t *testing.T) {
	t.Parallel()
	t.Run("创建广播先到达", func(t *testing.T) {
		t.Parallel()
		e := newCacheEnv(t)
		e.res.returns(keyA, notFound(), cfgAt(1))
		started, release := e.res.hold()
		errc := make(chan error, 1)
		go func() {
			_, err := e.cache.Config(context.Background(), keyA)
			errc <- err
		}()
		<-started
		assert.True(t, e.observe(1, changeCreated))
		release()
		assert.Equal(t, reasonProductNotFound, errorx.ReasonOf(<-errc), "本次结果照常返回")
		assert.Equal(t, int64(1), e.revision(t, keyA), "没有写负缓存，下一次回源取得新建的产品")
	})
	t.Run("最近变化为删除", func(t *testing.T) {
		t.Parallel()
		e := newCacheEnv(t)
		e.res.returns(keyA, cfgAt(3), notFound())
		assert.Equal(t, int64(3), e.revision(t, keyA))
		assert.True(t, e.observe(4, changeDeleted))
		for range 2 {
			_, err := e.config(t, keyA)
			assert.Equal(t, reasonProductNotFound, errorx.ReasonOf(err))
		}
		assert.Equal(t, 2, e.res.count(keyA), "删除后写负缓存")
		assert.False(t, e.observe(4, changeDeleted))
		_, err := e.config(t, keyA)
		assert.Equal(t, reasonProductNotFound, errorx.ReasonOf(err), "删除广播不清除负缓存")
	})
}

// TestCacheNegativeIsolated：负缓存有独立的容量，大量不存在的键只互相淘汰，不挤出已缓存的正常条目。
func TestCacheNegativeIsolated(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t, func(o *Options) { o.MaxEntries, o.MaxNegativeEntries = 2, 2 })
	e.res.returns(keyA, cfgAt(1))
	e.res.returns(idKeyA, cfgAt(1))
	e.revision(t, keyA)
	e.revision(t, idKeyA)
	missing := make([]Key, 5)
	for i := range missing {
		missing[i] = ByProductKey("missing" + strconv.Itoa(1000+i))
		e.res.returns(missing[i], notFound())
		_, err := e.config(t, missing[i])
		assert.Equal(t, reasonProductNotFound, errorx.ReasonOf(err))
	}
	e.revision(t, keyA)
	e.revision(t, idKeyA)
	assert.Equal(t, 1, e.res.count(keyA), "正常条目未被淘汰")
	assert.Equal(t, 1, e.res.count(idKeyA))
	_, err := e.config(t, missing[4])
	assert.Equal(t, reasonProductNotFound, errorx.ReasonOf(err))
	assert.Equal(t, 1, e.res.count(missing[4]), "最近的负缓存仍命中")
	_, err = e.config(t, missing[0])
	assert.Equal(t, reasonProductNotFound, errorx.ReasonOf(err))
	assert.Equal(t, 2, e.res.count(missing[0]), "超出负缓存容量后淘汰最久未访问的")
}

// TestCacheLoadTimeout：回源不随发起者取消，但受 LoadTimeout 约束，不依赖 Resolver 自带超时。
func TestCacheLoadTimeout(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t, func(o *Options) { o.LoadTimeout = time.Nanosecond })
	e.res.returns(keyA, cfgAt(1))
	started, release := e.res.hold()
	defer release()
	_, err := e.config(t, keyA)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Equal(t, keyA, <-started)

	e.res.models = func(ctx context.Context, _ int64) (*productv1.ResolveThingModelResponse, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	_, err = e.cache.ThingModel(context.Background(), tenantA, productA, 1)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestCacheErrorsNotCached(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t)
	e.res.returns(keyA, errDown, cfgAt(2))
	_, err := e.config(t, keyA)
	assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
	assert.Equal(t, int64(2), e.revision(t, keyA))
	assert.Equal(t, 2, e.res.count(keyA))

	_, err = e.config(t, Key{})
	require.Error(t, err, "键非法")
}

func TestCacheSingleflight(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t)
	e.res.returns(keyA, cfgAt(7))
	started, release := e.res.hold()
	const n = 10
	var wg sync.WaitGroup
	results := make(chan int64, n)
	for range n {
		wg.Go(func() {
			cfg, err := e.cache.Config(context.Background(), keyA)
			if assert.NoError(t, err) {
				results <- cfg.GetRevision()
			}
		})
	}
	<-started
	// 等待方只受自己 ctx 的约束：取消后立即返回，不影响在途回源
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := e.cache.Config(ctx, keyA)
	require.ErrorIs(t, err, context.Canceled)
	release()
	wg.Wait()
	close(results)
	for r := range results {
		assert.Equal(t, int64(7), r)
	}
	assert.Equal(t, 1, e.res.count(keyA), "并发回源合并为一次（之后到达的调用命中缓存）")
}

// TestCacheMarkStaleAndRefresh：订阅经服务器确认、重连或 slow consumer 后条目标记待复核，TTL 内照常使用；后台限速刷新且保留已观测版本。
func TestCacheMarkStaleAndRefresh(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t, func(o *Options) { o.RefreshRate = 10 })
	keys := []Key{ByProductKey("k0000000001"), ByProductKey("k0000000002"), ByProductKey("k0000000003")}
	for _, k := range keys {
		e.res.returns(k, cfgAt(1), cfgAt(2))
		e.revision(t, k)
	}
	e.res.returns(keyA, cfgAt(5), cfgAt(4), cfgAt(5))
	assert.Equal(t, int64(5), e.revision(t, keyA))
	assert.True(t, e.observe(5, changeUpdated), "已观测 revision 为 5")

	e.cache.markStale()
	for _, k := range keys {
		assert.Equal(t, int64(1), e.revision(t, k), "待复核的条目在 TTL 内照常使用")
		assert.Equal(t, 1, e.res.count(k))
	}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- e.cache.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		assert.NoError(t, <-done)
	})
	interval := time.Second / 10
	// 待复核队列按标记时的访问顺序（从新到旧）：keyA、k3、k2、k1；每个限速间隔只刷新一个键
	order := []struct {
		key   Key
		calls int
	}{
		{keyA, 3}, // 刷新结果先是 4（旧于已观测的 5）：不写入，重新回源得到 5
		{keys[2], 2}, {keys[1], 2}, {keys[0], 2},
	}
	for _, step := range order {
		require.Eventually(t, func() bool { return e.clk.Waiters() == 1 }, time.Second, time.Millisecond, "等待限速定时器")
		assert.Equal(t, 1, e.res.count(step.key), "定时器到期之前不回源")
		e.clk.Advance(interval)
		require.Eventually(t, func() bool { return e.res.count(step.key) == step.calls }, time.Second, time.Millisecond)
	}
	// 回源开始时定时器已触发，等 Run 记完最后一次刷新结果再检查缓存和指标。
	require.Eventually(t, func() bool {
		return e.refreshes(t, refreshSuccess)+e.refreshes(t, refreshError) == float64(len(order))
	}, time.Second, time.Millisecond)
	assert.Equal(t, int64(5), e.revision(t, keyA), "已观测 revision 仍拦住旧值回填")
	assert.Equal(t, 3, e.res.count(keyA))
	for _, k := range keys {
		assert.Equal(t, int64(2), e.revision(t, k), "刷新后的新值")
	}
	// 全部刷新完：没有待复核的条目时等待唤醒，不再注册定时器
	require.Eventually(t, func() bool { return e.clk.Waiters() == 0 }, time.Second, time.Millisecond)
	assert.Zero(t, e.regressions(t))
	assert.InDelta(t, 4, e.refreshes(t, refreshSuccess), 0)
	assert.Zero(t, e.refreshes(t, refreshError))
}

// TestCacheRefreshResults：后台刷新失败时计数并在 TTL 内沿用旧值；产品已不存在时删除条目、计为成功。
func TestCacheRefreshResults(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t, func(o *Options) { o.RefreshRate = 10 })
	gone := ByProductKey("gone0000001")
	e.res.returns(keyA, cfgAt(1), errDown, cfgAt(2))
	e.res.returns(gone, cfgAt(1), notFound())
	e.revision(t, gone)
	e.revision(t, keyA)
	e.cache.markStale()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- e.cache.Run(ctx) }()
	for _, k := range []Key{keyA, gone} { // 从新到旧
		require.Eventually(t, func() bool { return e.clk.Waiters() == 1 }, time.Second, time.Millisecond)
		e.clk.Advance(time.Second / 10)
		require.Eventually(t, func() bool { return e.res.count(k) == 2 }, time.Second, time.Millisecond)
	}
	require.Eventually(t, func() bool {
		return e.refreshes(t, refreshSuccess)+e.refreshes(t, refreshError) == 2
	}, time.Second, time.Millisecond)
	assert.InDelta(t, 1, e.refreshes(t, refreshError), 0, "product 不可用")
	assert.InDelta(t, 1, e.refreshes(t, refreshSuccess), 0, "产品已不存在")
	cancel()
	require.NoError(t, <-done)

	assert.Equal(t, int64(1), e.revision(t, keyA), "刷新失败时沿用旧值")
	_, err := e.config(t, gone)
	assert.Equal(t, reasonProductNotFound, errorx.ReasonOf(err))
	assert.Equal(t, 2, e.res.count(gone), "已删除的产品写入负缓存")
}

func TestCacheGenerationChangedDuringLoad(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t)
	e.res.returns(keyA, cfgAt(3))
	started, release := e.res.hold()
	done := make(chan error, 1)
	go func() {
		_, err := e.cache.Config(context.Background(), keyA)
		done <- err
	}()
	<-started
	e.cache.markStale() // 回源期间发生重连
	release()
	require.NoError(t, <-done)
	key, ok := e.cache.nextPending()
	require.True(t, ok, "结果写入缓存并标记待复核")
	assert.Equal(t, keyA, key)
	_, ok = e.cache.nextPending()
	assert.False(t, ok)
}

func TestCacheNextPendingSkips(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t)
	gone, negative, expired := ByProductKey("gone0000001"), ByProductKey("negative001"), ByProductKey("expired0001")
	for _, k := range []Key{gone, negative, expired, keyA} {
		e.res.returns(k, cfgAt(1))
	}
	e.revision(t, expired)
	e.clk.Advance(time.Minute)
	for _, k := range []Key{gone, negative, keyA} {
		e.revision(t, k)
	}
	e.cache.markStale()
	// 标记之后：gone 被淘汰，negative 变为负缓存，expired 到期；只有 keyA 仍需刷新
	e.cache.mu.Lock()
	e.cache.configs.remove(gone)
	e.cache.mu.Unlock()
	require.Equal(t, reasonProductNotFound, errorx.ReasonOf(e.cache.failed(negative, notFound())))
	e.clk.Advance(DefaultTTL - time.Minute)
	key, ok := e.cache.nextPending()
	require.True(t, ok)
	assert.Equal(t, keyA, key)
	_, ok = e.cache.nextPending()
	assert.False(t, ok)
}

func TestCacheRunStops(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t)
	assert.Equal(t, "product-cache", e.cache.Name())
	// 空闲时等待唤醒
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- e.cache.Run(ctx) }()
	cancel()
	require.NoError(t, <-done)

	// 等待限速定时器时退出
	e.res.returns(keyA, cfgAt(1))
	e.revision(t, keyA)
	e.cache.markStale()
	ctx, cancel = context.WithCancel(context.Background())
	go func() { done <- e.cache.Run(ctx) }()
	require.Eventually(t, func() bool { return e.clk.Waiters() == 1 }, time.Second, time.Millisecond)
	cancel()
	require.NoError(t, <-done)
	assert.Equal(t, 1, e.res.count(keyA))
}

func modelOf(version int64, content string) *productv1.ResolveThingModelResponse {
	sum := sha256.Sum256([]byte(content))
	return &productv1.ResolveThingModelResponse{Version: version, Content: content, ContentSha256: hex.EncodeToString(sum[:])}
}

func TestCacheThingModel(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t)
	e.res.models = func(_ context.Context, version int64) (*productv1.ResolveThingModelResponse, error) {
		switch version {
		case 1:
			return modelOf(1, `{"schema":"starling.tsl/v1"}`), nil
		case 2:
			return modelOf(3, "{}"), nil // 版本号不符
		case 3:
			m := modelOf(3, "{}")
			m.ContentSha256 = "bad"
			return m, nil
		default:
			return nil, errorx.NotFound("PRODUCT_TSL_VERSION_NOT_FOUND", "版本不存在")
		}
	}
	ctx := context.Background()
	m, err := e.cache.ThingModel(ctx, tenantA, productA, 1)
	require.NoError(t, err)
	assert.Equal(t, `{"schema":"starling.tsl/v1"}`, m.GetContent())
	_, err = e.cache.ThingModel(ctx, tenantA, productA, 1)
	require.NoError(t, err)
	assert.Equal(t, 1, e.res.modelCalls, "按版本缓存")

	for _, v := range []int64{2, 3, 4} {
		_, err = e.cache.ThingModel(ctx, tenantA, productA, v)
		require.Error(t, err, "版本 %d", v)
		assert.Equal(t, v == 2 || v == 3, errors.Is(err, ErrDataCorrupted), "版本或摘要不符属于单产品损坏")
		_, err = e.cache.ThingModel(ctx, tenantA, productA, v)
		require.Error(t, err)
	}
	assert.Equal(t, 7, e.res.modelCalls, "错误不缓存")
	_, err = e.cache.ThingModel(ctx, tenantA, productA, 0)
	require.Error(t, err, "版本号必须大于 0")

	// 回源在途时调用方的 ctx 取消：立即返回，不等待回源
	block := make(chan struct{})
	defer close(block)
	e.res.mu.Lock()
	e.res.models = func(_ context.Context, version int64) (*productv1.ResolveThingModelResponse, error) {
		<-block
		return modelOf(version, "{}"), nil
	}
	e.res.mu.Unlock()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = e.cache.ThingModel(canceled, tenantA, uuid.New(), 1)
	require.ErrorIs(t, err, context.Canceled)
}

func TestCacheThingModelCapacity(t *testing.T) {
	t.Parallel()
	big := strings.Repeat("x", MinThingModelBytes/2) // 两份恰好占满字节上限
	tests := []struct {
		name    string
		mutate  func(o *Options)
		content func(version int64) string
	}{
		{"条目数", func(o *Options) { o.MaxThingModels = 2 }, func(v int64) string { return strconv.FormatInt(v, 10) }},
		{"字节数", func(o *Options) { o.MaxThingModelBytes = MinThingModelBytes }, func(int64) string { return big }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newCacheEnv(t, tt.mutate)
			e.res.models = func(_ context.Context, version int64) (*productv1.ResolveThingModelResponse, error) {
				return modelOf(version, tt.content(version)), nil
			}
			fetch := func(versions ...int64) {
				for _, v := range versions {
					_, err := e.cache.ThingModel(context.Background(), tenantA, productA, v)
					require.NoError(t, err)
				}
			}
			fetch(1, 2, 1, 2)
			assert.Equal(t, 2, e.res.modelCalls, "未超出上限时命中")
			fetch(3, 1)
			assert.Equal(t, 4, e.res.modelCalls, "超出上限后淘汰最久未使用的版本")
		})
	}
}

func TestNewCacheValidation(t *testing.T) {
	t.Parallel()
	_, err := NewCache(nil, DefaultOptions())
	require.Error(t, err)
	tests := []struct {
		name   string
		mutate func(o *Options)
	}{
		{"容量为 0", func(o *Options) { o.MaxEntries = 0 }},
		{"负缓存容量为 0", func(o *Options) { o.MaxNegativeEntries = 0 }},
		{"物模型容量为 0", func(o *Options) { o.MaxThingModels = 0 }},
		{"物模型字节上限过小", func(o *Options) { o.MaxThingModelBytes = MinThingModelBytes - 1 }},
		{"回源超时为 0", func(o *Options) { o.LoadTimeout = 0 }},
		{"TTL 为 0", func(o *Options) { o.TTL = 0 }},
		{"抖动超出范围", func(o *Options) { o.TTLJitter = 0.6 }},
		{"抖动为负", func(o *Options) { o.TTLJitter = -0.1 }},
		{"负缓存为 0", func(o *Options) { o.NegativeTTL = 0 }},
		{"负缓存超过 30 秒", func(o *Options) { o.NegativeTTL = time.Minute }},
		{"负缓存超过 TTL", func(o *Options) { o.TTL, o.NegativeTTL = time.Second, 2*time.Second }},
		{"限速为 0", func(o *Options) { o.RefreshRate = 0 }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			o := DefaultOptions()
			tt.mutate(&o)
			_, err := NewCache(newFakeResolver(), o)
			require.Error(t, err)
		})
	}

	reg := prometheus.NewRegistry()
	o := DefaultOptions()
	o.Registerer = reg
	c, err := NewCache(newFakeResolver(), o)
	require.NoError(t, err)
	assert.NotNil(t, c.clock, "默认使用真实时钟")
	_, err = NewCache(newFakeResolver(), o)
	require.Error(t, err, "重复注册指标")
	n, err := testutil.GatherAndCount(reg, "iot_productclient_revision_regressions_total",
		"iot_productclient_refreshes_total")
	require.NoError(t, err)
	assert.Equal(t, 3, n, "回退计数与两个刷新结果的序列")
}

func TestCacheRequestMetrics(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t)
	e.res.returns(keyA, cfgAt(1))
	e.res.models = func(_ context.Context, v int64) (*productv1.ResolveThingModelResponse, error) {
		return modelOf(v, "model"), nil
	}
	cc := NewCompiledCache(e.cache, func(doc string) (string, int64, error) { return doc, 5, nil }, CompiledOptions{})
	for range 2 {
		e.revision(t, keyA)
		_, err := cc.Get(t.Context(), tenantA, productA, 1)
		require.NoError(t, err)
	}
	_, err := e.cache.ThingModel(t.Context(), tenantA, productA, 1)
	require.NoError(t, err)
	n, err := testutil.GatherAndCount(e.reg, "iot_productclient_cache_requests_total")
	require.NoError(t, err)
	assert.Equal(t, 6, n)
	for _, kind := range []string{"config", "model", "compiled"} {
		for _, result := range []string{"hit", "miss"} {
			assert.InDelta(t, 1, testutil.ToFloat64(e.cache.requests.WithLabelValues(kind, result)), 0, kind+" "+result)
		}
	}
}

func TestCacheRefreshChanges(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t, func(o *Options) { o.RefreshChanges = true; o.RefreshRate = 10 })
	e.res.returns(idKeyA, cfgAt(1), cfgAt(3))
	require.EqualValues(t, 1, e.revision(t, idKeyA))
	require.True(t, e.observe(2, changeUpdated))
	require.True(t, e.observe(3, changeUpdated))
	require.Len(t, e.cache.pending, 1)
	_, ok, err := e.cache.cached(idKeyA)
	require.NoError(t, err)
	require.False(t, ok, "已有更高版本时不能在刷新前读取旧值")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- e.cache.Run(ctx) }()
	require.Eventually(t, func() bool { return e.clk.Waiters() == 1 }, time.Second, time.Millisecond)
	e.clk.Advance(time.Second / 10)
	require.Eventually(t, func() bool {
		cfg, hit, _ := e.cache.cached(idKeyA)
		return hit && cfg.GetRevision() == 3
	}, time.Second, time.Millisecond)
	cancel()
	require.NoError(t, <-done)
	assert.Equal(t, 2, e.res.count(idKeyA))
	assert.Zero(t, e.res.count(keyA), "不能额外按全局 productKey 回源")
}

func TestCacheChangedQueueBound(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t, func(o *Options) { o.RefreshChanges = true; o.MaxEntries = 1 })
	e.res.returns(idKeyA, cfgAt(1), cfgAt(2), cfgAt(3), cfgAt(4))
	for revision := int64(1); revision <= 4; revision++ {
		require.Equal(t, revision, e.revision(t, idKeyA))
		require.True(t, e.observe(revision+1, changeUpdated))
		require.LessOrEqual(t, len(e.cache.pending), 2)
	}
	key, ok := e.cache.nextPending()
	require.True(t, ok)
	assert.Equal(t, idKeyA, key)
}

// TestCacheRefreshChangesDuringRetry 验证规则读取不能拿到已知落后的版本，后续可重新强读最新版本。
func TestCacheRefreshChangesDuringRetry(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t, func(o *Options) { o.RefreshChanges = true })
	e.res.returns(idKeyA, cfgAt(3), cfgAt(4), cfgAt(5), cfgAt(6))
	started, release := e.res.hold()
	done := make(chan error, 1)
	go func() {
		cfg, err := e.cache.Config(t.Context(), idKeyA)
		assert.Nil(t, cfg)
		done <- err
	}()
	for _, rev := range []int64{4, 5, 6} {
		<-started
		assert.True(t, e.observe(rev, changeUpdated))
		if rev < 6 {
			next, nextRelease := e.res.hold()
			release()
			started, release = next, nextRelease
		} else {
			release()
		}
	}
	require.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(<-done))
	assert.EqualValues(t, 6, e.observed(idKeyA))
	assert.EqualValues(t, 6, e.revision(t, idKeyA))
	assert.Equal(t, 4, e.res.count(idKeyA))
}

func TestCacheRefreshChangesRollback(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t, func(o *Options) { o.RefreshChanges = true })
	require.True(t, e.observe(9, changeUpdated))
	e.res.returns(idKeyA, cfgAt(3), cfgAt(4), cfgAt(4), cfgAt(9))
	cfg, err := e.cache.Config(t.Context(), idKeyA)
	require.Nil(t, cfg)
	require.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
	require.EqualValues(t, 9, e.observed(idKeyA))
	require.InDelta(t, 1, e.regressions(t), 0)
	require.EqualValues(t, 9, e.revision(t, idKeyA))
	require.Equal(t, 4, e.res.count(idKeyA))
}
