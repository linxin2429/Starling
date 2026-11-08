package cache

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/maypok86/otter/v2"
	"github.com/maypok86/otter/v2/stats"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/metrics"
)

// LocalOptions 是进程内缓存的配置。
type LocalOptions struct {
	// Name 为缓存名称（低基数），用作指标标签 cache，必填。
	Name string
	// MaxSize 为最大条目数（超出后按 W-TinyLFU 淘汰），必须大于 0。
	MaxSize int
	// TTL 为写入后的存活时间，必须大于 0。
	TTL time.Duration
	// NegativeTTL 为「不存在」结果的缓存时间：大于 0 时 GetOrLoad 把 IsNotFound 判定的错误缓存这么久，
	// 避免对不存在的 key 反复回源（缓存穿透）；0 表示不做负缓存。不得超过 TTL。
	NegativeTTL time.Duration
	// IsNotFound 判定加载错误是否表示「不存在」，默认 errorx.IsCode(err, errorx.CodeNotFound)。
	IsNotFound func(err error) bool
	// Clock 为时钟（测试用）；指定后不再运行后台定期清理，过期条目在访问时剔除。
	Clock clock.Clock
	// Registerer 非 nil 时注册 iot_cache_local_* 指标。
	Registerer prometheus.Registerer
}

// entry 是缓存条目：err 非 nil 表示负缓存（不存在）。
type entry[V any] struct {
	val V
	err error
}

// Local 是泛型进程内缓存，并发安全。适合缓存读多写少、可容忍短暂不一致的数据（物模型、产品配置等）；
// 跨实例的一致性由 TTL 或事件驱动的 Invalidate 保证。
type Local[K comparable, V any] struct {
	c          *otter.Cache[K, entry[V]]
	stats      *stats.Counter
	isNotFound func(error) bool
	negTTL     time.Duration
}

// NewLocal 创建进程内缓存。不再使用时调用 Close 停止后台清理协程。
func NewLocal[K comparable, V any](o LocalOptions) (*Local[K, V], error) {
	if err := o.validate(); err != nil {
		return nil, err
	}
	isNotFound := o.IsNotFound
	if isNotFound == nil {
		isNotFound = func(err error) bool { return errorx.IsCode(err, errorx.CodeNotFound) }
	}
	counter := stats.NewCounter()
	ttl, negTTL := o.TTL, o.NegativeTTL
	opts := &otter.Options[K, entry[V]]{
		MaximumSize:   o.MaxSize,
		StatsRecorder: counter,
		ExpiryCalculator: otter.ExpiryWritingFunc(func(e otter.Entry[K, entry[V]]) time.Duration {
			if e.Value.err != nil {
				return negTTL
			}
			return ttl
		}),
	}
	if o.Clock != nil {
		opts.Clock = otterClock{c: o.Clock}
	}
	c, err := otter.New(opts)
	if err != nil {
		return nil, fmt.Errorf("cache: 创建本地缓存 %s: %w", o.Name, err)
	}
	l := &Local[K, V]{c: c, stats: counter, isNotFound: isNotFound, negTTL: negTTL}
	if o.Registerer != nil {
		col := newLocalCollector(o.Name, counter.Snapshot, c.EstimatedSize)
		if err := o.Registerer.Register(col); err != nil {
			c.StopAllGoroutines()
			return nil, fmt.Errorf("cache: 注册本地缓存 %s 的指标: %w", o.Name, err)
		}
	}
	return l, nil
}

func (o LocalOptions) validate() error {
	var errs []error
	if o.Name == "" {
		errs = append(errs, errors.New("cache: 本地缓存 name 不能为空"))
	}
	if o.MaxSize <= 0 {
		errs = append(errs, errors.New("cache: 本地缓存 max_size 必须大于 0"))
	}
	if o.TTL <= 0 {
		errs = append(errs, errors.New("cache: 本地缓存 ttl 必须大于 0"))
	}
	if o.NegativeTTL < 0 || o.NegativeTTL > o.TTL {
		errs = append(errs, errors.New("cache: 本地缓存 negative_ttl 取值 0～ttl"))
	}
	return errors.Join(errs...)
}

// Get 返回缓存中的值；不存在、已过期或为负缓存时返回 false。
func (l *Local[K, V]) Get(key K) (V, bool) {
	e, ok := l.c.GetIfPresent(key)
	if !ok || e.err != nil {
		var zero V
		return zero, false
	}
	return e.val, true
}

// Set 写入值（覆盖已有的值或负缓存）。
func (l *Local[K, V]) Set(key K, value V) {
	l.c.Set(key, entry[V]{val: value})
}

// Invalidate 删除 key（数据变更事件到达时调用）。
func (l *Local[K, V]) Invalidate(key K) {
	l.c.Invalidate(key)
}

// InvalidateAll 清空缓存。
func (l *Local[K, V]) InvalidateAll() {
	l.c.InvalidateAll()
}

// Len 返回估算的条目数。
func (l *Local[K, V]) Len() int {
	return l.c.EstimatedSize()
}

// GetOrLoad 返回 key 对应的值；未命中时调用 load 回源并写入缓存。
// 同一 key 的并发未命中只会调用一次 load，其余调用等待其结果（singleflight）。
// load 返回「不存在」错误且开启负缓存时，该错误被缓存 NegativeTTL，期间直接返回该错误；
// 其他错误不缓存，原样返回。
//
// ctx 语义（由 otter v2 的去重加载保证，见 TestLocalGetOrLoadOwnerCanceled）：
//   - load 收到的是发起回源的第一个调用方的 ctx（保留其追踪、租户等值），回源的取消与超时也跟随它；
//   - 等待者只受自己 ctx 的约束：自己的 ctx 结束时立即返回 ctx 错误，不影响正在进行的回源；
//   - 发起者的 ctx 结束导致回源失败时，该错误只返回给发起者；ctx 仍有效的等待者会重新发起回源，
//     不会被别人的取消或超时连累。因此 load 应尊重 ctx，并返回包装了 ctx 错误或自身错误的结果。
func (l *Local[K, V]) GetOrLoad(
	ctx context.Context, key K, load func(ctx context.Context, key K) (V, error),
) (V, error) {
	var zero V
	e, err := l.c.Get(ctx, key, otter.LoaderFunc[K, entry[V]](func(ctx context.Context, k K) (entry[V], error) {
		v, err := load(ctx, k)
		if err != nil {
			if l.negTTL > 0 && l.isNotFound(err) {
				return entry[V]{err: err}, nil
			}
			return entry[V]{}, err
		}
		return entry[V]{val: v}, nil
	}))
	if err != nil {
		return zero, err
	}
	if e.err != nil {
		return zero, e.err
	}
	return e.val, nil
}

// Close 停止后台清理协程；之后缓存仍可读写，但不再主动清理过期条目。
func (l *Local[K, V]) Close() {
	l.c.StopAllGoroutines()
}

// otterClock 把 pkg/clock 适配为 otter 的时钟；不提供周期 tick，过期条目在访问时剔除。
type otterClock struct{ c clock.Clock }

// NowNano 返回自 Unix 纪元以来的纳秒数。
func (o otterClock) NowNano() int64 { return o.c.Now().UnixNano() }

// Tick 返回 nil：注入时钟时不运行后台定期清理。
func (otterClock) Tick(time.Duration) <-chan time.Time { return nil }

// localCollector 导出进程内缓存的命中率等指标 iot_cache_local_*。
type localCollector struct {
	snapshot func() stats.Stats
	size     func() int

	hits, misses, evictions, loadOK, loadFail, loadSeconds, entries, hitRatio *prometheus.Desc
}

func newLocalCollector(name string, snapshot func() stats.Stats, size func() int) *localCollector {
	labels := prometheus.Labels{"cache": name}
	desc := func(n, help string) *prometheus.Desc {
		return prometheus.NewDesc(prometheus.BuildFQName(metrics.Namespace, "cache", "local_"+n), help, nil, labels)
	}
	return &localCollector{
		snapshot:    snapshot,
		size:        size,
		hits:        desc("hits_total", "本地缓存命中次数（含负缓存命中）。"),
		misses:      desc("misses_total", "本地缓存未命中次数。"),
		evictions:   desc("evictions_total", "因容量或过期被淘汰的条目数。"),
		loadOK:      desc("load_successes_total", "GetOrLoad 回源成功次数（含负缓存写入）。"),
		loadFail:    desc("load_failures_total", "GetOrLoad 回源失败次数。"),
		loadSeconds: desc("load_duration_seconds_total", "GetOrLoad 回源累计耗时。"),
		entries:     desc("entries", "当前估算条目数。"),
		hitRatio:    desc("hit_ratio", "进程启动以来的命中率（hits / (hits + misses)），无请求时为 1。"),
	}
}

// Describe 实现 prometheus.Collector。
func (c *localCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{
		c.hits, c.misses, c.evictions, c.loadOK, c.loadFail, c.loadSeconds, c.entries, c.hitRatio,
	} {
		ch <- d
	}
}

// Collect 实现 prometheus.Collector。
func (c *localCollector) Collect(ch chan<- prometheus.Metric) {
	s := c.snapshot()
	counter := func(d *prometheus.Desc, v float64) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.CounterValue, v)
	}
	counter(c.hits, float64(s.Hits))
	counter(c.misses, float64(s.Misses))
	counter(c.evictions, float64(s.Evictions))
	counter(c.loadOK, float64(s.LoadSuccesses))
	counter(c.loadFail, float64(s.LoadFailures))
	counter(c.loadSeconds, s.TotalLoadTime.Seconds())
	ch <- prometheus.MustNewConstMetric(c.entries, prometheus.GaugeValue, float64(c.size()))
	ch <- prometheus.MustNewConstMetric(c.hitRatio, prometheus.GaugeValue, s.HitRatio())
}
