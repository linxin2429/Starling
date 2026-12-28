package productclient

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/singleflight"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/metrics"
)

// 缓存语义（product 设计第 6.3 节、ADR-0033 约定 2、3）：
//
//   - 已观测 revision：按键记录广播中收到过的最大 revision 与最近的变化类别（有界 LRU），只提升、不降低。缓存条目的 revision
//     小于它即失效；回源结果小于它时不写入并重新回源。内部接口只读主库，回源开始之前已观测到的 revision 必然已提交，
//     因此重新回源的结果仍小于「该次回源开始时」的已观测值，才是权威 revision 回退（主库切换、PITR）或伪造广播，默认以权威
//     结果为准（重置已观测值并计数告警）；结果不小于开始时的值、只是回源期间又到达了更大的广播，属于连续写入下的正常竞态，
//     继续重新回源，达到 maxFetchAttempts 时默认只返回不写缓存。RefreshChanges 模式拒绝已知过时的结果。
//   - 复核代数：NATS 订阅经服务器确认、重连或 slow consumer 时加 1，把全部条目标记为待复核；待复核的条目在 TTL 内照常使用，由 Run 按限速逐个
//     回源刷新。回源开始之后代数发生变化时，结果写入缓存并标记为待复核。已观测 revision 不因此清除。
//   - 负缓存：PRODUCT_NOT_FOUND 缓存 NegativeTTL，放在独立的有界 LRU 中（productKey 来自设备输入，大量不存在的键只会互相淘汰，
//     不挤出正常条目）；该键已观测到的最近变化不是删除时（创建广播先于这次回源完成到达）不写负缓存。
//   - 回源时长：每次回源（含重新回源）由 singleflight 的 goroutine 执行，不随发起者的 ctx 取消，最长存活 LoadTimeout。

// 默认选项（设计第 6.3、12 节）。
const (
	// DefaultMaxEntries 容纳 2 万产品各自按 productKey 与 ID 读取的条目。
	DefaultMaxEntries         = 40000
	DefaultMaxNegativeEntries = 2000
	DefaultMaxThingModels     = 20000
	// DefaultMaxThingModelBytes 为物模型文档缓存的字节上限（按文档长度累计），即每副本这部分缓存的最坏常驻内存。
	DefaultMaxThingModelBytes = 256 << 20
	DefaultTTL                = 5 * time.Minute
	DefaultTTLJitter          = 0.1
	DefaultNegativeTTL        = 30 * time.Second
	DefaultRefreshRate        = 50
	// DefaultLoadTimeout 覆盖一次配置回源的全部尝试（每次受 Client 的 1s 超时约束）与物模型回源（2s）。
	DefaultLoadTimeout = maxFetchAttempts * resolveTimeout
	// MaxNegativeTTL 是负缓存时间的上限（设计第 9.2 节）。
	MaxNegativeTTL = 30 * time.Second
	// MinThingModelBytes 是 MaxThingModelBytes 的下限：至少能容纳一份最大的规范文档（512 KiB，设计第 5.3 节）。
	MinThingModelBytes = 512 << 10
)

// maxFetchAttempts 是一次配置回源的最多尝试次数（首次加重新回源）。
const maxFetchAttempts = 3

// 后台刷新的结果（iot_productclient_refreshes_total 的 result 标签）。
const (
	refreshSuccess = "success"
	refreshError   = "error"
)

// reasonProductNotFound 是产品不存在的错误原因。
var reasonProductNotFound = productv1.ProductErrorReason_PRODUCT_ERROR_REASON_PRODUCT_NOT_FOUND.Reason()

// Resolver 是缓存的回源端（*Client 实现）。实现应按 ctx 的截止时间返回；Cache 对每次回源设置 LoadTimeout。
type Resolver interface {
	ResolveProductConfig(ctx context.Context, key Key) (*productv1.ProductConfig, error)
	ResolveThingModel(ctx context.Context, tenantID, productID uuid.UUID, version int64,
	) (*productv1.ResolveThingModelResponse, error)
}

var _ Resolver = (*Client)(nil)

// Options 是缓存的选项。
type Options struct {
	// MaxEntries 为产品配置的条目上限（两种键合计）；已观测 revision 的容量为它的 2 倍。
	MaxEntries int
	// MaxNegativeEntries 为负缓存（产品不存在）的条目上限，与 MaxEntries 分别计算。
	MaxNegativeEntries int
	// MaxThingModels 为物模型文档的条目上限。有效版本不可变，按条目数与字节上限淘汰。
	MaxThingModels int
	// MaxThingModelBytes 为物模型文档按内容长度累计的字节上限，不小于 MinThingModelBytes。
	MaxThingModelBytes int
	// TTL 为产品配置的存活时间（广播丢失时的兜底），实际取值在 TTL × (1 ± TTLJitter) 内均匀分布。
	TTL time.Duration
	// TTLJitter 为 TTL 的抖动比例，取值 [0, 0.5]。
	TTLJitter float64
	// NegativeTTL 为「产品不存在」的缓存时间，取值 (0, 30s]。
	NegativeTTL time.Duration
	// RefreshRate 为待复核条目每秒的后台回源次数上限（每副本）。
	RefreshRate int
	// RefreshChanges 让已加载且被广播失效的产品按原键排入限速回源。失效条目和落后于广播的在途结果不再供读取。
	RefreshChanges bool
	// LoadTimeout 为一次回源（配置回源含全部重新回源）的最长时间，也是回源 goroutine 的最长存活时间。
	LoadTimeout time.Duration
	// Clock 为时钟；为 nil 时使用真实时钟。
	Clock clock.Clock
	// Registerer 非 nil 时注册版本回退、后台刷新、失败复核与缓存命中指标。
	Registerer prometheus.Registerer
}

// DefaultOptions 返回默认选项。
func DefaultOptions() Options {
	return Options{
		MaxEntries: DefaultMaxEntries, MaxNegativeEntries: DefaultMaxNegativeEntries,
		MaxThingModels: DefaultMaxThingModels, MaxThingModelBytes: DefaultMaxThingModelBytes,
		TTL: DefaultTTL, TTLJitter: DefaultTTLJitter, NegativeTTL: DefaultNegativeTTL,
		RefreshRate: DefaultRefreshRate, LoadTimeout: DefaultLoadTimeout,
	}
}

func (o Options) validate() error {
	var errs []error
	if o.MaxEntries <= 0 || o.MaxNegativeEntries <= 0 || o.MaxThingModels <= 0 {
		errs = append(errs, errors.New("productclient: 缓存容量必须大于 0"))
	}
	if o.MaxThingModelBytes < MinThingModelBytes {
		errs = append(errs, fmt.Errorf("productclient: 物模型缓存字节上限不能小于 %d", MinThingModelBytes))
	}
	if o.LoadTimeout <= 0 {
		errs = append(errs, errors.New("productclient: 回源超时必须大于 0"))
	}
	if o.TTL <= 0 {
		errs = append(errs, errors.New("productclient: ttl 必须大于 0"))
	}
	if o.TTLJitter < 0 || o.TTLJitter > 0.5 {
		errs = append(errs, errors.New("productclient: ttl 抖动比例取值 0～0.5"))
	}
	if o.NegativeTTL <= 0 || o.NegativeTTL > MaxNegativeTTL || o.NegativeTTL > o.TTL {
		errs = append(errs, fmt.Errorf("productclient: 负缓存时间取值 (0, %s] 且不超过 ttl", MaxNegativeTTL))
	}
	if o.RefreshRate <= 0 {
		errs = append(errs, errors.New("productclient: 复核限速必须大于 0"))
	}
	return errors.Join(errs...)
}

// configEntry 是产品配置的缓存条目。
type configEntry struct {
	cfg       *productv1.ProductConfig
	expiresAt time.Time
	// stale 表示待复核：TTL 内照常使用，由 Run 限速刷新。
	stale bool
	// invalid 表示已收到更高版本的失效广播，保留键供后台刷新，但旧配置不可读。
	invalid bool
}

// negativeEntry 是负缓存条目，err 为回源得到的 PRODUCT_NOT_FOUND。
type negativeEntry struct {
	err       error
	expiresAt time.Time
}

// observation 是广播中已观测到的最大 revision 与该次变化的类别。
type observation struct {
	revision int64
	change   productv1.ProductChangedPayload_Change
}

// modelKey 是物模型文档的缓存键。
type modelKey struct {
	tenantID, productID uuid.UUID
	version             int64
}

// Cache 是 product 内部接口的进程内缓存，可并发使用；同时是 app.Component（Run 限速刷新待复核的条目）。
// 返回的 proto 消息由缓存共享，调用方只读、不得修改。
type Cache struct {
	resolver    Resolver
	opts        Options
	clock       clock.Clock
	jitter      func() float64 // [0, 1) 的随机数（测试可替换）
	regressions prometheus.Counter
	refreshes   *prometheus.CounterVec
	rechecks    *prometheus.CounterVec
	requests    *prometheus.CounterVec

	mu         sync.Mutex
	configs    *lru[Key, *configEntry]
	negatives  *lru[Key, negativeEntry]
	observed   *lru[Key, observation]
	recheckAt  *lru[Key, time.Time] // 失败触发的下次可复核时间，不受配置失效影响。
	models     *lru[modelKey, *productv1.ResolveThingModelResponse]
	generation uint64
	// pending 为待复核的键（MarkStale 时的快照与之后写入的待复核条目），由 Run 逐个刷新。
	pending []Key
	wake    chan struct{}

	configFlight  singleflight.Group
	recheckFlight singleflight.Group
	modelFlight   singleflight.Group
}

var _ app.Component = (*Cache)(nil)

// NewCache 创建缓存；resolver 通常为 *Client。
func NewCache(resolver Resolver, opts Options) (*Cache, error) {
	if resolver == nil {
		return nil, errors.New("productclient: 缓存需要回源端")
	}
	if err := opts.validate(); err != nil {
		return nil, err
	}
	clk := opts.Clock
	if clk == nil {
		clk = clock.Real()
	}
	c := &Cache{
		resolver: resolver, opts: opts, clock: clk, jitter: rand.Float64,
		regressions: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: "productclient", Name: "revision_regressions_total",
			Help: "重新回源的结果仍小于回源开始时的已观测 revision、以权威结果为准的次数（主库切换、PITR 或伪造的广播）。",
		}),
		refreshes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: "productclient", Name: "refreshes_total",
			Help: "待复核条目的后台刷新次数，result 为 success（含产品已不存在）/ error（条目在 TTL 内沿用旧值）。",
		}, []string{"result"}),
		rechecks: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: "productclient", Name: "rechecks_total",
			Help: "按失败触发的实际复核次数，result 为 changed（配置或物模型版本增加）/ unchanged / error。",
		}, []string{"result"}),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: "productclient", Name: "cache_requests_total",
			Help: "配置、物模型文档与编译结果的首次缓存查找次数，含负缓存，不计后台刷新和合并后的二次查找。",
		}, []string{"cache", "result"}),
		recheckAt: newLRU[Key, time.Time](2 * opts.MaxEntries),
		configs:   newLRU[Key, *configEntry](opts.MaxEntries),
		negatives: newLRU[Key, negativeEntry](opts.MaxNegativeEntries),
		observed:  newLRU[Key, observation](2 * opts.MaxEntries),
		models: newCostLRU[modelKey](opts.MaxThingModels, opts.MaxThingModelBytes,
			func(m *productv1.ResolveThingModelResponse) int { return len(m.GetContent()) }),
		wake: make(chan struct{}, 1),
	}
	for _, r := range []string{refreshSuccess, refreshError} {
		c.refreshes.WithLabelValues(r)
	}
	for _, r := range []string{recheckChanged, recheckUnchanged, refreshError} {
		c.rechecks.WithLabelValues(r)
	}
	for _, kind := range []string{"config", "model", "compiled"} {
		c.requests.WithLabelValues(kind, "hit")
		c.requests.WithLabelValues(kind, "miss")
	}
	if opts.Registerer != nil {
		for _, m := range []prometheus.Collector{c.regressions, c.refreshes, c.rechecks, c.requests} {
			if err := opts.Registerer.Register(m); err != nil {
				return nil, fmt.Errorf("productclient: 注册指标: %w", err)
			}
		}
	}
	return c, nil
}

// Config 返回产品的运行时配置：命中未过期且不旧于已观测 revision 的条目时直接返回，否则回源（同一键的并发回源合并）。
// 产品不存在返回 PRODUCT_NOT_FOUND（可能来自负缓存）。
func (c *Cache) Config(ctx context.Context, key Key) (*productv1.ProductConfig, error) {
	if err := key.validate(); err != nil {
		return nil, err
	}
	if cfg, hit, err := c.cached(key); hit {
		c.requests.WithLabelValues("config", "hit").Inc()
		return cfg, err
	}
	c.requests.WithLabelValues("config", "miss").Inc()
	return c.load(ctx, key, false)
}

// cached 返回可用的缓存结果（负缓存时 err 为 PRODUCT_NOT_FOUND）；hit 为 false 表示需要回源。
func (c *Cache) cached(key Key) (cfg *productv1.ProductConfig, hit bool, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.clock.Now()
	if e, ok := c.configs.get(key); ok {
		if !now.Before(e.expiresAt) {
			c.configs.remove(key)
			return nil, false, nil
		}
		if e.invalid {
			return nil, false, nil
		}
		if obs, ok := c.observed.peek(key); ok && e.cfg.GetRevision() < obs.revision {
			c.configs.remove(key)
			return nil, false, nil
		}
		return e.cfg, true, nil
	}
	if n, ok := c.negatives.get(key); ok {
		if now.Before(n.expiresAt) {
			return nil, true, n.err
		}
		c.negatives.remove(key)
	}
	return nil, false, nil
}

// load 回源并写入缓存。回源不随发起者的 ctx 取消、受 LoadTimeout 约束，每个等待方只受自己 ctx 的约束。
// 未命中时先复查缓存；后台刷新或按失败复核时才绕过缓存。
func (c *Cache) load(ctx context.Context, key Key, refresh bool) (*productv1.ProductConfig, error) {
	ch := c.configFlight.DoChan(key.String(), func() (any, error) {
		if !refresh {
			if cfg, hit, err := c.cached(key); hit {
				return cfg, err
			}
		}
		lctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.opts.LoadTimeout)
		defer cancel()
		return c.fetch(lctx, key)
	})
	return waitConfig(ctx, ch)
}

func waitConfig(ctx context.Context, ch <-chan singleflight.Result) (*productv1.ProductConfig, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case r := <-ch:
		if r.Err != nil {
			return nil, r.Err
		}
		cfg, _ := r.Val.(*productv1.ProductConfig)
		return cfg, nil
	}
}

// fetch 回源并写入缓存：结果旧于已观测 revision 时重新回源，判定规则见文件开头的缓存语义；
// 连续写入超过上限时，规则侧不允许用已知过期的配置推进状态。其他调用者沿用原有语义。
func (c *Cache) fetch(ctx context.Context, key Key) (*productv1.ProductConfig, error) {
	for attempt := 1; ; attempt++ {
		gen, start := c.snapshot(key)
		cfg, err := c.resolver.ResolveProductConfig(ctx, key)
		if err != nil {
			return nil, c.failed(key, classify(err))
		}
		if c.store(key, cfg, gen, start, attempt > 1) {
			return cfg, nil
		}
		if attempt == maxFetchAttempts {
			if c.opts.RefreshChanges {
				if cfg.GetRevision() < start {
					c.regressions.Inc()
				}
				return nil, errorx.Unavailable(errorx.ReasonUnavailable, "产品配置正在变更，请稍后重试")
			}
			return cfg, nil
		}
	}
}

// snapshot 返回当前的复核代数与 key 的已观测 revision（没有记录时为 0），在每次回源开始前记下。
func (c *Cache) snapshot(key Key) (generation uint64, observed int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	obs, _ := c.observed.peek(key)
	return c.generation, obs.revision
}

// store 写入回源结果，返回 false 表示结果旧于当前已观测 revision、未写入（由调用方重新回源）。gen 与 start 为回源开始时的
// 复核代数与已观测 revision。RefreshChanges 始终保留高水位。默认模式重试后仍低于 start 则权威版本回退，
// 把已观测值重置为结果的 revision、计数并写入；结果不小于 start 时只是回源期间到达了更大的广播，按在途竞态不写入。
func (c *Cache) store(key Key, cfg *productv1.ProductConfig, gen uint64, start int64, retry bool) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	rev := cfg.GetRevision()
	if obs, ok := c.observed.peek(key); ok && rev < obs.revision {
		if c.opts.RefreshChanges || !retry || rev >= start {
			return false
		}
		c.observed.put(key, observation{revision: rev})
		c.regressions.Inc()
	}
	c.negatives.remove(key)
	e := &configEntry{cfg: cfg, expiresAt: c.clock.Now().Add(c.ttl()), stale: gen != c.generation}
	c.configs.put(key, e)
	if e.stale {
		c.enqueueLocked(key)
	}
	return true
}

// ttl 返回带抖动的 TTL。
func (c *Cache) ttl() time.Duration {
	f := 1 + c.opts.TTLJitter*(2*c.jitter()-1)
	return time.Duration(float64(c.opts.TTL) * f)
}

// failed 处理回源错误：产品不存在时删除该键已缓存的配置，并按已观测的变化类别决定是否写负缓存；其他错误不缓存。
func (c *Cache) failed(key Key, err error) error {
	if errorx.ReasonOf(err) != reasonProductNotFound {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.configs.remove(key)
	if obs, ok := c.observed.peek(key); ok && obs.change != productv1.ProductChangedPayload_CHANGE_DELETED {
		// 创建（或其他变化）的广播先于这次回源完成到达：产品很可能刚创建，不写负缓存
		return err
	}
	c.negatives.put(key, negativeEntry{err: err, expiresAt: c.clock.Now().Add(c.opts.NegativeTTL)})
	return err
}

// observe 记录一次 product.changed 广播：把两种键的已观测 revision 提升到 revision，删除旧于它的条目；
// 变化不是删除时清除负缓存。两种键都没有提升时返回 false（重复或乱序的广播）。
func (c *Cache) observe(tenantID, productID uuid.UUID, productKey string, revision int64,
	change productv1.ProductChangedPayload_Change,
) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	raised := false
	for _, k := range []Key{ByProductKey(productKey), ByID(tenantID, productID)} {
		if obs, ok := c.observed.peek(k); ok && revision <= obs.revision {
			continue
		}
		c.observed.put(k, observation{revision: revision, change: change})
		raised = true
		if change != productv1.ProductChangedPayload_CHANGE_DELETED {
			c.negatives.remove(k)
		}
		if e, ok := c.configs.peek(k); ok && e.cfg.GetRevision() < revision {
			c.invalidateLocked(k, e)
		}
	}
	return raised
}

// invalidateLocked 不允许后台排队、刷新失败或 observed 淘汰使已失效的旧值重新可见。
func (c *Cache) invalidateLocked(k Key, e *configEntry) {
	if !c.opts.RefreshChanges {
		c.configs.remove(k)
		return
	}
	if !e.invalid {
		e.stale, e.invalid = true, true
		c.enqueueLocked(k)
	}
}

// markStale 在可能丢失广播时（NATS 重连、slow consumer、订阅建立）递增复核代数并把全部条目标记为待复核，
// 不清除条目与已观测 revision（避免全部副本同时回源）。
func (c *Cache) markStale() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.generation++
	c.pending = c.pending[:0]
	c.configs.each(func(k Key, e *configEntry) {
		e.stale = true
		c.pending = append(c.pending, k)
	})
	c.signalLocked()
}

// enqueueLocked 把 key 加入待复核队列并唤醒 Run；调用方持有 mu。
func (c *Cache) enqueueLocked(key Key) {
	if len(c.pending) >= 2*c.opts.MaxEntries {
		// 热产品反复失效并在队列消费前同步加载时，压缩过期项和重复项。
		c.pending = c.pending[:0]
		c.configs.each(func(k Key, e *configEntry) {
			if e.stale {
				c.pending = append(c.pending, k)
			}
		})
	} else {
		c.pending = append(c.pending, key)
	}
	c.signalLocked()
}

func (c *Cache) signalLocked() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// nextPending 取出下一个仍需刷新的键：条目存在、待复核且未过期。
func (c *Cache) nextPending() (Key, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.clock.Now()
	for len(c.pending) > 0 {
		k := c.pending[0]
		c.pending = c.pending[1:]
		if e, ok := c.configs.peek(k); ok && e.stale && now.Before(e.expiresAt) {
			return k, true
		}
	}
	return Key{}, false
}

// Name 实现 app.Component。
func (c *Cache) Name() string { return "product-cache" }

// Run 实现 app.Component：按 RefreshRate 限速逐个回源刷新待复核的条目，没有待复核的条目时等待唤醒（不轮询）。
// 每次刷新的结果计入 iot_productclient_refreshes_total{result}；失败时条目保持待复核并在 TTL 内继续使用，到期后由调用方的
// 同步回源返回错误。Run 退出后，在途的回源 goroutine 最长再存活 LoadTimeout。
func (c *Cache) Run(ctx context.Context) error {
	interval := time.Second / time.Duration(c.opts.RefreshRate)
	for {
		key, ok := c.nextPending()
		if !ok {
			select {
			case <-ctx.Done():
				return nil
			case <-c.wake:
			}
			continue
		}
		t := c.clock.NewTimer(interval)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil
		case <-t.C():
		}
		// 退出时被打断的刷新不计数，由下一轮循环返回
		if _, err := c.load(ctx, key, true); ctx.Err() == nil {
			c.refreshes.WithLabelValues(refreshResult(err)).Inc()
		}
	}
}

// refreshResult 返回后台刷新的结果标签：产品已不存在（条目已删除）也是一次成功的复核。
func refreshResult(err error) string {
	if err == nil || errorx.ReasonOf(err) == reasonProductNotFound {
		return refreshSuccess
	}
	return refreshError
}

// ThingModel 返回已发布物模型版本 version（> 0）的规范文档，按（租户, 产品, 版本）缓存。
// 回源时核对版本号与摘要。有效文档按容量淘汰，CompiledCache 发现编译失败时移除损坏的文档。
func (c *Cache) ThingModel(ctx context.Context, tenantID, productID uuid.UUID, version int64,
) (*productv1.ResolveThingModelResponse, error) {
	if err := ByID(tenantID, productID).validate(); err != nil {
		return nil, err
	}
	if version <= 0 {
		return nil, errors.New("productclient: 物模型版本号必须大于 0（取 ProductConfig.thing_model_version）")
	}
	k := modelKey{tenantID: tenantID, productID: productID, version: version}
	if m, ok := c.cachedModel(k); ok {
		c.requests.WithLabelValues("model", "hit").Inc()
		return m, nil
	}
	c.requests.WithLabelValues("model", "miss").Inc()
	ch := c.modelFlight.DoChan(k.String(), func() (any, error) {
		if m, ok := c.cachedModel(k); ok { // 上一轮回源刚写入
			return m, nil
		}
		lctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.opts.LoadTimeout)
		defer cancel()
		return c.fetchThingModel(lctx, k)
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case r := <-ch:
		if r.Err != nil {
			return nil, r.Err
		}
		m, _ := r.Val.(*productv1.ResolveThingModelResponse)
		return m, nil
	}
}

func (k modelKey) String() string {
	return k.tenantID.String() + "/" + k.productID.String() + "/" + strconv.FormatInt(k.version, 10)
}

func (c *Cache) cachedModel(k modelKey) (*productv1.ResolveThingModelResponse, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.models.get(k)
}

func (c *Cache) discardCorruptModel(k modelKey, failed *productv1.ResolveThingModelResponse) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// 编译在锁外进行，期间同一版本可能已被淘汰并重新加载。仅移除这次编译实际读到的文档。
	if current, ok := c.models.peek(k); ok && current == failed {
		c.models.remove(k)
	}
}

func (c *Cache) fetchThingModel(ctx context.Context, k modelKey) (*productv1.ResolveThingModelResponse, error) {
	m, err := c.resolver.ResolveThingModel(ctx, k.tenantID, k.productID, k.version)
	if err != nil {
		return nil, classify(err)
	}
	if m.GetVersion() != k.version {
		return nil, fmt.Errorf("%w: 物模型版本为 %d，请求的是 %d", ErrDataCorrupted, m.GetVersion(), k.version)
	}
	sum := sha256.Sum256([]byte(m.GetContent()))
	if hex.EncodeToString(sum[:]) != m.GetContentSha256() {
		return nil, fmt.Errorf("%w: 产品 %s 物模型版本 %d 的内容与摘要不一致", ErrDataCorrupted, k.productID, k.version)
	}
	c.mu.Lock()
	c.models.put(k, m)
	c.mu.Unlock()
	return m, nil
}
