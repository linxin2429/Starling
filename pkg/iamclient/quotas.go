package iamclient

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"
	"uuid"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/internal/lru"
	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/pkg/quota"
)

// Quotas 是某次 IAM 主库读取的只读快照。只保留本服务执行的配额，避免热路径复制整个套餐。
type Quotas struct {
	Plan     string
	Revision int64
	limits   map[string]int64
}

// Limit 返回构造缓存时指定的某个键的限额。未声明的键返回 0，不能据此放行控制面写入。
func (q Quotas) Limit(key string) int64 { return q.limits[key] }

// QuotaCacheOptions 为每副本缓存配置。TTL、Capacity 的零值采用 P4 默认值。
type QuotaCacheOptions struct {
	// Keys 是本服务使用的配额键，至少一个。回源结果缺少任何一个均不可用。
	Keys []string
	// TTL 是正缓存有效期，默认 5 分钟，实际值带 ±10% 抖动。
	TTL time.Duration
	// Capacity 是 LRU 的条目上限，默认 20000 个租户。
	Capacity int
	// Clock 为空时使用系统时钟。
	Clock clock.Clock
	// Registerer 非空时注册只带结果标签的查询计数。
	Registerer prometheus.Registerer
}

// QuotaCache 缓存每个租户的有效限额。作为 app.Component 启动以处理 Peek 的异步批查，
// 同时将它作为 Handler 交给 NewBroadcast。Get 本身不依赖后台组件启动。
type QuotaCache struct {
	client  *Client
	clk     clock.Clock
	ttl     time.Duration
	keys    []string
	lookups *prometheus.CounterVec

	// mu 保护缓存、在途请求、队列去重和广播版本。所有 IAM 调用均在锁外执行。
	mu         sync.Mutex
	entries    *lru.Cache[uuid.UUID, *quotaEntry]
	active     map[uuid.UUID]*quotaLoad
	queue      chan uuid.UUID
	queued     map[uuid.UUID]bool
	generation uint64
}

var (
	_ Handler       = (*QuotaCache)(nil)
	_ app.Component = (*QuotaCache)(nil)
)

type quotaEntry struct {
	value      Quotas
	err        error
	until      time.Time // 正、负缓存到期或失败后的下次重试时刻
	delay      time.Duration
	generation uint64
	observed   int64 // 主库已确认或广播已通知的最新租户版本
}

type quotaLoad struct {
	tenant     uuid.UUID
	before     quotaEntry
	generation uint64
	observed   int64
	done       chan struct{}
	// 关闭 done 后由所有等待者读取，不再修改。
	result  quotaEntry
	aborted bool
}

// NewQuotaCache 使用现有 IAM 客户端创建限额缓存。一个服务的所有键应共用同一实例。
func NewQuotaCache(client *Client, opts QuotaCacheOptions) (*QuotaCache, error) {
	opts.TTL = cmp.Or(opts.TTL, 5*time.Minute)
	opts.Capacity = cmp.Or(opts.Capacity, 20_000)
	switch {
	case client == nil || len(opts.Keys) == 0:
		return nil, errors.New("iamclient: 限额缓存需要客户端与配额键")
	case opts.TTL < time.Minute || opts.TTL > 10*time.Minute:
		return nil, errors.New("iamclient: 限额缓存有效期须为 1 至 10 分钟")
	case opts.Capacity < 1000 || opts.Capacity > 200_000:
		return nil, errors.New("iamclient: 限额缓存容量须为 1000 至 200000")
	}
	keys := slices.Clone(opts.Keys)
	for _, key := range keys {
		if err := quota.Validate(key, 1); err != nil {
			return nil, fmt.Errorf("iamclient: 限额缓存键 %q: %w", key, err)
		}
	}
	slices.Sort(keys)
	lookups := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: metrics.Namespace, Subsystem: "iamclient", Name: "quota_lookups_total",
		Help: "限额缓存读取与回源次数，按命中、刷新、沿用旧值、未知和确认回退分类。",
	}, []string{"result"})
	for _, label := range []string{"hit", "refresh", "stale", "missing", "regressed"} {
		lookups.WithLabelValues(label)
	}
	if opts.Registerer != nil {
		if err := opts.Registerer.Register(lookups); err != nil {
			return nil, fmt.Errorf("iamclient: 注册限额缓存指标: %w", err)
		}
	}
	clk := cmp.Or(opts.Clock, clock.Real())
	return &QuotaCache{
		client: client, clk: clk, ttl: opts.TTL, keys: slices.Compact(keys), lookups: lookups,
		// LRU 本身不设 TTL。限额过期或广播失效只触发复核，IAM 故障时沿用旧值。
		entries: lru.New[uuid.UUID, *quotaEntry](opts.Capacity, 0, clk),
		active:  make(map[uuid.UUID]*quotaLoad), queued: make(map[uuid.UUID]bool),
		queue: make(chan uuid.UUID, opts.Capacity),
	}, nil
}

// Get 等待同租户在途的刷新。确认租户不存在返回 NOT_FOUND，没有旧值且读取失败返回 UNAVAILABLE。
func (c *QuotaCache) Get(ctx context.Context, tenant uuid.UUID) (Quotas, error) {
	if tenant == uuid.Nil() {
		return Quotas{}, errorx.InvalidField("tenant_id", "租户 ID 不能为空")
	}
	for {
		if err := ctx.Err(); err != nil {
			return Quotas{}, err
		}
		c.mu.Lock()
		entry, load, leader := c.begin(tenant)
		c.mu.Unlock()
		if load == nil {
			c.recordRead(entry, false)
			return entry.value, entry.err
		}
		if leader {
			c.refresh(ctx, []*quotaLoad{load})
		} else {
			select {
			case <-ctx.Done():
				return Quotas{}, ctx.Err()
			case <-load.done:
			}
		}
		// done 和请求截止可能同时就绪。超时者必须返回自己的上下文错误，
		// 仍在等待的调用复用退避结果，发起者显式取消时则重新竞争。
		if !load.aborted && ctx.Err() == nil {
			return load.result.value, load.result.err
		}
	}
}

// Peek 只读本地值。过期或缺失时尝试加入有界批查队列；队列已满时由下一次调用重试。
// 返回 false 表示尚无可用限额，由高频路径按契约放行并计数。
func (c *QuotaCache) Peek(tenant uuid.UUID) (Quotas, bool) {
	if tenant == uuid.Nil() {
		return Quotas{}, false
	}
	c.mu.Lock()
	e, due := c.lookup(tenant)
	if due && c.active[tenant] == nil && !c.queued[tenant] {
		select {
		case c.queue <- tenant:
			c.queued[tenant] = true
		default:
		}
	}
	c.mu.Unlock()
	c.recordRead(e, due)
	return e.value, e.value.Revision > 0
}

func (c *QuotaCache) recordRead(e quotaEntry, due bool) {
	result := "hit"
	switch {
	case e.value.Revision == 0:
		result = "missing"
	case due || e.delay > 0:
		result = "stale"
	}
	c.lookups.WithLabelValues(result).Inc()
}

// lookup 和 begin 在 mu 下调用。在途请求独立于 LRU，即使条目被淘汰也不会重复发起读取。
func (c *QuotaCache) lookup(tenant uuid.UUID) (quotaEntry, bool) {
	if current := c.active[tenant]; current != nil {
		return current.before, true
	}
	e, ok := c.entries.Get(tenant)
	if !ok {
		return quotaEntry{}, true
	}
	return *e, e.generation != c.generation || !c.clk.Now().Before(e.until)
}

func (c *QuotaCache) begin(tenant uuid.UUID) (quotaEntry, *quotaLoad, bool) {
	e, due := c.lookup(tenant)
	if !due {
		return e, nil, false
	}
	if active := c.active[tenant]; active != nil {
		return e, active, false
	}
	load := &quotaLoad{
		tenant: tenant, before: e, done: make(chan struct{}),
		generation: c.generation, observed: e.observed,
	}
	c.active[tenant] = load
	return e, load, true
}
