package data

import (
	"container/list"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// access_key_cache_invalidations 的 scope（设计第 14 节）。
const (
	scopeKeys   = "keys"
	scopeTenant = "tenant"
	scopeAll    = "all"
)

// CacheMetrics 记录 AK 缓存的命中、条目数与失效（Metrics 实现）。
type CacheMetrics interface {
	AccessKeyCacheRequest(hit bool)
	SetAccessKeyCacheEntries(n int)
	AccessKeyCacheInvalidation(scope string)
}

// AccessKeyCache 是 AK 进程内缓存（设计第 7.2 节）：LRU（max_entries）、每条目有效期（由 biz 取 min(ttl, expire_time)）、
// 「租户 → AK 集合」索引与全局失效代数。实现 biz.AccessKeyCache 与 iamclient.AccessKeyCache（dom.iam.app.changed 广播
// 失效，重连与 slow consumer 时清空）。SK 只在进程内，不写入任何外部存储。可并发使用。
type AccessKeyCache struct {
	max     int
	clock   clock.Clock
	metrics CacheMetrics

	mu       sync.Mutex
	lru      *list.List                        // 由 mu 保护：最近使用的在前，元素值为 *cacheEntry
	items    map[string]*list.Element          // 由 mu 保护：AK → LRU 元素
	byTenant map[uuid.UUID]map[string]struct{} // 由 mu 保护：租户 → AK 集合
	gen      uint64                            // 由 mu 保护：失效代数
}

// cacheEntry 是一个缓存条目。
type cacheEntry struct {
	grant     biz.AccessKeyGrant
	expiresAt time.Time
}

var (
	_ biz.AccessKeyCache       = (*AccessKeyCache)(nil)
	_ iamclient.AccessKeyCache = (*AccessKeyCache)(nil)
)

// NewAccessKeyCache 创建 AK 缓存；maxEntries 为条目上限（access_key_cache.max_entries）。
func NewAccessKeyCache(maxEntries int, clk clock.Clock, metrics CacheMetrics) (*AccessKeyCache, error) {
	if maxEntries < 1 || clk == nil || metrics == nil {
		return nil, errors.New("apigw: AK 缓存需要正数容量、时钟与指标")
	}
	return &AccessKeyCache{
		max: maxEntries, clock: clk, metrics: metrics, lru: list.New(), items: map[string]*list.Element{},
		byTenant: map[uuid.UUID]map[string]struct{}{},
	}, nil
}

// Get 实现 biz.AccessKeyCache：过期的条目删除并按未命中计。
func (c *AccessKeyCache) Get(accessKey string) (biz.AccessKeyGrant, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.items[accessKey]
	if ok {
		e, _ := el.Value.(*cacheEntry)
		if c.clock.Now().Before(e.expiresAt) {
			c.lru.MoveToFront(el)
			c.metrics.AccessKeyCacheRequest(true)
			return e.grant, true
		}
		c.remove(el)
		c.metrics.SetAccessKeyCacheEntries(c.lru.Len())
	}
	c.metrics.AccessKeyCacheRequest(false)
	return biz.AccessKeyGrant{}, false
}

// Peek 实现 biz.AccessKeyCache：只读查找，不记录命中或未命中、不调整 LRU 顺序；过期的条目返回 false，留给 Get 删除。
func (c *AccessKeyCache) Peek(accessKey string) (biz.AccessKeyGrant, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.items[accessKey]
	if !ok {
		return biz.AccessKeyGrant{}, false
	}
	e, _ := el.Value.(*cacheEntry)
	if !c.clock.Now().Before(e.expiresAt) {
		return biz.AccessKeyGrant{}, false
	}
	return e.grant, true
}

// Generation 实现 biz.AccessKeyCache。
func (c *AccessKeyCache) Generation() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.gen
}

// Put 实现 biz.AccessKeyCache：失效代数已变（回源期间发生过失效）或条目已到期时不写入；超过容量时淘汰最久未使用的条目。
func (c *AccessKeyCache) Put(grant biz.AccessKeyGrant, expiresAt time.Time, gen uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if gen != c.gen || !c.clock.Now().Before(expiresAt) {
		return false
	}
	if el, ok := c.items[grant.AccessKey]; ok {
		c.remove(el)
	}
	c.items[grant.AccessKey] = c.lru.PushFront(&cacheEntry{grant: grant, expiresAt: expiresAt})
	keys := c.byTenant[grant.TenantID]
	if keys == nil {
		keys = map[string]struct{}{}
		c.byTenant[grant.TenantID] = keys
	}
	keys[grant.AccessKey] = struct{}{}
	for c.lru.Len() > c.max {
		c.remove(c.lru.Back())
	}
	c.metrics.SetAccessKeyCacheEntries(c.lru.Len())
	return true
}

// InvalidateAccessKeys 实现 iamclient.AccessKeyCache：删除列出的 AK（AK 全局唯一，不要求与租户一致），并使失效代数加 1
// （正在回源的结果不再写入）。
func (c *AccessKeyCache) InvalidateAccessKeys(_ string, accessKeyIDs []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.gen++
	for _, ak := range accessKeyIDs {
		if el, ok := c.items[ak]; ok {
			c.remove(el)
		}
	}
	c.metrics.SetAccessKeyCacheEntries(c.lru.Len())
	c.metrics.AccessKeyCacheInvalidation(scopeKeys)
}

// InvalidateTenant 实现 iamclient.AccessKeyCache：删除租户的全部 AK；租户 ID 无法解析时清空全部（失效只能扩大，不能遗漏）。
func (c *AccessKeyCache) InvalidateTenant(tenantID string) {
	id, err := uuid.Parse(tenantID)
	if err != nil {
		c.Purge()
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.gen++
	for ak := range c.byTenant[id] {
		if el, ok := c.items[ak]; ok {
			c.remove(el)
		}
	}
	c.metrics.SetAccessKeyCacheEntries(c.lru.Len())
	c.metrics.AccessKeyCacheInvalidation(scopeTenant)
}

// Purge 实现 iamclient.AccessKeyCache：清空全部条目（NATS 重连、slow consumer、广播重新订阅）。
func (c *AccessKeyCache) Purge() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.gen++
	c.lru.Init()
	clear(c.items)
	clear(c.byTenant)
	c.metrics.SetAccessKeyCacheEntries(0)
	c.metrics.AccessKeyCacheInvalidation(scopeAll)
}

// Len 返回当前条目数（含尚未清理的过期条目）。
func (c *AccessKeyCache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lru.Len()
}

// remove 删除一个条目并维护租户索引；调用方需持有锁。
func (c *AccessKeyCache) remove(el *list.Element) {
	e, _ := c.lru.Remove(el).(*cacheEntry)
	ak, tenant := e.grant.AccessKey, e.grant.TenantID
	delete(c.items, ak)
	if keys := c.byTenant[tenant]; keys != nil {
		delete(keys, ak)
		if len(keys) == 0 {
			delete(c.byTenant, tenant)
		}
	}
}
