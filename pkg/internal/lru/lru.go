// Package lru 提供并发安全的泛型 LRU 缓存，可选按条目 TTL 过期。
//
// 仅供 pkg 内部使用（authz 的权限缓存、ratelimit 的本地限流器表、deviceclient 的认证缓存等）；
// 业务侧的通用进程内缓存请使用 pkg/cache。
package lru

import (
	"container/list"
	"sync"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
)

// Cache 是容量有限的 LRU 缓存。零值不可用，请使用 New 创建。
type Cache[K comparable, V any] struct {
	mu    sync.Mutex
	cap   int
	ttl   time.Duration
	clk   clock.Clock
	ll    *list.List
	items map[K]*list.Element
}

type entry[K comparable, V any] struct {
	key      K
	value    V
	expireAt time.Time // 零值表示不过期
}

// New 创建容量为 capacity（至少为 1）的缓存；ttl ≤ 0 表示条目不过期；clk 为 nil 时使用系统时钟。
func New[K comparable, V any](capacity int, ttl time.Duration, clk clock.Clock) *Cache[K, V] {
	if capacity < 1 {
		capacity = 1
	}
	if clk == nil {
		clk = clock.Real()
	}
	return &Cache[K, V]{
		cap:   capacity,
		ttl:   ttl,
		clk:   clk,
		ll:    list.New(),
		items: make(map[K]*list.Element, capacity),
	}
}

// Get 返回 key 对应的值并将其标记为最近使用；不存在或已过期时 ok 为 false。
func (c *Cache[K, V]) Get(key K) (value V, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, hit := c.items[key]
	if !hit {
		return value, false
	}
	e := entryOf[K, V](el)
	if c.expired(e) {
		c.removeElement(el)
		return value, false
	}
	c.ll.MoveToFront(el)
	return e.value, true
}

// Peek 返回 key 的有效值，不改变访问次序，也不清理过期条目。
func (c *Cache[K, V]) Peek(key K) (value V, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, hit := c.items[key]; hit {
		if e := entryOf[K, V](el); !c.expired(e) {
			return e.value, true
		}
	}
	return value, false
}

// Range 从最近访问的条目开始依次调用 visit，跳过过期条目。visit 在锁内执行，须轻量且不可重入。
func (c *Cache[K, V]) Range(visit func(K, V)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for el := c.ll.Front(); el != nil; el = el.Next() {
		if e := entryOf[K, V](el); !c.expired(e) {
			visit(e.key, e.value)
		}
	}
}

// Add 写入或覆盖 key，必要时淘汰最久未使用的条目。
func (c *Cache[K, V]) Add(key K, value V) {
	c.AddWithEviction(key, value)
}

// AddWithEviction 与 Add 相同，另返回因容量不足而淘汰的值。覆盖已有键不算淘汰。
func (c *Cache[K, V]) AddWithEviction(key K, value V) (evicted V, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var expireAt time.Time
	if c.ttl > 0 {
		expireAt = c.clk.Now().Add(c.ttl)
	}
	if el, hit := c.items[key]; hit {
		e := entryOf[K, V](el)
		e.value, e.expireAt = value, expireAt
		c.ll.MoveToFront(el)
		return evicted, false
	}
	c.items[key] = c.ll.PushFront(&entry[K, V]{key: key, value: value, expireAt: expireAt})
	if c.ll.Len() > c.cap {
		last := c.ll.Back()
		evicted = entryOf[K, V](last).value
		c.removeElement(last)
		return evicted, true
	}
	return evicted, false
}

// GetOrAdd 返回已有的值；不存在（或已过期）时用 create 创建并写入。create 在锁内执行，必须轻量且不可重入缓存。
func (c *Cache[K, V]) GetOrAdd(key K, create func() V) V {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, hit := c.items[key]; hit {
		e := entryOf[K, V](el)
		if !c.expired(e) {
			c.ll.MoveToFront(el)
			return e.value
		}
		c.removeElement(el)
	}
	var expireAt time.Time
	if c.ttl > 0 {
		expireAt = c.clk.Now().Add(c.ttl)
	}
	v := create()
	c.items[key] = c.ll.PushFront(&entry[K, V]{key: key, value: v, expireAt: expireAt})
	for c.ll.Len() > c.cap {
		c.removeElement(c.ll.Back())
	}
	return v
}

// Remove 删除 key，返回其此前是否存在。
func (c *Cache[K, V]) Remove(key K) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, hit := c.items[key]
	if hit {
		c.removeElement(el)
	}
	return hit
}

// RemoveFunc 删除所有满足 match 的条目，返回删除数量。
func (c *Cache[K, V]) RemoveFunc(match func(K) bool) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for el := c.ll.Front(); el != nil; {
		next := el.Next()
		if match(entryOf[K, V](el).key) {
			c.removeElement(el)
			n++
		}
		el = next
	}
	return n
}

// Purge 清空缓存。
func (c *Cache[K, V]) Purge() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ll.Init()
	clear(c.items)
}

// Len 返回当前条目数（含尚未清理的过期条目）。
func (c *Cache[K, V]) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ll.Len()
}

func (c *Cache[K, V]) expired(e *entry[K, V]) bool {
	return !e.expireAt.IsZero() && !c.clk.Now().Before(e.expireAt)
}

func (c *Cache[K, V]) removeElement(el *list.Element) {
	c.ll.Remove(el)
	delete(c.items, entryOf[K, V](el).key)
}

// entryOf 取出链表元素中的条目（链表中只存放 *entry）。
func entryOf[K comparable, V any](el *list.Element) *entry[K, V] {
	e, _ := el.Value.(*entry[K, V])
	return e
}
