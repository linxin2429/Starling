package crypto

import (
	"container/list"
	"crypto/cipher"
	"sync"
	"time"

	"github.com/dengxinlin/iot-platform/pkg/clock"
)

// aeadCache 是解密后 DEK 的内存缓存（LRU + TTL，SEC-21）。只缓存由 DEK 构造的 cipher.AEAD，
// DEK 明文在构造 AEAD 后立即清零，不在缓存中保留原始字节。
type aeadCache struct {
	clk  clock.Clock
	ttl  time.Duration
	size int

	mu    sync.Mutex
	ll    *list.List               // 由 mu 保护：最近使用的在前
	items map[dekKey]*list.Element // 由 mu 保护
}

type dekKey struct {
	tenant  string
	version uint32
}

type cacheEntry struct {
	key       dekKey
	aead      cipher.AEAD
	version   uint32 // DEK 版本；「当前 DEK」条目借此返回真实版本号
	expiresAt time.Time
}

func newAEADCache(clk clock.Clock, size int, ttl time.Duration) *aeadCache {
	return &aeadCache{clk: clk, ttl: ttl, size: size, ll: list.New(), items: make(map[dekKey]*list.Element)}
}

func (c *aeadCache) get(k dekKey) (cipher.AEAD, uint32, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.items[k]
	if !ok {
		return nil, 0, false
	}
	e, _ := el.Value.(*cacheEntry)
	if !c.clk.Now().Before(e.expiresAt) {
		c.removeElement(el)
		return nil, 0, false
	}
	c.ll.MoveToFront(el)
	return e.aead, e.version, true
}

func (c *aeadCache) put(k dekKey, aead cipher.AEAD, version uint32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.putLocked(k, aead, version)
}

// putLocked 写入条目；调用方需持有锁。
func (c *aeadCache) putLocked(k dekKey, aead cipher.AEAD, version uint32) {
	exp := c.clk.Now().Add(c.ttl)
	if el, ok := c.items[k]; ok {
		e, _ := el.Value.(*cacheEntry)
		e.aead, e.version, e.expiresAt = aead, version, exp
		c.ll.MoveToFront(el)
		return
	}
	c.items[k] = c.ll.PushFront(&cacheEntry{key: k, aead: aead, version: version, expiresAt: exp})
	for c.ll.Len() > c.size {
		c.removeElement(c.ll.Back())
	}
}

// putIfNotOlder 仅在条目不存在、已过期或已缓存版本不高于 version 时写入，返回写入后（或保留的）条目内容。
// 用于「租户当前 DEK」条目：版本号只增不减，防止并发加载把较新的当前版本覆盖回旧版本。
func (c *aeadCache) putIfNotOlder(k dekKey, aead cipher.AEAD, version uint32) (cipher.AEAD, uint32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[k]; ok {
		e, _ := el.Value.(*cacheEntry)
		if c.clk.Now().Before(e.expiresAt) && e.version > version {
			c.ll.MoveToFront(el)
			return e.aead, e.version
		}
	}
	c.putLocked(k, aead, version)
	return aead, version
}

func (c *aeadCache) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ll.Len()
}

// removeElement 删除链表元素；调用方需持有锁。
func (c *aeadCache) removeElement(el *list.Element) {
	e, _ := el.Value.(*cacheEntry)
	delete(c.items, e.key)
	c.ll.Remove(el)
}
