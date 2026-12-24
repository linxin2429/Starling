// Package cache 为源码和编译结果提供按条数及源码字节数双重限制的 LRU。调用方负责同步。
package cache

import "container/list"

// LRU 的成本使用源码长度，实际占用上限另由执行子进程控制。
type LRU[K comparable, V any] struct {
	maxEntries, maxBytes, bytes int
	index                       map[K]*list.Element
	order                       list.List
}

type entry[K comparable, V any] struct {
	key   K
	value V
	size  int
}

// New 创建有界缓存。
func New[K comparable, V any](maxEntries, maxBytes int) *LRU[K, V] {
	return &LRU[K, V]{index: make(map[K]*list.Element), maxEntries: maxEntries, maxBytes: maxBytes}
}

// Get 返回缓存值并更新最近访问顺序。
func (c *LRU[K, V]) Get(key K) (V, bool) {
	if elem := c.index[key]; elem != nil {
		c.order.MoveToFront(elem)
		e, _ := elem.Value.(entry[K, V])
		return e.value, true
	}
	var empty V
	return empty, false
}

// Put 在更新、插入时都执行容量检查。
func (c *LRU[K, V]) Put(key K, value V, size int) {
	if elem := c.index[key]; elem != nil {
		c.remove(elem)
	}
	if size > c.maxBytes {
		return
	}
	c.index[key] = c.order.PushFront(entry[K, V]{key, value, size})
	c.bytes += size
	for c.order.Len() > c.maxEntries || c.bytes > c.maxBytes {
		c.remove(c.order.Back())
	}
}

func (c *LRU[K, V]) remove(elem *list.Element) {
	e, _ := c.order.Remove(elem).(entry[K, V])
	delete(c.index, e.key)
	c.bytes -= e.size
}
