package certificates

import (
	"container/list"
	"time"
)

// bounded 由 Cache.mu 保护，便于把 LRU 修改、签发者状态检查和墓碑更新放在同一临界区。
// 逐条保存过期时间，以便同时遵守证书到期时间和带抖动的 TTL。
type bounded[K comparable, V any] struct {
	limit int
	order list.List
	items map[K]*item[K, V]
}

type item[K comparable, V any] struct {
	key    K
	value  V
	expiry time.Time
	link   *list.Element
}

func newBounded[K comparable, V any](limit int) *bounded[K, V] {
	return &bounded[K, V]{limit: max(limit, 1), items: make(map[K]*item[K, V])}
}

func (b *bounded[K, V]) get(key K, now time.Time) (V, bool) {
	if e := b.items[key]; e != nil {
		if now.Before(e.expiry) {
			b.order.MoveToFront(e.link)
			return e.value, true
		}
		b.remove(key)
	}
	var zero V
	return zero, false
}

// put 返回因容量限制淘汰的条目，供墓碑表推进保守的全局水位。
func (b *bounded[K, V]) put(key K, value V, expiry time.Time) *item[K, V] {
	if old := b.items[key]; old != nil {
		old.value, old.expiry = value, expiry
		b.order.MoveToFront(old.link)
		return nil
	}
	e := &item[K, V]{key: key, value: value, expiry: expiry}
	e.link = b.order.PushFront(e)
	b.items[key] = e
	if len(b.items) <= b.limit {
		return nil
	}
	last, ok := b.order.Back().Value.(*item[K, V])
	if !ok {
		panic("certificates: LRU 条目类型错误")
	}
	b.remove(last.key)
	return last
}

func (b *bounded[K, V]) remove(key K) {
	if e := b.items[key]; e != nil {
		b.order.Remove(e.link)
		delete(b.items, key)
	}
}
