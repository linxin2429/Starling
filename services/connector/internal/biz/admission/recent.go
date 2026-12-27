package admission

import (
	"container/list"
	"time"
)

// recent 保存最近活跃的键。由调用者的锁保护查找、替换与令牌判定的完整操作。
type recent[K comparable, V any] struct {
	capacity int
	entries  map[K]*list.Element
	order    list.List
}

type entry[K comparable, V any] struct {
	key   K
	value V
}

func newRecent[K comparable, V any](capacity int) recent[K, V] {
	return recent[K, V]{capacity: capacity, entries: make(map[K]*list.Element)}
}

func (r *recent[K, V]) get(key K) (V, bool) {
	if e := r.entries[key]; e != nil {
		r.order.MoveToFront(e)
		item, ok := e.Value.(entry[K, V])
		return item.value, ok
	}
	var zero V
	return zero, false
}

// add 只在 get 未命中时调用。
func (r *recent[K, V]) add(key K, value V) {
	if len(r.entries) == r.capacity {
		oldest, _ := r.order.Remove(r.order.Back()).(entry[K, V])
		delete(r.entries, oldest.key)
	}
	r.entries[key] = r.order.PushFront(entry[K, V]{key, value})
}

// window 只保留判断阈值所需的最近若干个时间点。首个拒绝发生前不分配时间数组。
type window struct {
	points []time.Time
	head   int
}

func (w *window) record(now time.Time, n int) {
	if len(w.points) < n {
		w.points = append(w.points, now)
		return
	}
	w.points[w.head] = now
	w.head = (w.head + 1) % n
}

func (w *window) full(now time.Time, n int, duration time.Duration) bool {
	return len(w.points) == n && now.Sub(w.points[w.head]) < duration
}
