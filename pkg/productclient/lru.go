package productclient

// lru 是有界 LRU 映射，条目数超出容量（或累计成本超出上限）时淘汰最久未访问的条目。不并发安全，由 Cache 的互斥锁保护。
type lru[K comparable, V any] struct {
	capacity int
	// maxCost 大于 0 时同时限制 cost 的累计值（例如物模型文档的字节数）；单个条目超过它时不保留。
	maxCost int
	cost    func(V) int
	used    int
	items   map[K]*lruNode[K, V]
	// head 为最近访问的条目，tail 为最久未访问的条目。
	head, tail *lruNode[K, V]
}

type lruNode[K comparable, V any] struct {
	key        K
	val        V
	prev, next *lruNode[K, V]
}

func newLRU[K comparable, V any](capacity int) *lru[K, V] {
	return &lru[K, V]{capacity: capacity, items: make(map[K]*lruNode[K, V])}
}

// newCostLRU 创建同时按条目数与累计成本限制的 LRU；cost 返回条目的成本（非负）。
func newCostLRU[K comparable, V any](capacity, maxCost int, cost func(V) int) *lru[K, V] {
	l := newLRU[K, V](capacity)
	l.maxCost, l.cost = maxCost, cost
	return l
}

func (l *lru[K, V]) costOf(v V) int {
	if l.cost == nil {
		return 0
	}
	return l.cost(v)
}

// get 返回 k 的值并把它标记为最近访问。
func (l *lru[K, V]) get(k K) (V, bool) {
	n, ok := l.items[k]
	if !ok {
		var zero V
		return zero, false
	}
	l.unlink(n)
	l.pushFront(n)
	return n.val, true
}

// peek 返回 k 的值，不改变访问顺序。
func (l *lru[K, V]) peek(k K) (V, bool) {
	n, ok := l.items[k]
	if !ok {
		var zero V
		return zero, false
	}
	return n.val, true
}

// put 写入或覆盖 k，并在超出容量或成本上限时从最久未访问的条目开始淘汰。
func (l *lru[K, V]) put(k K, v V) {
	if n, ok := l.items[k]; ok {
		l.used += l.costOf(v) - l.costOf(n.val)
		n.val = v
		l.unlink(n)
		l.pushFront(n)
	} else {
		n := &lruNode[K, V]{key: k, val: v}
		l.items[k] = n
		l.used += l.costOf(v)
		l.pushFront(n)
	}
	for len(l.items) > l.capacity || l.maxCost > 0 && l.used > l.maxCost {
		l.removeNode(l.tail)
	}
}

// remove 删除 k。
func (l *lru[K, V]) remove(k K) {
	if n, ok := l.items[k]; ok {
		l.removeNode(n)
	}
}

func (l *lru[K, V]) removeNode(n *lruNode[K, V]) {
	l.unlink(n)
	delete(l.items, n.key)
	l.used -= l.costOf(n.val)
}

// each 按从新到旧的顺序遍历全部条目。
func (l *lru[K, V]) each(fn func(k K, v V)) {
	for n := l.head; n != nil; n = n.next {
		fn(n.key, n.val)
	}
}

// len 返回条目数。
func (l *lru[K, V]) len() int { return len(l.items) }

func (l *lru[K, V]) pushFront(n *lruNode[K, V]) {
	n.prev, n.next = nil, l.head
	if l.head != nil {
		l.head.prev = n
	}
	l.head = n
	if l.tail == nil {
		l.tail = n
	}
}

func (l *lru[K, V]) unlink(n *lruNode[K, V]) {
	if n.prev != nil {
		n.prev.next = n.next
	} else {
		l.head = n.next
	}
	if n.next != nil {
		n.next.prev = n.prev
	} else {
		l.tail = n.prev
	}
	n.prev, n.next = nil, nil
}
