package session

import (
	"container/heap"
	"sync"
	"time"
)

// 修改到期时间时先锁连接再锁堆。取出到期项后先放开堆锁，再由 schedule 复核连接。
type reviewQueue struct {
	mu    sync.Mutex
	links reviewHeap
	order uint64
}

func (q *reviewQueue) set(l *link, at time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()
	// 重复通知不能把已到期的连接推到队尾。
	if l.reviewPosition != 0 && !at.Before(l.nextReview) {
		return
	}
	q.order++
	l.reviewOrder = q.order
	l.nextReview = at
	if l.reviewPosition == 0 {
		heap.Push(&q.links, l)
	} else {
		heap.Fix(&q.links, l.reviewPosition-1)
	}
}

func (q *reviewQueue) remove(l *link) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if l.reviewPosition > 0 {
		heap.Remove(&q.links, l.reviewPosition-1)
	}
}

func (q *reviewQueue) take(now time.Time) *link {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.links) == 0 || q.links[0].nextReview.After(now) {
		return nil
	}
	l := q.links[0]
	heap.Pop(&q.links)
	return l
}

type reviewHeap []*link

func (h reviewHeap) Len() int { return len(h) }

func (h reviewHeap) Less(i, j int) bool {
	if h[i].nextReview.Equal(h[j].nextReview) {
		return h[i].reviewOrder < h[j].reviewOrder
	}
	return h[i].nextReview.Before(h[j].nextReview)
}

func (h reviewHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].reviewPosition, h[j].reviewPosition = i+1, j+1
}

func (h *reviewHeap) Push(x any) {
	l, _ := x.(*link) // 只有 reviewQueue.set 会传入 *link。
	*h = append(*h, l)
	l.reviewPosition = len(*h)
}

func (h *reviewHeap) Pop() any {
	last := len(*h) - 1
	l := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	l.reviewPosition = 0
	return l
}
