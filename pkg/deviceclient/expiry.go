package deviceclient

import (
	"container/heap"
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
)

// expiryQueue 为每个正缓存条目维护且仅维护一个堆元素，避免已替换和淘汰的密钥仍留在队列里。
type expiryQueue []*authEntry

func (q expiryQueue) Len() int           { return len(q) }
func (q expiryQueue) Less(i, j int) bool { return q[i].expiresAt.Before(q[j].expiresAt) }
func (q expiryQueue) Swap(i, j int) {
	q[i], q[j] = q[j], q[i]
	q[i].index, q[j].index = i, j
}

func (q *expiryQueue) Push(x any) {
	e, _ := x.(*authEntry)
	e.index = len(*q)
	*q = append(*q, e)
}

func (q *expiryQueue) Pop() any {
	n := len(*q) - 1
	e := (*q)[n]
	(*q)[n] = nil
	*q = (*q)[:n]
	e.index = -1
	return e
}

func (c *Cache) removeLocked(e *authEntry) {
	c.entries.Remove(e.key)
	heap.Remove(&c.expiries, e.index)
}

// expire 按最早过期时间唤醒，不依赖连接流量或后台复核完成。
func (c *Cache) expire(ctx context.Context) error {
	for {
		timer := c.expireDue()
		var due <-chan time.Time
		if timer != nil {
			due = timer.C()
		}
		select {
		case <-ctx.Done():
			if timer != nil {
				timer.Stop()
			}
			return nil
		case <-c.expireWake:
			if timer != nil {
				timer.Stop()
			}
		case <-due:
		}
	}
}

func (c *Cache) expireDue() clock.Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	for len(c.expiries) > 0 {
		e := c.expiries[0]
		if d := c.opts.Clock.Until(e.expiresAt); d > 0 {
			return c.opts.Clock.NewTimer(d)
		}
		c.removeLocked(e)
	}
	return nil
}
