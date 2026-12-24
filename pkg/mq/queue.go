package mq

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/clock"
)

// queued 表示本地收到的一次投递。重投可能与新消息交错，放回队列时按本地接收次序排序。
type queued struct {
	msg  jetstream.Msg
	ord  uint64
	held bool // Hold 后再次处理不重复计入投递类指标
}

// msgQueue 保存一个流上已拉取、尚未开始处理的消息。凑批和暂停期间消息留在队列中续期。
// 同时至多一个工作协程在凑批，保证批次不被不同协程拆散。
type msgQueue struct {
	mu        sync.Mutex
	changed   chan struct{}
	items     []*queued
	nextOrd   uint64
	batch     int
	gathering bool
	paused    bool
	closed    bool
}

func newMsgQueue(batch int) *msgQueue { return &msgQueue{batch: max(batch, 1)} }

// notify 唤醒全部等待者。调用方持锁，只有新的等待者到来时才分配下一条通道。
func (q *msgQueue) notify() {
	if q.changed != nil {
		close(q.changed)
		q.changed = nil
	}
}

// wait 解锁，等候状态变化、ctx 取消或超时，返回前重新加锁。调用方持锁。
func (q *msgQueue) wait(ctx context.Context, timeout <-chan time.Time) (timedOut bool) {
	if q.changed == nil {
		q.changed = make(chan struct{})
	}
	changed := q.changed
	q.mu.Unlock()
	defer q.mu.Lock()
	select {
	case <-changed:
	case <-ctx.Done():
	case <-timeout:
		return true
	}
	return false
}

// push 接受一条新消息。暂停不取消在途的拉取，仍需入队和续期。
func (q *msgQueue) push(msg jetstream.Msg) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return false
	}
	q.items = append(q.items, &queued{msg: msg, ord: q.nextOrd})
	q.nextOrd++
	if !q.paused && (!q.gathering || len(q.items) >= q.batch) {
		q.notify()
	}
	return true
}

// hold 将同一批中需要保留的消息一起放回，避免 Resume 恰好在两条消息之间使后半批丢失顺序。
// 暂停期间关闭的队列仍返回 true，但不再保留消息，交给服务端在 AckWait 后重投。
func (q *msgQueue) hold(items []*queued) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.paused {
		return false
	}
	if !q.closed {
		for _, item := range items {
			item.held = true
		}
		q.items = append(q.items, items...)
		slices.SortFunc(q.items, func(a, b *queued) int { return cmp.Compare(a.ord, b.ord) })
	}
	return true
}

// pop 等待可交付的批次。逐条模式的 batch 为 1。取消后在锁内检查，不再弹出排队消息。
func (q *msgQueue) pop(ctx context.Context, clk clock.Clock, maxWait time.Duration) []*queued {
	q.mu.Lock()
	defer q.mu.Unlock()
	for !q.closed && ctx.Err() == nil {
		if len(q.items) == 0 || q.paused || q.gathering {
			q.wait(ctx, nil)
			continue
		}
		if len(q.items) < q.batch && !q.gather(ctx, clk, maxWait) {
			continue
		}
		n := min(q.batch, len(q.items))
		items := q.items[:n:n]
		q.items = q.items[n:]
		q.notify()
		return items
	}
	return nil
}

// gather 在不足一批时允许继续拉取，直到凑满或达到时限。暂停打断凑批，恢复后重新计时。
func (q *msgQueue) gather(ctx context.Context, clk clock.Clock, maxWait time.Duration) bool {
	q.gathering = true
	q.notify()
	defer func() {
		q.gathering = false
		q.notify()
	}()
	timer := clk.NewTimer(maxWait)
	defer timer.Stop()
	for !q.closed && !q.paused && ctx.Err() == nil {
		if len(q.items) >= q.batch || q.wait(ctx, timer.C()) {
			return !q.closed && !q.paused && ctx.Err() == nil
		}
	}
	return false
}

// waitFetch 只在队列已空或正在凑批且数量不足时允许发起下一次拉取（MQ-53）。
func (q *msgQueue) waitFetch(ctx context.Context) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	for !q.closed && ctx.Err() == nil {
		if !q.paused && (len(q.items) == 0 || (q.gathering && len(q.items) < q.batch)) {
			return true
		}
		q.wait(ctx, nil)
	}
	return false
}

// waiting 返回排队消息的快照，供锁外续期。
func (q *msgQueue) waiting() []jetstream.Msg {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := make([]jetstream.Msg, len(q.items))
	for i, it := range q.items {
		out[i] = it.msg
	}
	return out
}

func (q *msgQueue) isPaused() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.paused
}

func (q *msgQueue) setPaused(paused bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.closed && q.paused != paused {
		q.paused = paused
		q.notify()
	}
}

// close 唤醒全部等待者，取走需要 Nak 的消息。暂停期间退出时不做任何确认。
func (q *msgQueue) close() []*queued {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.closed = true
	q.notify()
	items := q.items
	q.items = nil
	if q.paused {
		return nil
	}
	return items
}
