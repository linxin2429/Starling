package session

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

// Drain 停止准入，按摘流开始时的连接数分批关闭。全部已登记和登记结果未知的连接
// 均须先核实离线信封及条目清理，调用方才可以撤销租约。
func (h *Hub) Drain(ctx context.Context) error {
	h.draining.Store(true)
	h.Events.BeginDrain()
	h.batch(ctx, h.table.all(), biz.NodeDrain)
	for h.active.Load() != 0 {
		select {
		case <-h.changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if !h.resolveUnknown(ctx) {
		return errors.New("无法核实登记结果，保留租约交由回收者清理")
	}
	return h.Events.Wait(ctx)
}

type scheduledClose struct {
	link   *link
	reason biz.Reason
}

type closeQueue struct {
	mu          sync.Mutex
	running     bool
	window      time.Time
	limit, used int
	pending     []scheduledClose
}

// batch 将租户停用、对账和摘流送到同一个计时队列。一次对账可能逐条排入数万连接，
// 只由一个协程等待下一秒的名额，不为每一条创建计时器。
func (h *Hub) batch(ctx context.Context, links []*link, reason biz.Reason) {
	if len(links) == 0 {
		return
	}
	q := &h.batches
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, l := range links {
		if reason == biz.NodeDrain && !l.Ready() {
			continue
		}
		q.pending = append(q.pending, scheduledClose{l, reason})
	}
	if reason == biz.NodeDrain {
		q.limit = max(10, int(float64(len(links))*h.opts.DrainRatio))
	} else if !q.running {
		q.limit = max(10, int(float64(h.active.Load())*h.opts.DrainRatio))
	}
	if !q.running {
		q.running = h.Tasks.Go(func() { h.runBatch(context.WithoutCancel(ctx)) })
	}
}

func (h *Hub) runBatch(ctx context.Context) {
	for {
		jobs, delay := h.batches.next(h.Clock.Now())
		if delay > 0 {
			if !biz.Delay(ctx, h.Clock, delay, h.Tasks.Done()) {
				return
			}
			continue
		}
		if len(jobs) == 0 {
			return
		}
		for _, j := range jobs {
			if j.reason == biz.NodeDrain {
				j.link.close(ctx, j.reason)
			} else {
				j.link.sendClose(ctx, j.reason)
			}
		}
	}
}

func (q *closeQueue) next(now time.Time) ([]scheduledClose, time.Duration) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.pending) == 0 {
		q.running = false
		q.pending = nil
		return nil, 0
	}
	elapsed := now.Sub(q.window)
	if elapsed >= time.Second || q.window.IsZero() {
		q.window = now
		q.used = 0
	}
	if q.used >= q.limit {
		return nil, time.Second - elapsed
	}
	n := min(q.limit-q.used, len(q.pending))
	jobs := q.pending[:n:n]
	q.pending = q.pending[n:]
	q.used += n
	return jobs, 0
}

// Blocked 在成功替换黑名单后重新扫描，隔离已连接的命中设备。
func (h *Hub) Blocked() {
	var blocked []*link
	for _, l := range h.table.all() {
		s := l.Session()
		if h.Gate.Blocked(s.Key, s.RemoteAddr) && l.mark(biz.Kicked) {
			blocked = append(blocked, l)
		}
	}
	h.batch(context.Background(), blocked, biz.Kicked)
}
