package ingest

import (
	"context"
	"errors"
	"slices"
	"sync"

	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// Rejected 存放驱动逐行拒绝的原因，索引对应 Batch.Rows 的位置。
type Rejected map[int]error

// Sink 每次执行一种绑定语句。返回整批错误时逐行结果无效。
type Sink interface {
	Write(ctx context.Context, batch Batch) (Rejected, error)
}

type response struct {
	rejected Rejected
	err      error
}

type waiter struct {
	batch Batch
	turn  chan struct{}
	done  chan response
}

type queue struct {
	busy    bool
	waiting []*waiter
}

// Coalescer 只在同语句已经执行时合并后来者，由队首调用者执行下一次写入。没有后台 goroutine，
// 等待者可以独立取消，队首超时只会导致本次合并中的其他写入重投。
type Coalescer struct {
	Sink   Sink
	mu     sync.Mutex
	queues map[signature]*queue
}

func (c *Coalescer) join(key signature, b Batch) *waiter {
	w := &waiter{batch: b, turn: make(chan struct{}, 1), done: make(chan response, 1)}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.queues == nil {
		c.queues = make(map[signature]*queue)
	}
	q := c.queues[key]
	if q == nil {
		q = new(queue)
		c.queues[key] = q
	}
	q.waiting = append(q.waiting, w)
	if !q.busy && len(q.waiting) == 1 {
		w.turn <- struct{}{}
	}
	return w
}

func (c *Coalescer) cancel(key signature, w *waiter) {
	c.mu.Lock()
	defer c.mu.Unlock()
	q := c.queues[key]
	if q == nil {
		return
	}
	i := slices.Index(q.waiting, w)
	if i < 0 {
		return
	}
	q.waiting = slices.Delete(q.waiting, i, i+1)
	if i == 0 && !q.busy {
		c.next(key, q)
	}
}

func (c *Coalescer) next(key signature, q *queue) {
	q.busy = false
	if len(q.waiting) == 0 {
		delete(c.queues, key)
		return
	}
	q.waiting[0].turn <- struct{}{}
}

func (c *Coalescer) take(key signature) (Batch, []*waiter) {
	c.mu.Lock()
	defer c.mu.Unlock()
	q := c.queues[key]
	q.busy = true
	combined := q.waiting[0].batch
	combined.Rows = slices.Clip(combined.Rows)
	n := 1
	for n < len(q.waiting) {
		b := q.waiting[n].batch
		if !combined.fits(len(b.Rows), b.Bytes) {
			break
		}
		combined.Rows = append(combined.Rows, b.Rows...)
		combined.Bytes += b.Bytes
		n++
	}
	current := q.waiting[:n:n]
	q.waiting = q.waiting[n:]
	return combined, current
}

func (c *Coalescer) execute(ctx context.Context, key signature) {
	b, selected := c.take(key)
	rejected, err := c.Sink.Write(ctx, b)
	c.mu.Lock()
	c.next(key, c.queues[key])
	c.mu.Unlock()
	offset := 0
	for _, w := range selected {
		res := response{err: err}
		for i, e := range rejected {
			if i >= offset && i < offset+len(w.batch.Rows) {
				if res.rejected == nil {
					res.rejected = make(Rejected)
				}
				res.rejected[i-offset] = e
			}
		}
		if len(selected) > 1 && (errors.Is(err, ErrInvalid) || errors.Is(err, ErrExpired) ||
			errors.Is(err, ErrMismatch)) {
			res.err = errRewrite
		}
		offset += len(w.batch.Rows)
		w.done <- res
	}
}

var errRewrite = errors.New("合并写入被拒，按原批次重写")

// Write 将等待与执行都纳入调用者时限。若驱动整批拒绝合并请求，先分别重写各原始分组再定位。
func (c *Coalescer) Write(ctx context.Context, b Batch) (Rejected, error) {
	// 复合主键的写入确认要逐批核对实际影响行数，不能把并发重投合并后丢失归属。
	if b.Target.IsMirror() || b.Target.Stable == schema.RuleExec {
		return c.Sink.Write(ctx, b)
	}
	key := b.signature()
	w := c.join(key, b)
	for {
		select {
		case <-ctx.Done():
			c.cancel(key, w)
			return nil, ctx.Err()
		case <-w.turn:
			c.execute(ctx, key)
		case result := <-w.done:
			if errors.Is(result.err, errRewrite) {
				return c.Sink.Write(ctx, b)
			}
			return result.rejected, result.err
		}
	}
}
