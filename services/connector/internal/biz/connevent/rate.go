// Package connevent 负责按会话顺序提交上下线事件与合并连接追踪。
package connevent

import (
	"container/list"
	"context"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

type waiter struct {
	ready   chan struct{}
	lane    *list.List
	element *list.Element
}

// limiter 轮询有等待者的分区，为被新连接等待的旧离线事件单设优先队列。
// 单个节点桶只在有积压时启动一个派发协程，不让每个排队事件各自轮询时钟。
type limiter struct {
	mu            sync.Mutex
	lanes         []list.List
	priority      list.List
	waiting, next int
	serving       bool
	bucket        *rate.Limiter
	clock         clock.Clock
	tasks         *biz.Tasks
}

func newLimiter(count, perSecond int, clk clock.Clock, tasks *biz.Tasks) *limiter {
	return &limiter{
		lanes: make([]list.List, count), bucket: rate.NewLimiter(rate.Limit(perSecond), perSecond),
		clock: clk, tasks: tasks,
	}
}

func (l *limiter) setRate(perSecond int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.bucket.SetLimitAt(l.clock.Now(), rate.Limit(perSecond))
	l.bucket.SetBurstAt(l.clock.Now(), perSecond)
}

func (l *limiter) take(ctx context.Context, p int, promote <-chan struct{}) bool {
	l.mu.Lock()
	if ctx.Err() != nil {
		l.mu.Unlock()
		return false
	}
	if l.waiting == 0 && l.bucket.AllowN(l.clock.Now(), 1) {
		l.mu.Unlock()
		return true
	}
	w := &waiter{ready: make(chan struct{}), lane: &l.lanes[p]}
	w.element = w.lane.PushBack(w)
	l.waiting++
	if !l.serving {
		l.serving = l.tasks.Go(l.dispatch)
	}
	l.mu.Unlock()
	for {
		select {
		case <-w.ready:
			return true
		case <-promote:
			l.promote(w)
			promote = nil
		case <-ctx.Done():
			l.cancel(w)
			return false
		case <-l.tasks.Done():
			l.cancel(w)
			return false
		}
	}
}

func (l *limiter) promote(w *waiter) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if w.lane == nil {
		return
	}
	w.lane.Remove(w.element)
	w.lane = &l.priority
	w.element = w.lane.PushBack(w)
}

func (l *limiter) cancel(w *waiter) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if w.lane != nil {
		w.lane.Remove(w.element)
		w.lane = nil
		l.waiting--
	}
}

func (l *limiter) dispatch() {
	for {
		l.mu.Lock()
		now := l.clock.Now()
		for l.waiting > 0 && l.bucket.AllowN(now, 1) {
			l.release()
		}
		if l.waiting == 0 {
			l.serving = false
			l.mu.Unlock()
			return
		}
		delay := time.Duration(float64(time.Second) / float64(l.bucket.Limit()))
		l.mu.Unlock()
		if !biz.Delay(context.Background(), l.clock, delay, l.tasks.Done()) {
			return
		}
	}
}

func (l *limiter) release() {
	lane := &l.priority
	for lane.Len() == 0 {
		lane = &l.lanes[l.next]
		l.next = (l.next + 1) % len(l.lanes)
	}
	w, _ := lane.Remove(lane.Front()).(*waiter)
	w.lane = nil
	l.waiting--
	close(w.ready)
}
