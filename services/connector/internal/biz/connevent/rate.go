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
	part    int
	lane    *list.List
	element *list.Element
}

// limiter 放行时同时取得速率令牌与分区的在途名额。排队期间不占名额，名额不足的分区不消耗令牌，
// 也不阻塞其他分区。各分区轮流放行，被新连接等待的旧离线事件先于全部普通事件。
// 单个节点桶只在有积压时启动一个派发协程，不让每个排队事件各自轮询时钟。
type limiter struct {
	mu             sync.Mutex
	urgent, normal []list.List
	waiting, next  int
	serving        bool
	bucket         *rate.Limiter
	slot           func(partition int) bool
	clock          clock.Clock
	tasks          *biz.Tasks
}

func newLimiter(count, perSecond int, slot func(partition int) bool, clk clock.Clock, tasks *biz.Tasks) *limiter {
	return &limiter{
		urgent: make([]list.List, count), normal: make([]list.List, count),
		bucket: rate.NewLimiter(rate.Limit(perSecond), perSecond), slot: slot, clock: clk, tasks: tasks,
	}
}

func (l *limiter) setRate(perSecond int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.bucket.SetLimitAt(l.clock.Now(), rate.Limit(perSecond))
	l.bucket.SetBurstAt(l.clock.Now(), perSecond)
}

// take 返回 true 时已占用一个令牌和一个在途名额，名额由调用方释放。
func (l *limiter) take(ctx context.Context, p int, promote <-chan struct{}) bool {
	l.mu.Lock()
	if ctx.Err() != nil {
		l.mu.Unlock()
		return false
	}
	if l.waiting == 0 && l.grant(p) {
		l.mu.Unlock()
		return true
	}
	w := &waiter{ready: make(chan struct{}), part: p, lane: &l.normal[p]}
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
			return !l.cancel(w)
		case <-l.tasks.Done():
			return !l.cancel(w)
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
	w.lane = &l.urgent[w.part]
	w.element = w.lane.PushBack(w)
}

// cancel 撤回仍在排队的等待者。已放行时返回 false，令牌与名额归调用方。
func (l *limiter) cancel(w *waiter) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if w.lane == nil {
		return false
	}
	l.remove(w)
	return true
}

func (l *limiter) remove(w *waiter) {
	w.lane.Remove(w.element)
	w.lane = nil
	l.waiting--
}

func (l *limiter) dispatch() {
	for {
		l.mu.Lock()
		for l.release() {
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

// grant 在有令牌且分区有名额时同时占用两者，否则都不占用。
func (l *limiter) grant(p int) bool {
	now := l.clock.Now()
	return l.bucket.TokensAt(now) >= 1 && l.slot(p) && l.bucket.AllowN(now, 1)
}

func (l *limiter) release() bool {
	for _, lanes := range [][]list.List{l.urgent, l.normal} {
		for i := range lanes {
			p := (l.next + i) % len(lanes)
			if lanes[p].Len() == 0 || !l.grant(p) {
				continue
			}
			l.next = p + 1
			w, _ := lanes[p].Front().Value.(*waiter)
			l.remove(w)
			close(w.ready)
			return true
		}
	}
	return false
}
