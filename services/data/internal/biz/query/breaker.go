package query

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
)

// ErrDisconnected 表示连接类失败，与慢语句超时及表结构未就绪分开统计。
var ErrDisconnected = errors.New("时序查询连接不可用")

// BreakerOptions 设置查询侧熔断阈值和独立探测，不占任何租户的查询名额。
type BreakerOptions struct {
	Failures                   int
	OpenDuration, ProbeTimeout time.Duration
	Clock                      clock.Clock
	Probe                      func(context.Context) error
	OnChange                   func(bool)
}

// Breaker 对连接失败连续计数，查询超时只有在独立探测也失败时才参与计数。
type Breaker struct {
	opts               BreakerOptions
	wake               chan struct{}
	mu                 sync.Mutex // 保护下列失败数、待探测超时数和探测时限。
	failures, timeouts int
	opened             bool
	next               time.Time
}

// NewBreaker 建立关闭状态的查询熔断器，Run 负责执行独立探测。
func NewBreaker(opts BreakerOptions) *Breaker {
	return &Breaker{opts: opts, wake: make(chan struct{}, 1)}
}

// IsOpen 判断当前是否应阻断新查询。
func (b *Breaker) IsOpen() bool { b.mu.Lock(); defer b.mu.Unlock(); return b.opened }

func (b *Breaker) observe(err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.opened {
		return
	}
	switch {
	case err == nil:
		b.failures, b.timeouts = 0, 0
	case errors.Is(err, context.DeadlineExceeded):
		b.timeouts++
	case errors.Is(err, ErrDisconnected):
		b.failures++
		if b.failures >= b.opts.Failures {
			b.open()
		}
	}
	if b.opened || b.timeouts > 0 {
		select {
		case b.wake <- struct{}{}:
		default:
		}
	}
}

func (b *Breaker) open() {
	b.next = b.opts.Clock.Now().Add(b.opts.OpenDuration)
	if !b.opened && b.opts.OnChange != nil {
		b.opts.OnChange(true)
	}
	b.opened = true
}

func (b *Breaker) schedule() (time.Duration, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.opts.Clock.Until(b.next), b.opened || b.timeouts > 0
}

func (b *Breaker) probe(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, b.opts.ProbeTimeout)
	defer cancel()
	err := b.opts.Probe(ctx)
	b.mu.Lock()
	defer b.mu.Unlock()
	// 探测过程中新的连接失败已打开熔断时，尊重刚设置的保持时间。
	if b.opened && b.opts.Clock.Until(b.next) > 0 {
		return
	}
	b.next = b.opts.Clock.Now().Add(time.Second)
	if err == nil {
		if b.opened && b.opts.OnChange != nil {
			b.opts.OnChange(false)
		}
		b.opened = false
		b.failures = 0
	} else {
		b.failures += b.timeouts
		if b.opened || b.failures >= b.opts.Failures {
			b.open()
		}
	}
	b.timeouts = 0
}

// Run 在查询超时后合并探测，至多每秒一次。打开时只在保持时间到达后探测恢复。
func (b *Breaker) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		wait, need := b.schedule()
		switch {
		case !need:
			select {
			case <-ctx.Done():
			case <-b.wake:
			}
		case wait > 0:
			timer := b.opts.Clock.NewTimer(wait)
			select {
			case <-ctx.Done():
			case <-b.wake:
			case <-timer.C():
			}
			timer.Stop()
		default:
			b.probe(ctx)
		}
	}
	return nil
}
