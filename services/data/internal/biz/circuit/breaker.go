package circuit

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
)

// State 的值与 TDengine 熔断指标一致。
type State int

// Closed 正常运行，Recovering 已恢复拉取、等待实际写入确认，Open 已暂停拉取并探测。
const (
	Closed State = iota
	Recovering
	Open
)

// Operation 用于独立统计 TDengine 读写连续失败数。
type Operation int

// Write 表示一批写入（批内任一分组不可用即为失败），Read 表示一次查询。
const (
	Write Operation = iota
	Read
)

// Target 是最近失败的产品或设备。探测以该对象为准，覆盖分片故障。
type Target struct{ TenantID, ID uuid.UUID }

// Options 控制依赖熔断行为。Window 非零时按滑动窗口累计，RecoveryWrites 仅 TDengine 启用。
// OnChange 在状态变迁时顺序调用，不可反调此熔断器。
type Options struct {
	Clock                               clock.Clock
	Failures, Successes, RecoveryWrites int
	Window, Interval, MaxInterval       time.Duration
	OnChange                            func(State)
}

// Breaker 可被多个分区和消费者并发观测，Run 只由一个组件驱动。
type Breaker struct {
	opts                 Options
	mu                   sync.Mutex
	state                State
	failures             [2]int
	successes, recovered int
	recent               []time.Time
	interval             time.Duration
	target               Target
	wake                 chan struct{}
}

// New 创建关闭状态的熔断器。
func New(opts Options) *Breaker {
	if opts.MaxInterval < opts.Interval {
		opts.MaxInterval = opts.Interval
	}
	return &Breaker{opts: opts, interval: opts.Interval, wake: make(chan struct{}, 1)}
}

// State 返回状态快照。
func (b *Breaker) State() State { b.mu.Lock(); defer b.mu.Unlock(); return b.state }

// IsOpen 表示此时应暂停拉取。
func (b *Breaker) IsOpen() bool { return b.State() == Open }

// Trip 用于启动时已有明确不可用结论的依赖。
func (b *Breaker) Trip() { b.mu.Lock(); defer b.mu.Unlock(); b.trip() }

func (b *Breaker) change(state State) {
	b.state = state
	if b.opts.OnChange != nil {
		b.opts.OnChange(state)
	}
}

func (b *Breaker) backoff() {
	b.interval += min(b.interval, b.opts.MaxInterval-b.interval)
}

func (b *Breaker) trip() {
	if b.state == Open {
		return
	}
	if b.state == Recovering {
		b.backoff()
	}
	b.successes, b.recovered = 0, 0
	b.change(Open)
	select {
	case b.wake <- struct{}{}:
	default:
	}
}

func (b *Breaker) close() {
	b.successes, b.recovered = 0, 0
	b.failures = [2]int{}
	b.recent = nil
	b.interval = b.opts.Interval
	b.change(Closed)
}

// Failure 仅计入整体不可用或超时；返回 true 表示已打开，在途消息应留在本地续期。
func (b *Breaker) Failure(op Operation, target Target) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.target = target
	if b.state != Closed {
		b.trip()
		return true
	}
	n := 0
	if b.opts.Window == 0 {
		b.failures[op]++
		n = b.failures[op]
	} else {
		now := b.opts.Clock.Now()
		cutoff := now.Add(-b.opts.Window)
		b.recent = slices.DeleteFunc(b.recent, func(t time.Time) bool { return t.Before(cutoff) })
		b.recent = append(b.recent, now)
		n = len(b.recent)
	}
	if n >= b.opts.Failures {
		b.trip()
	}
	return b.state == Open
}

// Success 只清除本类操作的连续失败数，不影响滑动窗口。
func (b *Breaker) Success(op Operation) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failures[op] = 0
	if b.state == Recovering && op == Write {
		b.recovered++
		if b.recovered >= b.opts.RecoveryWrites {
			b.close()
		}
	}
}

func (b *Breaker) probeResult(success bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !success {
		b.successes = 0
		b.backoff()
		return
	}
	b.successes++
	if b.successes < b.opts.Successes {
		return
	}
	if b.opts.RecoveryWrites > 0 {
		b.change(Recovering)
	} else {
		b.close()
	}
}

func (b *Breaker) schedule() (time.Duration, Target) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.interval, b.target
}

// Run 仅在熔断打开时探测；探测本身的超时由依赖适配器控制。
func (b *Breaker) Run(ctx context.Context, probe func(context.Context, Target) error) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-b.wake:
		}
		for b.IsOpen() {
			interval, _ := b.schedule()
			timer := b.opts.Clock.NewTimer(interval)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil
			case <-timer.C():
				_, target := b.schedule()
				success := probe(ctx, target) == nil
				if ctx.Err() == nil {
					b.probeResult(success)
				}
			}
		}
	}
}
