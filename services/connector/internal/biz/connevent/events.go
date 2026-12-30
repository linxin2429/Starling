package connevent

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/biz/uplink"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

// Events 分别限制节点建立会话、首次发布上线、首次发布离线的速率。
type Events struct {
	mu                           sync.Mutex
	tails                        map[biz.Key]*Pair
	reserve, connect, disconnect *limiter
	total, drainRate             int
	draining                     bool
	count                        atomic.Int64
	changed                      chan struct{}
	budget                       *uplink.Budget
	commits                      *uplink.Partitions
	pub                          biz.Publisher
	clock                        clock.Clock
	timeout                      time.Duration
	tasks                        *biz.Tasks
	log                          *telemetry.Logger
}

// New 使用与普通上行相同的分区可用性判定，但为连接事件分配独立在途预算。
func New(cfg conf.ConnEvents, partitions int, timeout time.Duration, commits *uplink.Partitions,
	pub biz.Publisher, clk clock.Clock, tasks *biz.Tasks, log *telemetry.Logger,
) *Events {
	limit := func(slot func(int) bool) *limiter { return newLimiter(partitions, cfg.TotalRate, slot, clk, tasks) }
	budget := uplink.NewBudget(cfg.Inflight, partitions)
	return &Events{
		tails:   make(map[biz.Key]*Pair),
		reserve: limit(func(int) bool { return true }), connect: limit(budget.Try), disconnect: limit(budget.Try),
		total: cfg.TotalRate, drainRate: cfg.DrainRate, changed: make(chan struct{}, 1), budget: budget,
		commits: commits, pub: pub, clock: clk, timeout: timeout, tasks: tasks, log: log,
	}
}

// SetNodes 在续约后按当前存活节点数重算每节点份额。
func (e *Events) SetNodes(live int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := max(1, e.total/max(1, live))
	e.reserve.setRate(n)
	e.connect.setRate(n)
	if e.draining {
		n = max(n, e.drainRate)
	}
	e.disconnect.setRate(n)
}

// BeginDrain 只提升计划摘流时的离线额度。续约与摘流共用锁，不能覆盖对方的更新。
func (e *Events) BeginDrain() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.draining = true
	e.disconnect.setRate(max(e.connect.bucket.Burst(), e.drainRate))
}

// Reaped 永久取消旧进程的摘流额度，即使它稍后才开始关闭本地连接。
func (e *Events) Reaped() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.drainRate = 0
	e.disconnect.setRate(e.connect.bucket.Burst())
}

// Admit 在登记前等待本节点建立会话的令牌，停顿或积压分区拒绝新连接。
// 返回的释放函数只在申请了恢复探测时持有名额。
func (e *Events) Admit(ctx context.Context, d biz.Device) (func(), biz.Result) {
	part := e.pub.Partition(d.DeviceID)
	release, ok := e.commits.Reserve(part)
	if !ok {
		return nil, biz.UplinkUnavailable
	}
	if !e.reserve.take(ctx, part, nil) {
		release()
		return nil, biz.Overloaded
	}
	return release, biz.Accepted
}

// Pair 在会话成功登记时排定顺序，即使未能发送 CONNACK 也有一个离线位置。
type Pair struct {
	events        *Events
	key           biz.Key
	previous      <-chan struct{}
	done, promote chan struct{}
}

// Open 必须按本节点同一 ClientId 的登记顺序调用。前一会话尚未断开时也可登记新会话。
func (e *Events) Open(key biz.Key) *Pair {
	p := &Pair{events: e, key: key, done: make(chan struct{}), promote: make(chan struct{})}
	e.mu.Lock()
	defer e.mu.Unlock()
	if prev := e.tails[key]; prev != nil {
		close(prev.promote)
		p.previous = prev.done
	}
	e.tails[key] = p
	return p
}

// Connected 在 CONNACK 写出后调用一次。超时仅触发断开，连接事件仍重试到确认或节点退出。
func (p *Pair) Connected(ctx context.Context, event *biz.Envelope, onTimeout func()) {
	confirmed := make(chan struct{})
	p.enqueue(ctx, event, confirmed, nil)
	p.previous = confirmed
	e := p.events
	e.tasks.Go(func() {
		timer := e.clock.NewTimer(max(0, e.timeout-e.clock.Since(event.Message.Received)))
		defer timer.Stop()
		select {
		case <-confirmed:
		case <-e.tasks.Done():
		case <-timer.C():
			onTimeout()
		}
	})
}

// Disconnected 追加一次离线事件，确认后才能执行 release。失败时仅重试清理，不重复发布。
func (p *Pair) Disconnected(ctx context.Context, event *biz.Envelope,
	release func(context.Context) error,
) {
	p.enqueue(ctx, event, p.done, release)
}

func (p *Pair) enqueue(ctx context.Context, event *biz.Envelope, confirmed chan struct{},
	release func(context.Context) error,
) {
	ctx = context.WithoutCancel(ctx)
	previous := p.previous
	e := p.events
	part := e.pub.Partition(event.Session.DeviceID)
	e.count.Add(1)
	e.commits.Pending(part, 1)
	e.tasks.Go(func() {
		if previous != nil {
			select {
			case <-previous:
			case <-e.tasks.Done():
				return
			}
		}
		if !p.submit(ctx, event, part) {
			return
		}
		e.commits.Pending(part, -1)
		close(confirmed)
		if event.Kind == biz.DisconnectEvent {
			e.remove(p)
			if !e.cleanup(ctx, release) {
				return
			}
		}
		e.count.Add(-1)
		select {
		case e.changed <- struct{}{}:
		default:
		}
	})
}

func (e *Events) remove(p *Pair) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.tails[p.key] == p {
		delete(e.tails, p.key)
	}
}

func (p *Pair) submit(ctx context.Context, event *biz.Envelope, part int) bool {
	e := p.events
	gate := e.connect
	if event.Kind == biz.DisconnectEvent {
		gate = e.disconnect
	}
	// 重试不再取令牌，只重新取得名额。
	if !gate.take(ctx, part, p.promote) {
		return false
	}
	for delay := 100 * time.Millisecond; ; delay = min(2*delay, 5*time.Second) {
		future := e.pub.Publish(ctx, event)
		select {
		case err := <-future:
			e.budget.Release(part)
			e.commits.Observe(part, err)
			if err == nil {
				return true
			}
			e.log.Failure(ctx, "connection_publish", err)
		case <-e.tasks.Done():
			e.budget.Release(part)
			return false
		}
		if !biz.Delay(ctx, e.clock, delay, e.tasks.Done()) || !e.budget.Acquire(ctx, part, e.tasks.Done()) {
			return false
		}
	}
}

func (e *Events) cleanup(ctx context.Context, release func(context.Context) error) bool {
	for delay := 100 * time.Millisecond; ; delay = min(2*delay, 5*time.Second) {
		err := release(ctx)
		if err == nil {
			return true
		}
		e.log.Failure(ctx, "release", err)
		if !biz.Delay(ctx, e.clock, delay, e.tasks.Done()) {
			return false
		}
	}
}

// Wait 等待全部已入队的连接事件及其对应的注册表清理。超时时仍保留租约供回收者识别。
func (e *Events) Wait(ctx context.Context) error {
	for e.count.Load() != 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-e.changed:
		}
	}
	return nil
}
