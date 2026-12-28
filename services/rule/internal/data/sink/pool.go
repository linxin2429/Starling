package sink

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

// Gauges 按所有租户的最大积压和断路总量聚合，不以租户名或目标名为标签。
type Gauges interface {
	SinkOldest(stage string, age time.Duration)
	SinkBudget(scope, unit string, ratio float64)
	SinkCircuits(state string, n int)
}

// Pool 只持有本角色可用的依赖，所有后台工作都归属于应用的停止上下文。
type Pool struct {
	publisher *Store
	worker    *biz.Worker
	ready     <-chan struct{}
	logger    *slog.Logger
	clock     clock.Clock
	gauges    Gauges
	heartbeat atomic.Int64
}

// NewPublisherPool 为 eval 构造独立的逐组发布与清理循环。
func NewPublisherPool(s *Store, logger *slog.Logger, gauges Gauges) *Pool {
	return &Pool{publisher: s, logger: logger, clock: s.Clock, gauges: gauges}
}

// NewDeliveryPool 为单组外发实例构造正式发送和独立试连池。
func NewDeliveryPool(w *biz.Worker, logger *slog.Logger, ready <-chan struct{}) *Pool {
	return &Pool{worker: w, logger: logger, clock: w.Clock, ready: ready}
}

// Name 返回工作组件名。
func (p *Pool) Name() string {
	if p.publisher != nil {
		return "rule-sink-publisher"
	}
	return "rule-sink-worker"
}

// Check 在首次成功进入调度前以及调度停滞后关闭就绪。
func (p *Pool) Check(context.Context) error {
	at := p.heartbeat.Load()
	if at == 0 || p.clock.Since(time.Unix(0, at)) > time.Minute {
		return biz.ErrUnavailable
	}
	return nil
}

func (p *Pool) beat() { p.heartbeat.Store(p.clock.Now().UnixNano()) }

func (p *Pool) warn(ctx context.Context, stage string, err error) {
	if err != nil && ctx.Err() == nil && p.logger != nil {
		p.logger.WarnContext(ctx, "转发后台工作暂未完成", "stage", stage, "reason", errorx.ReasonOf(err))
	}
}

// Run 只在消费者实际就绪后开始发送，退出时等待所有在途写入终止。
func (p *Pool) Run(ctx context.Context) error {
	defer p.heartbeat.Store(0)
	group, ctx := errgroup.WithContext(ctx)
	if p.publisher != nil {
		groups := map[string][]string{}
		for tenant, r := range p.publisher.Registry {
			groups[r.Group] = append(groups[r.Group], tenant)
		}
		for _, tenants := range groups {
			slices.Sort(tenants)
			group.Go(func() error { return p.publish(ctx, tenants) })
		}
		group.Go(func() error { return p.maintain(ctx) })
		if len(p.publisher.Repairs) > 0 {
			group.Go(func() error {
				for ctx.Err() == nil {
					p.repair(ctx)
					p.wait(ctx, 5*time.Second)
				}
				return nil
			})
		}
	} else {
		select {
		case <-ctx.Done():
			return nil
		case <-p.ready:
		}
		group.Go(func() error { return p.deliver(ctx, false, 62) })
		group.Go(func() error { return p.deliver(ctx, true, 2) })
	}
	return group.Wait()
}

// 空闲时轮询次数逐步收敛，繁忙时立即开始下一轮。一轮每租户最多领取一条，无单一目标的热循环。
func (p *Pool) pause(ctx context.Context, delay time.Duration, busy bool) time.Duration {
	if busy {
		return 0
	}
	delay = min(time.Second, max(100*time.Millisecond, delay*2))
	p.wait(ctx, delay)
	return delay
}

func (p *Pool) wait(ctx context.Context, d time.Duration) {
	timer := p.clock.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C():
	}
}

func (p *Pool) deliver(ctx context.Context, probe bool, limit int) error {
	list := slices.Sorted(maps.Keys(p.worker.Registry))
	sem := make(chan struct{}, limit)
	var active errgroup.Group
	var idle time.Duration
	for ctx.Err() == nil {
		p.beat()
		busy := false
		for _, tenant := range list {
			select {
			case <-ctx.Done():
				return active.Wait()
			case sem <- struct{}{}:
			}
			claim, cancel := context.WithTimeout(ctx, 2*time.Second)
			lease, ok, err := p.worker.Store.Claim(claim, tenant, probe)
			cancel()
			if err != nil || !ok {
				<-sem
				p.warn(ctx, "claim", err)
				continue
			}
			busy = true
			active.Go(func() error {
				defer func() { <-sem }()
				p.warn(ctx, "deliver", p.worker.Process(ctx, tenant, probe, lease))
				return nil
			})
		}
		idle = p.pause(ctx, idle, busy)
	}
	return active.Wait()
}

type publishTurn struct {
	busy, full, missed, ack atomic.Bool
}

func (t *publishTurn) observe(result string) {
	switch result {
	case "ok":
		t.ack.Store(true)
		t.busy.Store(true)
	case "target_full", "expired":
		t.busy.Store(true)
	case "stream_full":
		t.full.Store(true)
	case "timeout", "error":
		t.missed.Store(true)
	}
}

type publishHealth struct {
	lastFailure time.Time
	degraded    bool
}

func (h *publishHealth) update(t *publishTurn, now time.Time) {
	if t.ack.Load() {
		h.lastFailure = time.Time{}
		h.degraded = false
	} else if t.missed.Load() && h.lastFailure.IsZero() {
		h.lastFailure = now
	}
	overdue := !h.lastFailure.IsZero() && now.Sub(h.lastFailure) >= 10*time.Second
	h.degraded = h.degraded || t.full.Load() || overdue
}

type rotations struct {
	tenants []string
	cursors []string
	next    int
}

// 共享异常时每轮只允许整组探测一个非空租户，确认后才恢复并行，起点轮换以免故障租户饿死同组其他目标。
func (p *Pool) runTurn(ctx context.Context, r *rotations, probing bool) (*publishTurn, error) {
	turn := new(publishTurn)
	one := func(i int) bool {
		job, cancel := context.WithTimeout(ctx, 4*time.Second)
		defer cancel()
		after, result, err := p.publisher.PublishOne(job, r.tenants[i], r.cursors[i])
		r.cursors[i] = after
		turn.observe(result)
		p.warn(ctx, "publish", err)
		return result != "" || err != nil
	}
	var current errgroup.Group
	current.SetLimit(8)
	for j := range r.tenants {
		if ctx.Err() != nil || turn.full.Load() {
			break
		}
		if probing {
			i := r.next
			r.next = (r.next + 1) % len(r.tenants)
			if one(i) {
				break
			}
			continue
		}
		current.Go(func() error {
			if !turn.full.Load() {
				one(j)
			}
			return nil
		})
	}
	return turn, current.Wait()
}

func (p *Pool) publish(ctx context.Context, tenants []string) error {
	var idle time.Duration
	var health publishHealth
	var refresh, checkIdle time.Time
	r := rotations{tenants: tenants, cursors: make([]string, len(tenants))}
	for ctx.Err() == nil {
		turn, err := p.runTurn(ctx, &r, health.degraded)
		if err != nil {
			return err
		}
		now := p.clock.Now()
		was := health.degraded
		health.update(turn, now)
		recovering := false
		if !now.Before(checkIdle) && !turn.busy.Load() && !turn.missed.Load() && !turn.full.Load() {
			checkIdle = now.Add(30 * time.Second)
			recovering = p.recovered(ctx, tenants)
			if recovering {
				health = publishHealth{}
			}
		}
		if recovering || was != health.degraded || (health.degraded || turn.ack.Load()) && !now.Before(refresh) {
			p.pressure(ctx, tenants, health.degraded)
			refresh = now.Add(5 * time.Second)
		}
		if health.degraded {
			idle = min(30*time.Second, max(time.Second, idle*2))
			p.wait(ctx, idle)
		} else {
			idle = p.pause(ctx, idle, turn.busy.Load())
		}
	}
	return nil
}

// 重启或故障期间所有指针终止后，可能没有下一笔发布确认可解除暂停。
// 仅在整组无待发布工作且流身份和余量可验证时解除依赖异常，租户和目标仍须各自低于低水位。
func (p *Pool) recovered(ctx context.Context, tenants []string) bool {
	if p.publisher.streamAvailable == nil || len(tenants) == 0 {
		return false
	}
	job, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	suspended := false
	for _, tenant := range tenants {
		pending, paused, err := p.publisher.pressureStatus(job, tenant)
		if err != nil || pending {
			p.warn(ctx, "pressure", err)
			return false
		}
		suspended = suspended || paused
	}
	if !suspended {
		return false
	}
	available, err := p.publisher.streamAvailable(job, p.publisher.Registry[tenants[0]])
	p.warn(ctx, "pressure", err)
	return err == nil && available
}

func (p *Pool) pressure(ctx context.Context, tenants []string, degraded bool) {
	for _, tenant := range tenants {
		if ctx.Err() != nil {
			return
		}
		job, cancel := context.WithTimeout(ctx, time.Second)
		err := p.publisher.Backpressure(job, tenant, degraded)
		cancel()
		p.warn(ctx, "pressure", err)
	}
}

func (p *Pool) maintain(ctx context.Context) error {
	tenants := slices.Sorted(maps.Keys(p.publisher.Registry))
	for ctx.Err() == nil {
		p.beat()
		var summary backlog
		for _, tenant := range tenants {
			if ctx.Err() != nil {
				break
			}
			job, cancel := context.WithTimeout(ctx, 5*time.Second)
			p.warn(ctx, "cleanup", p.publisher.Sweep(job, tenant))
			p.warn(ctx, "snapshot", p.publisher.measure(job, tenant, &summary))
			cancel()
			p.beat()
		}
		if p.gauges != nil {
			summary.report(p.gauges)
		}
		p.wait(ctx, 5*time.Second)
	}
	return nil
}
