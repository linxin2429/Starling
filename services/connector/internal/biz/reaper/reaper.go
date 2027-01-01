// Package reaper 在节点租约过期后补发离线信封，保留发布失败或无法解码的会话，等待下一轮处理。
package reaper

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

// Registry 提供节点和会话索引。Tombstone 在墓碑由副本确认落盘后才返回 true。
// ReleaseReaped 逐条原子核对所属节点和代次，按结果清理该节点的索引成员。
type Registry interface {
	Observe(ctx context.Context) ([]biz.Lease, error)
	Tombstone(ctx context.Context, node string) (bool, error)
	Scan(ctx context.Context, node string, cursor uint64) ([]string, uint64, error)
	LookupMany(ctx context.Context, keys []biz.Key) ([]biz.Lookup, error)
	ReleaseReaped(ctx context.Context, node string, confirmed []biz.Session, stale []biz.Key) (int, error)
	FinishReaping(ctx context.Context, node string) (int64, error)
}

// Publisher 使用会话快照和索引中的租约到期时间异步发布离线信封。每个结果通道只返回一次确认。
type Publisher interface {
	PublishReaped(ctx context.Context, s biz.Session, expired time.Time) <-chan error
}

// Elector 在任期结束时取消回调的上下文，并等待回调退出。
type Elector interface {
	Run(ctx context.Context, onElected func(context.Context) error) error
}

// Dependencies 是回收者所用的端口和进程级基础设施。
type Dependencies struct {
	Registry  Registry
	Publisher Publisher
	Elector   Elector
	Clock     clock.Clock
	Logger    *telemetry.Logger
	Metrics   *telemetry.Metrics
}

// Reaper 在所有节点独立观察租约，仅在选举任期中写墓碑并回收会话。
type Reaper struct {
	cfg  conf.Reaper
	ttl  time.Duration
	deps Dependencies
}

// New 用节点租约的 TTL 作为连续可读的最短观察期。
func New(cfg conf.Reaper, leaseTTL time.Duration, deps Dependencies) *Reaper {
	return &Reaper{cfg: cfg, ttl: leaseTTL, deps: deps}
}

// Run 持续观察全部租约。等待发布确认或重新选主期间，观察任务仍按时刷新。
func (r *Reaper) Run(ctx context.Context) error {
	if r.ttl <= 0 || r.cfg.Interval <= 0 || r.cfg.Rate <= 0 || r.cfg.Inflight <= 0 {
		return errors.New("reaper: 租约、观察周期、速率和在途限制必须为正")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	w := &watch{changed: make(chan struct{}, 1)}
	var group errgroup.Group
	group.Go(func() error {
		r.observe(ctx, w)
		return nil
	})
	group.Go(func() error {
		defer cancel()
		err := r.deps.Elector.Run(ctx, func(term context.Context) error {
			r.lead(term, w)
			return nil
		})
		if err != nil && !errors.Is(err, ctx.Err()) {
			return fmt.Errorf("reaper: 选主: %w", err)
		}
		return nil
	})
	return group.Wait()
}

// 观察结果发布后只读。任期切换时仍可立即取得最近一轮，不依赖上个任期消费通知的顺序。
type watch struct {
	current atomic.Pointer[round]
	changed chan struct{}
}

type round struct {
	expired  int
	order    []string
	eligible map[string]biz.Lease
}

func (r *Reaper) observe(ctx context.Context, w *watch) {
	ticker := r.deps.Clock.NewTicker(r.cfg.Interval)
	defer ticker.Stop()
	var since map[string]time.Time
	for ctx.Err() == nil {
		next, starts := r.inspect(ctx, since)
		since = starts
		w.current.Store(next)
		select {
		case w.changed <- struct{}{}:
		default:
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C():
		}
	}
}

// inspect 记录的是连续读成功的时间，包括租约存在的时段。某个键出错只丢弃该键的起点，
// 索引不可读时全部重置。节点不再出现在索引中时也不保留过时的观察历史。
func (r *Reaper) inspect(ctx context.Context, since map[string]time.Time) (*round, map[string]time.Time) {
	leases, err := r.deps.Registry.Observe(ctx)
	if err != nil {
		r.deps.Logger.Failure(ctx, "reaper_index", err)
		return nil, nil
	}
	now := r.deps.Clock.Now()
	next := &round{eligible: make(map[string]biz.Lease)}
	starts := make(map[string]time.Time, len(leases))
	for _, lease := range leases {
		if lease.Err != nil {
			r.deps.Logger.Failure(ctx, "reaper_lease", lease.Err)
			continue
		}
		start, ok := since[lease.Node]
		if !ok {
			start = now
		}
		starts[lease.Node] = start
		if lease.Alive || !lease.Expires.Before(now) {
			continue
		}
		next.expired++
		if lease.Reaped || now.Sub(start) >= r.ttl {
			next.eligible[lease.Node] = lease
			next.order = append(next.order, lease.Node)
		}
	}
	return next, starts
}

func (r *Reaper) lead(ctx context.Context, w *watch) {
	defer r.deps.Metrics.ExpiredNodes.Set(0)
	var last *round
	var budget allowance
	for ctx.Err() == nil {
		current := w.current.Load()
		if current != nil && current != last {
			last = current
			r.deps.Metrics.ExpiredNodes.Set(float64(current.expired))
			r.process(ctx, w, current, &budget)
		}
		select {
		case <-ctx.Done():
			return
		case <-w.changed:
		}
	}
}

func (r *Reaper) process(ctx context.Context, w *watch, current *round, budget *allowance) {
	for _, node := range current.order {
		// 前一节点的清理可持续数十秒。写下一份墓碑前复核最新观测，不能跨过期间发生的读取错误。
		latest := w.current.Load()
		if ctx.Err() != nil || latest == nil {
			return
		}
		lease, ok := latest.eligible[node]
		if !ok || !lease.Expires.Equal(current.eligible[node].Expires) {
			continue
		}
		// 观测到的墓碑可能只写入了主节点，换主后会丢失。每轮清理之前都重新确认，不能据此跳过。
		if !r.tombstone(ctx, node) {
			continue
		}
		remaining, err := r.drain(ctx, lease, budget)
		if err != nil {
			if ctx.Err() == nil {
				r.deps.Logger.Failure(ctx, "reaper_scan", err)
			}
			continue
		}
		if remaining == 0 {
			r.deps.Metrics.ExpiredNodes.Dec()
		}
	}
}

func (r *Reaper) tombstone(ctx context.Context, node string) bool {
	written, err := r.deps.Registry.Tombstone(ctx, node)
	if err != nil {
		r.deps.Logger.Failure(ctx, "reaper_tombstone", err)
		return false
	}
	return written
}
