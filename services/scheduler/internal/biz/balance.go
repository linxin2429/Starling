package biz

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/log"
)

// ManagerOptions 绑定副本名单、投递能力探测、分片与发件箱租约。
type ManagerOptions struct {
	Instance string
	Clock    clock.Clock
	Logger   *slog.Logger
	Metrics  ShardMetrics
	Members  Members
	Probe    DispatchProbe
	Leases   ShardLeases
	Relay    OutboxRelay
	Runner   ShardRunner
	Auditor  ShardAuditor
}

// Manager 管理分片、发件箱和每个任期的审计。
type Manager struct{ opts ManagerOptions }

// NewManager 创建分片管理组件。
func NewManager(o ManagerOptions) *Manager { return &Manager{opts: o} }

// Name 用于应用生命周期日志。
func (m *Manager) Name() string { return "scheduler-shards" }

// Target 按标识排序，将余数逐个分给排在前面的副本。名单不可用时不主动让出。
func Target(instance string, members []string) int {
	ids := slices.Clone(members)
	slices.Sort(ids)
	ids = slices.Compact(ids)
	i, ok := slices.BinarySearch(ids, instance)
	if !ok {
		return ShardCount
	}
	n := ShardCount / len(ids)
	if i < ShardCount%len(ids) {
		n++
	}
	return n
}

type balance struct {
	opts                     ManagerOptions
	group                    errgroup.Group
	mu                       sync.Mutex
	candidates               [ShardCount]*candidate
	relay                    *candidate
	target, excess, failures int
	compete                  bool
}

type candidate struct {
	cancel context.CancelFunc
	held   bool
	reason ReleaseReason
}

func (c *candidate) stop(reason ReleaseReason) {
	if c != nil && c.reason == "" {
		c.reason = reason
		c.cancel()
	}
}

// Run 保持独立的工作上下文，正常退出时先移出名单，完成交接准备后再取消各租约。
func (m *Manager) Run(ctx context.Context) error {
	b := &balance{opts: m.opts}
	work := context.WithoutCancel(ctx)
	ticker := b.opts.Clock.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		b.refresh(ctx, work)
		select {
		case <-ctx.Done():
		case <-ticker.C():
		}
	}
	b.shutdown(work)
	return b.group.Wait()
}

func (b *balance) refresh(ctx, work context.Context) {
	probe, cancel := context.WithTimeout(ctx, time.Second)
	err := b.opts.Probe.Check(probe)
	cancel()
	if ctx.Err() != nil {
		return
	}
	unsafeClock := errors.Is(err, ErrClockSkew)
	available := err == nil
	members, err := b.opts.Members.Refresh(ctx, available)
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		b.opts.Metrics.IndexError("members")
		members = nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.compete = available
	if !available {
		b.failures++
		b.excess = 0
		b.stopPending(DispatchUnavailable)
		if unsafeClock || (b.failures >= 3 && b.peers(members)) {
			b.stopAll(DispatchUnavailable)
		}
		return
	}
	b.failures = 0
	b.target = Target(b.opts.Instance, members)
	if b.relay == nil {
		b.startRelay(work)
	}
	b.reconcile(work)
}

func (b *balance) peers(members []string) bool {
	return slices.ContainsFunc(members, func(id string) bool { return id != b.opts.Instance })
}

// 以下状态转换在 mu 内执行。网络 I/O、审计与投递从不持有该锁。
func (b *balance) reconcile(work context.Context) {
	held := b.held()
	if held >= b.target {
		b.stopPending(Rebalanced)
	}
	if held > b.target {
		b.excess++
		if b.excess >= 3 {
			b.giveUp(min(2, held-b.target))
		}
		return
	}
	b.excess = 0
	if held == b.target {
		return
	}
	for shard, c := range b.candidates {
		if c == nil {
			b.startCandidate(work, shard)
		}
	}
}

func (b *balance) held() int {
	n := 0
	for _, c := range b.candidates {
		if c != nil && c.held && c.reason == "" {
			n++
		}
	}
	return n
}

func (b *balance) stopPending(reason ReleaseReason) {
	for _, c := range b.candidates {
		if c != nil && !c.held {
			c.stop(reason)
		}
	}
}

func (b *balance) stopAll(reason ReleaseReason) {
	for _, c := range b.candidates {
		c.stop(reason)
	}
	b.relay.stop(reason)
}

func (b *balance) giveUp(n int) {
	for _, c := range b.candidates {
		if c != nil && c.held && c.reason == "" {
			c.stop(Rebalanced)
			n--
			if n == 0 {
				return
			}
		}
	}
}

func (b *balance) startRelay(work context.Context) {
	ctx, cancel := context.WithCancel(work)
	b.relay = &candidate{cancel: cancel}
	b.group.Go(func() error {
		defer cancel()
		err := b.opts.Relay.Run(ctx)
		if err != nil && ctx.Err() == nil {
			b.opts.Logger.ErrorContext(ctx, "发件箱任务退出，下一轮重新竞选", log.Err(err))
		}
		b.mu.Lock()
		b.relay = nil
		b.mu.Unlock()
		return nil
	})
}

func (b *balance) startCandidate(work context.Context, shard int) {
	ctx, cancel := context.WithCancel(work)
	c := &candidate{cancel: cancel}
	b.candidates[shard] = c
	b.group.Go(func() error {
		defer cancel()
		err := b.opts.Leases.Contend(ctx, shard, func(ctx context.Context, l Lease) {
			if b.claim(c) {
				b.runTerm(ctx, c, shard, l)
			}
		})
		if err != nil && ctx.Err() == nil {
			b.opts.Logger.ErrorContext(ctx, "分片任务退出，下一轮重新竞选", slog.Int("shard", shard), log.Err(err))
		}
		b.mu.Lock()
		b.candidates[shard] = nil
		b.mu.Unlock()
		return nil
	})
}

func (b *balance) claim(c *candidate) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if c.reason != "" || !b.compete || b.held() >= b.target {
		c.stop(Rebalanced)
		return false
	}
	c.held = true
	if b.held() >= b.target {
		b.stopPending(Rebalanced)
	}
	return true
}

func (b *balance) runTerm(ctx context.Context, c *candidate, shard int, l Lease) {
	t := ShardTerm{Instance: b.opts.Instance, Shard: shard, Revision: l.Revision(), StartedAt: b.opts.Clock.Now()}
	logger := b.opts.Logger.With(slog.Int("shard", shard), slog.Uint64("revision", t.Revision))
	b.opts.Metrics.Watermark(shard, t.StartedAt)
	logger.InfoContext(ctx, "取得分片租约")
	acquired := b.recordAcquired(ctx, t, logger)
	var stats ShardStats
	if acquired {
		stats = b.opts.Runner.Run(ctx, shard, l)
	}
	b.opts.Metrics.Forget(shard)

	b.mu.Lock()
	c.held = false
	reason := c.reason
	if reason == "" {
		reason = LeaseLost
	}
	if !b.compete || b.held() >= b.target {
		c.stop(reason)
	}
	b.mu.Unlock()
	if acquired {
		// 释放审计限时，不让数据库不可用把交接拖到租约过期。
		auditCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 500*time.Millisecond)
		err := b.opts.Auditor.Released(auditCtx, t, reason, stats)
		cancel()
		if err != nil {
			logger.ErrorContext(ctx, "记录分片释放审计失败", log.Err(err))
		}
	}
	logger.InfoContext(ctx, "结束分片任期", slog.String("reason", string(reason)))
}

func (b *balance) recordAcquired(ctx context.Context, t ShardTerm, logger *slog.Logger) bool {
	for failures := 0; ctx.Err() == nil; failures++ {
		err := b.opts.Auditor.Acquired(ctx, t)
		if err == nil {
			return true
		}
		if failures == 0 && ctx.Err() == nil {
			logger.ErrorContext(ctx, "分片取得审计失败，暂停投递", log.Err(err))
		}
		wait(ctx, b.opts.Clock, backoff(failures), nil)
	}
	return false
}

func (b *balance) shutdown(work context.Context) {
	members, err := b.opts.Members.Refresh(work, false)
	if err != nil {
		b.opts.Metrics.IndexError("members")
	}
	b.mu.Lock()
	b.compete = false
	b.stopPending(Shutdown)
	b.mu.Unlock()
	if err == nil && b.peers(members) {
		wait(work, b.opts.Clock, 3*time.Second, nil)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.stopAll(Shutdown)
}
