package biz

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/log"
)

const (
	minInterval      = 100 * time.Millisecond
	normalInterval   = time.Second
	degradedInterval = 200 * time.Millisecond
)

// DispatchOptions 是投递、清理和统计的依赖与每个副本的并发预算。
type DispatchOptions struct {
	Clock     clock.Clock
	Logger    *slog.Logger
	Metrics   ShardMetrics
	Due       DueStore
	Publisher FirePublisher
	Index     NearIndex
	Repo      interface {
		DeleteEnded(context.Context, uuid.UUID, []uuid.UUID, time.Time) (int64, error)
	}
	Tx                     Transactor
	BatchSize, Concurrency int
	PublishTimeout         time.Duration
}

// Dispatcher 为每个任期运行一个投递循环，共享索引轮询和在途页数上限。
type Dispatcher struct {
	opts     DispatchOptions
	slots    chan struct{}
	degraded atomic.Bool

	mu   sync.Mutex
	wake map[int]chan struct{}
}

// NewDispatcher 创建每个进程共享的分片执行器。
func NewDispatcher(o DispatchOptions) *Dispatcher {
	return &Dispatcher{opts: o, slots: make(chan struct{}, o.Concurrency), wake: make(map[int]chan struct{})}
}

// RunIndex 每次用同一次流水线探测所有本地分片。首次失败后唤醒各分片切到 200ms 扫描。
func (d *Dispatcher) RunIndex(ctx context.Context) {
	ticker := d.opts.Clock.NewTicker(minInterval)
	defer ticker.Stop()
	var retryAt time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C():
			now := d.opts.Clock.Now()
			if now.Before(retryAt) {
				continue
			}
			if err := d.probe(ctx, now); err != nil {
				retryAt = now.Add(time.Second)
			}
		}
	}
}

func (d *Dispatcher) probe(ctx context.Context, now time.Time) error {
	d.mu.Lock()
	shards := make([]int, 0, len(d.wake))
	for shard := range d.wake {
		shards = append(shards, shard)
	}
	d.mu.Unlock()
	if len(shards) == 0 {
		return nil
	}
	due, err := d.opts.Index.Due(ctx, shards, now)
	degraded := err != nil
	changed := d.degraded.Swap(degraded) != degraded
	if err != nil {
		d.opts.Metrics.IndexError("due")
	}
	if changed {
		d.opts.Metrics.IndexDegraded(degraded)
		if err != nil {
			due = shards
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, shard := range due {
		select {
		case d.wake[shard] <- struct{}{}:
		default:
		}
	}
	return err
}

// Run 在租约期内并行执行扫描、清理和统计，取消后等已开始发布的一页完成。
func (d *Dispatcher) Run(ctx context.Context, shard int, l Lease) ShardStats {
	wake := make(chan struct{}, 1)
	d.mu.Lock()
	d.wake[shard] = wake
	d.mu.Unlock()
	var purged int64
	var g errgroup.Group
	g.Go(func() error { purged = d.cleanup(ctx, shard); return nil })
	g.Go(func() error { d.stats(ctx, shard); return nil })
	stats := d.dispatch(ctx, shard, l, wake)
	// 两个后台任务把可重试故障留到下一轮，取消是唯一退出路径。
	_ = g.Wait()
	d.mu.Lock()
	delete(d.wake, shard)
	d.mu.Unlock()
	stats.Purged = purged
	return stats
}

func (d *Dispatcher) dispatch(ctx context.Context, shard int, l Lease, wake <-chan struct{}) ShardStats {
	var stats ShardStats
	var nextError time.Time
	failures := 0
	for ctx.Err() == nil {
		round := sweep{shard: shard, cutoff: d.opts.Clock.Now(), lease: l, stats: &stats}
		err := d.scan(ctx, &round)
		if ctx.Err() != nil {
			break
		}
		if err != nil {
			if now := d.opts.Clock.Now(); !now.Before(nextError) {
				d.opts.Logger.ErrorContext(ctx, "分片投递失败，保留待投递行", slog.Int("shard", shard), log.Err(err))
				nextError = now.Add(time.Minute)
			}
			wait(ctx, d.opts.Clock, backoff(failures), nil)
			failures++
			continue
		}
		failures = 0
		interval := normalInterval
		if d.degraded.Load() {
			interval = degradedInterval
		}
		until := round.cutoff.Add(interval)
		if round.hasNext && round.next.Before(until) {
			until = round.next
		}
		// 两轮至少间隔 100ms。近端提示可提前唤醒，但不能跳过最小间隔。
		wait(ctx, d.opts.Clock, d.opts.Clock.Until(round.cutoff.Add(minInterval)), nil)
		wait(ctx, d.opts.Clock, d.opts.Clock.Until(until), wake)
	}
	return stats
}

func wait(ctx context.Context, c clock.Clock, d time.Duration, wake <-chan struct{}) {
	if d <= 0 || ctx.Err() != nil {
		return
	}
	timer := c.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C():
	case <-wake:
	}
}

func backoff(failures int) time.Duration {
	base := min(200*time.Millisecond<<min(failures, 5), 5*time.Second)
	// 只用于错开各分片的重试，不涉及安全随机数。
	return min(base, 4500*time.Millisecond) + rand.N(base/10) //nolint:gosec // G404：仅为重试间隔添加抖动。
}

// 一轮内固定 cutoff。游标只取读到的最后一行，与单条投递成功与否无关。
type sweep struct {
	shard          int
	cutoff         time.Time
	lease          Lease
	stats          *ShardStats
	cursor         Cursor
	earliestFailed time.Time
	next           time.Time
	hasNext        bool
}

func (r *sweep) failed(t *Timer) {
	if due := t.DueAt(); r.earliestFailed.IsZero() || due.Before(r.earliestFailed) {
		r.earliestFailed = due
	}
}

func (d *Dispatcher) scan(ctx context.Context, r *sweep) error {
	for {
		more, err := d.page(ctx, r)
		if err != nil {
			return err
		}
		if !more {
			break
		}
	}
	next, found, err := d.opts.Due.NextFireTime(ctx, r.shard)
	if err != nil {
		return fmt.Errorf("查询下个到期时间: %w", err)
	}
	r.next, r.hasNext = next, found
	watermark := r.earliestFailed
	if watermark.IsZero() {
		watermark = r.cutoff
		if !d.degraded.Load() {
			if err := d.opts.Index.Trim(ctx, r.shard, r.cutoff); err != nil {
				d.opts.Metrics.IndexError("trim")
			}
		}
	}
	d.opts.Metrics.Watermark(r.shard, watermark)
	return nil
}

func (d *Dispatcher) page(ctx context.Context, r *sweep) (bool, error) {
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case d.slots <- struct{}{}:
	}
	defer func() { <-d.slots }()
	rows, err := d.opts.Due.ListDue(ctx, r.shard, r.cutoff, r.cursor, d.opts.BatchSize)
	if err != nil {
		return false, fmt.Errorf("读取到期定时器: %w", err)
	}
	if len(rows) == 0 {
		return false, nil
	}
	if err := r.lease.Verify(ctx); err != nil {
		return false, fmt.Errorf("校验分片租约: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	// 已经开始发布的页在让出租约时完成发布与条件标记。退出期间不再开始下一页。
	if err := d.publish(context.WithoutCancel(ctx), r, rows); err != nil {
		return false, err
	}
	last := rows[len(rows)-1]
	r.cursor = Cursor{FireAt: last.FireAt, ID: last.ID}
	return len(rows) == d.opts.BatchSize, nil
}

func (d *Dispatcher) publish(ctx context.Context, r *sweep, rows []*Timer) error {
	pctx, cancel := context.WithTimeout(ctx, d.opts.PublishTimeout)
	results := d.opts.Publisher.Publish(pctx, rows)
	cancel()
	ackAt := d.opts.Clock.Now()
	if len(results) != len(rows) {
		return errors.New("到期发布结果条数错误")
	}
	refs := make([]FiredRef, 0, len(rows))
	var unavailable error
	var duplicates int
	for i, t := range rows {
		got := results[i]
		if got.Err != nil {
			r.failed(t)
			if got.Unavailable && unavailable == nil {
				unavailable = got.Err
			}
			continue
		}
		if got.Duplicate {
			duplicates++
		}
		refs = append(refs, FiredRef{ID: t.ID, FireID: t.FireID})
		d.opts.Metrics.FireDelay(ctx, max(0, ackAt.Sub(t.DueAt())))
	}
	failed := len(rows) - len(refs)
	r.stats.Failed += int64(failed)
	d.opts.Metrics.Fired(FireFailed, failed)
	d.opts.Metrics.Fired(FireDuplicate, duplicates)
	d.opts.Metrics.Fired(FirePublished, len(refs)-duplicates)
	if len(refs) > 0 {
		marked, err := d.opts.Due.MarkFired(ctx, refs, ackAt)
		if err != nil {
			return fmt.Errorf("标记已到期: %w", err)
		}
		r.stats.Fired += int64(len(marked))
		if len(marked) != len(refs) {
			d.unmarked(r, rows, results, marked)
		}
	}
	if unavailable != nil {
		return fmt.Errorf("到期流不可用: %w", unavailable)
	}
	return nil
}

func (d *Dispatcher) unmarked(r *sweep, rows []*Timer, results []FireResult, marked []uuid.UUID) {
	done := make(map[uuid.UUID]bool, len(marked))
	for _, id := range marked {
		done[id] = true
	}
	stale := 0
	for i, t := range rows {
		if results[i].Err == nil && !done[t.ID] {
			// 可能刚被覆盖，也可能只是被其他登记事务锁住。下一轮确认前保守地留下水位。
			stale++
			r.failed(t)
		}
	}
	d.opts.Metrics.Fired(FireStale, stale)
}
