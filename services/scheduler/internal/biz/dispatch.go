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
		DeleteReceipts(context.Context, uuid.UUID, []uuid.UUID) (int64, error)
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
	var purged ShardStats
	var g errgroup.Group
	g.Go(func() error { purged = d.cleanup(ctx, shard); return nil })
	g.Go(func() error { d.stats(ctx, shard); return nil })
	stats := d.dispatch(ctx, shard, l, wake)
	// 两个后台任务把可重试故障留到下一轮，取消是唯一退出路径。
	_ = g.Wait()
	d.mu.Lock()
	delete(d.wake, shard)
	d.mu.Unlock()
	stats.Purged, stats.RequestsPurged = purged.Purged, purged.RequestsPurged
	return stats
}

func (d *Dispatcher) dispatch(ctx context.Context, shard int, l Lease, wake <-chan struct{}) ShardStats {
	var stats ShardStats
	var nextError time.Time
	failures := 0
	for ctx.Err() == nil {
		round := sweep{shard: shard, lease: l, stats: &stats}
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
		// 截止时间和下次到期时间来自主库，两轮间隔在本地计时，避免时钟偏差放大等待。
		if round.hasNext {
			interval = min(interval, round.next.Sub(round.cutoff))
		}
		// 两轮至少间隔 100ms。近端提示可提前唤醒，但不能跳过最小间隔。
		wait(ctx, d.opts.Clock, d.opts.Clock.Until(round.started.Add(minInterval)), nil)
		wait(ctx, d.opts.Clock, d.opts.Clock.Until(round.started.Add(interval)), wake)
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

// DuePage 保留复核前的候选数和末项。即使所有候选失效，后续页仍有可能包含到期行。
type DuePage struct {
	Cutoff      time.Time
	LocalCutoff time.Time // 仅首页返回主库取时请求的本地往返中点。
	Candidates  int
	Last        Cursor
	Rows        []*Timer
}

// 一轮内固定 cutoff。游标只取原始候选页的最后一行，与复核和投递结果无关。
type sweep struct {
	shard          int
	started        time.Time
	cutoff         time.Time
	localCutoff    time.Time
	lease          Lease
	stats          *ShardStats
	cursor         Cursor
	changed        bool
	earliestFailed time.Time
	next           time.Time
	hasNext        bool
}

// localDueAt 仅用取时请求估算时差，不计入等待投递槽或数据库连接的耗时。
// 登记时间由应用写入，不能再按主库时差偏移。
func (r *sweep) localDueAt(t *Timer) time.Time {
	fire := r.localCutoff.Add(t.FireAt.Sub(r.cutoff))
	if t.ScheduledAt.After(fire) {
		return t.ScheduledAt
	}
	return fire
}

func (r *sweep) failed(t *Timer) {
	if due := r.localDueAt(t); r.earliestFailed.IsZero() || due.Before(r.earliestFailed) {
		r.earliestFailed = due
	}
}

func (d *Dispatcher) scan(ctx context.Context, r *sweep) error {
	r.started = d.opts.Clock.Now()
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
	if r.changed {
		// 失效的候选可能换到游标之前。下一轮从头扫描，暂不推进水位或清索引。
		return nil
	}
	watermark := r.started
	if r.earliestFailed.IsZero() {
		if !d.degraded.Load() {
			if err := d.opts.Index.Trim(ctx, r.shard, r.cutoff); err != nil {
				d.opts.Metrics.IndexError("trim")
			}
		}
	} else if r.earliestFailed.Before(watermark) {
		watermark = r.earliestFailed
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
	page, err := d.opts.Due.ListDue(ctx, r.shard, r.cutoff, r.cursor, d.opts.BatchSize)
	if err != nil {
		return false, fmt.Errorf("读取到期定时器: %w", err)
	}
	if r.cursor.ID == uuid.Nil {
		r.cutoff, r.localCutoff = page.Cutoff, page.LocalCutoff
	}
	r.cursor = page.Last
	r.changed = r.changed || page.Candidates != len(page.Rows)
	more := page.Candidates == d.opts.BatchSize
	if len(page.Rows) == 0 {
		return more, nil
	}
	if err := r.lease.Verify(ctx); err != nil {
		return false, fmt.Errorf("校验分片租约: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	// 已经开始发布的页在让出租约时完成发布与条件标记。退出期间不再开始下一页。
	if err := d.publish(context.WithoutCancel(ctx), r, page.Rows); err != nil {
		return false, err
	}
	return more, nil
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
		d.opts.Metrics.FireDelay(ctx, max(0, ackAt.Sub(r.localDueAt(t))))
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
