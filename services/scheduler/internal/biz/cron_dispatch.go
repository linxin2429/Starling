package biz

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"
)

const (
	// MaxClockSkew 是分片竞争与持锁决定共同接受的最大主库时钟偏差。
	MaxClockSkew = time.Second

	cronInterval    = 250 * time.Millisecond
	cronPageSize    = 100
	cronTenantLimit = 20
)

// CronCandidate 仅含平台池读取的定位信息。决定前必须以应用账号取得实际快照。
type CronCandidate struct {
	ID, TenantID, ScheduleID uuid.UUID
	WakeAt                   time.Time
}

// CronSample 是一个分片内的活动进度及分区采样。无待发或无计划时相应时间为空。
type CronSample struct {
	Pending, Blocked, FuturePartitions int64
	Oldest, Due                        *time.Time
}

// CronMetrics 限定所有时序标签，资源身份仅可用于关联追踪。
type CronMetrics interface {
	CronDecision(owner string, policy Policy, result string)
	CronPublish(context.Context, string, FiredResult, time.Duration)
	CronPublishDuration(context.Context, time.Duration)
	CronSample(shard int, sample CronSample)
	CronOrphans(shard int, count int64)
	CronInspectionFailed(shard int, failed bool)
}

// CronScanner 只通过平台账号获取定位列和时间水位，租户数据由应用事务加载。
type CronScanner interface {
	Candidates(context.Context, int, time.Time, Cursor, int) ([]CronCandidate, error)
	ExpiredRequests(context.Context, int, time.Time, int) ([]EndedRef, error)
	Sample(context.Context, int, time.Time) (CronSample, error)
	Enumerate(context.Context, InspectionPage) ([]InspectionKey, error)
}

// CronWorkerOptions 为一次性定时器和日历分配互相独立的运行预算，二者复用同一分片租约。
type CronWorkerOptions struct {
	Once               ShardRunner
	Scan               CronScanner
	Maintenance        CronMaintenance
	Publisher          FirePublisher
	Metrics            CronMetrics
	Tracer             trace.Tracer
	PublishTimeout     time.Duration
	BatchSize, Batches int
	PlatformTenant     uuid.UUID
	SystemChecks       bool
	SystemRevision     int64
}

// CronWorker 在每轮任期内运行日历决定、条件确认和维护任务。
type CronWorker struct {
	*Calendar
	run                               CronWorkerOptions
	appSlots, scanSlots, publishSlots chan struct{}
}

// NewCronWorker 创建全副本共享的资源上限。调用方已校验发布并发和消息连接缓存。
func NewCronWorker(c *Calendar, o CronWorkerOptions) *CronWorker {
	return &CronWorker{
		Calendar: c, run: o, appSlots: make(chan struct{}, 4), scanSlots: make(chan struct{}, 2),
		publishSlots: make(chan struct{}, o.Batches),
	}
}

// Run 与原有的一次性循环并行，失去租约后不再为下一页申请资源。
func (w *CronWorker) Run(ctx context.Context, shard int, lease Lease) ShardStats {
	var stats ShardStats
	var purged int64
	var g errgroup.Group
	g.Go(func() error { stats = w.run.Once.Run(ctx, shard, lease); return nil })
	g.Go(func() error { purged = w.maintain(ctx, shard, lease); return nil })
	scanned := w.dispatchCron(ctx, shard, lease)
	// 任期子循环只在上下文取消时退出，临时故障均由各自的重试预算处理。
	_ = g.Wait()
	stats.CronScanned = scanned
	stats.RequestsPurged += purged
	return stats
}

func withSlot(ctx context.Context, slots chan struct{}, fn func() error) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case slots <- struct{}{}:
		defer func() { <-slots }()
		return fn()
	}
}

func (w *CronWorker) inTenant(ctx context.Context, tenant uuid.UUID, fn func(context.Context) error) error {
	return withSlot(ctx, w.appSlots, func() error { return w.opts.Tx.InTx(ctx, tenant, fn) })
}

func (w *CronWorker) dispatchCron(ctx context.Context, shard int, lease Lease) int64 {
	var nextLog time.Time
	var scanned int64
	failures := 0
	retries := make(map[uuid.UUID]tenantRetry)
	for ctx.Err() == nil {
		r := cronRound{shard: shard, lease: lease, cutoff: w.now(), counts: make(map[uuid.UUID]int), retries: retries}
		maps.DeleteFunc(retries, func(_ uuid.UUID, retry tenantRetry) bool {
			// 正常退避至多 5 秒。墙钟校正后，不能被异常未来的重试时刻长期挡住。
			return r.cutoff.Sub(retry.until).Abs() > 5*time.Second
		})
		err := w.round(ctx, &r)
		scanned += r.scanned
		if ctx.Err() != nil {
			break
		}
		if (err != nil || r.failed) && !w.now().Before(nextLog) {
			w.opts.Logger.ErrorContext(ctx, "周期调度失败，保留游标等待重试",
				slog.Int("shard", shard), slog.Bool("dependency", err != nil),
				slog.String("operation", r.operation), slog.String("tenant_id", r.errTenant.String()))
			nextLog = w.now().Add(time.Minute)
		}
		delay := min(cronInterval, w.opts.Clock.Until(r.cutoff.Add(cronInterval)))
		switch {
		case err != nil:
			delay = backoff(failures)
			failures++
		case r.backlog && r.progress:
			delay, failures = 0, 0
		case !r.progress && r.scanned > 0:
			// 锁竞争时打散重试，不涉及安全随机数。
			delay = (50 * time.Millisecond) + rand.N(150*time.Millisecond) //nolint:gosec // G404：非安全用途。
		default:
			failures = 0
		}
		wait(ctx, w.opts.Clock, delay, nil)
	}
	return scanned
}

type tenantRetry struct {
	until   time.Time
	attempt int
}

type cronRound struct {
	retries                   map[uuid.UUID]tenantRetry
	operation                 string
	errTenant                 uuid.UUID
	shard                     int
	lease                     Lease
	cutoff                    time.Time
	counts                    map[uuid.UUID]int
	scanned                   int64
	progress, backlog, failed bool
}

// 应用事务异常只退避当前租户。保留很短的重试历史，扫描失败或流整体不可用才退避整个分片。
func (r *cronRound) fail(tenant uuid.UUID, operation string, now time.Time) {
	if !r.failed {
		r.failed, r.errTenant, r.operation = true, tenant, operation
	}
	if r.retries == nil {
		r.retries = make(map[uuid.UUID]tenantRetry)
	}
	last, known := r.retries[tenant]
	if !known && len(r.retries) >= 2048 {
		return
	}
	r.retries[tenant] = tenantRetry{until: now.Add(backoff(last.attempt)), attempt: min(last.attempt+1, 5)}
}

func (r *cronRound) groups(rows []CronCandidate) map[uuid.UUID][]uuid.UUID {
	tenants := make(map[uuid.UUID][]uuid.UUID)
	r.scanned += int64(len(rows))
	for _, row := range rows {
		tenant := row.TenantID
		if r.retries[tenant].until.After(r.cutoff) {
			continue
		}
		if r.counts[tenant] >= cronTenantLimit {
			r.backlog = true
			continue
		}
		tenants[tenant] = append(tenants[tenant], row.ScheduleID)
	}
	return tenants
}

func (w *CronWorker) round(ctx context.Context, r *cronRound) error {
	var cursor Cursor
	for {
		var rows []CronCandidate
		err := withSlot(ctx, w.scanSlots, func() error {
			var err error
			rows, err = w.run.Scan.Candidates(ctx, r.shard, r.cutoff, cursor, cronPageSize)
			return err
		})
		if err != nil || len(rows) == 0 {
			return err
		}
		pending, err := w.preparePage(ctx, r, rows)
		if err != nil {
			return err
		}
		for batch := range slices.Chunk(pending, w.run.BatchSize) {
			if err := w.deliver(ctx, r, batch); err != nil {
				return err
			}
		}
		if len(rows) < cronPageSize {
			return nil
		}
		last := rows[len(rows)-1]
		cursor = Cursor{ID: last.ID, FireAt: last.WakeAt}
	}
}

// 已锁到且实际需要处理的键才占用本轮名额。前排的锁即使多轮都未释放，也能继续探查同租户后续键。
// 每次只请求至多 20 个锁，事务失败只退避本租户，时钟不可信时则停止整个分片本轮的新决定。
func (w *CronWorker) preparePage(ctx context.Context, r *cronRound, rows []CronCandidate) ([]*CronSchedule, error) {
	var pending []*CronSchedule
	for tenant, ids := range r.groups(rows) {
		for keys := range slices.Chunk(ids, cronTenantLimit) {
			if r.counts[tenant] >= cronTenantLimit {
				r.backlog = true
				break
			}
			batch, err := w.prepareBatch(ctx, r, tenant, keys)
			if errors.Is(err, ErrClockSkew) {
				r.operation = "clock"
				return nil, err
			}
			if err != nil {
				r.fail(tenant, "plan", w.now())
				break
			}
			pending = append(pending, batch...)
		}
	}
	return pending, nil
}

type cronBatch struct {
	pending []*CronSchedule
	writes  []*CronWrite
	used    int
	backlog bool
}

// 锁定 SQL 同时返回主库时钟。两轮健康探测之间的墙钟突跳不能把未来点永久记为跳过。
// 样本返回过慢时同样放弃本事务，确认路径保留原待发快照，由后续健康批次继续核对。
func (w *CronWorker) lockBatch(ctx context.Context, tenant uuid.UUID, ids []uuid.UUID) (
	[]*CronSchedule, time.Time, error,
) {
	plans, now, err := w.cron.Repo.LockCandidates(ctx, tenant, ids)
	if err == nil && len(plans) > 0 && w.now().Sub(now).Abs() > MaxClockSkew {
		return nil, time.Time{}, ErrClockSkew
	}
	return plans, now, err
}

func (w *CronWorker) prepareBatch(ctx context.Context, r *cronRound, tenant uuid.UUID, ids []uuid.UUID) (
	[]*CronSchedule, error,
) {
	ctx, span := w.run.Tracer.Start(ctx, "scheduler.cron.plan", trace.WithAttributes(
		attribute.Int("scheduler.shard", r.shard), attribute.Int("scheduler.count", len(ids))))
	defer span.End()
	var batch cronBatch
	remaining := cronTenantLimit - r.counts[tenant]
	err := w.inTenant(ctx, tenant, func(ctx context.Context) error {
		previews, err := w.previews(ctx, tenant, ids)
		if err != nil {
			return err
		}
		plans, now, err := w.lockBatch(ctx, tenant, ids)
		if err != nil {
			return err
		}
		if len(plans) > remaining {
			// 行锁按主键升序获取。只剩部分名额时按原始唤醒顺序选择本轮处理的键。
			slices.SortFunc(plans, func(a, b *CronSchedule) int {
				return slices.Index(ids, a.ID) - slices.Index(ids, b.ID)
			})
		}
		batch = w.stage(r, plans, previews, now, remaining)
		return w.cron.Repo.SaveCron(ctx, batch.writes, w.cron.Quota)
	})
	if err != nil {
		return nil, err
	}
	r.counts[tenant] += batch.used
	r.backlog = r.backlog || batch.backlog
	r.progress = r.progress || len(batch.writes) > 0
	for _, write := range batch.writes {
		p := write.Plan
		addLink(ctx, span, p.TraceParent)
		if write.Record != nil {
			w.run.Metrics.CronDecision(p.Owner, write.GapPolicy, string(write.Record.Reason))
		}
		if p.Pending != nil {
			w.run.Metrics.CronDecision(p.Owner, p.Policy, "pending")
		} else if p.State == Blocked {
			w.run.Metrics.CronDecision(p.Owner, p.Policy, "blocked")
		}
	}
	return batch.pending, nil
}

func addLink(ctx context.Context, span trace.Span, parent string) {
	if parent != "" && span.IsRecording() {
		ctx := propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": parent})
		if sc := trace.SpanContextFromContext(ctx); sc.IsSampled() {
			span.AddLink(trace.Link{SpanContext: sc})
		}
	}
}

func (w *CronWorker) previews(ctx context.Context, tenant uuid.UUID, ids []uuid.UUID) (
	map[uuid.UUID]pointPreview, error,
) {
	rows, err := w.cron.Repo.ReadCandidates(ctx, tenant, ids)
	if err != nil {
		return nil, err
	}
	now := w.now()
	previews := make(map[uuid.UUID]pointPreview, len(rows))
	for _, p := range rows {
		if p.Pending == nil {
			previews[p.ID] = p.preview(w.cron.Catalog, now)
		}
	}
	return previews, nil
}

func (w *CronWorker) stage(r *cronRound, plans []*CronSchedule, previews map[uuid.UUID]pointPreview,
	now time.Time, remaining int,
) cronBatch {
	cutoff := r.cutoff
	if now.Before(cutoff) {
		cutoff = now
	}
	var batch cronBatch
	for _, p := range plans {
		if batch.used >= remaining {
			batch.backlog = true
			break
		}
		if p.Shard() != r.shard {
			continue
		}
		switch {
		case p.Pending != nil:
			if !p.Pending.RetryAt.After(cutoff) {
				batch.pending = append(batch.pending, p)
				batch.used++
			}
		case p.NextAt != nil && !p.NextAt.After(cutoff):
			write := p.decide(w.cron.Catalog, previews[p.ID], now, w.opts.IDs)
			if write != nil {
				batch.writes = append(batch.writes, write)
				batch.used++
				if write.Plan.Pending != nil {
					batch.pending = append(batch.pending, write.Plan)
				}
			}
		}
	}
	return batch
}

func (w *CronWorker) deliver(ctx context.Context, r *cronRound, plans []*CronSchedule) error {
	var results []FireResult
	var ackAt time.Time
	err := withSlot(ctx, w.publishSlots, func() error {
		if err := r.lease.Verify(ctx); err != nil {
			return fmt.Errorf("scheduler: 发布前复核租约: %w", err)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		timers := make([]*Timer, len(plans))
		for i, plan := range plans {
			timers[i] = plan.delivery()
		}
		start := w.now()
		pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.run.PublishTimeout)
		defer cancel()
		results = w.run.Publisher.Publish(pctx, timers)
		ackAt = w.now()
		w.run.Metrics.CronPublishDuration(ctx, max(0, ackAt.Sub(start)))
		if len(results) != len(plans) {
			return errors.New("scheduler: 周期投递回执数不匹配")
		}
		return nil
	})
	if err != nil {
		return err
	}
	// 已发布的批次允许在摘流期内完成条件记账。超时留下同一个待发 ID。
	actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.run.PublishTimeout)
	defer cancel()
	return w.processAcks(actx, r, plans, results, ackAt)
}

func (w *CronWorker) processAcks(ctx context.Context, r *cronRound, plans []*CronSchedule,
	results []FireResult, at time.Time,
) error {
	ctx, span := w.run.Tracer.Start(ctx, "scheduler.cron.reconcile")
	defer span.End()
	groups := make(map[uuid.UUID][]uuid.UUID)
	acks := make(map[uuid.UUID]CronAck, len(plans))
	var unavailable error
	for i, plan := range plans {
		p, res := plan.Pending, results[i]
		addLink(ctx, span, p.TraceParent)
		outcome := FirePublished
		switch {
		case res.Err != nil:
			outcome = FireFailed
			if res.Unavailable {
				unavailable = res.Err
			}
		case res.Duplicate:
			outcome = FireDuplicate
		}
		w.run.Metrics.CronPublish(ctx, plan.Owner, outcome, max(0, at.Sub(plan.delivery().DueAt())))
		acks[plan.ID] = CronAck{ScheduleID: plan.ID, PendingID: p.ID, Seq: p.Seq, Published: res.Err == nil, At: at}
		groups[plan.TenantID] = append(groups[plan.TenantID], plan.ID)
	}
	for tenant, ids := range groups {
		err := w.reconcile(ctx, r, tenant, ids, acks)
		if errors.Is(err, ErrClockSkew) {
			r.operation = "clock"
			return err
		}
		if err != nil {
			r.fail(tenant, "reconcile", w.now())
		} else {
			delete(r.retries, tenant)
		}
	}
	return unavailable
}

func (w *CronWorker) reconcile(ctx context.Context, r *cronRound, tenant uuid.UUID, ids []uuid.UUID,
	acks map[uuid.UUID]CronAck,
) error {
	var writes []*CronWrite
	err := w.inTenant(ctx, tenant, func(ctx context.Context) error {
		plans, now, err := w.lockBatch(ctx, tenant, ids)
		if err != nil {
			return err
		}
		writes = nil
		for _, p := range plans {
			if write := p.confirm(acks[p.ID], now); write != nil {
				writes = append(writes, write)
			}
		}
		return w.cron.Repo.SaveCron(ctx, writes, w.cron.Quota)
	})
	if err != nil {
		return err
	}
	r.progress = r.progress || len(writes) > 0
	for _, write := range writes {
		p := write.Plan
		if p.Pending == nil && p.NextAt != nil && !p.NextAt.After(r.cutoff) {
			r.backlog = true
		}
	}
	return nil
}
