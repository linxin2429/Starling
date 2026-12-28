package biz

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"
)

var errInspectionRevision = errors.New("scheduler: 有效分片任期的代次低于上次巡检记录")

// InspectionTable 唯一确定平台定位与应用核验的表。查询使用固定模板。
type InspectionTable uint8

const (
	// CheckSchedules 核对定义、游标与名额。
	CheckSchedules InspectionTable = iota + 1
	// CheckCursors 反查游标的定义与当前待发状态。
	CheckCursors
	// CheckOccurrences 在封闭的时间范围内反查终态流水的定义。
	CheckOccurrences
	// CheckRequests 核对已提交的请求是否有响应。
	CheckRequests
	// CheckCapacity 只由分片 0 处理，按租户和登记方核对准确占用。
	CheckCapacity
)

// InspectionKey 仅包含跨租户定位所需的主键、逻辑引用与时间。
type InspectionKey struct {
	ID, TenantID, ScheduleID uuid.UUID
	CreatedAt                time.Time
}

// InspectionPage 在固定分片和流水时间范围内沿索引继续查询。
type InspectionPage struct {
	Shard       int
	Table       InspectionTable
	From, Until time.Time
	After       InspectionKey
	Limit       int
}

// InspectionProgress 是保存在平台租户的日检进度。发现孤儿或未完成时不前移已查水位。
type InspectionProgress struct {
	Revision, Orphans int64
	CheckedUntil      time.Time
}

// InspectionReport 记录本轮检查结果和预期的前一轮进度，防止失效任期覆盖新水位。
type InspectionReport struct {
	Previous                   InspectionProgress
	Shard                      int
	Revision, Checked, Orphans int64
	From, Until                time.Time
	Incomplete                 bool
}

// CronMaintenance 只在应用账号的相应租户事务内对账。
type CronMaintenance interface {
	PurgeRequests(context.Context, uuid.UUID, []uuid.UUID, time.Time) (int64, error)
	Progress(context.Context, uuid.UUID, int) (InspectionProgress, error)
	Invalid(context.Context, uuid.UUID, InspectionPage, []InspectionKey) (int64, error)
	Advance(context.Context, uuid.UUID, InspectionReport) (bool, error)
}

func (w *CronWorker) maintain(ctx context.Context, shard int, lease Lease) int64 {
	var g errgroup.Group
	// 内置计划登记只影响下游服务的提示，不得妨碍调度器自身的 PG-18 巡检。
	g.Go(func() error {
		w.installSystem(ctx, shard)
		return nil
	})
	g.Go(func() error {
		w.inspections(ctx, shard, lease)
		return nil
	})
	var purged int64
	var nextPurge time.Time
	for ctx.Err() == nil {
		now := w.now()
		if !now.Before(nextPurge) {
			n, err := w.purge(ctx, shard, now)
			purged += n
			nextPurge = now.Add(time.Minute)
			if err != nil && ctx.Err() == nil {
				w.opts.Logger.WarnContext(ctx, "周期调度幂等记录清理未完成", slog.Int("shard", shard))
			}
		}
		if err := w.sample(ctx, shard, now); err != nil && ctx.Err() == nil {
			w.opts.Logger.WarnContext(ctx, "周期调度水位采样失败", slog.Int("shard", shard))
		}
		wait(ctx, w.opts.Clock, 15*time.Second, nil)
	}
	_ = g.Wait()
	return purged
}

func (w *CronWorker) sample(ctx context.Context, shard int, now time.Time) error {
	return withSlot(ctx, w.scanSlots, func() error {
		sample, err := w.run.Scan.Sample(ctx, shard, now)
		if err == nil {
			w.run.Metrics.CronSample(shard, sample)
		}
		return err
	})
}

func (w *CronWorker) purge(ctx context.Context, shard int, now time.Time) (int64, error) {
	var rows []EndedRef
	err := withSlot(ctx, w.scanSlots, func() error {
		var err error
		rows, err = w.run.Scan.ExpiredRequests(ctx, shard, now, 500)
		return err
	})
	if err != nil {
		return 0, err
	}
	groups := make(map[uuid.UUID][]uuid.UUID)
	for _, r := range rows {
		groups[r.TenantID] = append(groups[r.TenantID], r.ID)
	}
	var count int64
	var failed error
	for tenant, ids := range groups {
		var n int64
		err := w.inTenant(ctx, tenant, func(ctx context.Context) error {
			var err error
			n, err = w.run.Maintenance.PurgeRequests(ctx, tenant, ids, now)
			return err
		})
		if err != nil {
			failed = err
			continue
		}
		count += n
	}
	return count, failed
}

func (w *CronWorker) installSystem(ctx context.Context, shard int) {
	for ctx.Err() == nil {
		if err := w.ensureSystem(ctx, shard); err == nil || ctx.Err() != nil {
			return
		}
		w.opts.Logger.ErrorContext(ctx, "内置巡检计划登记失败", slog.Int("shard", shard))
		wait(ctx, w.opts.Clock, time.Minute, nil)
	}
}

// 默认关只禁止新建。显式提高部署修订并置为关，才在同一审核流程中封闭内置计划。
func (w *CronWorker) ensureSystem(ctx context.Context, shard int) error {
	if !w.run.SystemChecks && w.run.SystemRevision <= 1 {
		return nil
	}
	for i, owner := range []string{"rule", "alarm", "data", "notify"} {
		c := fixedCalendar(owner, 5*i, w.run.PlatformTenant, w.now())
		if c.Shard() != shard {
			continue
		}
		c.Revision, c.Disable = w.run.SystemRevision, !w.run.SystemChecks
		err := withSlot(ctx, w.appSlots, func() error {
			_, err := w.change(ctx, &c)
			return err
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (w *CronWorker) inspections(ctx context.Context, shard int, lease Lease) {
	for ctx.Err() == nil {
		now := w.now()
		delay := now.Truncate(24 * time.Hour).Add(24 * time.Hour).Sub(now)
		err := w.inspect(ctx, shard, lease)
		if ctx.Err() != nil {
			return
		}
		w.run.Metrics.CronInspectionFailed(shard, err != nil)
		if err != nil {
			w.opts.Logger.ErrorContext(ctx, "调度器本地一致性巡检未完成", slog.Int("shard", shard),
				slog.Bool("lease_revision_regressed", errors.Is(err, errInspectionRevision)))
			delay = time.Minute
		}
		wait(ctx, w.opts.Clock, delay, nil)
	}
}

func (w *CronWorker) inspect(ctx context.Context, shard int, lease Lease) error {
	revision := lease.Revision()
	if revision == 0 || revision > math.MaxInt64 {
		return errors.New("scheduler: 分片任期不在正整数范围内")
	}
	report := InspectionReport{Shard: shard, Revision: int64(revision), Until: w.now()}
	tenant := w.run.PlatformTenant
	err := w.inTenant(ctx, tenant, func(ctx context.Context) error {
		var err error
		report.Previous, err = w.run.Maintenance.Progress(ctx, tenant, shard)
		return err
	})
	if err != nil {
		return err
	}
	last := report.Previous
	w.run.Metrics.CronOrphans(shard, last.Orphans)
	if last.Revision > report.Revision {
		// 旧持有者晚到和 KV 恢复后有效代次倒退具有不同的处置方式。两者都不得覆盖原水位。
		if err := lease.Verify(ctx); err != nil {
			return err
		}
		return errInspectionRevision
	}
	if !last.CheckedUntil.Before(report.Until.Truncate(24 * time.Hour)) {
		return nil
	}
	report.From = last.CheckedUntil.Add(-time.Hour)
	if last.CheckedUntil.IsZero() {
		// 包含仍在保留期内最早月份的整个分区。
		start := report.Until.Add(-HistoryRetention - time.Hour)
		report.From = time.Date(start.Year(), start.Month(), 1, 0, 0, 0, 0, time.UTC)
	}
	err = w.checkTables(ctx, &report)
	report.Incomplete = err != nil
	if verifyErr := lease.Verify(ctx); verifyErr != nil {
		return verifyErr
	}
	return errors.Join(err, w.commitReport(ctx, report))
}

func (w *CronWorker) commitReport(ctx context.Context, report InspectionReport) error {
	var advanced bool
	tenant := w.run.PlatformTenant
	err := w.inTenant(ctx, tenant, func(ctx context.Context) error {
		var err error
		advanced, err = w.run.Maintenance.Advance(ctx, tenant, report)
		if err != nil {
			return err
		}
		if !advanced {
			return errors.New("scheduler: 分片巡检进度已改变，请重新核对")
		}
		return w.cron.Audit.Inspection(ctx, report)
	})
	if err == nil && advanced {
		count := report.Orphans
		if report.Incomplete {
			count = max(count, report.Previous.Orphans)
		}
		w.run.Metrics.CronOrphans(report.Shard, count)
	}
	return err
}

func (w *CronWorker) checkTables(ctx context.Context, report *InspectionReport) error {
	for table := CheckSchedules; table <= CheckCapacity; table++ {
		if table == CheckCapacity && report.Shard != 0 {
			continue
		}
		page := InspectionPage{Table: table, Shard: report.Shard, From: report.From, Until: report.Until, Limit: 500}
		for {
			var rows []InspectionKey
			err := withSlot(ctx, w.scanSlots, func() error {
				var err error
				rows, err = w.run.Scan.Enumerate(ctx, page)
				return err
			})
			if err != nil {
				return err
			}
			if err := w.checkPage(ctx, report, page, rows); err != nil {
				return err
			}
			if len(rows) < page.Limit {
				break
			}
			page.After = rows[len(rows)-1]
		}
	}
	return nil
}

func (w *CronWorker) checkPage(ctx context.Context, report *InspectionReport,
	page InspectionPage, rows []InspectionKey,
) error {
	groups := make(map[uuid.UUID][]InspectionKey)
	for _, row := range rows {
		groups[row.TenantID] = append(groups[row.TenantID], row)
	}
	for tenant, keys := range groups {
		var count int64
		err := w.inTenant(ctx, tenant, func(ctx context.Context) error {
			var err error
			count, err = w.run.Maintenance.Invalid(ctx, tenant, page, keys)
			return err
		})
		if err != nil {
			return err
		}
		report.Checked += int64(len(keys))
		report.Orphans += count
	}
	return nil
}
