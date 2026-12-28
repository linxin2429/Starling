package server

import (
	"context"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

const (
	finalize = "finalize.command"
	rebuild  = "cq-rebuild.command"
)

type workload struct {
	name     string
	interval time.Duration
	run      func(context.Context) (biz.Work, error)
}

type totals struct {
	processed, failed atomic.Int64
}

func (w *wiring) maintenance(e *leader.Elector) *biz.Maintenance {
	c := w.cfg
	return &biz.Maintenance{
		UseCase: w.use, Platform: w.repository, Markers: w.queue, Observer: w.infra.metrics,
		Guard: func(ctx context.Context) error { _, err := e.FencingToken(ctx); return err },
		Grace: c.Finalize.Grace, RedispatchRate: c.Finalize.RedispatchRate,
		ReconcileInterval: c.QueueRebuild.ReconcileInterval, DevicesPerSecond: c.QueueRebuild.DevicesPerSecond,
		IntentBatch: c.TimerRegister.Batch, RetryRate: c.TimerRegister.RetryRatePerTenant,
	}
}

// 每次当选单独计算审计计数。任务只在持有有效 fencing token 并写出取得租约审计后运行。
func (w *wiring) lead(ctx context.Context, task string, e *leader.Elector) error {
	m := w.maintenance(e)
	if !w.started(ctx, m, task) {
		return nil
	}
	counters := new(totals)
	jobs := w.workloads(m, task)
	if task == rebuild {
		defer w.infra.metrics.ClearLeader(ctx)
	}
	group, runCtx := errgroup.WithContext(ctx)
	for _, job := range jobs {
		group.Go(func() error {
			w.repeat(runCtx, job, counters)
			return nil
		})
	}
	err := group.Wait()
	totals := biz.Work{Processed: counters.processed.Load(), Failed: counters.failed.Load()}
	w.auditEnd(ctx, task, totals)
	return err
}

func (w *wiring) started(ctx context.Context, m *biz.Maintenance, task string) bool {
	for ctx.Err() == nil {
		if err := m.Guard(ctx); err == nil {
			err = w.repository.AuditTask(ctx, task, w.infra.identity, "started", biz.Work{})
			if err == nil {
				return true
			}
			w.infra.metrics.Degraded(ctx, "lease_audit", err)
		}
		if !w.delay(ctx, time.Second) {
			break
		}
	}
	return false
}

func (w *wiring) auditEnd(ctx context.Context, task string, result biz.Work) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	if err := w.repository.AuditTask(ctx, task, w.infra.identity, "finished", result); err != nil {
		w.infra.metrics.Degraded(ctx, "lease_audit", err)
	}
}

func (w *wiring) workloads(m *biz.Maintenance, task string) []workload {
	if task == rebuild {
		return []workload{
			{"cq-rebuild", w.cfg.QueueRebuild.CheckInterval, func(ctx context.Context) (biz.Work, error) {
				performed, missing, err := m.Rebuild(ctx)
				if missing {
					if err != nil && performed.Failed == 0 {
						performed.Failed++
					}
					w.auditEnd(ctx, "cq-rebuild.command.marker_missing", performed)
				}
				return performed, err
			}},
			{"stats", w.cfg.Stats.Interval, func(ctx context.Context) (biz.Work, error) {
				return w.stats(ctx, m)
			}},
		}
	}
	interval := w.cfg.Finalize.Interval
	scan := func(kind string, period time.Duration) workload {
		return workload{kind, period, func(ctx context.Context) (biz.Work, error) { return m.Sweep(ctx, kind) }}
	}
	return []workload{
		scan(biz.SweepDeadline, interval), scan(biz.SweepCreated, interval),
		scan(biz.SweepResend, time.Second), scan(biz.SweepRule, time.Second),
		scan(biz.SweepRuleCleanup, 10*time.Minute),
		scan(biz.SweepBroadcast, time.Minute), scan(biz.SweepRequests, 10*time.Minute),
		{"register", 200 * time.Millisecond, m.Register},
		{"register-retry", time.Second, m.RegisterRetries},
		{"partitions", time.Hour, func(ctx context.Context) (biz.Work, error) {
			if err := m.Guard(ctx); err != nil {
				return biz.Work{}, err
			}
			reports, err := w.partman.Maintain(ctx)
			return biz.Work{Processed: int64(len(reports))}, err
		}},
	}
}

func (w *wiring) stats(ctx context.Context, m *biz.Maintenance) (biz.Work, error) {
	if err := m.Guard(ctx); err != nil {
		w.infra.metrics.ObserveStats(ctx, nil)
		return biz.Work{}, err
	}
	sample, err := w.repository.Stats(ctx, w.app.Clock().Now())
	if err != nil {
		w.infra.metrics.ObserveStats(ctx, nil)
		return biz.Work{}, err
	}
	w.infra.metrics.ObserveStats(ctx, &sample)
	return biz.Work{Processed: 1}, nil
}

func (w *wiring) repeat(ctx context.Context, job workload, counters *totals) {
	interval := job.interval
	for ctx.Err() == nil {
		started := w.app.Clock().Now()
		result, err := job.run(ctx)
		counters.processed.Add(result.Processed)
		counters.failed.Add(result.Failed)
		if err != nil && ctx.Err() == nil {
			if result.Failed == 0 {
				counters.failed.Add(1)
			}
			w.infra.metrics.Degraded(ctx, job.name, err)
		}
		if job.name == "register" {
			if result.Processed+result.Failed == 0 {
				interval = min(2*interval, 2*time.Second)
			} else {
				interval = job.interval
			}
		}
		if !w.delay(ctx, max(0, interval-w.app.Clock().Since(started))) {
			return
		}
	}
}

func (w *wiring) delay(ctx context.Context, d time.Duration) bool {
	timer := w.app.Clock().NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C():
		return true
	}
}
