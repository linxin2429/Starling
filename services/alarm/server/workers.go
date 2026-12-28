package server

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/data"
)

func (w *wiring) wait(ctx context.Context, d time.Duration) {
	t := w.app.Clock().NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C():
	}
}

func (w *wiring) warn(ctx context.Context, job string, err error) {
	if err != nil && ctx.Err() == nil {
		w.app.Logger().WarnContext(ctx, "告警后台步骤未完成", "job", job, "reason", errorx.From(err).Reason(), log.Err(err))
	}
}

func (w *wiring) work(ctx context.Context) error {
	for ctx.Err() == nil {
		items, err := w.engine.Claim(ctx)
		if err != nil || len(items) == 0 {
			w.warn(ctx, "claim", err)
			w.wait(ctx, w.cfg.Worker.IdlePoll)
			continue
		}
		var group errgroup.Group
		group.SetLimit(4)
		for _, batch := range workBatches(items, w.cfg.Timer.BatchSize) {
			if ctx.Err() != nil {
				break
			}
			group.Go(func() error {
				remaining := w.app.Clock().Until(batch[0].LeaseUntil)
				if remaining <= 0 {
					return nil
				}
				step, cancel := context.WithTimeout(ctx, remaining)
				defer cancel()
				w.runBatch(step, batch)
				return nil
			})
		}
		if err := group.Wait(); err != nil {
			return err
		}
	}
	return nil
}

func (w *wiring) runBatch(ctx context.Context, batch []biz.Work) {
	item := batch[0]
	name := "alarm.reconcile"
	switch item.Kind {
	case biz.TimerWork:
		name = "alarm.escalate"
	case biz.SealBucket:
		name = "alarm.flush_bucket"
	}
	ctx, span := otel.Tracer("alarm").Start(ctx, name)
	defer span.End()
	if item.Kind == biz.TimerWork {
		w.warn(ctx, item.Kind, w.engine.ProcessTimers(ctx, batch))
		return
	}
	w.warn(ctx, item.Kind, w.engine.Process(ctx, item))
}

func (w *wiring) observe(ctx context.Context) error {
	for ctx.Err() == nil {
		err := errors.Join(w.store.ObservePartitions(ctx), w.store.ObservePending(ctx))
		w.warn(ctx, "observe", err)
		w.warn(ctx, "scan-audit", w.store.FlushScanAudit(ctx))
		w.wait(ctx, 15*time.Second)
	}
	return nil
}

func (w *wiring) maintenance(ctx context.Context) error {
	c := w.cfg.Retention
	const day = 24 * time.Hour
	retention := data.Retention{
		Records: time.Duration(c.Records) * day, Signals: time.Duration(c.Signals) * day,
		Schedule: time.Duration(c.Schedule) * day, Changes: time.Duration(c.Changes) * day,
	}
	var cleanup time.Time
	var after string
	for ctx.Err() == nil {
		more, err := w.store.Inspect(ctx)
		w.warn(ctx, "inspection", err)
		if !w.app.Clock().Now().Before(cleanup) {
			next, err := w.reclaim(ctx, after, retention)
			w.warn(ctx, "cleanup", err)
			if err == nil {
				after = next
			}
			if after == "" {
				cleanup = w.app.Clock().Now().Add(time.Minute)
			}
		}
		delay := time.Minute
		if more && err == nil || after != "" {
			delay = w.cfg.Worker.IdlePoll
		}
		w.wait(ctx, delay)
	}
	return nil
}

func (w *wiring) reclaim(ctx context.Context, after string, c data.Retention) (string, error) {
	tenants, err := w.store.TenantPage(ctx, after)
	if err != nil {
		return after, err
	}
	for _, tenant := range tenants {
		if ctx.Err() != nil {
			return after, ctx.Err()
		}
		_, err := w.store.Reclaim(ctx, tenant, c)
		w.warn(ctx, "retention", err)
		after = tenant
	}
	if len(tenants) < 100 {
		return "", nil
	}
	return after, nil
}

// 一次只准入一份已签收的补偿。部署撤下审批后，原始业务核查任务仍继续运行。
func (w *wiring) approvals(ctx context.Context) error {
	for ctx.Err() == nil {
		for idx := range w.cfg.Repairs {
			a := &w.cfg.Repairs[idx]
			if ctx.Err() != nil || !a.Current(w.app.Clock().Now()) {
				continue
			}
			check, cancel := context.WithTimeout(ctx, 6*time.Second)
			err := w.repairs.Admit(check, a.ApprovalID)
			cancel()
			w.warn(ctx, "approval", err)
			w.wait(ctx, time.Second)
		}
		w.wait(ctx, 15*time.Second)
	}
	return nil
}

// 同一批只包含同租户的定时意图。普通工作保持原顺序与独立租约。
func workBatches(items []biz.Work, limit int) [][]biz.Work {
	batches := make([][]biz.Work, 0, len(items))
	positions := make(map[string]int)
	for index := range items {
		w := items[index]
		if w.Kind != biz.TimerWork {
			batches = append(batches, items[index:index+1:index+1])
			continue
		}
		idx, ok := positions[w.TenantID]
		if !ok || len(batches[idx]) == limit {
			idx = len(batches)
			positions[w.TenantID] = idx
			batches = append(batches, nil)
		}
		batches[idx] = append(batches[idx], w)
	}
	return batches
}
