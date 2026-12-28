package server

import (
	"context"
	"errors"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/notify/conf"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

// newWorker 只启动有界的本地处理者。未能提交的工作由数据库租约超时接管。
func newWorker(a *app.App, system *biz.System, cfg conf.WorkerConfig) app.Component {
	return app.ComponentFunc("notify.work", func(ctx context.Context) error {
		poll := a.Clock().NewTicker(cfg.Poll)
		defer poll.Stop()
		for ctx.Err() == nil {
			work, err := system.Claim(ctx, cfg.Batch)
			if err != nil && ctx.Err() == nil {
				a.Logger().ErrorContext(ctx, "领取通知工作失败", "error_reason", errorx.ReasonOf(err))
			}
			if len(work) > 0 {
				process(ctx, a, system, cfg.Parallel, work)
				if len(work) == cfg.Batch {
					continue
				}
			}
			select {
			case <-ctx.Done():
			case <-poll.C():
			}
		}
		return nil
	})
}

func process(ctx context.Context, a *app.App, system *biz.System, parallel int, items []biz.Work) {
	var batch errgroup.Group
	batch.SetLimit(parallel)
	for i := range items {
		item := items[i]
		if ctx.Err() != nil {
			break
		}
		batch.Go(func() error {
			timeout := min(10*time.Second, a.Clock().Until(item.LeaseUntil))
			if timeout <= 0 {
				return nil
			}
			run, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			run, span := resolveSpan(run, item.TraceParent)
			defer span.End()
			err := system.Process(run, item)
			if err != nil && ctx.Err() == nil && !errors.Is(err, biz.ErrConflict) {
				failure(span, err)
				a.Logger().WarnContext(run, "通知工作暂未完成", "kind", item.Kind,
					"tenant_id", item.TenantID, "error_reason", errorx.ReasonOf(err))
			}
			return nil
		})
	}
	if err := batch.Wait(); err != nil {
		a.Logger().ErrorContext(ctx, "处理通知批次失败", "error_reason", errorx.ReasonOf(err))
	}
}

type lease interface {
	IsLeader() bool
	FencingToken(context.Context) (uint64, error)
}

// 巡检与 outbox 共用同一主租约，复核后才推进数据库检查点。抢主后重新扫描未完成的批次。
func maintenance(a *app.App, system *biz.System, leader lease) app.Component {
	return app.ComponentFunc("notify.reconcile", func(ctx context.Context) error {
		var next time.Time
		ticker := a.Clock().NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return nil
			case now := <-ticker.C():
				if !leader.IsLeader() {
					next = time.Time{}
					continue
				}
				if now.Before(next) {
					continue
				}
				if _, err := leader.FencingToken(ctx); err != nil {
					continue
				}
				next = now.Add(reconcile(ctx, a, system))
			}
		}
	})
}

func reconcile(ctx context.Context, a *app.App, system *biz.System) time.Duration {
	run, span := start(ctx, "notify.Reconcile")
	defer span.End()
	err := system.Reconcile(run)
	if err != nil {
		failure(span, err)
		a.Logger().ErrorContext(run, "通知巡检失败", "error_reason", errorx.ReasonOf(err))
		return time.Minute
	}
	return time.Hour
}
