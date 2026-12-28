package subscription

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

// Worker 仅在共享索引消费者就绪后发布。维护和分发各有独立的调度循环。
type Worker struct {
	Store     *Store
	Ready     <-chan struct{}
	Logger    *slog.Logger
	heartbeat atomic.Int64
}

// Name 标识本地后台循环。
func (*Worker) Name() string { return "rule-subscription-worker" }

// Check 检查是否已经进入消费循环及最近一轮调度时间。
func (w *Worker) Check(context.Context) error {
	last := w.heartbeat.Load()
	if last == 0 || w.Store.now().Sub(time.Unix(0, last)) > time.Minute {
		return biz.ErrUnavailable
	}
	return nil
}

// Run 保证所有循环和本轮工作在停止时退出。消费者退出由 app.App 统一协调。
func (w *Worker) Run(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return nil
	case <-w.Ready:
	}
	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error { return w.dispatch(ctx) })
	group.Go(func() error { return w.maintenance(ctx) })
	return group.Wait()
}

func (w *Worker) dispatch(ctx context.Context) error {
	tenants := slices.Sorted(maps.Keys(w.Store.Quotas))
	defer w.heartbeat.Store(0)
	for ctx.Err() == nil {
		w.heartbeat.Store(w.Store.now().UnixNano())
		busy, err := w.publishRound(ctx, tenants)
		if err != nil {
			return err
		}
		if busy {
			continue
		}
		timer := w.Store.Clock.NewTimer(150 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C():
		}
	}
	return nil
}

func (w *Worker) publishRound(ctx context.Context, tenants []string) (bool, error) {
	var current errgroup.Group
	current.SetLimit(8)
	var busy atomic.Bool
	for _, tenant := range tenants {
		if ctx.Err() != nil {
			break
		}
		current.Go(func() error {
			work, cancel := context.WithTimeout(ctx, 4*time.Second)
			defer cancel()
			did, err := w.Store.Tick(work, tenant)
			if err != nil && ctx.Err() == nil {
				w.report(ctx, "publish", tenant, err)
			}
			if did {
				busy.Store(true)
			}
			return nil
		})
	}
	err := current.Wait()
	return busy.Load(), err
}

func (w *Worker) report(ctx context.Context, op, tenant string, err error) {
	w.Logger.WarnContext(ctx, "托管订阅工作暂未完成", "operation", op, "tenant_id", tenant,
		"reason", errorx.ReasonOf(err))
}

func (w *Worker) maintenance(ctx context.Context) error {
	ticker := w.Store.Clock.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		if err := w.round(ctx); err != nil && ctx.Err() == nil {
			w.report(ctx, "maintenance", "", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C():
		}
	}
}

func (w *Worker) round(ctx context.Context) error {
	after := ""
	var total int
	var age time.Duration
	for {
		tenants, err := w.Store.Discovery.Tenants(ctx, after, 64)
		if err != nil {
			return err
		}
		for _, tenant := range tenants {
			if err := ctx.Err(); err != nil {
				return err
			}
			if _, listed := w.Store.Quotas[tenant]; !listed {
				w.reconcile(ctx, tenant)
			}
			if err := w.Store.Sweep(ctx, tenant); err != nil {
				w.report(ctx, "cleanup", tenant, err)
			}
			count, lag, err := w.Store.pending(ctx, tenant)
			if err != nil {
				return err
			}
			total += count
			age = max(age, lag)
			after = tenant
		}
		if len(tenants) < 64 {
			break
		}
	}
	w.Store.Metrics.SubPending(total, age)
	return nil
}

// 租户从发布名单移除后不再参与实时轮询。仅处理已取得回执或到期的待办，避免回退使终态永久丢失。
func (w *Worker) reconcile(ctx context.Context, tenant string) {
	work, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	for range 16 {
		did, err := w.Store.Tick(work, tenant)
		if err != nil {
			w.report(ctx, "reconcile", tenant, err)
			return
		}
		if !did {
			return
		}
	}
}

func (s *Store) pending(ctx context.Context, tenant string) (int, time.Duration, error) {
	var row struct {
		Count  int
		Oldest time.Time
	}
	err := s.tx(ctx, tenant, false, func(_ context.Context, tx *gorm.DB) error {
		return db.MapError(tx.Raw(`SELECT count(1),min(accepted_at) AS oldest FROM rule_sub_dispatch
            WHERE tenant_id=? AND state='INDEXING'`, tenant).Scan(&row).Error)
	})
	if err != nil || row.Count == 0 {
		return 0, 0, err
	}
	return row.Count, s.now().Sub(row.Oldest), nil
}
