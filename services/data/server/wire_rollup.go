package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/oss"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
	"github.com/linxin2429/Starling/services/data/internal/data/client"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/data/stage"
	"github.com/linxin2429/Starling/services/data/internal/data/tdengine"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

// openObjects 只使用由部署注入的固定平台地址。同进程内两个单元复用同一客户端。
func (w *wiring) openObjects() error {
	if w.bucket != nil || w.cfg.OSS.Endpoint == "" {
		return nil
	}
	c, err := oss.Open(w.cfg.OSS, oss.Deps{Registerer: w.app.Metrics(), Clock: w.app.Clock()})
	if err != nil {
		return fmt.Errorf("data: 初始化私有对象客户端: %w", err)
	}
	bucket, err := c.Bucket("iot-exports")
	if err != nil {
		return fmt.Errorf("data: 初始化私有对象桶: %w", err)
	}
	w.bucket = bucket
	return nil
}

// 各副本独立发现候选，由主库租约防止相同代并行推进。单租户每轮上限固定，避免大租户长期独占。
func (w *wiring) rotation(name string, period time.Duration, limit int, scan *audit.Round,
	list func(context.Context) ([]uuid.UUID, error), work tenantWork,
) app.Component {
	run := func(ctx context.Context, page func(int64, error)) (audit.RoundStats, error) {
		ids, err := list(ctx)
		if page != nil {
			page(int64(len(ids)), err)
		}
		if err != nil {
			return audit.RoundStats{}, err
		}
		return w.rotate(ctx, name, limit, ids, work)
	}
	return app.ComponentFunc(name, func(ctx context.Context) error {
		ticker := w.app.Clock().NewTicker(period)
		defer ticker.Stop()
		for ctx.Err() == nil {
			var err error
			if scan == nil {
				// writer 仅遍历已知路由快照，不做平台查询。
				_, err = run(ctx, nil)
			} else {
				err = scan.RunStats(ctx, run)
			}
			if err != nil && ctx.Err() == nil {
				w.app.Logger().WarnContext(ctx, "汇总轮询未完成", slog.String("component", name), slog.Any("error", err))
			}
			select {
			case <-ctx.Done():
				return nil
			case <-ticker.C():
			}
		}
		return nil
	})
}

func (w *wiring) rotate(ctx context.Context, name string, limit int, ids []uuid.UUID,
	work tenantWork,
) (audit.RoundStats, error) {
	var workers errgroup.Group
	workers.SetLimit(limit)
	var mu sync.Mutex
	var stats audit.RoundStats
	for _, id := range ids {
		if ctx.Err() != nil {
			break
		}
		workers.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			ctx, span := otel.Tracer("data.rollup").Start(ctx, "data."+name)
			defer span.End()
			err := work(ctx, id)
			mu.Lock()
			err = recordTenant(&stats, err)
			mu.Unlock()
			if err != nil {
				span.SetAttributes(attribute.String("iot.tenant_id", id.String()))
				span.RecordError(err)
			}
			return err
		})
	}
	err := workers.Wait()
	return stats, errors.Join(err, ctx.Err())
}

func (w *wiring) addRollupWriter(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if w.am == nil {
		w.am = newAnalyticsMetrics(w.app.Metrics())
	}
	if err := w.openObjects(); err != nil {
		return err
	}
	if w.bucket == nil {
		return nil
	}
	writer := rollup.Writer{
		Internal: w.rollout.Internal,
		Store:    pg.BatchStore{Evidence: w.evidence}, Stage: stage.Rollups{Bucket: w.bucket},
		Products: client.DeviceCatalog{Configs: w.products, Schemas: w.schemas},
		Sink:     tdengine.Writer{Client: w.write.client, Clock: w.app.Clock()},
	}
	list := func(context.Context) ([]uuid.UUID, error) { return w.routes.Tenants(), nil }
	w.app.Add(w.rotation("rollup-writer", w.cfg.Rollup.WriteInterval, 2, nil, list, func(ctx context.Context,
		tenant uuid.UUID,
	) error {
		for range 4 {
			worked, err := writer.Run(ctx, tenant)
			if err != nil || !worked {
				return err
			}
		}
		return nil
	}))
	return nil
}

func (w *wiring) due() func(context.Context) ([]uuid.UUID, error) {
	var cursor pg.Due
	return func(ctx context.Context) ([]uuid.UUID, error) {
		due, err := w.control.DueSchedules(ctx, cursor)
		if err != nil {
			return nil, err
		}
		if len(due) < 100 {
			cursor = pg.Due{}
		} else {
			cursor = due[len(due)-1]
		}
		ids := make([]uuid.UUID, len(due))
		for i, d := range due {
			ids[i] = d.TenantID
		}
		return ids, nil
	}
}

func (w *wiring) addRollupAPI(inspect func(context.Context, time.Time) error) error {
	listener := service.DataTimer{Clock: w.app.Clock(), Hint: w.control.Hint, Inspect: inspect}
	consumer, err := mq.NewConsumer(w.mq, mq.ConsumerSpec{
		Service: "data", Durable: "data-timer", Streams: []string{mq.StreamTimers},
		FilterSubjects: []string{mq.TimerSubject("data", ">")},
		MaxDeliver:     5, MaxAckPending: 128, Concurrency: 2, BatchSize: 8, AckWait: 30 * time.Second,
		HandlerTimeout: 10 * time.Second,
		Handler:        listener.Handle,
	})
	if err != nil {
		return fmt.Errorf("data: 创建调度到期消费者: %w", err)
	}
	planner := rollup.Planner{
		Internal: w.rollout.Internal,
		Store:    w.control, Cron: client.Cron{RPC: w.scheduler}, Access: w.access,
		Clock: w.app.Clock(),
	}
	objects := stage.Rollups{}
	if w.bucket != nil {
		objects.Bucket = w.bucket
	}
	compute := rollup.Compute{
		Internal: w.rollout.Internal,
		Access:   w.access, Query: w.analytics.Query, Proofs: w.evidence, Windows: w.control, Stage: objects,
		Raw: w.queries(), Observe: w.am.Rollup,
		Fallback: w.am.Fallback,
	}
	scan, err := w.newDataScan("rollup_dispatch", time.Minute)
	if err != nil {
		return err
	}
	w.app.Add(consumer, w.rotation("rollup-dispatch", w.cfg.Rollup.DispatchInterval, 4, scan, w.due(),
		func(ctx context.Context, tenant uuid.UUID) error {
			// 计数和远端对账之后，已有目标仍在自身租约下复核计划、授权和修订。
			// 单一产品重试不应让本租户所有已定案窗口失去计算机会。
			reconcileErr := planner.Reconcile(ctx, tenant)
			if objects.Bucket == nil {
				return reconcileErr
			}
			for range 4 {
				worked, err := compute.Run(ctx, tenant)
				if err != nil {
					return errors.Join(reconcileErr, err)
				}
				if !worked {
					break
				}
			}
			return errors.Join(reconcileErr, w.control.CleanupObjects(ctx, tenant, objects))
		}))
	return nil
}
