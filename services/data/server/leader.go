package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/client"
	"github.com/linxin2429/Starling/services/data/internal/data/tdengine"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

func (w *wiring) addLeaders(ctx context.Context) error {
	for _, item := range []struct {
		key string
		run func(context.Context, func(context.Context) error) error
	}{{"cmdlog.data", w.runCommands}, {"schema.data", w.runSchema}} {
		e, err := w.elector(ctx, item.key)
		if err != nil {
			return err
		}
		w.app.Add(app.ComponentFunc(item.key, func(ctx context.Context) error {
			return e.Run(ctx, func(lease context.Context) error {
				return item.run(lease, leaseGuard(lease, e))
			})
		}))
	}
	return nil
}

func leaseGuard(lease context.Context, e *leader.Elector) func(context.Context) error {
	return func(call context.Context) error {
		if lease.Err() != nil {
			return leader.ErrNotLeader
		}
		_, err := e.FencingToken(call)
		return err
	}
}

// linkedLease 恢复 MQ 优雅排空时剥离的任期取消信号。失去租约后不允许排空过程继续写入。
func linkedLease(ctx, lease context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(lease, cancel)
	if lease.Err() != nil {
		cancel()
	}
	return ctx, func() { stop(); cancel() }
}

func (w *wiring) runCommands(lease context.Context, guard func(context.Context) error) error {
	spec := consumerSpec(service.WriterCommand, w.cfg.NATS.Partitions)
	batch := w.batch(spec.Durable, &w.write.command, guard)
	spec.BatchHandler = func(ctx context.Context, d []*mq.Delivery) []error {
		call, cancel := linkedLease(ctx, lease)
		defer cancel()
		return batch(call, d)
	}
	consumer, err := mq.NewConsumer(w.mq, spec)
	if err != nil {
		return fmt.Errorf("data: 创建指令消费者: %w", err)
	}
	detach := w.write.command.Attach(consumer)
	defer detach()
	return consumer.Run(lease)
}

func (w *wiring) runSchema(lease context.Context, guard func(context.Context) error) error {
	u := w.write
	m := u.metrics
	m.checked.WithLabelValues().Set(float64(w.app.Clock().Now().Unix()))
	defer m.release()
	manager, checker := w.schemaManager(guard)
	if !w.initialize(lease, manager) {
		return nil
	}
	domain := service.Domains{Manager: manager, Storage: client.Storage, TD: u.td, Routes: w.routes}
	spec := consumerSpec(service.DomainTSL, w.cfg.NATS.Partitions)
	spec.Handler = func(ctx context.Context, d *mq.Delivery) error {
		call, cancel := linkedLease(ctx, lease)
		defer cancel()
		return domain.Published(call, d)
	}
	consumer, err := mq.NewConsumer(w.mq, spec)
	if err != nil {
		return fmt.Errorf("data: 创建物模型发布消费者: %w", err)
	}
	detach := u.tsl.Attach(consumer)
	defer detach()
	g, ctx := errgroup.WithContext(lease)
	g.Go(func() error { return consumer.Run(ctx) })
	g.Go(func() error {
		manager.Run(ctx, func(err error) {
			w.app.Logger().WarnContext(ctx, "结构补偿失败", slog.Any("error", err))
		})
		return nil
	})
	g.Go(func() error {
		checker.Run(ctx, func(err error) {
			w.app.Logger().WarnContext(ctx, "时序表结构核对未完成", slog.Any("error", err))
		})
		return nil
	})
	return g.Wait()
}

func (w *wiring) initialize(ctx context.Context, m *schema.Manager) bool {
	for ctx.Err() == nil {
		if !w.write.td.IsOpen() {
			err := m.Initialize(ctx)
			if err == nil {
				return true
			}
			if ctx.Err() != nil {
				return false
			}
			w.app.Logger().WarnContext(ctx, "补齐固定超级表失败", slog.Any("error", err))
			// 永久冲突按表告警，不阻止其余库继续处理发布和补偿。
			if schema.FailureCode(err) != "" {
				return true
			}
			if errors.Is(err, schema.ErrTDUnavailable) {
				w.write.td.Trip()
			}
		}
		select {
		case <-ctx.Done():
			return false
		case <-w.app.Clock().After(time.Second):
		}
	}
	return false
}

func (w *wiring) schemaManager(guard func(context.Context) error) (*schema.Manager, *schema.Checker) {
	a, u := w.app, w.write
	m := u.metrics
	specs := tdx.DatabaseSpecs()
	devices := make([]string, 0, len(specs))
	all := make([]string, 0, len(specs))
	for _, s := range specs {
		if s.Tier != "" {
			devices = append(devices, s.Name)
		}
		all = append(all, s.Name)
	}
	tables := tdengine.Tables{Client: u.client}
	manager := &schema.Manager{
		Clock: a.Clock(), Devices: devices, Cache: w.schemas, Store: u.registry,
		Routes: w.routes, Tables: tables, Guard: guard,
		Observe: func(source, result string) { m.requests.WithLabelValues(source, result).Inc() },
		Age:     func(d time.Duration) { m.age.Set(d.Seconds()) },
	}
	checker := &schema.Checker{
		Clock: a.Clock(), Interval: w.cfg.Schema.CheckInterval, Databases: all,
		Tables: tables, Registry: u.registry, Report: func(d schema.Drift) {
			a.Logger().Warn("发现时序表结构差异", slog.String("database", d.Database),
				slog.String("stable", d.Stable), slog.String("column", d.Column), slog.String("kind", d.Kind))
		}, Update: func(counts map[string]int, complete bool) {
			m.drift(a.Clock().Now(), counts, complete)
		},
	}
	return manager, checker
}
