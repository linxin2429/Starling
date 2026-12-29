package server

import (
	"context"
	"errors"
	"fmt"
	"net"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/cronexpr"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/scheduler/conf"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
	"github.com/linxin2429/Starling/services/scheduler/internal/data"
)

// Handle 提供已装配进程的运行入口与实际监听地址。
type Handle struct {
	app    *app.App
	grpcLn net.Listener
}

// Serve 加载配置并阻塞运行，供 scheduler serve 调用。
func Serve(ctx context.Context, file string) error {
	cfg, err := conf.LoadConfig(file)
	if err != nil {
		return err
	}
	h, err := New(ctx, &cfg)
	if err != nil {
		return err
	}
	return h.Run(ctx)
}

// New 创建独立的 scheduler 应用，装配失败时回收已建立的连接。
func New(ctx context.Context, cfg *conf.Config, opts ...app.Option) (*Handle, error) {
	a, err := app.New(ctx, cfg.App, opts...)
	if err != nil {
		return nil, err
	}
	h, err := Register(ctx, a, cfg)
	if err != nil {
		return nil, errors.Join(err, a.Close(context.WithoutCancel(ctx)))
	}
	return h, nil
}

// Register 将 gRPC、近端唤醒与分片管理加入应用，供独立进程和 allinone 共用。
func Register(ctx context.Context, a *app.App, cfg *conf.Config) (*Handle, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("scheduler: 配置无效: %w", err)
	}
	in, err := openInfra(ctx, a, cfg)
	if err != nil {
		return nil, err
	}
	writer := outbox.NewWriter(outbox.WriterOptions{Service: conf.Name, Clock: a.Clock(), IDs: idgen.V7{}})
	recorder, err := audit.NewRecorder(conf.Name, writer, audit.WithClock(a.Clock()))
	if err != nil {
		return nil, fmt.Errorf("scheduler: 创建审计写入器: %w", err)
	}
	store := data.NewStore(in.db, writer)
	index := data.NewNearIndex(in.cache, a.Clock(), cfg.App.InstanceID)
	registrar := biz.NewRegistrar(biz.RegisterOptions{
		Tx: store, Repo: store, Index: index, Metrics: in.metrics, Clock: a.Clock(), IDs: idgen.V7{},
		Logger: a.Logger(),
		Quota:  cfg.Quota.PendingPerTenant, Parallelism: cfg.Register.TenantParallelism,
	})
	auditor := &data.Auditor{App: in.db, Clock: a.Clock(), Recorder: recorder}
	calendar, err := newCalendar(cfg, registrar, store, auditor, in.metrics)
	if err != nil {
		return nil, err
	}
	gs, err := registerAPI(a, cfg, in.metrics, registrar, calendar)
	if err != nil {
		return nil, err
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", cfg.GRPC.Addr)
	if err != nil {
		return nil, fmt.Errorf("scheduler: 监听 gRPC %s: %w", cfg.GRPC.Addr, err)
	}
	a.OnStop("grpc-listener", func(context.Context) error {
		if err := ln.Close(); !errors.Is(err, net.ErrClosed) {
			return err
		}
		return nil
	})
	a.Add(app.ComponentFunc("grpc", func(ctx context.Context) error { return gs.Serve(ctx, ln) }))
	registerDispatch(a, cfg, in, index, store, auditor, calendar)
	return &Handle{app: a, grpcLn: ln}, nil
}

func registerDispatch(a *app.App, cfg *conf.Config, in *infra, index *data.NearIndex, store *data.Store,
	auditor *data.Auditor, calendar *biz.Calendar,
) {
	publisher := mq.NewPublisher(in.conn, mq.PublisherOptions{Service: conf.Name, IDs: idgen.V7{}})
	builder := mq.NewBuilder(conf.Name, a.Clock(), idgen.V7{})
	due := data.NewDueStore(in.platform, a.Clock())
	fire := data.NewFirePublisher(builder, publisher, otel.Tracer(conf.Name))
	dispatcher := biz.NewDispatcher(biz.DispatchOptions{
		Clock: a.Clock(), Logger: a.Logger(), Metrics: in.metrics, Due: due,
		Publisher: fire,
		Index:     index, Repo: store, Tx: store,
		BatchSize: cfg.Dispatch.BatchSize, Concurrency: cfg.Dispatch.Concurrency,
		PublishTimeout: cfg.Dispatch.PublishTimeout,
	})
	runner := biz.NewCronWorker(calendar, biz.CronWorkerOptions{
		Once: dispatcher, Scan: due, Maintenance: store, Publisher: fire, Metrics: in.metrics,
		Tracer: otel.Tracer(conf.Name), PublishTimeout: cfg.Dispatch.PublishTimeout,
		BatchSize: conf.CronBatch, Batches: conf.CronConcurrency,
		PlatformTenant: uuid.MustParse(audit.PlatformTenantID),
		SystemChecks:   cfg.Cron.SystemChecksEnabled, SystemRevision: cfg.Cron.SystemChecksRevision,
	})
	leases := &data.LeasePool{
		Monitor:  in.metrics,
		Instance: cfg.App.InstanceID, Clock: a.Clock(), Logger: a.Logger(), Config: cfg.Leader,
		Metrics: leader.NewMetrics(a.Metrics()), Bucket: in.bucket, Conn: in.conn, Publisher: publisher,
		Outbox: cfg.Outbox, App: in.db, Platform: in.platform,
	}
	manager := biz.NewManager(biz.ManagerOptions{
		Instance: cfg.App.InstanceID, Clock: a.Clock(), Logger: a.Logger(), Metrics: in.metrics,
		Members: index, Probe: leases, Leases: leases, Relay: leases, Runner: runner, Auditor: auditor,
	})
	a.Add(app.ComponentFunc("scheduler-index", func(ctx context.Context) error {
		dispatcher.RunIndex(ctx)
		return nil
	}), manager)
}

// Run 运行所有组件，直至收到退出信号或应用上下文结束。
func (h *Handle) Run(ctx context.Context) error { return h.app.Run(ctx) }

// GRPCAddr 返回实际监听的 gRPC 地址。
func (h *Handle) GRPCAddr() string { return h.grpcLn.Addr().String() }

// AdminAddr 返回应用启动后的管理端口。
func (h *Handle) AdminAddr() string { return h.app.AdminAddr() }

func newCalendar(cfg *conf.Config, registrar *biz.Registrar, store *data.Store, auditor *data.Auditor,
	metrics *data.Metrics,
) (*biz.Calendar, error) {
	catalog, err := cronexpr.DefaultCatalog()
	if err != nil {
		return nil, fmt.Errorf("scheduler: 时区清单校验失败: %w", err)
	}
	var codec *pagination.Codec
	if key := cfg.Pagination.Key; key != "" {
		var opts []pagination.Option
		if previous := cfg.Pagination.PreviousKey; previous != "" {
			opts = append(opts, pagination.WithPreviousKeys([]byte(previous)))
		}
		codec, err = pagination.NewCodec([]byte(key), opts...)
		if err != nil {
			return nil, fmt.Errorf("scheduler: 分页密钥配置: %w", err)
		}
	}
	return biz.NewCalendar(registrar, biz.CronOptions{
		Enabled: cfg.Cron.Enabled, Quota: cfg.Quota.CronPerTenant, Catalog: catalog, Repo: store,
		Audit: auditor, Pagination: codec, Metrics: metrics,
	}), nil
}
