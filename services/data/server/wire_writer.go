package server

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"buf.build/go/protovalidate"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/idgen"
	sharedlatest "github.com/linxin2429/Starling/pkg/latest"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/biz/circuit"
	"github.com/linxin2429/Starling/services/data/internal/biz/latest"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/data/tdengine"
	"github.com/linxin2429/Starling/services/data/internal/data/valkey"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

// writerUnit 持有可修改时序数据的客户端。生产 api 不创建该对象。
type writerUnit struct {
	metrics                           *writerMetrics
	interrupted                       chan struct{}
	client                            *tdx.Client
	reads                             *tdengine.Reads
	registry                          pg.Registry
	repair                            *schema.Compensator
	handlers                          service.Consumers
	td, valkey, product, compensation *circuit.Breaker
	device, command, trace, tsl, live circuit.Gate
	receipt, archive                  circuit.Gate
	logs                              *logUnit
}

func newWriterUnit(w *wiring) (*writerUnit, error) {
	m, err := newWriterMetrics(w.app.Metrics())
	if err != nil {
		return nil, err
	}
	u := &writerUnit{metrics: m, interrupted: make(chan struct{}, 1)}
	cfg := w.cfg
	build := func(name string, c conf.BreakerConfig, change func(circuit.State), recovery int) *circuit.Breaker {
		return circuit.New(circuit.Options{
			Clock: w.app.Clock(), Failures: c.Failures, Successes: c.Successes,
			Interval: c.ProbeInterval, MaxInterval: c.ProbeMaxInterval, Window: c.Window, RecoveryWrites: recovery,
			OnChange: func(s circuit.State) {
				change(s)
				w.app.Logger().Info("写入依赖熔断状态变化", slog.String("dependency", name), slog.Int("state", int(s)))
			},
		})
	}
	u.td = build("tdengine", cfg.TDengine.Breaker, func(s circuit.State) {
		m.td.Set(float64(s))
		if s == circuit.Open {
			select {
			case u.interrupted <- struct{}{}:
			default:
			}
		}
		for _, gate := range []*circuit.Gate{&u.device, &u.command, &u.trace, &u.tsl, &u.archive} {
			gate.Set("tdengine", s == circuit.Open)
		}
	}, 3)
	u.valkey = build("valkey", cfg.Latest.Breaker, func(s circuit.State) {
		m.valkey.Set(openGauge(s))
		u.live.Set("valkey", s == circuit.Open)
	}, 0)
	u.product = build("product", cfg.Writer.ProductBreaker, func(s circuit.State) {
		m.product.Set(openGauge(s))
		u.device.Set("product", s == circuit.Open)
	}, 0)
	c := cfg.Writer.SchemaBreaker
	c.ProbeMaxInterval = c.ProbeInterval
	u.compensation = build("schema", c, func(s circuit.State) {
		m.compensation.Set(openGauge(s))
		u.device.Set("schema", s == circuit.Open)
	}, 0)
	return u, nil
}

func openGauge(s circuit.State) float64 {
	if s == circuit.Open {
		return 1
	}
	return 0
}

func (w *wiring) registerWriter(ctx context.Context) error {
	a, cfg, u := w.app, w.cfg, w.write
	td, err := tdx.Open(ctx, cfg.TDConfig(), w.tdDeps("writer"), tdx.WithLazyConnect())
	if err != nil {
		return fmt.Errorf("data: 创建写入连接: %w", err)
	}
	a.OnStop("tdengine-writer", func(context.Context) error { return td.Close() })
	u.client = td
	u.reads = &tdengine.Reads{Client: td}
	u.registry = pg.Registry{DB: w.db, Audit: w.audit, IDs: idgen.V7{}, Clock: a.Clock()}
	u.repair = &schema.Compensator{
		Clock: a.Clock(), Wait: cfg.Writer.SchemaWait,
		Requests: u.registry, Cache: w.schemas, Breaker: u.compensation,
	}
	if err := u.reads.Probe(ctx); err != nil {
		a.Logger().WarnContext(ctx, "启动探测失败，暂停依赖 TDengine 的消费组", slog.Any("error", err))
		u.td.Trip()
	}
	valid, err := protovalidate.New()
	if err != nil {
		return fmt.Errorf("data: 创建事件校验器: %w", err)
	}
	store := valkey.Store{Writer: sharedlatest.NewWriter(w.cache)}
	progress, err := w.openIngest(ctx, &store)
	if err != nil {
		return err
	}
	q := w.newLatest(store)
	u.handlers = service.Consumers{
		Decoder: service.Decoder{Validator: valid, Partitions: cfg.NATS.Partitions},
		Clock:   a.Clock(), Metrics: u.metrics, Latest: q, Valkey: u.valkey, Progress: progress,
		Logger: a.Logger(),
	}
	if progress != nil {
		u.handlers.Decoder.SourceEpoch = progress.Epoch
		u.handlers.Decoder.UplinkBase = progress.UplinkBase
	}
	a.Add(app.ComponentFunc("latest-backfill", q.Run))
	w.addProbes(store)
	if err := w.addRelay(ctx); err != nil {
		return err
	}
	if err := w.addConsumers(); err != nil {
		return err
	}
	if err := w.addLogs(); err != nil {
		return err
	}
	if err := w.addRollupWriter(ctx); err != nil {
		return err
	}
	return w.addLeaders(ctx)
}

func (w *wiring) addRelay(ctx context.Context) error {
	e, err := w.elector(ctx, "outbox.data")
	if err != nil {
		return err
	}
	relay, err := outbox.NewRelay(w.db.Gorm(), w.publisher, e, conf.Name, w.cfg.Outbox,
		outbox.WithClock(w.app.Clock()), outbox.WithLogger(w.app.Logger()), outbox.WithMetrics(w.mq.Metrics()))
	if err != nil {
		return fmt.Errorf("data: 创建 outbox relay: %w", err)
	}
	w.app.Add(relay)
	return nil
}

func (w *wiring) newLatest(store valkey.Store) *latest.Queue {
	c, u := w.cfg.Latest, w.write
	return latest.New(latest.Config{Concurrency: c.BackfillConcurrency, Queue: c.BackfillQueue, Wait: c.BackfillWait},
		latest.Dependencies{
			Clock: w.app.Clock(), Store: store, History: u.reads, Routes: w.routes, Schemas: w.schemas,
			Proof: w.evidence, Floor: w, Valkey: u.valkey, TD: u.td, Product: u.product,
			Observe: func(result string) { u.metrics.backfills.WithLabelValues(result).Inc() },
			Length:  func(n int) { u.metrics.queue.Set(float64(n)) },
		})
}

func (w *wiring) addProbes(store valkey.Store) {
	u := w.write
	add := func(name string, b *circuit.Breaker, probe func(context.Context, circuit.Target) error) {
		w.app.Add(app.ComponentFunc(name+"-breaker", func(ctx context.Context) error { return b.Run(ctx, probe) }))
	}
	add("tdengine", u.td, func(ctx context.Context, _ circuit.Target) error { return u.reads.Probe(ctx) })
	add("product", u.product, w.schemas.Probe)
	add("valkey", u.valkey, store.Probe)
	add("schema", u.compensation, func(ctx context.Context, _ circuit.Target) error {
		ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		return u.registry.Probe(ctx)
	})
}
