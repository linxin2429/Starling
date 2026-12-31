package server

import (
	"context"
	"errors"
	"math"
	"sync/atomic"
	"time"

	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/downlink"
	"github.com/linxin2429/Starling/pkg/health"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/broadcast"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/services/processor/conf"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
	"github.com/linxin2429/Starling/services/processor/internal/data"
	"github.com/linxin2429/Starling/services/processor/internal/service"
)

func (w *wiring) circuit(name string, policy conf.Policy, gates ...*biz.Gate) *data.Circuit {
	return data.NewCircuit(name, data.CircuitPolicy{
		Failures: policy.Failures, CloseSuccesses: policy.CloseSuccesses, ProbeInterval: policy.ProbeInterval,
		MaxProbeInterval: policy.MaxProbeInterval, WatchPeriod: policy.WatchPeriod,
	}, w.app.Clock(), w.app.Logger(), w.metrics, gates...)
}

func (w *wiring) products(gates []*biz.Gate) (*data.Products, <-chan struct{}, error) {
	a, c := w.app, w.cfg.ProductCache
	source := data.NewProductSource(productclient.New(w.product), w.circuit("product", w.cfg.Breaker.Product, gates...))
	opts := productclient.DefaultOptions()
	opts.Clock, opts.Registerer = a.Clock(), a.Metrics()
	opts.LoadTimeout = 2 * time.Second
	opts.MaxEntries, opts.TTL, opts.TTLJitter = c.MaxEntries, c.TTL, c.TTLJitter
	opts.NegativeTTL, opts.RefreshRate = c.NegativeTTL, c.RefreshRate
	cache, err := productclient.NewCache(source, opts)
	if err != nil {
		return nil, nil, err
	}
	handler := productclient.NewChangedHandler(cache)
	sub, err := broadcast.New(w.conn, a.Logger(), broadcast.Config{
		Name: "product-broadcast", Subsystem: "productclient", Description: "product 缓存失效广播",
	}, []broadcast.Handler{handler}, broadcast.WithRegisterer(a.Metrics()))
	if err != nil {
		return nil, nil, err
	}
	a.Add(cache, sub, source)
	models := productclient.CompiledOptions(w.cfg.ValidatorCache)
	return data.NewProducts(cache, models, a.Clock()), sub.Ready(), nil
}

func (w *wiring) publisher(gates []*biz.Gate) *data.Publisher {
	stream := w.cfg.Breaker.Stream
	events := w.circuit("events", stream.Policy, append(gates, w.timer)...)
	retry := w.circuit("script_retry", stream.Policy, w.uplinks...)
	ev := data.NewStreams(w.conn, events, mq.EventsStreamNames(w.cfg.NATS.Partitions),
		stream.StallTimeout, stream.MinFreeRatio)
	sr := data.NewStreams(w.conn, retry, []string{mq.StreamScriptRetry}, stream.StallTimeout, stream.MinFreeRatio)
	w.app.Add(ev, sr)
	down := downlink.NewClient(w.conn, downlink.ClientOptions{Service: "processor"})
	pub := data.NewPublisher(w.pub, down, w.app.Clock(), ev, sr, w.metrics)
	// app 先等待所有消费者退出，再逆序清理。此处必须晚于 nats 的登记，
	// 否则连接开始 drain 时会先撤下 JetStream 异步回执的订阅。
	w.app.OnStop("processor-pubacks", pub.Drain)
	return pub
}

func (w *wiring) pipeline(ctx context.Context) error {
	cfg, a := w.cfg, w.app
	gates := make([]*biz.Gate, 0, len(w.retries)+len(w.uplinks))
	gates = append(gates, w.uplinks...)
	for _, gate := range w.retries {
		gates = append(gates, gate)
	}
	products, ready, err := w.products(gates)
	if err != nil {
		return err
	}
	pub := w.publisher(gates)
	evidence, err := w.evidence(ctx, pub, gates)
	if err != nil {
		return err
	}
	reporter := service.NewReporter(a.Clock(), a.Logger())
	scheduler := schedulerv1.NewInternalServiceClient(w.scheduler)
	valkey := w.circuit("valkey", cfg.Breaker.Valkey)
	pipe := biz.NewPipeline(biz.Dependencies{
		Clock: a.Clock(), Metrics: w.metrics, Report: reporter.Report, Publisher: pub, Notify: pub, Ingest: evidence,
		Codec:    data.EventCodec{},
		Products: products, Scripts: data.Scripts{Client: w.scripts},
		Timers:   data.NewTimers(scheduler, w.circuit("scheduler", cfg.Breaker.Scheduler)),
		Window:   data.NewWindow(w.cache, a.Clock(), valkey),
		Sessions: data.NewSessions(session.NewReaderWithClock(w.cache, a.Clock()), valkey),
	}, cfg.Script.MaxInFlightPerTenant, cfg.Script.MaxInFlightPerPool)
	consumers, err := service.NewConsumers(cfg.NATS.Partitions, cfg.Ingest.SourceEpoch, pipe, w.metrics, reporter)
	if err != nil {
		return err
	}
	if err := w.telemetry(consumers, pipe, ready); err != nil {
		return err
	}
	a.Add(app.ComponentFunc("processor-retry-usage", func(ctx context.Context) error { return w.usage(ctx, pipe) }))
	for partition, gate := range w.uplinks {
		spec := consumers.BatchSpec("", gate)
		if len(w.uplinks) > 1 {
			// 每个流的 durable 身份不变，容量被占满时只暂停受影响的分区。
			spec.Streams = []string{spec.Streams[partition]}
		}
		if err := w.consumer(spec, gate, ready); err != nil {
			return err
		}
	}
	if err := w.consumer(consumers.TimerSpec(w.timer), w.timer, ready); err != nil {
		return err
	}
	for _, pool := range cfg.Script.PoolNames() {
		gate := w.retries[pool]
		if err := w.consumer(consumers.BatchSpec(pool, gate), gate, ready); err != nil {
			return err
		}
	}
	return nil
}

// telemetry 装配遥测日志处理器。它与现有消费者共用流水线、产品缓存和去重窗口。
func (w *wiring) telemetry(consumers *service.Consumers, pipe *biz.Pipeline, ready <-chan struct{}) error {
	if !w.cfg.Telemetry.Enabled {
		return nil
	}
	epoch, err := idgen.Parse(w.cfg.Ingest.SourceEpoch)
	if err != nil {
		return err
	}
	a := w.app
	replica := idgen.NewString()
	logs, err := telemetry.NewLog(w.conn, conf.Name, replica, epoch, w.cfg.NATS.Partitions)
	if err != nil {
		return err
	}
	t := consumers.Telemetry(service.TelemetryDeps{
		Log: logs, State: telemetry.NewState(w.conn, epoch), Divert: telemetry.NewDiverter(w.conn, logs, conf.Name),
		Pipeline: pipe, Metrics: telemetry.NewMetrics(a.Metrics()), Clock: a.Clock(), Logger: a.Logger(),
		Replica: replica, Ready: ready,
	})
	a.Add(t)
	a.Health().Register(health.Func(t.Name(), func(context.Context) error {
		select {
		case <-t.Started():
			return nil
		default:
			return errors.New("processor: 等待取得遥测分区归属")
		}
	}))
	return nil
}

func (w *wiring) consumer(spec mq.ConsumerSpec, gate *biz.Gate, ready <-chan struct{}) error {
	consumer, err := mq.NewConsumer(w.conn, spec)
	if err != nil {
		return err
	}
	gate.Bind(consumer)
	var started atomic.Bool
	name := consumer.Name()
	if spec.Durable == biz.UplinkDurable && len(w.uplinks) > 1 {
		name += "-" + spec.Streams[0]
	}
	w.app.Add(app.ComponentFunc(name, func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return nil
		case <-ready:
		}
		started.Store(true)
		defer started.Store(false)
		return consumer.Run(ctx)
	}))
	// 首次就绪要求每个分区的 durable 都已出现。之后暂停和熔断不会使探针失败。
	w.app.Health().Register(health.Func(name, func(ctx context.Context) error {
		if !started.Load() {
			return errors.New("processor: 等待产品广播订阅")
		}
		select {
		case <-consumer.Ready():
			return nil
		case <-ctx.Done():
			return ctx.Err()
		default:
			return errors.New("processor: 等待分区消费与通告订阅启动")
		}
	}))
	return nil
}

func (w *wiring) usage(ctx context.Context, p *biz.Pipeline) error {
	ticker := w.app.Clock().NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		call, cancel := context.WithTimeout(ctx, time.Second)
		u, err := w.conn.StreamUsage(call, mq.StreamScriptRetry)
		cancel()
		if err == nil && u.Bytes <= math.MaxInt64 && u.MaxBytes <= math.MaxInt64 {
			p.SetRetryUsage(int64(u.Bytes), int64(u.MaxBytes))
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C():
		}
	}
}
