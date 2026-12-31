package server

import (
	"context"
	"fmt"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/conf"
)

// open 在资源创建成功时立即登记关闭动作。TDengine 与 Valkey 独立降级，均不参与就绪判定。
func (w *wiring) open(ctx context.Context) error {
	a, cfg := w.app, w.cfg
	var err error
	w.db, err = w.openPool(ctx, cfg.DB, "postgres")
	if err != nil {
		return err
	}
	a.Health().Register(w.db.Checker())
	if cfg.Has(conf.UnitAPI) {
		w.platform, err = w.openPool(ctx, cfg.DBPlatform, "postgres-platform")
		if err != nil {
			return err
		}
	}
	w.cache, err = cache.Open(cfg.Cache, cache.WithRegisterer(a.Metrics()), cache.WithContextTimeout())
	if err != nil {
		return fmt.Errorf("data: 连接 Valkey: %w", err)
	}
	a.OnStop("valkey", func(context.Context) error { return w.cache.Close() })
	w.mq, err = mq.Connect(ctx, cfg.NATS, mq.WithLogger(a.Logger()), mq.WithRegisterer(a.Metrics()),
		mq.WithClock(a.Clock()))
	if err != nil {
		return fmt.Errorf("data: 连接 NATS: %w", err)
	}
	a.OnStop("nats", w.mq.Close)
	a.Health().Register(w.mq.Checker())
	if err := mq.VerifyStreams(ctx, w.mq.JetStream(), requiredStreams(cfg)...); err != nil {
		return fmt.Errorf("data: JetStream 流未初始化或参数不匹配: %w", err)
	}
	w.publisher = mq.NewPublisher(w.mq, mq.PublisherOptions{Service: conf.Name, IDs: idgen.V7{}})
	w.writer = outbox.NewWriter(outbox.WriterOptions{Service: conf.Name, Clock: a.Clock(), IDs: idgen.V7{}})
	w.audit, err = audit.NewRecorder(conf.Name, w.writer, audit.WithClock(a.Clock()))
	if err != nil {
		return fmt.Errorf("data: 创建审计记录器: %w", err)
	}
	return nil
}

func (w *wiring) openPool(ctx context.Context, cfg db.Config, name string) (*db.DB, error) {
	pool, err := db.Open(ctx, cfg, db.WithName(name), db.WithRegisterer(w.app.Metrics()), db.WithClock(w.app.Clock()))
	if err != nil {
		return nil, fmt.Errorf("data: 连接 %s: %w", name, err)
	}
	w.app.OnStop(name, func(context.Context) error { pool.Close(); return nil })
	return pool, nil
}

// requiredStreams 包含 outbox 中的任务与审计，以及 api 可将死信重放到的流。
func requiredStreams(cfg *conf.Config) []jetstream.StreamConfig {
	o := mq.StreamOptions{}
	out := []jetstream.StreamConfig{mq.DomainStream(o), mq.AuditStream(o), mq.DLQStream(o), mq.TasksStream(o)}
	ingestEnabled := cfg.Has(conf.UnitWriter) && cfg.Writer.Ingest.SourceEpoch != ""
	if ingestEnabled {
		out = append(out, mq.IngestReceiptsStream(o), mq.RuleExecStream(o))
	}
	if cfg.Has(conf.UnitAPI) {
		out = append(out, mq.TimerStream(o))
	}
	if cfg.Has(conf.UnitAPI) || ingestEnabled {
		out = append(out, mq.ScriptRetryStream(o))
	}
	if cfg.Telemetry.Enabled {
		if ingestEnabled {
			out = append(out, mq.TelemetryStreams(cfg.NATS.Partitions, o, o, o, o)...)
		} else if cfg.Has(conf.UnitAPI) {
			out = append(out, mq.TelemetryRetryStream(o))
		}
	}
	for p := range cfg.NATS.Partitions {
		out = append(out, mq.EventsStream(p, o))
		if cfg.Has(conf.UnitWriter) {
			out = append(out, mq.TraceStream(p, o))
		}
		if cfg.Has(conf.UnitAPI) || ingestEnabled {
			out = append(out, mq.UplinkStream(p, o))
		}
	}
	return out
}

func (w *wiring) tdDeps(role string) tdx.Deps {
	var reg prometheus.Registerer = w.app.Metrics()
	if len(w.cfg.Units) > 1 {
		reg = prometheus.WrapRegistererWith(prometheus.Labels{"role": role}, reg)
	}
	return tdx.Deps{Clock: w.app.Clock(), Registerer: reg}
}
