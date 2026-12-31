package server

import (
	"context"
	"fmt"
	"time"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/biz/circuit"
	"github.com/linxin2429/Starling/services/data/internal/biz/cmdlog"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/data/tdengine"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

func consumerSpec(name string, partitions int) mq.ConsumerSpec {
	s := mq.ConsumerSpec{
		Service: conf.Name, Durable: name, Streams: mq.EventsStreamNames(partitions),
		AckWait: 60 * time.Second, HandlerTimeout: conf.HandlerTimeout, MaxDeliver: 8, Concurrency: 1,
		BatchSize: 500, MaxBatch: 1000, MaxWait: 100 * time.Millisecond,
	}
	switch name {
	case service.WriterTD:
		s.FilterSubjects = []string{
			mq.EventTypeFilter(mq.EventTypeProp), mq.EventTypeFilter(mq.EventTypeEvent),
			mq.EventTypeFilter(mq.EventTypeStatus),
		}
		s.MaxAckPending = 6512
	case service.WriterRuleExec:
		s.Streams = []string{mq.StreamRuleExec}
		s.FilterSubjects = []string{mq.RuleExecFilter()}
		s.MaxAckPending, s.BatchSize, s.MaxBatch, s.Concurrency = 8192, 256, 500, 2
	case service.WriterReceipt:
		s.Streams = []string{mq.StreamIngestReceipts}
		s.FilterSubjects = []string{mq.IngestReceiptFilter()}
		s.MaxAckPending, s.BatchSize, s.MaxBatch, s.Concurrency = 2048, 64, 0, 4
		s.AckWait, s.HandlerTimeout, s.MaxWait = 30*time.Second, 10*time.Second, 0
	case service.WriterTrace:
		s.Streams = mq.TraceStreamNames(partitions)
		s.FilterSubjects = []string{"iot.trace.*"}
		// 一条消息含一组追踪，最多约 200 行。
		s.MaxAckPending, s.BatchSize, s.MaxBatch = 576, 64, 64
		s.MaxDeliver, s.DisableDLQ = 5, true
	case service.WriterCommand:
		s.FilterSubjects = []string{mq.EventTypeFilter(mq.EventTypeCmd)}
		s.MaxAckPending, s.BatchSize, s.MaxBatch, s.MaxWait = 2912, 100, 500, 200*time.Millisecond
	case service.WriterLatest:
		s.FilterSubjects = []string{mq.EventTypeFilter(mq.EventTypeProp)}
		s.MaxAckPending, s.BatchSize, s.Concurrency = 2560, 256, 2
		s.MaxBatch, s.MaxWait = 128, 20*time.Millisecond
		s.AckWait, s.HandlerTimeout = 30*time.Second, 10*time.Second
	case service.DomainTSL, service.DomainTenant:
		s.Streams = []string{mq.StreamDomain}
		s.MaxAckPending, s.BatchSize, s.MaxBatch, s.MaxWait = 100, 16, 0, 0
		if name == service.DomainTSL {
			s.FilterSubjects = []string{mq.DomainSubject("product", "tsl", "published")}
			s.MaxDeliver = 12
		} else {
			s.FilterSubjects = []string{
				mq.DomainSubject("iam", "tenant", "created"), mq.DomainSubject("iam", "tenant", "updated"),
			}
			s.AckWait, s.HandlerTimeout = 30*time.Second, 10*time.Second
		}
	}
	return s
}

func (w *wiring) batch(name string, gate *circuit.Gate, guard func(context.Context) error) mq.BatchHandler {
	return w.write.handlers.Batch(name, w.recordWriter(name, gate, guard))
}

// recordWriter 组装时序写入，EVENTS 消费者与遥测日志的读者共用。
func (w *wiring) recordWriter(name string, gate *circuit.Gate, guard func(context.Context) error) *ingest.Writer {
	u, cfg := w.write, w.cfg.Writer
	trace, _ := tdx.LookupDatabase(schema.TraceDatabase)
	ops, _ := tdx.LookupDatabase(schema.OpsDatabase)
	planner := ingest.Planner{
		Clock: w.app.Clock(), Routes: w.routes, Schemas: w.schemas,
		Trace: route.Database{Name: trace.Name, KeepDays: trace.KeepDays},
		Ops:   route.Database{Name: ops.Name, KeepDays: ops.KeepDays},
	}
	if name == service.WriterTD && u.handlers.Progress != nil {
		planner.Models = pg.WriteModels{Evidence: w.evidence, Epoch: u.handlers.Progress.Epoch}
	}
	sink := &ingest.Coalescer{Sink: tdengine.Writer{Client: u.client, Clock: w.app.Clock(), Guard: guard}}
	writer := &ingest.Writer{
		Planner: planner, Sink: sink, Repair: u.repair,
		Breaker: u.td, Gate: gate, Timeout: cfg.BatchTimeout,
	}
	if name == service.WriterCommand {
		writer.Timeout = cfg.CmdlogBatchTimeout
		writer.Filter = cmdlog.New(u.reads, u.td, cfg.CmdlogReadTimeout,
			func(n int) { u.metrics.stale.Add(float64(n)) })
	}
	return writer
}

func (w *wiring) addConsumers() error {
	u := w.write
	items := []struct {
		name string
		gate *circuit.Gate
	}{
		{service.WriterTD, &u.device},
		{service.WriterTrace, &u.trace},
		{service.WriterLatest, &u.live},
		{service.DomainTenant, nil},
		{service.WriterReceipt, &u.receipt},
		{service.WriterRuleExec, &u.archive},
	}
	for _, item := range items {
		if u.handlers.Progress == nil && (item.name == service.WriterReceipt || item.name == service.WriterRuleExec) {
			continue
		}
		spec := consumerSpec(item.name, w.cfg.NATS.Partitions)
		if u.handlers.Progress != nil {
			switch item.name {
			case service.WriterTD:
				spec.FilterSubjects = []string{mq.EventsFilter()}
				spec.BindExisting = true
			case service.WriterLatest, service.WriterReceipt, service.WriterRuleExec:
				spec.BindExisting = true
			}
		}
		switch item.name {
		case service.WriterReceipt:
			spec.Handler = u.handlers.Progress.Receipt
		case service.WriterLatest:
			spec.BatchHandler = u.handlers.Apply
		case service.DomainTenant:
			spec.Handler = service.Domains{Routes: w.routes}.Tenant
		default:
			spec.BatchHandler = w.batch(item.name, item.gate, nil)
		}
		consumer, err := mq.NewConsumer(w.mq, spec)
		if err != nil {
			return fmt.Errorf("data: 创建消费者 %s: %w", item.name, err)
		}
		w.app.Add(app.ComponentFunc(consumer.Name(), func(ctx context.Context) error {
			if item.gate != nil {
				detach := item.gate.Attach(consumer)
				defer detach()
			}
			return consumer.Run(ctx)
		}))
	}
	return nil
}
