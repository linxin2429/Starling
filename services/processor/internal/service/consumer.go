package service

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

// MessageCounter 统计每条信封本次处理的实际结果。
type MessageCounter interface {
	Message(ctx context.Context, result string, parent *trace.SpanContext)
}

// Reporter 在消费边界对降级、配置刷新、转存与产品损坏日志限频。
type Reporter struct {
	mu        sync.Mutex
	last      map[logKey]time.Time
	nextSweep time.Time
	clock     clock.Clock
	logger    *slog.Logger
}

type logKey struct {
	id     uuid.UUID
	reason string
}

// NewReporter 创建进程级报告器。
func NewReporter(clk clock.Clock, logger *slog.Logger) *Reporter {
	return &Reporter{last: make(map[logKey]time.Time), clock: clk, logger: logger}
}

func (r *Reporter) allow(key logKey) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.clock.Now()
	if last, ok := r.last[key]; ok && now.Sub(last) < time.Minute {
		return false
	}
	if len(r.last) >= 20000 {
		if now.Before(r.nextSweep) {
			return false
		}
		r.nextSweep = now.Add(time.Second)
		for k, t := range r.last {
			if now.Sub(t) >= time.Minute {
				delete(r.last, k)
			}
		}
		if len(r.last) >= 20000 {
			return false
		}
	}
	r.last[key] = now
	return true
}

// Report 接受流水线有限的原因标签，不记录设备原文或脚本。
func (r *Reporter) Report(ctx context.Context, e biz.Envelope, reason, pool string, cost time.Duration) {
	id := e.ProductID
	if reason == "tenant_overload" {
		id = e.TenantID
	}
	if !r.allow(logKey{id, reason}) {
		return
	}
	level := slog.LevelWarn
	if reason == "data_corrupted" {
		level = slog.LevelError
	}
	r.logger.Log(ctx, level, "上行处理异常或配置变更", "reason", reason, "tenant_id", e.TenantID,
		"product_id", e.ProductID, "pool", pool, "script_average", cost)
}

// Consumers 为 UPLINK、SCRIPT_RETRY 和 TIMERS 装配协议解码与确认边界。
type Consumers struct {
	decoder  decoder
	pipeline *biz.Pipeline
	metrics  MessageCounter
	reporter *Reporter
}

// NewConsumers 预编译上行信封与到期通知的校验规则。
func NewConsumers(partitions int, sourceEpoch string, pipeline *biz.Pipeline, metrics MessageCounter,
	reporter *Reporter,
) (*Consumers, error) {
	d, err := newDecoder(partitions)
	if err != nil {
		return nil, err
	}
	d.sourceEpoch = sourceEpoch
	return &Consumers{decoder: d, pipeline: pipeline, metrics: metrics, reporter: reporter}, nil
}

// BatchSpec 返回主消费或指定脚本池的批量消费配置。池名为空表示主消费。
func (c *Consumers) BatchSpec(pool string, gate *biz.Gate) mq.ConsumerSpec {
	spec := mq.ConsumerSpec{
		Service: "processor", Durable: biz.UplinkDurable, Streams: mq.UplinkStreamNames(c.decoder.partitions),
		FilterSubjects: []string{"iot.up.>"}, AckWait: 30 * time.Second, HandlerTimeout: 10 * time.Second,
		MaxDeliver: 8, MaxAckPending: biz.UplinkPending, BatchSize: biz.UplinkBatchSize,
		Concurrency: biz.UplinkConcurrency, MaxBatch: biz.UplinkBatchSize,
		MaxWait:      20 * time.Millisecond,
		BatchHandler: func(ctx context.Context, ds []*mq.Delivery) []error { return c.batch(ctx, ds, pool, gate) },
	}
	if pool != "" {
		spec.Durable = "processor-script-" + pool
		spec.Streams = []string{mq.StreamScriptRetry}
		spec.FilterSubjects = []string{mq.ScriptRetrySubject(pool, false), mq.ScriptRetrySubject(pool, true)}
		spec.MaxDeliver = 20
		spec.MaxAckPending = 4096
	}
	return spec
}

// TimerSpec 返回离线定时器的批量消费配置。重连尖峰时每秒约 1700 条到期，逐条读会话并等待发布确认来不及处理。
func (c *Consumers) TimerSpec(gate *biz.Gate) mq.ConsumerSpec {
	return mq.ConsumerSpec{
		Service: "processor", Durable: "processor-timer", Streams: []string{mq.StreamTimers},
		FilterSubjects: []string{"timer.processor.>"}, AckWait: 30 * time.Second, HandlerTimeout: 10 * time.Second,
		MaxDeliver: 8, MaxAckPending: 1600, BatchSize: 64, Concurrency: 4, MaxBatch: 64, MaxWait: 20 * time.Millisecond,
		BatchHandler: func(ctx context.Context, ds []*mq.Delivery) []error { return c.expire(ctx, ds, gate) },
	}
}

func (c *Consumers) expire(ctx context.Context, ds []*mq.Delivery, gate *biz.Gate) []error {
	errs := make([]error, len(ds))
	indexes := make([]int, 0, len(ds))
	expiries := make([]biz.Expiry, 0, len(ds))
	for i, d := range ds {
		if typ := d.Type(); typ != "" && typ != mq.CETypeTimerFired {
			errs[i] = mq.ErrSkip
			continue
		}
		e, fire, err := c.decoder.timer(&d.Message)
		if err != nil {
			errs[i] = mq.Permanent(err)
			continue
		}
		if sc := deliveryParent(ctx, d); sc.IsValid() {
			e.TraceParent = &sc
		}
		expiries = append(expiries, biz.Expiry{Envelope: e, FireTime: fire})
		indexes = append(indexes, i)
	}
	if len(expiries) == 0 {
		return errs
	}
	for i, err := range c.pipeline.Fire(ctx, expiries) {
		idx := indexes[i]
		_, errs[idx] = disposition(biz.Result{Err: err}, gate)
		if errors.Is(err, biz.ErrHandlerPanic) {
			c.reporter.logger.ErrorContext(ds[idx].Context(ctx), "定时器处理发生 panic，等待单条重试",
				"mid", expiries[i].Envelope.MID)
		}
	}
	return errs
}

// deliveryParent 遇到缺失或非法的头时不能把当前批次的 span 当成来信的父链路。
func deliveryParent(ctx context.Context, d *mq.Delivery) trace.SpanContext {
	if d.Header.Get(mq.HeaderTraceparent) == "" {
		return trace.SpanContext{}
	}
	ctx = trace.ContextWithSpanContext(ctx, trace.SpanContext{})
	return trace.SpanContextFromContext(mq.ExtractTrace(ctx, d.Header))
}

// startBatch 每条投递只提取一次。按原始序号复用有效链接，跳过坏报文时也不会错位。
func startBatch(ctx context.Context, ds []*mq.Delivery) (context.Context, trace.Span, []*trace.SpanContext) {
	links := make([]trace.Link, 0, len(ds))
	parents := make([]*trace.SpanContext, len(ds))
	for i, d := range ds {
		sc := deliveryParent(ctx, d)
		if sc.IsValid() {
			links = append(links, trace.Link{SpanContext: sc})
			parents[i] = &links[len(links)-1].SpanContext
		}
	}
	ctx, span := otel.Tracer("processor").Start(ctx, "processor.HandleBatch", trace.WithLinks(links...))
	return ctx, span, parents
}

func (c *Consumers) batch(ctx context.Context, ds []*mq.Delivery, pool string, gate *biz.Gate) []error {
	ctx, cancel := context.WithTimeout(ctx, biz.BatchBudget)
	defer cancel()
	ctx, span, parents := startBatch(ctx, ds)
	defer span.End()
	errs := make([]error, len(ds))
	indexes := make([]int, 0, len(ds))
	envs := make([]biz.Envelope, 0, len(ds))
	for i, d := range ds {
		if typ := d.Type(); typ != "" && typ != mq.CETypeUplinkReceived && c.decoder.sourceEpoch == "" {
			errs[i] = mq.ErrSkip
			continue
		}
		e, err := c.decoder.uplink(&d.Message, pool)
		if err == nil && c.decoder.sourceEpoch != "" {
			e.Delivery, err = c.decoder.position(&d.Message, d.Stream(), d.Sequence(), e, pool)
		}
		if err != nil {
			errs[i] = mq.Permanent(err)
			c.metrics.Message(ctx, "invalid", nil)
			continue
		}
		e.NumDelivered = d.NumDelivered()
		e.TraceParent = parents[i]
		envs = append(envs, e)
		indexes = append(indexes, i)
	}
	if len(envs) == 0 {
		return errs
	}
	for i, res := range c.pipeline.HandleBatch(ctx, envs) {
		idx := indexes[i]
		result, err := disposition(res, gate)
		c.observeResult(ctx, envs[i], result)
		errs[idx] = err
		if errors.Is(err, biz.ErrHandlerPanic) {
			c.reporter.logger.ErrorContext(ds[idx].Context(ctx), "上行处理发生 panic，等待单条重试", "mid", envs[i].MID)
		}
		if errors.Is(err, biz.ErrProductCorrupted) {
			c.reporter.Report(ds[idx].Context(ctx), envs[i], "data_corrupted", pool, 0)
		}
	}
	return errs
}

// observeResult 将每次上报的结果关联到原信封，避免同批另一设备的链路出现在 exemplar 中。
// 只在临时打开 DEBUG 时记录逐条诊断信息，原载荷、凭据和报错原文不得写入。
func (c *Consumers) observeResult(ctx context.Context, e biz.Envelope, result string) {
	if e.Kind != biz.Publish {
		c.metrics.Message(ctx, result, nil)
		return
	}
	c.metrics.Message(ctx, result, e.TraceParent)
	if c.reporter == nil || !c.reporter.logger.Enabled(ctx, slog.LevelDebug) {
		return
	}
	var links []trace.Link
	if e.TraceParent != nil && e.TraceParent.IsValid() {
		if batch := trace.SpanContextFromContext(ctx); batch.IsValid() {
			links = []trace.Link{{SpanContext: batch}}
		}
		ctx = trace.ContextWithSpanContext(ctx, *e.TraceParent)
	}
	mid := e.MID.String()
	ctx, span := otel.Tracer("processor").Start(ctx, "processor.UplinkResult", trace.WithLinks(links...),
		trace.WithAttributes(attribute.String("iot.mid", mid), attribute.String("iot.result", result)))
	defer span.End()
	c.reporter.logger.DebugContext(ctx, "上行信封处理结果", "mid", mid, "result", result)
}

func disposition(result biz.Result, gate *biz.Gate) (string, error) {
	switch {
	case result.Err == nil:
		return result.Label, nil
	case biz.Permanent(result.Err):
		return "invalid", mq.Permanent(result.Err)
	case gate.Paused():
		return "hold", mq.Hold(result.Err)
	default:
		return "retry", result.Err
	}
}
