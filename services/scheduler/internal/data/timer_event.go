package data

import (
	"context"
	"time"

	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

// timerEvent 让直接投递与覆盖前在租户事务中的补投递使用相同事件、去重 ID 和计划到期时间。
func timerEvent(t *biz.Timer) mq.Event {
	// protobuf 的最早合法时刻等于 Go 的零时间，mq 会把它解释为“现在”。
	// 只在构造毫秒精度的 ce-time 时避开该哨兵值，消息体始终保留原始时刻。
	headerTime := t.FireAt
	if headerTime.IsZero() {
		headerTime = headerTime.Add(time.Nanosecond)
	}
	payload := &eventv1.TimerFired{
		FireId: t.FireID.String(), TenantId: t.TenantID.String(), Owner: t.Owner, Kind: t.Key.Kind, Key: t.Key.Name,
		Version: t.Version, FireTime: timestamppb.New(t.FireAt), ScheduleTime: timestamppb.New(t.ScheduledAt),
		Payload: t.Payload,
	}
	if t.Key.Kind == biz.CronKind {
		payload.CronRevision, payload.OccurrenceId, payload.OccurrenceSeq = t.CronRevision, payload.FireId, t.Version
	}
	return mq.Event{
		ID: t.FireID, Subject: mq.TimerSubject(t.Owner, t.Key.Kind), Type: mq.CETypeTimerFired,
		Tenant: t.TenantID, Time: headerTime,
		Payload: payload,
	}
}

func eventContext(ctx context.Context, parent string) context.Context {
	if parent == "" {
		return ctx
	}
	return propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": parent})
}

// FirePublisher 把每页定时器作为一批异步发布，保留与输入同序的逐条 PubAck。
type FirePublisher struct {
	builder   *mq.Builder
	publisher *mq.Publisher
	tracer    trace.Tracer
}

// NewFirePublisher 创建发布器，消息头与 outbox 共用 pkg/mq 的构造规则。
func NewFirePublisher(b *mq.Builder, p *mq.Publisher, t trace.Tracer) *FirePublisher {
	return &FirePublisher{builder: b, publisher: p, tracer: t}
}

// Publish 以 span link 关联已采样的登记，消息头沿用登记时的 traceparent。
func (p *FirePublisher) Publish(ctx context.Context, ts []*biz.Timer) []biz.FireResult {
	if len(ts) == 0 {
		return nil
	}
	var links []trace.Link
	for _, t := range ts {
		if t.TraceParent != "" {
			sc := trace.SpanContextFromContext(eventContext(ctx, t.TraceParent))
			if sc.IsSampled() {
				links = append(links, trace.Link{SpanContext: sc})
			}
		}
	}
	operation := "scheduler.dispatch"
	if kind := ts[0].Key.Kind; kind == biz.CronKind || kind == biz.InspectionKind {
		operation = "scheduler.cron.publish"
	}
	ctx, span := p.tracer.Start(ctx, operation, trace.WithLinks(links...), trace.WithAttributes(
		attribute.Int("scheduler.shard", ts[0].Shard), attribute.Int("scheduler.count", len(ts))))
	defer span.End()
	results := make([]biz.FireResult, len(ts))
	msgs := make([]*nats.Msg, 0, len(ts))
	positions := make([]int, 0, len(ts))
	for i, t := range ts {
		ev := timerEvent(t)
		msg, err := p.builder.Build(eventContext(ctx, t.TraceParent), &ev)
		if err != nil {
			results[i].Err = err
			span.RecordError(err)
			continue
		}
		positions = append(positions, i)
		msgs = append(msgs, msg)
	}
	for i, got := range p.publisher.PublishMsgs(ctx, msgs) {
		results[positions[i]] = biz.FireResult{
			Duplicate: got.Ack.Duplicate, Err: got.Err, Unavailable: mq.IsNoPubAck(got.Err) || mq.IsStreamFull(got.Err),
		}
	}
	return results
}
