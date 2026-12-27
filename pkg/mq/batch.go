package mq

import (
	"context"
	"errors"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/pkg/principal"
)

// processBatch 在同一时限内调用一次批处理器，逐条确认。批次可跨租户，公共上下文只携带系统身份。
func (c *Consumer) processBatch(ctx context.Context, q *msgQueue, items []*queued) {
	ds := make([]*Delivery, 0, len(items))
	links := make([]trace.Link, 0, len(items))
	for _, it := range items {
		d := c.delivery(it)
		if d == nil {
			continue
		}
		if sc := trace.SpanContextFromContext(ExtractTrace(ctx, d.Header)); sc.IsValid() {
			links = append(links, trace.Link{SpanContext: sc})
		}
		items[len(ds)] = it
		ds = append(ds, d)
	}
	if len(ds) == 0 {
		return
	}
	ctx = principal.WithPrincipal(ctx, servicePrincipal(c.spec.Service))
	ctx, span := c.conn.tracer.Start(ctx, "process "+c.spec.Durable,
		trace.WithSpanKind(trace.SpanKindConsumer), trace.WithLinks(links...),
		trace.WithAttributes(
			attribute.String("messaging.system", "nats"),
			attribute.String("messaging.operation.type", "process"),
			attribute.String("messaging.consumer.group.name", c.spec.Durable),
			attribute.Int("messaging.batch.message_count", len(ds)),
		))
	defer span.End()
	start := c.conn.clock.Now()
	results := c.invokeBatch(ctx, ds)
	elapsed := c.conn.clock.Since(start).Seconds()
	// 先放回需续期的消息，避免前序死信的同步发布拖延后续消息的续期。
	held := c.holdBatch(ctx, q, items, results)
	histogram := c.conn.metrics.handlerSeconds.WithLabelValues(c.spec.Durable)
	var pending []settlement
	for i, d := range ds {
		metrics.ObserveCtx(ctx, histogram, elapsed)
		if held && isHold(results[i]) {
			continue
		}
		s := c.decide(ctx, d, results[i])
		if s.result == ResultDLQ && !c.spec.DisableDLQ {
			pending = append(pending, s)
			continue
		}
		c.finishBatchItem(ctx, span, s)
	}
	c.finishDeadLetters(ctx, span, pending)
}

// invokeBatch 将 panic 或长度不匹配视为整批暂时失败，不能凭猜测确认其中一部分。
func (c *Consumer) invokeBatch(ctx context.Context, ds []*Delivery) (results []error) {
	var failure error
	defer func() {
		if r := recover(); r != nil {
			failure = fmt.Errorf("mq: BatchHandler panic: %v", r)
		}
		if failure != nil {
			results = make([]error, len(ds))
			for i := range results {
				results[i] = failure
			}
		}
	}()
	ctx, cancel := context.WithTimeout(ctx, c.spec.HandlerTimeout)
	defer cancel()
	results = c.spec.BatchHandler(ctx, ds)
	if len(results) != len(ds) {
		failure = fmt.Errorf("mq: BatchHandler 返回 %d 个结果，期望 %d 个", len(results), len(ds))
	}
	return results
}

func (c *Consumer) holdBatch(ctx context.Context, q *msgQueue, items []*queued, results []error) bool {
	var held []*queued
	for i, err := range results {
		if isHold(err) {
			held = append(held, items[i])
		}
	}
	return len(held) > 0 && c.retain(ctx, q, held)
}

func isHold(err error) bool {
	_, ok := errors.AsType[*holdError](err)
	return ok
}

// retain 在返回队列之前立即续期。若等待下一次周期续期，处理期间的时间可能使 AckWait 已到期。
func (c *Consumer) retain(ctx context.Context, q *msgQueue, items []*queued) bool {
	if !q.isPaused() {
		return false
	}
	for _, it := range items {
		if err := it.msg.InProgress(); err != nil {
			c.logger.WarnContext(ctx, "保留消息续期失败", log.Err(err))
		}
	}
	return q.hold(items)
}
