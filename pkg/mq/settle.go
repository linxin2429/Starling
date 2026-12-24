package mq

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/log"
)

// settlement 表示单条投递的确认决定。只有转存死信要等待服务端应答。
type settlement struct {
	d      *Delivery
	cause  error
	result string
	class  string
	delay  time.Duration
}

// decide 统一逐条与批量模式的错误分类。Hold 未被保留时按普通错误退避，不继承内部标记。
func (c *Consumer) decide(ctx context.Context, d *Delivery, err error) settlement {
	s := settlement{d: d, cause: err}
	hold := isHold(err)
	switch {
	case err == nil:
		s.result = ResultAck
	case !hold && (errors.Is(err, ErrSkip) || errors.Is(err, errDuplicate)):
		s.result = ResultSkipped
	case !hold && IsPermanent(err):
		s.result, s.class = ResultDLQ, DLQReasonPermanent
	case d.NumDelivered() >= uint64(c.spec.MaxDeliver): //nolint:gosec // MaxDeliver 已校验为正数
		s.result, s.class = ResultDLQ, DLQReasonMaxDeliver
	default:
		s.result = ResultNak
		delay, ok := RetryDelay(err)
		if !ok || hold {
			delay = c.spec.Retry.Delay(d.NumDelivered())
		}
		s.delay = delay
	}
	if s.result == ResultDLQ && !c.spec.DisableDLQ {
		if e := d.InProgress(); e != nil {
			c.logger.WarnContext(ctx, "转存死信前续期失败", log.Err(e))
		}
	}
	return s
}

func (c *Consumer) finish(ctx context.Context, s settlement) string {
	result, d := s.result, s.d
	switch result {
	case ResultAck, ResultSkipped:
		c.ack(ctx, d)
	case ResultDLQ:
		result = c.deadLetter(ctx, d, s.class, s.cause)
	case ResultNak:
		c.logger.WarnContext(ctx, "消息处理失败，稍后重投", "delivered", d.NumDelivered(),
			"delay", s.delay.String(), "type", d.Type(), log.Err(s.cause))
		c.nak(ctx, d, s.delay)
	}
	c.conn.metrics.handled.WithLabelValues(c.spec.Durable, result).Inc()
	return result
}

func (c *Consumer) finishBatchItem(ctx context.Context, span trace.Span, s settlement) {
	result := c.finish(s.d.Context(ctx), s)
	if result != ResultAck && result != ResultSkipped {
		span.RecordError(s.cause)
		span.SetStatus(codes.Error, result)
	}
}

// finishDeadLetters 只处理已续期的死信。整批共用半个 AckWait，留出时间确认原消息并限制停机等待。
// 单条直接写。多条时限制并发，避免某条丢失回执使同批其他死信都没有机会发出。
func (c *Consumer) finishDeadLetters(ctx context.Context, span trace.Span, pending []settlement) {
	if len(pending) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, min(settleTimeout, c.spec.AckWait/2))
	defer cancel()
	if len(pending) == 1 {
		c.finishBatchItem(ctx, span, pending[0])
		return
	}
	const maxWorkers = 8
	var workers sync.WaitGroup
	jobs := make(chan settlement)
	for range min(len(pending), maxWorkers) {
		workers.Go(func() {
			for item := range jobs {
				c.finishBatchItem(ctx, span, item)
			}
		})
	}
	for _, item := range pending {
		jobs <- item
	}
	close(jobs)
	workers.Wait()
}
