package service

import (
	"context"
	"errors"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz/circuit"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/latest"
)

// WriterMetrics 保存批次处理时间、单条结果与发布到写入的耗时。
type WriterMetrics interface {
	Batch(ctx context.Context, consumer string, duration time.Duration)
	Message(ctx context.Context, consumer, result string, latency time.Duration)
}

// Consumers 把领域结果逐条映射为 MQ-49 的确认、退避、暂停或永久失败。
type Consumers struct {
	Decoder Decoder
	Clock   clock.Clock
	Metrics WriterMetrics
	Latest  *latest.Queue
	Valkey  *circuit.Breaker
}

// Batch 构造设备、指令或追踪批处理器；同一批内的消息可以来自不同租户。
func (c Consumers) Batch(name string, writer *ingest.Writer) mq.BatchHandler {
	return func(ctx context.Context, ds []*mq.Delivery) []error {
		start := c.Clock.Now()
		messages := make([]ingest.Message, len(ds))
		for i, d := range ds {
			m, err := c.Decoder.Decode(&d.Message, name)
			m.Invalid = err
			messages[i] = m
		}
		results := writer.Write(ctx, messages)
		c.Metrics.Batch(ctx, name, c.Clock.Since(start))
		errs := make([]error, len(ds))
		for i, r := range results {
			c.observe(ctx, name, ds[i], r.Outcome)
			errs[i] = deliveryResult(r)
		}
		return errs
	}
}

func deliveryResult(r ingest.Result) error {
	switch r.Outcome {
	case ingest.Invalid:
		return mq.Permanent(r.Err)
	case ingest.Held:
		return mq.Hold(r.Err)
	case ingest.Retry:
		return r.Err
	case ingest.Expired, ingest.Skipped:
		return mq.ErrSkip
	case ingest.Written:
		return nil
	}
	return errors.New("未识别的写入结果")
}

func (c Consumers) observe(ctx context.Context, name string, d *mq.Delivery, result ingest.Outcome) {
	elapsed := time.Duration(-1)
	if result == ingest.Written && !d.PublishedAt().IsZero() {
		elapsed = max(0, c.Clock.Since(d.PublishedAt()))
	}
	c.Metrics.Message(ctx, name, result.String(), elapsed)
}

// Apply 单条处理属性最新值。模拟消息跳过写入和回填，已写入消息无需等待 TDengine。
func (c Consumers) Apply(ctx context.Context, d *mq.Delivery) error {
	start := c.Clock.Now()
	outcome := ingest.Invalid
	defer func() {
		c.observe(ctx, WriterLatest, d, outcome)
		c.Metrics.Batch(ctx, WriterLatest, c.Clock.Since(start))
	}()
	m, err := c.Decoder.Decode(&d.Message, WriterLatest)
	if err != nil {
		return mq.Permanent(err)
	}
	if m.Simulated {
		outcome = ingest.Skipped
		return mq.ErrSkip
	}
	trigger := latest.Trigger{Device: m.Device, Version: m.Version, Stream: d.Stream(), Sequence: d.Sequence()}
	err = c.Latest.Apply(ctx, trigger, m.Points)
	switch {
	case err == nil:
		outcome = ingest.Written
		return nil
	case errors.Is(err, ingest.ErrInvalid):
		return mq.Permanent(err)
	case c.Valkey.IsOpen():
		outcome = ingest.Held
		return mq.Hold(err)
	default:
		outcome = ingest.Retry
		return err
	}
}
