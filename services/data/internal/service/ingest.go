package service

import (
	"context"
	"errors"
	"log/slog"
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
	Decoder  Decoder
	Clock    clock.Clock
	Metrics  WriterMetrics
	Latest   *latest.Queue
	Valkey   *circuit.Breaker
	Progress *Progress
	Logger   *slog.Logger // 只用于遥测日志，可以为空
}

// Batch 构造设备、指令或追踪批处理器；同一批内的消息可以来自不同租户。
func (c Consumers) Batch(name string, writer *ingest.Writer) mq.BatchHandler {
	return func(ctx context.Context, ds []*mq.Delivery) []error {
		start := c.Clock.Now()
		messages := make([]ingest.Message, 0, len(ds))
		owner := make([]int, 0, len(ds))
		for i, d := range ds {
			messages = c.Decoder.Append(messages, &d.Message, name)
			if c.Progress != nil {
				c.Progress.checkDelivery(name, d, &messages[len(messages)-1])
			}
			for len(owner) < len(messages) {
				owner = append(owner, i)
			}
		}
		results := writer.Write(ctx, messages)
		if c.Progress != nil {
			c.Progress.persist(ctx, name, ds, messages, results, start)
		}
		return c.settle(ctx, name, ds, owner, results, start)
	}
}

// settle 记录一批的耗时与逐条记录的结果，归并为每次投递的处理结果。owner 是各条记录所属投递的下标。
func (c Consumers) settle(
	ctx context.Context, name string, ds []*mq.Delivery, owner []int, results []ingest.Result, start time.Time,
) []error {
	c.Metrics.Batch(ctx, name, c.Clock.Since(start))
	merged := make([]ingest.Result, len(ds))
	for i := range merged {
		merged[i].Outcome = ingest.Invalid
	}
	for i, r := range results {
		c.observe(ctx, name, ds[owner[i]], r.Outcome)
		merged[owner[i]] = combine(merged[owner[i]], r)
	}
	errs := make([]error, len(ds))
	for i, r := range merged {
		errs[i] = deliveryResult(r)
	}
	return errs
}

// combine 归并同一次投递的两条记录：需要暂停或重试的优先，有一条可接受就不按永久失败处理。
func combine(a, b ingest.Result) ingest.Result {
	if a.Outcome == ingest.Invalid || b.Outcome != ingest.Invalid && b.Outcome > a.Outcome {
		return b
	}
	return a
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

// Apply 成批合并属性最新值。模拟消息跳过写入和回填，已写入消息无需等待 TDengine。
func (c Consumers) Apply(ctx context.Context, ds []*mq.Delivery) []error {
	start := c.Clock.Now()
	owner := make([]int, len(ds))
	items := make([]latestItem, len(ds))
	for i, d := range ds {
		owner[i] = i
		m, err := c.Decoder.Decode(&d.Message, WriterLatest)
		if c.Progress != nil && err == nil {
			c.Progress.checkDelivery(WriterLatest, d, &m)
			err = m.Invalid
		}
		items[i] = latestItem{message: m, err: err, stream: d.Stream(), sequence: d.Sequence()}
	}
	return c.settle(ctx, WriterLatest, ds, owner, c.merge(ctx, items), start)
}

// latestItem 是一条待合并的属性事件及其物理位置，err 为解码结果。
type latestItem struct {
	message  ingest.Message
	err      error
	stream   string
	sequence uint64
}

// merge 合并一批属性最新值，逐条返回结果。
func (c Consumers) merge(ctx context.Context, items []latestItem) []ingest.Result {
	results := make([]ingest.Result, len(items))
	reports := make([]latest.Report, 0, len(items))
	index := make([]int, 0, len(items))
	var digests ingest.WireDigests
	for i := range items {
		item := &items[i]
		m := &item.message
		switch {
		case errors.Is(item.err, mq.ErrSkip), item.err == nil && m.Simulated:
			results[i].Outcome = ingest.Skipped
		case item.err != nil:
			results[i] = ingest.Result{Outcome: ingest.Invalid, Err: item.err}
		default:
			if len(items) > 1 {
				digests.Add(m)
			}
			t := latest.Trigger{Device: m.Device, Version: m.Version, Stream: item.stream, Sequence: item.sequence}
			reports = append(reports, latest.Report{
				Trigger: t, Points: m.Points, MID: m.Mid,
				Received: m.Received, Backfill: m.Backfill,
			})
			index = append(index, i)
		}
	}
	// 首次出现的报文也须隔离。不能在合并及签发之后才检查同批中的重放版本。
	if len(digests.Conflicts) > 0 {
		n := 0
		for i := range reports {
			if digests.Conflicts[reports[i].MID] {
				results[index[i]] = ingest.Result{Outcome: ingest.Invalid, Err: ingest.ErrInvalid}
				continue
			}
			reports[n], index[n] = reports[i], index[i]
			n++
		}
		reports, index = reports[:n], index[:n]
	}
	errs := c.Latest.Apply(ctx, reports)
	open := c.Valkey.IsOpen()
	for i, err := range errs {
		results[index[i]] = mergeResult(err, open)
	}
	return results
}

// mergeResult 在熔断打开时把可重试的失败留在本地续期，不消耗投递次数。
func mergeResult(err error, open bool) ingest.Result {
	switch {
	case err == nil:
		return ingest.Result{Outcome: ingest.Written}
	case errors.Is(err, ingest.ErrInvalid):
		return ingest.Result{Outcome: ingest.Invalid, Err: err}
	case open:
		return ingest.Result{Outcome: ingest.Held, Err: err}
	default:
		return ingest.Result{Outcome: ingest.Retry, Err: err}
	}
}
