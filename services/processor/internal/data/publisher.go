package data

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

const (
	eventCapacity = 3072
	traceCapacity = 1024
)

type messagePublisher interface {
	PublishMsgAsync(context.Context, *nats.Msg, ...mq.PubOption) (*mq.PubFuture, error)
	PublishCore(context.Context, mq.Event) error
}

// Publisher 使用独立的名额限制持久化事件与辅助追踪。只有最终回调归还异步在途名额。
type Publisher struct {
	blocked        func() bool
	pub            messagePublisher
	builder        *mq.Builder
	clock          clock.Clock
	events, retry  *Streams
	pending, trace chan struct{}
	draining       atomic.Bool
	drained        chan struct{}
	drainOnce      sync.Once
	down           downlinkPublisher
	metrics        *Metrics
}

// NewPublisher 构造共享的 EVENTS、SCRIPT_RETRY、TRACE 与 core 发布端口。
func NewPublisher(pub messagePublisher, down downlinkPublisher, clk clock.Clock,
	events, retry *Streams, m *Metrics,
) *Publisher {
	return &Publisher{
		pub: pub, builder: mq.NewBuilder("processor", clk, nil), clock: clk, events: events, retry: retry,
		pending: make(chan struct{}, eventCapacity), trace: make(chan struct{}, traceCapacity),
		drained: make(chan struct{}), down: down, metrics: m,
	}
}

// Drain 在消费者退出后调用。异步提交由 NATS 的确认超时限制，退出预算更短时以 ctx 为准。
// 只等两类完成回调，不另外启动等待协程，也不改变在途名额。
func (p *Publisher) Drain(ctx context.Context) error {
	p.draining.Store(true)
	if p.signalIfIdle() {
		return nil
	}
	select {
	case <-p.drained:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("processor: 等待发布确认（主发布 %d，追踪 %d）: %w", len(p.pending), len(p.trace), ctx.Err())
	}
}

func (p *Publisher) signalIfIdle() bool {
	if len(p.pending) != 0 || len(p.trace) != 0 {
		return false
	}
	p.drainOnce.Do(func() { close(p.drained) })
	return true
}

// release 在记账、结果投递都完成后归还名额。退出与最后一次完成并发时双方都会检查。
func (p *Publisher) release(slots chan struct{}) {
	<-slots
	if p.draining.Load() {
		p.signalIfIdle()
	}
}

// messageContext 保留当前阶段的截止时间，发布链路由信封决定，不传播批次的 baggage。
func messageContext(ctx context.Context, parent *trace.SpanContext) context.Context {
	if baggage.FromContext(ctx).Len() > 0 {
		ctx = baggage.ContextWithoutBaggage(ctx)
	}
	if parent == nil {
		return ctx
	}
	return trace.ContextWithSpanContext(ctx, *parent)
}

// PublishEvents 逐条构造 CloudEvents 头并发布，保留已编码的消息体供 core 实时推送复用。
func (p *Publisher) PublishEvents(ctx context.Context, events []biz.Event) []biz.Published {
	ctx, span := otel.Tracer("processor").Start(ctx, "processor.Publish")
	defer span.End()
	parent := func(i int) *trace.SpanContext { return events[i].TraceParent }
	hold := func(i int) func() {
		if f := events[i].Frozen; f != nil && f.Retain != nil {
			return f.Retain()
		}
		return nil
	}
	build := func(child context.Context, i int) (*nats.Msg, int, error) {
		e := &events[i]
		part := mq.Partition(e.DeviceID, len(p.events.names))
		if f := e.Frozen; f != nil {
			return &nats.Msg{Subject: f.Subject, Header: f.Headers, Data: f.Body}, part, nil
		}
		ev, err := encodeDeviceEvent(e, part)
		if err != nil {
			return nil, part, err
		}
		msg, err := p.builder.Build(child, &ev)
		if err != nil {
			return nil, part, errors.Join(biz.ErrEventInvalid, err)
		}
		return msg, part, nil
	}
	return p.publish(ctx, p.events, len(events), parent, hold, build)
}

// Defer 原样转存信封、头部与追踪上下文。模拟来源使用专用的 .sim subject。
func (p *Publisher) Defer(ctx context.Context, envs []biz.Envelope, pool string) []error {
	res := p.deferEvents(ctx, envs, pool)
	errs := make([]error, len(res))
	for i := range res {
		errs[i] = res[i].Err
	}
	return errs
}

func (p *Publisher) deferEvents(ctx context.Context, envs []biz.Envelope, pool string) []biz.Published {
	parent := func(i int) *trace.SpanContext { return envs[i].TraceParent }
	return p.publish(ctx, p.retry, len(envs), parent, nil, func(_ context.Context, i int) (*nats.Msg, int, error) {
		e := &envs[i]
		msg := &nats.Msg{Subject: mq.ScriptRetrySubject(pool, e.Simulated), Header: e.Headers, Data: e.Bytes}
		return msg, 0, nil
	})
}

type receipt struct {
	index int
	at    time.Time
	seq   int64
	err   error
}

type partitionResult struct {
	ok    bool
	first time.Time
}

type publication struct {
	streams   *Streams
	finished  chan receipt
	result    []biz.Published
	partition []int
	stats     []partitionResult
	waiting   int
}

func (p *Publisher) publish(ctx context.Context, streams *Streams, n int,
	parent func(int) *trace.SpanContext, hold func(int) func(),
	build func(context.Context, int) (*nats.Msg, int, error),
) []biz.Published {
	batch := &publication{
		streams: streams, finished: make(chan receipt, n), result: make([]biz.Published, n),
		partition: make([]int, n), stats: make([]partitionResult, len(streams.names)),
	}
	for i := range n {
		if ctx.Err() != nil || p.draining.Load() || streams.circuit.breaker.Load() == nil {
			for j := i; j < n; j++ {
				batch.result[j].Err = biz.ErrProcessing
			}
			break
		}
		// 头部注入和异步发布必须使用同一条链路；等待与批次取消仍由阶段上下文负责。
		child := messageContext(ctx, parent(i))
		msg, part, err := build(child, i)
		batch.partition[i] = part
		if err != nil {
			batch.result[i].Err = err
			continue
		}
		batch.result[i].Bytes = msg.Data
		var release func()
		if hold != nil {
			release = hold(i)
		}
		if err = p.submit(child, msg, part, i, batch, release); err != nil {
			if release != nil {
				release()
			}
			batch.record(receipt{index: i, at: p.clock.Now(), err: err})
			continue
		}
		batch.waiting++
	}
	batch.await(ctx, p.clock)
	return batch.result
}

func (p *Publisher) submit(ctx context.Context, msg *nats.Msg, part, i int, b *publication, release func()) error {
	select {
	case p.pending <- struct{}{}:
	case <-ctx.Done():
		return biz.ErrProcessing
	}
	// 先占位后检查，防止退出预算耗尽时仍在收尾的消费者越过屏障提交。
	if p.draining.Load() || p.blocked != nil && p.blocked() {
		p.release(p.pending)
		return biz.ErrProcessing
	}
	// 回调仅持有分区、完成通道与共享发布器。超时后不再引用这批消息的结果或原始数据。
	streams, finished := b.streams, b.finished
	done := func(ack mq.PubAck, err error) {
		defer p.release(p.pending)
		if release != nil {
			defer release()
		}
		at := p.clock.Now()
		var seq int64
		if err == nil {
			seq, err = confirmedSequence(ack, streams.names[part])
		}
		switch {
		case err == nil:
			streams.ack(part)
		case mq.IsStreamFull(err):
			streams.trip()
		}
		finished <- receipt{index: i, at: at, seq: seq, err: err}
	}
	_, err := p.pub.PublishMsgAsync(ctx, msg, mq.WithOnDone(done))
	if err != nil {
		p.release(p.pending)
		if errors.Is(err, mq.ErrInvalidEvent) {
			return errors.Join(biz.ErrEventInvalid, err)
		}
		if mq.IsStreamFull(err) {
			streams.trip()
		}
	}
	return err
}

// confirmedSequence 只在原业务键与消息体已由发布端确定后使用。条件写另走禁止 Duplicate 的通道。
func confirmedSequence(ack mq.PubAck, want string) (int64, error) {
	if ack.Stream != want || ack.Sequence == 0 || ack.Sequence > math.MaxInt64 {
		return 0, biz.ErrProcessing
	}
	return int64(ack.Sequence), nil
}

func (b *publication) record(r receipt) {
	result := &b.result[r.index]
	result.Err = r.err
	part := &b.stats[b.partition[r.index]]
	if r.err == nil {
		part.ok = true
		result.ConfirmedAt = r.at
		result.Partition, result.Sequence = b.partition[r.index], r.seq
	} else if mq.IsNoPubAck(r.err) && part.first.IsZero() {
		part.first = r.at
	}
}

func (b *publication) await(ctx context.Context, clk clock.Clock) {
	for b.waiting > 0 {
		select {
		case r := <-b.finished:
			b.record(r)
			b.waiting--
		case <-ctx.Done():
			b.expire(ctx.Err(), clk.Now())
		}
	}
	for part, res := range b.stats {
		if !res.ok && !res.first.IsZero() {
			b.streams.failed(part, res.first, false)
		}
	}
}

func (b *publication) expire(err error, now time.Time) {
	for b.waiting > 0 {
		select {
		case r := <-b.finished:
			b.record(r)
			b.waiting--
		default:
			for i := range b.result {
				if b.result[i].Err == nil && b.result[i].ConfirmedAt.IsZero() {
					b.record(receipt{index: i, at: now, err: err})
				}
			}
			b.waiting = 0
		}
	}
}
