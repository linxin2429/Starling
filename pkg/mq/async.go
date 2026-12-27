package mq

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/attribute"

	"github.com/linxin2429/Starling/pkg/metrics"
)

// ErrPendingLimit 表示异步发布在途数已达上限，消息尚未发布。
var ErrPendingLimit = errors.New("mq: 异步发布在途数已达上限")

// IsStreamFull 报告 JetStream 是否因流已满（MaxBytes 或 MaxMsgs）拒绝了写入。
// 服务端以同一错误码报告多种存储错误，只有这两条描述表示总容量用尽。
func IsStreamFull(err error) bool {
	const streamStoreFailed = 10077
	api, ok := errors.AsType[*jetstream.APIError](err)
	return ok && api.ErrorCode == streamStoreFailed &&
		(api.Description == "maximum bytes exceeded" || api.Description == "maximum messages exceeded")
}

// IsNoPubAck 报告是否因无响应者、等待超时或连接中断而未获得 PubAck。
// 是否已经持久化未知，重试时必须沿用原 Nats-Msg-Id。
func IsNoPubAck(err error) bool {
	return errors.Is(err, jetstream.ErrNoStreamResponse) || errors.Is(err, nats.ErrNoResponders) ||
		errors.Is(err, jetstream.ErrAsyncPublishTimeout) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, nats.ErrTimeout) || errors.Is(err, nats.ErrDisconnected) ||
		errors.Is(err, nats.ErrConnectionClosed) || errors.Is(err, nats.ErrConnectionDraining) ||
		errors.Is(err, nats.ErrReconnectBufExceeded)
}

// PubFuture 是一次异步发布的最终结果，多个协程可并发等待或重复读取。
type PubFuture struct {
	done chan struct{}
	ack  PubAck
	err  error
}

// Done 在消息收到 PubAck、发布失败、等待超时或连接关闭时关闭。
func (f *PubFuture) Done() <-chan struct{} { return f.done }

// Result 等待本次异步发布完成并返回结果，结果不可变。
func (f *PubFuture) Result() (PubAck, error) {
	<-f.done
	return f.ack, f.err
}

type pubOptions struct {
	onDone func(PubAck, error)
}

// PubOption 定制逐条异步发布。
type PubOption func(*pubOptions)

// WithOnDone 注册完成回调。成功创建 future 后恰好回调一次，不依赖调用方是否等待。
// fn 不得阻塞。PublishMsgAsync 直接返回错误时不调用。
func WithOnDone(fn func(PubAck, error)) PubOption {
	return func(o *pubOptions) { o.onDone = fn }
}

// PublishMsgAsync 校验标准头并异步发布已构造的消息。达到 AsyncMaxPending 时立即返回 ErrPendingLimit。
// ctx 仅控制提交，提交后由 AsyncPublishTimeout 限制等待时间；调用方可以提前结束等待。
// 在收到结果前，调用方不得修改 msg 及其头和数据。
func (p *Publisher) PublishMsgAsync(ctx context.Context, msg *nats.Msg, opts ...PubOption) (*PubFuture, error) {
	if msg == nil {
		return nil, fmt.Errorf("%w: 消息为空", ErrInvalidEvent)
	}
	ctx, span := p.startSpan(ctx, msg.Subject)
	// Builder 构造消息时可能尚无上游 span。用本次发布的 span 补齐追踪头，不改动调用方持有的消息。
	if msg.Header != nil && msg.Header.Get(HeaderTraceparent) == "" && span.SpanContext().IsValid() {
		msg = &nats.Msg{Subject: msg.Subject, Reply: msg.Reply, Header: maps.Clone(msg.Header), Data: msg.Data}
		InjectTrace(ctx, msg.Header)
	}
	start := p.conn.clock.Now()
	pending, err := p.submit(ctx, msg)
	if err != nil {
		p.recordError(span, msg.Subject, errorKind(err), err)
		span.End()
		return nil, err
	}
	span.SetAttributes(attribute.String("messaging.message.id", msg.Header.Get(HeaderID)))
	f := &PubFuture{done: make(chan struct{})}
	var options pubOptions
	for _, opt := range opts {
		opt(&options)
	}
	// 一个在途名额绑定一个等待者。即使调用方已取消，仍须等待结果并释放其通过回调管理的名额。
	go func() {
		f.ack, f.err = p.awaitAck(msg.Subject, pending)
		if f.err != nil {
			p.recordError(span, msg.Subject, errorKind(f.err), f.err)
		}
		metrics.ObserveCtx(ctx, p.conn.metrics.publishSeconds.WithLabelValues(streamFamily(msg.Subject)),
			p.conn.clock.Since(start).Seconds())
		span.End()
		close(f.done)
		if options.onDone != nil {
			options.onDone(f.ack, f.err)
		}
	}()
	return f, nil
}

func (p *Publisher) submit(ctx context.Context, msg *nats.Msg) (jetstream.PubAckFuture, error) {
	if err := checkMsg(msg); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("mq: 异步发布到 %s: %w", msg.Subject, err)
	}
	if p.conn.nc.IsClosed() {
		return nil, fmt.Errorf("mq: 异步发布到 %s: %w", msg.Subject, nats.ErrConnectionClosed)
	}
	// nats.go 要求等待时长为正。用最小值替代默认的 200 ms，不在连接的读循环中等待名额。
	pending, err := p.conn.js.PublishMsgAsync(msg, jetstream.WithStallWait(time.Nanosecond))
	if errors.Is(err, jetstream.ErrTooManyStalledMsgs) {
		return nil, ErrPendingLimit
	}
	if err != nil {
		return nil, fmt.Errorf("mq: 异步发布到 %s: %w", msg.Subject, err)
	}
	return pending, nil
}

func (p *Publisher) awaitAck(subject string, pending jetstream.PubAckFuture) (PubAck, error) {
	select {
	case ack := <-pending.Ok():
		return PubAck{Stream: ack.Stream, Sequence: ack.Sequence, Duplicate: ack.Duplicate}, nil
	case err := <-pending.Err():
		return PubAck{}, fmt.Errorf("mq: 等待 %s 的 PubAck: %w", subject, err)
	case <-p.conn.Closed():
		// nats.go 重连时会结束在途发布，永久关闭时不会。
		return PubAck{}, fmt.Errorf("mq: 等待 %s 的 PubAck: %w", subject, nats.ErrConnectionClosed)
	}
}
