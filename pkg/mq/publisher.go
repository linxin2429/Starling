package mq

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/metrics"
)

// 发布失败类别（iot_mq_publish_errors_total 的 kind 标签）。
const (
	errKindInvalid     = "invalid"
	errKindTimeout     = "timeout"
	errKindNoResponder = "no_responders"
	errKindRejected    = "rejected"
	errKindOther       = "other"
)

// PubAck 是 JetStream 的持久化确认。
type PubAck struct {
	// Stream 为写入的 stream。
	Stream string
	// Sequence 为 stream 序号。
	Sequence uint64
	// Duplicate 为 true 表示命中去重窗口（相同 Nats-Msg-Id 已写入过），本次未重复写入。
	Duplicate bool
}

// PublishResult 是批量发布中单条消息的结果。
type PublishResult struct {
	// ID 为该消息的 ce-id（mid）。
	ID uuid.UUID
	// Ack 为持久化确认；Err 非 nil 时无意义。
	Ack PubAck
	// Err 为该条消息的发布错误。
	Err error
}

// PublisherOptions 定制 Publisher。
type PublisherOptions struct {
	// Service 为服务名，ce-source 默认取 /iot/<Service>；必填。
	Service string
	// IDs 为 mid 生成器，默认 UUIDv7。
	IDs idgen.Generator
}

// Publisher 统一注入 CloudEvents 头、Nats-Msg-Id 与 traceparent 并发布消息（MQ-26）。并发安全。
type Publisher struct {
	conn     *Conn
	defaults eventDefaults
}

// NewPublisher 创建发布器。
func NewPublisher(conn *Conn, opts PublisherOptions) *Publisher {
	return &Publisher{conn: conn, defaults: NewBuilder(opts.Service, conn.clock, opts.IDs).defaults}
}

// Builder 校验事件并构造带全部标准头的消息，不依赖连接（供 outbox 写入器在事务内使用）。并发安全。
type Builder struct{ defaults eventDefaults }

// NewBuilder 创建消息构造器：service 决定 ce-source，c 为 ce-time 与默认时间来源，ids 为 mid 生成器。
// c 为 nil 时使用系统时钟，ids 为 nil 时使用 UUIDv7。
func NewBuilder(service string, c clock.Clock, ids idgen.Generator) *Builder {
	if c == nil {
		c = clock.Real()
	}
	if ids == nil {
		ids = idgen.V7{}
	}
	return &Builder{defaults: eventDefaults{source: SourceOf(service), now: c.Now, newID: ids.New}}
}

// Build 校验事件并构造消息；ev 中未设置的 ID 与 Time 会被填充并写回，traceparent 从 ctx 注入。
func (b *Builder) Build(ctx context.Context, ev *Event) (*nats.Msg, error) {
	return buildMsg(ctx, ev, b.defaults)
}

// SourceOf 返回服务的 ce-source：/iot/<svc>；svc 为空时返回空串。
func SourceOf(svc string) string {
	if svc == "" {
		return ""
	}
	return "/iot/" + svc
}

// Publish 同步发布到 JetStream，收到 PubAck 后返回（MQ-01）。ctx 无截止时间时使用 Config.PublishTimeout。
// 返回错误时调用方必须把背压传回上游，禁止吞掉（MQ-54）。
func (p *Publisher) Publish(ctx context.Context, ev Event) (PubAck, error) {
	ctx, span := p.startSpan(ctx, ev.Subject)
	defer span.End()
	msg, err := buildMsg(ctx, &ev, p.defaults)
	if err != nil {
		p.recordError(span, ev.Subject, errKindInvalid, err)
		return PubAck{}, err
	}
	span.SetAttributes(attribute.String("messaging.message.id", ev.ID.String()))
	return p.PublishMsg(ctx, msg)
}

// PublishMsg 同步发布已构造好的消息（例如 outbox 记录、DLQ 重放），要求消息头已包含标准头。
func (p *Publisher) PublishMsg(ctx context.Context, msg *nats.Msg) (PubAck, error) {
	if err := checkMsg(msg); err != nil {
		p.recordError(trace.SpanFromContext(ctx), msg.Subject, errKindInvalid, err)
		return PubAck{}, err
	}
	return p.publishMsg(ctx, msg)
}

// publishMsg 只负责传输和记录结果。来源只能是通过校验的 PublishMsg 或消费端构造的死信。
func (p *Publisher) publishMsg(ctx context.Context, msg *nats.Msg) (PubAck, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, p.conn.cfg.PublishTimeout)
		defer cancel()
	}
	start := p.conn.clock.Now()
	ack, err := p.conn.js.PublishMsg(ctx, msg)
	if err != nil {
		err = fmt.Errorf("mq: 发布到 %s: %w", msg.Subject, err)
		p.recordError(trace.SpanFromContext(ctx), msg.Subject, errorKind(err), err)
		return PubAck{}, err
	}
	metrics.ObserveCtx(ctx, p.conn.metrics.publishSeconds.WithLabelValues(streamFamily(msg.Subject)),
		p.conn.clock.Since(start).Seconds())
	return PubAck{Stream: ack.Stream, Sequence: ack.Sequence, Duplicate: ack.Duplicate}, nil
}

// PublishBatch 异步批量发布并等待全部 PubAck（MQ-55）。返回每条消息的结果（与 evs 一一对应），
// 以及汇总的错误（全部成功时为 nil）。未确认数量受 Config.AsyncMaxPending 限制。
func (p *Publisher) PublishBatch(ctx context.Context, evs []Event) ([]PublishResult, error) {
	results := make([]PublishResult, len(evs))
	msgs := make([]*nats.Msg, 0, len(evs))
	idx := make([]int, 0, len(evs))
	for i := range evs {
		msg, err := buildMsg(ctx, &evs[i], p.defaults)
		results[i].ID = evs[i].ID
		if err != nil {
			p.recordError(trace.SpanFromContext(ctx), evs[i].Subject, errKindInvalid, err)
			results[i].Err = err
			continue
		}
		msgs = append(msgs, msg)
		idx = append(idx, i)
	}
	for j, r := range p.PublishMsgs(ctx, msgs) {
		results[idx[j]].Ack, results[idx[j]].Err = r.Ack, r.Err
	}
	return results, joinResults(results)
}

// PublishMsgs 异步批量发布已构造好的消息并等待全部 PubAck；返回与 msgs 一一对应的结果（ID 字段为空）。
// ctx 无截止时间时使用 Config.PublishTimeout 作为整批的等待上限；ctx 结束后不再发布剩余消息。
func (p *Publisher) PublishMsgs(ctx context.Context, msgs []*nats.Msg) []PublishResult {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, p.conn.cfg.PublishTimeout)
		defer cancel()
	}
	type pending struct {
		idx     int
		subject string
		future  jetstream.PubAckFuture
	}
	results := make([]PublishResult, len(msgs))
	waits := make([]pending, 0, len(msgs))
	start := p.conn.clock.Now()
	for i, msg := range msgs {
		if err := checkMsg(msg); err != nil {
			results[i].Err = err
			p.recordError(trace.SpanFromContext(ctx), msg.Subject, errKindInvalid, err)
			continue
		}
		if err := ctx.Err(); err != nil {
			// ctx 已结束：不再发布剩余消息（否则 PubAck 与 ctx.Done 同时就绪时结果不确定）。
			results[i].Err = fmt.Errorf("mq: 发布到 %s: %w", msg.Subject, err)
			p.recordError(trace.SpanFromContext(ctx), msg.Subject, errorKind(err), results[i].Err)
			continue
		}
		f, err := p.conn.js.PublishMsgAsync(msg)
		if err != nil {
			results[i].Err = fmt.Errorf("mq: 异步发布到 %s: %w", msg.Subject, err)
			p.recordError(trace.SpanFromContext(ctx), msg.Subject, errorKind(err), results[i].Err)
			continue
		}
		waits = append(waits, pending{idx: i, subject: msg.Subject, future: f})
	}
	for _, w := range waits {
		var err error
		select {
		case ack := <-w.future.Ok():
			results[w.idx].Ack = PubAck{Stream: ack.Stream, Sequence: ack.Sequence, Duplicate: ack.Duplicate}
			metrics.ObserveCtx(ctx, p.conn.metrics.publishSeconds.WithLabelValues(streamFamily(w.subject)),
				p.conn.clock.Since(start).Seconds())
			continue
		case <-p.conn.Closed():
			err = fmt.Errorf("mq: 等待 %s 的 PubAck: %w", w.subject, nats.ErrConnectionClosed)
		case perr := <-w.future.Err():
			err = fmt.Errorf("mq: 异步发布到 %s: %w", w.subject, perr)
		case <-ctx.Done():
			err = fmt.Errorf("mq: 等待 %s 的 PubAck: %w", w.subject, ctx.Err())
		}
		results[w.idx].Err = err
		p.recordError(trace.SpanFromContext(ctx), w.subject, errorKind(err), err)
	}
	return results
}

// PublishCore 以 core NATS（至多一次）发布，用于实时推送、节点控制等非 JetStream subject（MQ-19）。
func (p *Publisher) PublishCore(ctx context.Context, ev Event) error {
	ctx, span := p.startSpan(ctx, ev.Subject)
	defer span.End()
	msg, err := buildMsg(ctx, &ev, p.defaults)
	if err != nil {
		p.recordError(span, ev.Subject, errKindInvalid, err)
		return err
	}
	return p.publishCore(span, msg)
}

// ForwardCore 将已有消息原样转发到另一个 core subject，保留全部标准头、追踪上下文和消息体。
// 不转发原消息的 Reply，避免把应答投递到旧请求的临时收件箱。
func (p *Publisher) ForwardCore(ctx context.Context, subject string, msg *Message) error {
	_, span := p.startSpan(ctx, subject)
	defer span.End()
	out := &nats.Msg{Subject: subject}
	if msg != nil {
		out.Header, out.Data = msg.Header, msg.Data
	}
	if err := checkMsg(out); err != nil {
		p.recordError(span, subject, errKindInvalid, err)
		return err
	}
	return p.publishCore(span, out)
}

func (p *Publisher) publishCore(span trace.Span, msg *nats.Msg) error {
	if err := p.conn.nc.PublishMsg(msg); err != nil {
		err = fmt.Errorf("mq: core 发布到 %s: %w", msg.Subject, err)
		p.recordError(span, msg.Subject, errorKind(err), err)
		return err
	}
	return nil
}

// Request 以 core NATS 发送请求并等待应答（下行指令等场景，MQ-03）；超时由 ctx 控制，
// ctx 无截止时间时使用 Config.PublishTimeout。
func (p *Publisher) Request(ctx context.Context, ev Event) (*Message, error) {
	ctx, span := p.startSpan(ctx, ev.Subject)
	defer span.End()
	msg, err := buildMsg(ctx, &ev, p.defaults)
	if err != nil {
		p.recordError(span, ev.Subject, errKindInvalid, err)
		return nil, err
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, p.conn.cfg.PublishTimeout)
		defer cancel()
	}
	resp, err := p.conn.nc.RequestMsgWithContext(ctx, msg)
	if err != nil {
		err = fmt.Errorf("mq: 请求 %s: %w", ev.Subject, err)
		p.recordError(span, ev.Subject, errorKind(err), err)
		return nil, err
	}
	return messageFrom(resp), nil
}

// Reply 向请求的应答 subject 发送应答（core NATS）。应答事件的 Subject 字段被忽略。
func (p *Publisher) Reply(ctx context.Context, req *Message, ev Event) error {
	if req.Reply == "" {
		return fmt.Errorf("%w: 请求消息没有应答 subject", ErrInvalidEvent)
	}
	msg, err := buildMsgTo(ctx, &ev, p.defaults, req.Reply)
	if err != nil {
		return err
	}
	if err := p.conn.nc.PublishMsg(msg); err != nil {
		return fmt.Errorf("mq: 发送应答: %w", err)
	}
	return nil
}

func (p *Publisher) startSpan(ctx context.Context, subject string) (context.Context, trace.Span) {
	return p.conn.tracer.Start(ctx, "publish "+streamFamily(subject),
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", "nats"),
			attribute.String("messaging.operation.type", "send"),
			attribute.String("messaging.destination.name", subject),
		))
}

func (p *Publisher) recordError(span trace.Span, subject, kind string, err error) {
	p.conn.metrics.publishErrors.WithLabelValues(streamFamily(subject), kind).Inc()
	span.RecordError(err)
	span.SetStatus(codes.Error, kind)
}

// checkMsg 校验已构造好的消息：subject 合规且包含必填头（MQ-26）。
func checkMsg(msg *nats.Msg) error {
	if err := ValidateSubject(msg.Subject); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidEvent, err)
	}
	for _, k := range []string{
		HeaderMsgID, HeaderSpecVersion, HeaderID, HeaderType, HeaderSource, HeaderTime, HeaderContentType,
	} {
		if len(msg.Header[k]) == 0 || msg.Header[k][0] == "" {
			return fmt.Errorf("%w: 缺少消息头 %s", ErrInvalidEvent, k)
		}
	}
	return nil
}

// errorKind 把发布错误归类为低基数的指标标签。
func errorKind(err error) string {
	_, rejected := errors.AsType[*jetstream.APIError](err)
	switch {
	case errors.Is(err, ErrInvalidEvent):
		return errKindInvalid
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, nats.ErrTimeout),
		errors.Is(err, jetstream.ErrAsyncPublishTimeout):
		return errKindTimeout
	case errors.Is(err, nats.ErrNoResponders), errors.Is(err, jetstream.ErrNoStreamResponse):
		return errKindNoResponder
	case rejected:
		return errKindRejected
	default:
		return errKindOther
	}
}

func joinResults(results []PublishResult) error {
	var errs []error
	for _, r := range results {
		if r.Err != nil {
			errs = append(errs, r.Err)
		}
	}
	return errors.Join(errs...)
}
