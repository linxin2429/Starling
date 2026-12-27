package mq

import (
	"context"
	"fmt"
	"maps"

	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// core 订阅的默认待处理上限（MQ-56）。
const (
	DefaultPendingMsgs  = 65536
	DefaultPendingBytes = 64 << 20
)

// Route 返回按 ce-type 分发的 Handler；未注册的 ce-type 返回 ErrSkip（Ack 并计为 skipped，MQ-51）。
func Route(routes map[string]Handler) Handler {
	table := maps.Clone(routes)
	return func(ctx context.Context, d *Delivery) error {
		h, ok := table[d.Type()]
		if !ok {
			return ErrSkip
		}
		return h(ctx, d)
	}
}

// CoreHandler 处理 core NATS 消息（至多一次语义，MQ-19）。
type CoreHandler func(ctx context.Context, m *Message)

// SubscribeOptions 定制 core 订阅。
type SubscribeOptions struct {
	// Queue 为队列组名；非空时同组内每条消息只投递给一个订阅者。
	Queue string
	// PendingMsgs 与 PendingBytes 为待处理上限，超限的消息被丢弃并计入 slow_consumer 事件（MQ-56）。
	PendingMsgs  int
	PendingBytes int
}

// Subscription 是 core 订阅。
type Subscription struct {
	sub    *nats.Subscription
	closed <-chan struct{}
}

// Closed 在取消订阅、排空或连接关闭且最后一次回调已返回后关闭，供回收处理器资源。
func (s *Subscription) Closed() <-chan struct{} { return s.closed }

// Dropped 返回此订阅因待处理上限而丢弃的累计条数（MQ-56），取消后无法读取。
func (s *Subscription) Dropped() (int, error) {
	n, err := s.sub.Dropped()
	if err != nil {
		return 0, fmt.Errorf("mq: 查询订阅 %s 的丢弃条数: %w", s.sub.Subject, err)
	}
	return n, nil
}

// Unsubscribe 立即取消订阅。
func (s *Subscription) Unsubscribe() error {
	if err := s.sub.Unsubscribe(); err != nil {
		return fmt.Errorf("mq: 取消订阅 %s: %w", s.sub.Subject, err)
	}
	return nil
}

// Drain 停止接收新消息并在处理完已收到的消息后取消订阅。
func (s *Subscription) Drain() error {
	if err := s.sub.Drain(); err != nil {
		return fmt.Errorf("mq: drain 订阅 %s: %w", s.sub.Subject, err)
	}
	return nil
}

// Subscribe 建立 core NATS 订阅（实时推送、节点控制、Request/Reply 的应答方等）。
// handler 的 ctx 派生自 ctx（不随其取消）并续接消息头中的追踪上下文；subject 允许通配符。
func (c *Conn) Subscribe(ctx context.Context, subject string, opts SubscribeOptions, h CoreHandler,
) (*Subscription, error) {
	if err := ValidateFilter(subject); err != nil {
		return nil, err
	}
	base := context.WithoutCancel(ctx)
	cb := func(m *nats.Msg) {
		msg := messageFrom(m)
		mctx := ExtractTrace(base, msg.Header)
		mctx, span := c.tracer.Start(mctx, "process "+streamFamily(m.Subject),
			trace.WithSpanKind(trace.SpanKindConsumer),
			trace.WithAttributes(
				attribute.String("messaging.system", "nats"),
				attribute.String("messaging.operation.type", "process"),
				attribute.String("messaging.destination.name", m.Subject),
			))
		defer span.End()
		h(mctx, msg)
	}
	var (
		sub *nats.Subscription
		err error
	)
	if opts.Queue != "" {
		sub, err = c.nc.QueueSubscribe(subject, opts.Queue, cb)
	} else {
		sub, err = c.nc.Subscribe(subject, cb)
	}
	if err != nil {
		return nil, fmt.Errorf("mq: 订阅 %s: %w", subject, err)
	}
	pm, pb := opts.PendingMsgs, opts.PendingBytes
	if pm <= 0 {
		pm = DefaultPendingMsgs
	}
	if pb <= 0 {
		pb = DefaultPendingBytes
	}
	// 先安装回调，再借 SetPendingLimits 在订阅锁下校验仍有效，覆盖注册回调前连接已关闭的竞态。
	closed := make(chan struct{})
	sub.SetClosedHandler(func(string) { close(closed) })
	if err := sub.SetPendingLimits(pm, pb); err != nil {
		_ = sub.Unsubscribe() // 设置失败时回滚订阅
		return nil, fmt.Errorf("mq: 设置 %s 的待处理上限: %w", subject, err)
	}
	return &Subscription{sub: sub, closed: closed}, nil
}
