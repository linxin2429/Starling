package iamclient

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/pkg/mq"
)

// Handler 处理一个 core 广播 subject。Handle 与 Reset 在 NATS 的回调 goroutine 或 Run 的 goroutine 中执行（可能并发），
// 必须并发安全并快速返回。
type Handler interface {
	// Subject 返回订阅的 subject。
	Subject() string
	// Handle 处理一条消息；消息非法时只记录，不影响后续消息。
	Handle(ctx context.Context, m *mq.Message) error
	// Reset 在消息可能丢失时清空本地状态，退回到由缓存 TTL 与回源保证正确性：每次订阅经服务器确认之后（订阅生效之前的
	// 消息收不到）、NATS 重连、本订阅 slow consumer。
	Reset()
}

// subscribeConfirmTimeout 是等待服务器确认订阅（Flush 往返）的上限。
const subscribeConfirmTimeout = 5 * time.Second

// 广播处理结果（iot_iamclient_broadcast_messages_total 的 result 标签）。
const (
	resultApplied = "applied"
	resultIgnored = "ignored"
	resultInvalid = "invalid"
)

// errIgnored 表示消息合法但无需处理（版本未变大、跳变超限等），计为 ignored。
var errIgnored = errors.New("iamclient: 消息无需处理")

// BroadcastOption 定制 Broadcast。
type BroadcastOption func(*Broadcast)

// WithRegisterer 指定指标注册表（通常为 app.Metrics()）；不指定时不导出指标。
func WithRegisterer(reg prometheus.Registerer) BroadcastOption {
	return func(b *Broadcast) { b.reg = reg }
}

// Broadcast 是 iam 缓存失效广播的订阅组件（app.Component）：每个 Handler 一个无队列组的 core 订阅，
// 每个服务副本都会收到全部消息（MQ-19 受控例外，ADR-0026）。core 订阅至多一次：每次 Run 建立的订阅经服务器确认之后
// 与 NATS 重连时重置全部 Handler，某个订阅 slow consumer 时重置对应的 Handler。订阅确认之后的重置不计入
// iot_iamclient_broadcast_resets_total（该指标只统计可能丢失消息的事件）。
type Broadcast struct {
	conn     *mq.Conn
	logger   *slog.Logger
	handlers []Handler
	reg      prometheus.Registerer

	messages *prometheus.CounterVec
	resets   *prometheus.CounterVec
}

var _ app.Component = (*Broadcast)(nil)

// NewBroadcast 创建广播订阅组件。
func NewBroadcast(conn *mq.Conn, logger *slog.Logger, handlers []Handler, opts ...BroadcastOption,
) (*Broadcast, error) {
	if conn == nil || logger == nil || len(handlers) == 0 {
		return nil, errors.New("iamclient: 广播订阅需要连接、日志器与至少一个处理器")
	}
	b := &Broadcast{conn: conn, logger: logger, handlers: handlers}
	for _, o := range opts {
		o(b)
	}
	b.messages = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: metrics.Namespace, Subsystem: "iamclient", Name: "broadcast_messages_total",
		Help: "iam 缓存失效广播的处理次数，result 为 applied / ignored / invalid。",
	}, []string{"subject", "result"})
	b.resets = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: metrics.Namespace, Subsystem: "iamclient", Name: "broadcast_resets_total",
		Help: "因 NATS 重连或 slow consumer 重置本地缓存的次数，reason 为 reconnected / slow_consumer。",
	}, []string{"subject", "reason"})
	if b.reg != nil {
		for _, c := range []prometheus.Collector{b.messages, b.resets} {
			if err := b.reg.Register(c); err != nil {
				return nil, fmt.Errorf("iamclient: 注册指标: %w", err)
			}
		}
	}
	return b, nil
}

// Name 实现 app.Component。
func (b *Broadcast) Name() string { return "iam-broadcast" }

// Run 实现 app.Component：建立订阅并监听连接事件，订阅经服务器确认之后重置全部 Handler，ctx 取消后取消订阅。
// 确认失败（subscribeConfirmTimeout 内没有往返，例如正在重连）时返回错误。
func (b *Broadcast) Run(ctx context.Context) error {
	unwatch := b.conn.Watch(b.onConnEvent)
	defer unwatch()
	subs := make([]*mq.Subscription, 0, len(b.handlers))
	defer func() {
		for _, s := range subs {
			if err := s.Unsubscribe(); err != nil {
				b.logger.Warn("取消 iam 广播订阅失败", log.Err(err))
			}
		}
	}()
	for _, h := range b.handlers {
		s, err := b.conn.Subscribe(ctx, h.Subject(), mq.SubscribeOptions{}, b.dispatch(h))
		if err != nil {
			return fmt.Errorf("iamclient: 订阅 %s: %w", h.Subject(), err)
		}
		subs = append(subs, s)
	}
	// 订阅经服务器确认之后再清空本地状态：订阅生效之前发布的失效消息收不到，此前缓存（或此间回源写入）的条目可能已过期
	fctx, cancel := context.WithTimeout(ctx, subscribeConfirmTimeout)
	err := b.conn.NATS().FlushWithContext(fctx)
	cancel()
	if err != nil {
		return fmt.Errorf("iamclient: 确认订阅: %w", err)
	}
	for _, h := range b.handlers {
		h.Reset()
	}
	<-ctx.Done()
	return nil
}

func (b *Broadcast) dispatch(h Handler) mq.CoreHandler {
	return func(ctx context.Context, m *mq.Message) {
		result := resultApplied
		switch err := h.Handle(ctx, m); {
		case err == nil:
		case errors.Is(err, errIgnored):
			result = resultIgnored
		default:
			result = resultInvalid
			b.logger.WarnContext(ctx, "iam 广播消息非法，已忽略", "subject", m.Subject, "ce_id", m.ID(), log.Err(err))
		}
		b.messages.WithLabelValues(h.Subject(), result).Inc()
	}
}

func (b *Broadcast) onConnEvent(ev mq.ConnEvent) {
	for _, h := range b.handlers {
		switch {
		case ev.Kind == mq.ConnReconnected:
			b.reset(h, "reconnected")
		case ev.Kind == mq.ConnSlowConsumer && ev.Subject == h.Subject():
			b.reset(h, "slow_consumer")
		}
	}
}

func (b *Broadcast) reset(h Handler, reason string) {
	h.Reset()
	b.resets.WithLabelValues(h.Subject(), reason).Inc()
	b.logger.Info("iam 广播可能丢失消息，已重置本地缓存", "subject", h.Subject(), "reason", reason)
}

// decodeDomainEvent 校验 ce-type 并解码 DomainEvent 及其载荷。
func decodeDomainEvent(m *mq.Message, ceType string, payload proto.Message) (*eventv1.DomainEvent, error) {
	if m.Type() != ceType {
		return nil, fmt.Errorf("ce-type 为 %q，期望 %q", m.Type(), ceType)
	}
	var ev eventv1.DomainEvent
	if err := m.Unmarshal(&ev); err != nil {
		return nil, err
	}
	if ev.GetTenantId() == "" {
		return nil, errors.New("缺少 tenant_id")
	}
	if t := m.Tenant().String(); t != ev.GetTenantId() {
		return nil, fmt.Errorf("ce-tenant %q 与消息体 tenant_id %q 不一致", t, ev.GetTenantId())
	}
	if err := ev.GetPayload().UnmarshalTo(payload); err != nil {
		return nil, fmt.Errorf("解码载荷: %w", err)
	}
	return &ev, nil
}
