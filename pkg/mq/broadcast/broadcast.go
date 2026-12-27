// Package broadcast 是缓存失效与授权撤销广播（MQ-19 受控例外）的订阅组件：每个 Handler 一个无队列组的
// core 订阅，服务的每个副本都收到全部消息。core 订阅至多一次，组件在可能丢消息时通知 Handler：
// 每次 Run 建立的订阅经服务器确认之后与 NATS 重连时重置全部 Handler，某个订阅 slow consumer 时重置对应的 Handler。
//
// 各客户端库以组件名与指标子系统区分实例，例如 pkg/iamclient（iam-broadcast、iot_iamclient_broadcast_*）与
// pkg/productclient（product-broadcast、iot_productclient_broadcast_*）。
package broadcast

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"sync"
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
	// Handle 处理一条消息：返回 nil 计为 applied；返回 ErrIgnored（可包装）计为 ignored；
	// 返回其他错误计为 invalid 并记录 WARN。任何结果都不影响后续消息。
	Handle(ctx context.Context, m *mq.Message) error
	// Reset 在每次订阅经服务器确认之后、NATS 重连、本订阅 slow consumer 时调用，此时可能已丢失消息。
	// 缓存失效的处理器清空或标记待复核的本地状态，依靠缓存 TTL 与回源校正；
	// 授权撤销的处理器保留已有记录，由令牌到期兜底（ADR-0045）。
	Reset()
}

// ErrIgnored 表示消息合法但无需处理（版本未变大、跳变超限等），计为 ignored，不记录日志。
var ErrIgnored = errors.New("broadcast: 消息无需处理")

// 处理结果（iot_<子系统>_broadcast_messages_total 的 result 标签）。
const (
	ResultApplied = "applied"
	ResultIgnored = "ignored"
	ResultInvalid = "invalid"
)

// 重置原因（iot_<子系统>_broadcast_resets_total 的 reason 标签）。
const (
	ResetReconnected  = "reconnected"
	ResetSlowConsumer = "slow_consumer"
)

// subscribeConfirmTimeout 是等待服务器确认订阅（Flush 往返）的上限。
const subscribeConfirmTimeout = 5 * time.Second

// subsystemPattern 是指标子系统的取值（与 Prometheus 指标名的片段一致）。
var subsystemPattern = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

// Config 是组件的身份。
type Config struct {
	// Name 为组件名（app.Component.Name，也用于日志与错误前缀），如 iam-broadcast。
	Name string
	// Subsystem 为指标子系统：指标名为 iot_<Subsystem>_broadcast_messages_total 与 iot_<Subsystem>_broadcast_resets_total。
	Subsystem string
	// Description 为广播的中文说明，用于指标帮助文本，如「iam 缓存失效广播」。
	Description string
}

// Option 定制 Broadcast。
type Option func(*Broadcast)

// WithRegisterer 指定指标注册表（通常为 app.Metrics()）；不指定时不导出指标。
func WithRegisterer(reg prometheus.Registerer) Option {
	return func(b *Broadcast) { b.reg = reg }
}

// Broadcast 是缓存失效与授权撤销广播的订阅组件（app.Component）。订阅确认之后的重置不计入 resets 指标
// （该指标只统计可能丢失消息的事件）。
type Broadcast struct {
	cfg      Config
	conn     *mq.Conn
	logger   *slog.Logger
	handlers []Handler
	reg      prometheus.Registerer

	messages *prometheus.CounterVec
	resets   *prometheus.CounterVec
	ready    chan struct{}
	once     sync.Once
}

var _ app.Component = (*Broadcast)(nil)

// New 创建广播订阅组件；conn、logger 不能为空，handlers 至少一个，cfg 的三项都必填。
func New(conn *mq.Conn, logger *slog.Logger, cfg Config, handlers []Handler, opts ...Option) (*Broadcast, error) {
	if cfg.Name == "" || cfg.Description == "" || !subsystemPattern.MatchString(cfg.Subsystem) {
		return nil, fmt.Errorf("broadcast: 组件名、说明不能为空，指标子系统须匹配 %s", subsystemPattern)
	}
	if conn == nil || logger == nil || len(handlers) == 0 {
		return nil, fmt.Errorf("%s: 广播订阅需要连接、日志器与至少一个处理器", cfg.Name)
	}
	b := &Broadcast{cfg: cfg, conn: conn, logger: logger, handlers: handlers, ready: make(chan struct{})}
	for _, o := range opts {
		o(b)
	}
	b.messages = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: metrics.Namespace, Subsystem: cfg.Subsystem, Name: "broadcast_messages_total",
		Help: cfg.Description + "的处理次数，result 为 applied / ignored / invalid。",
	}, []string{"subject", "result"})
	b.resets = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: metrics.Namespace, Subsystem: cfg.Subsystem, Name: "broadcast_resets_total",
		Help: "因 NATS 重连或 slow consumer 通知处理器的次数，reason 为 reconnected / slow_consumer。",
	}, []string{"subject", "reason"})
	if b.reg != nil {
		for _, c := range []prometheus.Collector{b.messages, b.resets} {
			if err := b.reg.Register(c); err != nil {
				return nil, fmt.Errorf("%s: 注册指标: %w", cfg.Name, err)
			}
		}
	}
	for _, h := range handlers {
		b.resets.WithLabelValues(h.Subject(), ResetReconnected)
		b.resets.WithLabelValues(h.Subject(), ResetSlowConsumer)
	}
	return b, nil
}

// Name 实现 app.Component。
func (b *Broadcast) Name() string { return b.cfg.Name }

// Ready 返回首次订阅经服务端确认且全部处理器完成重置后关闭的通道。
// 启动失败或提前退出时通道保持打开。调用方应同时监听 Run 返回与上下文取消。
func (b *Broadcast) Ready() <-chan struct{} { return b.ready }

// Run 实现 app.Component：建立订阅并监听连接事件，订阅经服务器确认之后重置全部 Handler，ctx 取消后取消订阅。
// 确认失败（subscribeConfirmTimeout 内没有往返，例如正在重连）时返回错误。
func (b *Broadcast) Run(ctx context.Context) error {
	unwatch := b.conn.Watch(b.onConnEvent)
	defer unwatch()
	subs := make([]*mq.Subscription, 0, len(b.handlers))
	defer func() {
		for _, s := range subs {
			if err := s.Unsubscribe(); err != nil {
				b.logger.WarnContext(context.WithoutCancel(ctx), "取消广播订阅失败", "component", b.cfg.Name, log.Err(err))
			}
		}
	}()
	confirm := b.conn.SubscriptionBarrier()
	for _, h := range b.handlers {
		s, err := b.conn.Subscribe(ctx, h.Subject(), mq.SubscribeOptions{}, b.dispatch(h))
		if err != nil {
			return fmt.Errorf("%s: 订阅 %s: %w", b.cfg.Name, h.Subject(), err)
		}
		subs = append(subs, s)
	}
	// 订阅经服务器确认之后再通知处理器：订阅生效之前发布的失效消息收不到，此前缓存（或此间回源写入）的条目可能已过期
	fctx, cancel := context.WithTimeout(ctx, subscribeConfirmTimeout)
	err := confirm(fctx)
	cancel()
	if err != nil {
		return fmt.Errorf("%s: 确认订阅: %w", b.cfg.Name, err)
	}
	for _, h := range b.handlers {
		h.Reset()
	}
	if ctx.Err() == nil {
		b.once.Do(func() { close(b.ready) })
	}
	<-ctx.Done()
	return nil
}

func (b *Broadcast) dispatch(h Handler) mq.CoreHandler {
	return func(ctx context.Context, m *mq.Message) {
		result := ResultApplied
		switch err := h.Handle(ctx, m); {
		case err == nil:
		case errors.Is(err, ErrIgnored):
			result = ResultIgnored
		default:
			result = ResultInvalid
			b.logger.WarnContext(ctx, "广播消息非法，已忽略", "component", b.cfg.Name, "subject", m.Subject,
				"ce_id", m.ID(), log.Err(err))
		}
		b.messages.WithLabelValues(h.Subject(), result).Inc()
	}
}

func (b *Broadcast) onConnEvent(ev mq.ConnEvent) {
	for _, h := range b.handlers {
		switch {
		case ev.Kind == mq.ConnReconnected:
			b.reset(h, ResetReconnected)
		case ev.Kind == mq.ConnSlowConsumer && ev.Subject == h.Subject():
			b.reset(h, ResetSlowConsumer)
		}
	}
}

func (b *Broadcast) reset(h Handler, reason string) {
	h.Reset()
	b.resets.WithLabelValues(h.Subject(), reason).Inc()
	// 连接事件回调不携带请求上下文，以 Background 记录（LOG-12）。
	b.logger.InfoContext(context.Background(), "广播可能丢失消息，已通知处理器", "component", b.cfg.Name, "subject", h.Subject(),
		"reason", reason)
}

// DecodeDomainEvent 校验 ce-type 与租户并解码 DomainEvent 及其载荷：ce-type 须等于 ceType，消息体须带 tenant_id
// 且与 ce-tenant 一致，载荷须能解码为 payload 的类型。返回的错误由 Handler 直接返回（计为 invalid）。
func DecodeDomainEvent(m *mq.Message, ceType string, payload proto.Message) (*eventv1.DomainEvent, error) {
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
