// Package data 负责 push 的令牌、权限、设备目录、实时事件及监控适配。
package data

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/services/push/internal/biz"
)

// Metrics 是一个副本的推送指标。所有标签为有界枚举，不包含租户和连接标识。
type Metrics struct {
	connections, sessions                                            *prometheus.GaugeVec
	queued, devices, tenants, records                                prometheus.Gauge
	handshakes, closes, messages, frames, dropped, notices, resolves *prometheus.CounterVec
	handshakeDuration, deliveryDuration, age                         *prometheus.HistogramVec
	updateAge                                                        *prometheus.HistogramVec
	updateDrops                                                      *prometheus.CounterVec
	resolveDuration, lag                                             prometheus.Histogram
	evictions                                                        prometheus.Counter
}

const subsystem = "push"

func counter(name, help string, labels ...string) *prometheus.CounterVec {
	return prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: metrics.Namespace, Subsystem: subsystem, Name: name, Help: help,
	}, labels)
}

func gauge(name, help string) prometheus.Gauge {
	return prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: metrics.Namespace, Subsystem: subsystem, Name: name, Help: help,
	})
}

func distribution(name, help string, buckets []float64) prometheus.HistogramOpts {
	return prometheus.HistogramOpts{
		Namespace: metrics.Namespace, Subsystem: subsystem, Name: name, Help: help, Buckets: buckets,
	}
}

// NewMetrics 注册业务指标，并给按增长判断的标签组合预置 0。
func NewMetrics(reg prometheus.Registerer, capacity biz.Capacity) (*Metrics, error) {
	gaugeVec := func(name, help, label string) *prometheus.GaugeVec {
		return prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: metrics.Namespace, Subsystem: subsystem,
			Name: name, Help: help,
		}, []string{label})
	}
	limit := gauge("connection_limit", "副本连接数上限。")
	limit.Set(float64(capacity.Connections))
	deviceLimit := gauge("device_subscription_limit", "副本内会话与设备订阅对数上限。")
	deviceLimit.Set(float64(capacity.DeviceSubscriptions))
	m := &Metrics{
		connections: gaugeVec("connections", "当前连接数。", "transport"),
		sessions:    gaugeVec("sessions", "当前各状态会话数。", "state"),
		queued:      gauge("queued_bytes", "发送和应答队列中尚未写完的字节数。"),
		devices:     gauge("device_subscriptions", "包含不可见设备的会话与设备订阅对数。"),
		tenants:     gauge("tenant_subscriptions", "当前 NATS 实时租户订阅数。"),
		records:     gauge("revocation_records", "当前副本保留的吊销、停用与用户授权版本记录总数。"),
		handshakes:  counter("handshakes_total", "连接首次认证结果，每个连接一次。", "transport", "result"),
		closes:      counter("closes_total", "认证成功之后的关闭原因。", "reason"),
		messages:    counter("messages_total", "收到的实时消息及匹配结果。", "type", "result"),
		frames:      counter("frames_total", "成功写出的更新帧。", "type"),
		dropped:     counter("dropped_total", "因上游积压或推送队列超限丢失的更新。", "reason"),
		updateDrops: counter("p3_dropped_total", "告警、站内信及新增任务提示被丢弃的原因。", "kind", "reason"),
		notices:     counter("data_loss_notices_total", "已送达的缺口通知。", "cause"),
		resolves:    counter("visibility_resolves_total", "可见性解析请求及结果。", "trigger", "result"),
		evictions: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: subsystem,
			Name: "revocation_evictions_total", Help: "未满保留时间而提前淘汰的吊销记录。",
		}),
	}
	m.histograms()
	for _, c := range []prometheus.Collector{
		limit, deviceLimit, m.connections, m.sessions, m.queued, m.devices, m.tenants,
		m.records, m.handshakes, m.closes, m.messages, m.frames, m.dropped, m.notices, m.resolves, m.evictions,
		m.handshakeDuration, m.deliveryDuration, m.age, m.resolveDuration, m.lag, m.updateAge, m.updateDrops,
	} {
		if err := reg.Register(c); err != nil {
			return nil, fmt.Errorf("push: 注册指标: %w", err)
		}
	}
	for _, label := range []string{"upstream", "queue_overflow", "tenant_memory", "replica_memory"} {
		m.dropped.WithLabelValues(label)
	}
	labels := []string{"property", "status", "command", "task", "alarm", "platform_alarm", "inbox", "unknown"}
	for _, label := range labels {
		m.messages.WithLabelValues(label, "invalid")
	}
	for _, kind := range []string{"alarm", "platform_alarm", "inbox", "task"} {
		m.updateAge.WithLabelValues(kind)
		for _, reason := range []string{
			"invalid", "authorization", "queue_overflow", "tenant_memory", "replica_memory", "transport", "closed",
		} {
			m.updateDrops.WithLabelValues(kind, reason)
		}
	}
	m.closes.WithLabelValues("internal")
	return m, nil
}

func (m *Metrics) histograms() {
	m.handshakeDuration = prometheus.NewHistogramVec(distribution("handshake_duration_seconds",
		"从收到令牌到首次认证成功的耗时。", metrics.DurationBuckets), []string{"transport"})
	m.deliveryDuration = prometheus.NewHistogramVec(distribution("delivery_duration_seconds",
		"从回调收到消息到写入连接，扣除暂停时长。自定义桶在 0.2 秒推送目标附近加密。",
		[]float64{
			0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.15, 0.175, 0.2,
			0.225, 0.25, 0.3, 0.5, 1, 2, 5, 10, 30,
		}), []string{"type"})
	m.age = prometheus.NewHistogramVec(distribution("event_age_seconds",
		"分发时刻与上游平台时间之差，状态事件不统计。", metrics.DurationBuckets), []string{"type"})
	m.updateAge = prometheus.NewHistogramVec(distribution("p3_update_age_seconds",
		"告警、站内信及新增任务从上游提示时间到成功写出连接的总耗时，包含暂停与积压。",
		[]float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 3, 4, 5, 7.5, 10, 30, 60, 300}), []string{"kind"})
	m.resolveDuration = prometheus.NewHistogram(distribution("visibility_resolve_duration_seconds",
		"单次设备范围解析耗时。", metrics.DurationBuckets))
	m.lag = prometheus.NewHistogram(distribution("revocation_lag_seconds",
		"吊销及停用事件发生到本副本处理完成的时长。自定义桶覆盖 5 秒目标及 20 分钟保留期。",
		[]float64{0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 300, 1200}))
}

// Connection 更新指定传输协议的连接数。
func (m *Metrics) Connection(transport string, delta int) {
	m.connections.WithLabelValues(transport).Add(float64(delta))
}

// State 更新指定状态的会话数。
func (m *Metrics) State(state string, delta int) {
	m.sessions.WithLabelValues(state).Add(float64(delta))
}

// Handshake 记录一次首次认证结果，只对认证成功的连接观测耗时。
func (m *Metrics) Handshake(transport, result string, elapsed time.Duration, origin trace.SpanContext) {
	m.handshakes.WithLabelValues(transport, result).Inc()
	if result == "ok" {
		ctx := trace.ContextWithSpanContext(context.Background(), origin)
		metrics.ObserveCtx(ctx, m.handshakeDuration.WithLabelValues(transport), elapsed.Seconds())
	}
}

// Closed 记录已认证连接的关闭原因。
func (m *Metrics) Closed(reason string) { m.closes.WithLabelValues(reason).Inc() }

// Subscriptions 调整设备订阅与租户订阅的数量。
func (m *Metrics) Subscriptions(devices, tenants int) {
	m.devices.Add(float64(devices))
	m.tenants.Add(float64(tenants))
}

// Queued 记录队列的字节增减。
func (m *Metrics) Queued(delta int64) { m.queued.Add(float64(delta)) }

// Dropped 记录丢失数量。
func (m *Metrics) Dropped(reason string, n uint64) { m.dropped.WithLabelValues(reason).Add(float64(n)) }

// Notice 记录实际发出的丢失通知。
func (m *Metrics) Notice(cause string) { m.notices.WithLabelValues(cause).Inc() }

// Delivery 记录实际写出与扣除暂停的耗时，exemplar 关联该消息的消费 span。
func (m *Metrics) Delivery(kind string, elapsed time.Duration, origin trace.SpanContext) {
	m.frames.WithLabelValues(kind).Inc()
	ctx := trace.ContextWithSpanContext(context.Background(), origin)
	metrics.ObserveCtx(ctx, m.deliveryDuration.WithLabelValues(kind), elapsed.Seconds())
}

// UpdateAge 记录提示在上游提交到成功写出的时间差，不代表收件方已读取。
func (m *Metrics) UpdateAge(kind string, age time.Duration, origin trace.SpanContext) {
	ctx := trace.ContextWithSpanContext(context.Background(), origin)
	metrics.ObserveCtx(ctx, m.updateAge.WithLabelValues(kind), age.Seconds())
}

// UpdateDropped 按提示类型记录校验、授权变化、积压及连接失败造成的丢失。
func (m *Metrics) UpdateDropped(kind, reason string) {
	m.updateDrops.WithLabelValues(kind, reason).Inc()
}

// Resolve 记录一次可见性查询。
func (m *Metrics) Resolve(ctx context.Context, trigger string, elapsed time.Duration, err error) {
	result := "ok"
	switch {
	case err == nil:
	case errorx.ReasonOf(err) == errorx.ReasonRateLimited:
		result = "rate_limited"
	case errorx.ReasonOf(err) == errorx.ReasonUnavailable || errors.Is(err, context.DeadlineExceeded):
		result = "unavailable"
	default:
		result = "error"
	}
	m.resolves.WithLabelValues(trigger, result).Inc()
	metrics.ObserveCtx(ctx, m.resolveDuration, elapsed.Seconds())
}

// Revocations 更新保留数和提前淘汰数。
func (m *Metrics) Revocations(count, evicted int) {
	m.records.Set(float64(count))
	m.evictions.Add(float64(evicted))
}
