package mq

import (
	"errors"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/metrics"
)

// 指标子系统名，指标全名为 iot_mq_<名称>（MQ-72）。
const metricsSubsystem = "mq"

// 处理结果（iot_mq_messages_handled_total 的 result 标签）。
const (
	ResultAck     = "ack"
	ResultNak     = "nak"
	ResultTerm    = "term"
	ResultDLQ     = "dlq"
	ResultSkipped = "skipped"
)

// Metrics 汇总 pkg/mq 输出的全部指标。同一 Registry 只注册一次，重复创建时复用已有收集器。
type Metrics struct {
	connEvents     *prometheus.CounterVec
	connected      prometheus.Gauge
	pending        *prometheus.GaugeVec
	ackPending     *prometheus.GaugeVec
	handled        *prometheus.CounterVec
	handlerSeconds *prometheus.HistogramVec
	redelivered    *prometheus.CounterVec
	replayed       *prometheus.CounterVec
	paused         *prometheus.GaugeVec
	streamPaused   *prometheus.GaugeVec
	dlq            *prometheus.CounterVec
	dlqUnconfirmed *prometheus.CounterVec
	ensureErrors   *prometheus.CounterVec
	publishSeconds *prometheus.HistogramVec
	publishErrors  *prometheus.CounterVec
	outboxPending  *prometheus.GaugeVec
	outboxLag      *prometheus.GaugeVec
	outboxPrioLag  *prometheus.GaugeVec
	outboxDead     *prometheus.GaugeVec
	outboxRelayed  *prometheus.CounterVec
}

func streamConsumerGauge(name, help string) *prometheus.GaugeVec {
	return prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: metrics.Namespace, Subsystem: metricsSubsystem, Name: name, Help: help,
	}, []string{"stream", "consumer"})
}

// NewMetrics 创建并注册指标；reg 为 nil 时只创建不注册（测试或不需要导出时使用）。
func NewMetrics(reg prometheus.Registerer) *Metrics {
	ns, sub := metrics.Namespace, metricsSubsystem
	m := &Metrics{
		connEvents: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Subsystem: sub, Name: "connection_events_total",
			Help: "NATS 连接事件次数（disconnected / reconnected / closed / error / slow_consumer）。",
		}, []string{"event"}),
		connected: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: ns, Subsystem: sub, Name: "connected",
			Help: "NATS 连接是否处于已连接状态（1 / 0）。",
		}),
		pending: streamConsumerGauge("consumer_pending_messages",
			"consumer 尚未投递的积压消息数。"),
		ackPending: streamConsumerGauge("consumer_ack_pending_messages",
			"consumer 已投递、未确认的消息数。"),
		handled: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Subsystem: sub, Name: "messages_handled_total",
			Help: "消息处理结果计数（ack / nak / term / dlq / skipped）。",
		}, []string{"consumer", "result"}),
		handlerSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: ns, Subsystem: sub, Name: "handler_duration_seconds",
			Help: "单条消息处理耗时（秒）。", Buckets: metrics.DurationBuckets,
		}, []string{"consumer"}),
		redelivered: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Subsystem: sub, Name: "redelivered_messages_total",
			Help: "重投消息数（投递次数大于 1）。",
		}, []string{"consumer"}),
		replayed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Subsystem: sub, Name: "replayed_messages_total",
			Help: "带 Iot-Replay 头且首次投递的消息数。",
		}, []string{"consumer"}),
		paused: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: ns, Subsystem: sub, Name: "consumer_paused",
			Help: "消费者是否暂停拉取（1 为暂停，0 为运行）。",
		}, []string{"consumer"}),
		streamPaused: streamConsumerGauge("consumer_stream_paused",
			"本实例在该流上是否暂停拉取，同名 durable 按流区分（1 为暂停）。"),
		dlq: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Subsystem: sub, Name: "dlq_messages_total",
			Help: "转入 DLQ 的消息数。",
		}, []string{"svc", "consumer", "reason"}),
		dlqUnconfirmed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Subsystem: sub, Name: "dlq_unconfirmed_total",
			Help: "最后一投或通告补转未能确认转入 DLQ 的次数，同一源消息可计多次。",
		}, []string{"svc", "stage"}),
		ensureErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Subsystem: sub, Name: "consumer_ensure_errors_total",
			Help: "确保 durable 失败的次数（查询 stream 或 durable、缺口回调、创建或更新），失败后按退避重试。",
		}, []string{"consumer"}),
		publishSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: ns, Subsystem: sub, Name: "publish_duration_seconds",
			Help: "发布到收到 PubAck 的耗时（秒）。", Buckets: metrics.DurationBuckets,
		}, []string{"stream"}),
		publishErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Subsystem: sub, Name: "publish_errors_total",
			Help: "发布失败次数。",
		}, []string{"stream", "kind"}),
	}
	m.newOutboxCollectors()
	if reg != nil {
		m.registerAll(reg)
	}
	return m
}

func (m *Metrics) newOutboxCollectors() {
	ns, sub := metrics.Namespace, metricsSubsystem
	m.outboxPending = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: ns, Subsystem: sub, Name: "outbox_pending_records",
		Help: "待发布的 outbox 记录数（不含被隔离的记录）。",
	}, []string{"svc"})
	m.outboxLag = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: ns, Subsystem: sub, Name: "outbox_lag_seconds",
		Help: "最老未发布 outbox 记录的年龄（秒），不含被隔离的记录。",
	}, []string{"svc"})
	m.outboxPrioLag = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: ns, Subsystem: sub, Name: "outbox_priority_lag_seconds",
		Help: "优先 subject（outbox.priority_subjects）中最老未发布记录的年龄（秒），不含被隔离的记录；只在配置了优先 subject 时输出。",
	}, []string{"svc"})
	m.outboxDead = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: ns, Subsystem: sub, Name: "outbox_dead_records",
		Help: "因无法发布而被隔离（dead_at）的 outbox 记录数。",
	}, []string{"svc"})
	m.outboxRelayed = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: ns, Subsystem: sub, Name: "outbox_relayed_total",
		Help: "outbox relay 处理的记录数（published / duplicate / failed / dead）。",
	}, []string{"svc", "result"})
}

// registerAll 注册全部收集器；已注册过的同名收集器改用已有实例。
func (m *Metrics) registerAll(reg prometheus.Registerer) {
	m.connEvents = register(reg, m.connEvents)
	m.connected = register(reg, m.connected)
	m.pending = register(reg, m.pending)
	m.ackPending = register(reg, m.ackPending)
	m.handled = register(reg, m.handled)
	m.handlerSeconds = register(reg, m.handlerSeconds)
	m.redelivered = register(reg, m.redelivered)
	m.replayed = register(reg, m.replayed)
	m.paused = register(reg, m.paused)
	m.streamPaused = register(reg, m.streamPaused)
	m.dlq = register(reg, m.dlq)
	m.dlqUnconfirmed = register(reg, m.dlqUnconfirmed)
	m.ensureErrors = register(reg, m.ensureErrors)
	m.publishSeconds = register(reg, m.publishSeconds)
	m.publishErrors = register(reg, m.publishErrors)
	m.outboxPending = register(reg, m.outboxPending)
	m.outboxLag = register(reg, m.outboxLag)
	m.outboxPrioLag = register(reg, m.outboxPrioLag)
	m.outboxDead = register(reg, m.outboxDead)
	m.outboxRelayed = register(reg, m.outboxRelayed)
}

// register 注册收集器；已注册过同名收集器时返回已有实例（allinone 中多个服务共用一个 Registry）。
func register[T prometheus.Collector](reg prometheus.Registerer, c T) T {
	if err := reg.Register(c); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			if existing, ok := are.ExistingCollector.(T); ok {
				return existing
			}
		}
		// 同名但类型或标签不一致属于编程错误，与 MustRegister 行为保持一致。
		panic(err)
	}
	return c
}

// observePause 保留按 durable 汇总的 P2 指标，新增序列用于同名消费者的分流判断。
func (m *Metrics) observePause(durable string, streams []string, paused bool) {
	var value float64
	if paused {
		value = 1
	}
	m.paused.WithLabelValues(durable).Set(value)
	for _, stream := range streams {
		m.streamPaused.WithLabelValues(stream, durable).Set(value)
	}
}

// OutboxPending 返回 outbox 积压记录数指标（供 mq/outbox 使用）。
func (m *Metrics) OutboxPending(svc string) prometheus.Gauge {
	return m.outboxPending.WithLabelValues(svc)
}

// OutboxLag 返回 outbox 最老未发布记录年龄指标（供 mq/outbox 使用）。
func (m *Metrics) OutboxLag(svc string) prometheus.Gauge { return m.outboxLag.WithLabelValues(svc) }

// OutboxPriorityLag 返回优先 subject 中最老未发布记录年龄指标（供 mq/outbox 使用）。
func (m *Metrics) OutboxPriorityLag(svc string) prometheus.Gauge {
	return m.outboxPrioLag.WithLabelValues(svc)
}

// OutboxDead 返回被隔离的 outbox 记录数指标（供 mq/outbox 使用）。
func (m *Metrics) OutboxDead(svc string) prometheus.Gauge { return m.outboxDead.WithLabelValues(svc) }

// OutboxRelayed 返回 outbox relay 处理结果计数（result 为 published / duplicate / failed / dead）。
func (m *Metrics) OutboxRelayed(svc, result string) prometheus.Counter {
	return m.outboxRelayed.WithLabelValues(svc, result)
}
