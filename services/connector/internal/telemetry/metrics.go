// Package telemetry 统一定义接入节点的有界指标与依赖故障日志。指标不含租户、设备、地址等高基数参数。
package telemetry

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/metrics"
)

// Metrics 属于一个接入节点，同一个进程的模块共用一次注册。
type Metrics struct {
	ConnectionLimit   prometheus.Gauge
	Connections       prometheus.Gauge
	SecurityReports   *prometheus.CounterVec
	Connects          *prometheus.CounterVec
	ConnectDuration   prometheus.Histogram
	Disconnects       *prometheus.CounterVec
	Pending           prometheus.Gauge
	Received          *prometheus.CounterVec
	Uplink            *prometheus.CounterVec
	SubscribeRejected *prometheus.CounterVec
	CommitDuration    prometheus.Histogram
	AdmissionDuration prometheus.Histogram
	ByteWaitDuration  prometheus.Histogram
	PublishBytes      prometheus.Gauge
	WillBytes         prometheus.Gauge
	OutboundBytes     prometheus.Gauge
	OutboundRejected  prometheus.Counter
	AckDuration       prometheus.Histogram
	Inflight          prometheus.Gauge
	Stalled           *prometheus.GaugeVec
	Downlink          *prometheus.CounterVec
	Mismatch          prometheus.Counter
	BroadcastSkipped  prometheus.Counter
	Kicks             *prometheus.CounterVec
	Reconciled        *prometheus.CounterVec
	ReconcileDuration *prometheus.HistogramVec
	ReconcileAge      prometheus.Gauge
	Rechecks          *prometheus.CounterVec
	Regressions       prometheus.Counter
	Reaped            prometheus.Counter
	ExpiredNodes      prometheus.Gauge
	LeaseAge          prometheus.Gauge
	SyncAge           prometheus.Gauge
	Tenant            *prometheus.CounterVec
	CRLAge            *prometheus.GaugeVec
	RegressedIssuers  prometheus.Gauge
	Reloads           *prometheus.CounterVec
	TraceFailures     prometheus.Counter
	Frames            *prometheus.CounterVec
	FramingPartitions prometheus.Gauge
	SwitchAge         prometheus.Gauge
}

// New 在指定注册表创建节点指标。CRL 指标在存在活动签发者时才产生样本。
func New(reg prometheus.Registerer) *Metrics {
	f := promauto.With(reg)
	const prefix = "iot_connector_"
	counter := func(name, help string) prometheus.Counter {
		return f.NewCounter(prometheus.CounterOpts{Name: prefix + name + "_total", Help: help})
	}
	vector := func(name, help string, labels ...string) *prometheus.CounterVec {
		return f.NewCounterVec(prometheus.CounterOpts{Name: prefix + name + "_total", Help: help}, labels)
	}
	gauge := func(name, help string) prometheus.Gauge {
		return f.NewGauge(prometheus.GaugeOpts{Name: prefix + name, Help: help})
	}
	histogram := func(name, help string) prometheus.Histogram {
		return f.NewHistogram(prometheus.HistogramOpts{Name: prefix + name + "_duration_seconds", Help: help})
	}
	wait := func(name, help string) prometheus.Histogram {
		return f.NewHistogram(prometheus.HistogramOpts{
			Name: prefix + name + "_duration_seconds", Help: help, Buckets: metrics.DurationBuckets,
		})
	}
	m := &Metrics{
		SecurityReports:   vector("security_reports", "安全计数窗口上报结果", "result"),
		ConnectionLimit:   gauge("connection_limit", "配置允许的设备连接上限"),
		Connections:       gauge("connections", "当前设备连接数"),
		Connects:          vector("connects", "设备连接结果", "result"),
		ConnectDuration:   histogram("connect", "CONNECT 到写出 CONNACK 的时延"),
		Disconnects:       vector("disconnects", "连接断开次数", "reason"),
		Pending:           gauge("conn_events_pending", "等待确认的连接事件"),
		Received:          vector("messages_received", "收到的设备消息数", "protocol"),
		Uplink:            vector("uplink_results", "上行提交与拒绝结果", "qos", "result"),
		SubscribeRejected: vector("subscribe_rejections", "被拒绝的订阅过滤器数", "reason"),
		CommitDuration:    histogram("uplink_commit", "上行提交时延"),
		AdmissionDuration: wait("uplink_admission", "上行等待连接、分区和节点名额的时延"),
		ByteWaitDuration:  wait("uplink_byte_wait", "QoS1/2 读取正文前等待字节额度的时延"),
		PublishBytes:      gauge("uplink_reserved_bytes", "QoS1/2 已保留的 MQTT 剩余报文长度合计"),
		WillBytes:         gauge("will_reserved_bytes", "遗嘱占用的节点字节额度"),
		OutboundBytes:     gauge("downlink_reserved_bytes", "已保留的下行数据和投递状态字节额度"),
		OutboundRejected:  counter("downlink_budget_rejections", "因节点下行字节额度不足而拒绝的投递数"),
		AckDuration:       wait("uplink_ack", "读完固定头至写出 PUBACK 或 PUBREC 的时延"),
		Inflight:          gauge("uplink_inflight", "占用的上行在途名额"),
		Stalled: f.NewGaugeVec(prometheus.GaugeOpts{
			Name: prefix + "uplink_partition_stalled", Help: "分区是否停顿",
		}, []string{"partition"}),
		Downlink:         vector("downlink_results", "下行投递结果", "result"),
		Mismatch:         counter("downlink_session_mismatch", "下行与当前会话身份不匹配"),
		BroadcastSkipped: counter("broadcast_skipped", "广播跳过的连接数"),
		Kicks:            vector("kicks", "节点控制请求结果", "action", "result"),
		Reconciled:       vector("reconcile_sessions", "对账发现的异常会话", "result"),
		ReconcileDuration: f.NewHistogramVec(prometheus.HistogramOpts{
			Name: prefix + "reconcile_duration_seconds", Help: "每轮会话对账的累计读取时间",
		}, []string{"result"}),
		ReconcileAge: gauge("reconcile_age_seconds", "距上次完整会话对账的时间"),
		Rechecks:     vector("rechecks", "主动复核结果", "kind", "result"),
		Regressions:  counter("revocation_watermark_regressions", "设备吊销水位已下调次数"),
		Reaped:       counter("reaped_sessions", "宕机会话回收数"),
		ExpiredNodes: gauge("expired_nodes", "领导者待处理的过期节点数"),
		LeaseAge:     gauge("lease_age_seconds", "距上次续约成功的时间"),
		SyncAge:      gauge("tenant_sync_age_seconds", "距上次完整同步租户状态的时间"),
		Tenant:       vector("tenant_state_events", "租户状态合并结果", "result"),
		CRLAge: f.NewGaugeVec(prometheus.GaugeOpts{
			Name: prefix + "crl_age_seconds", Help: "使用中的签发者距上次成功拉取 CRL 的最长时间",
		}, nil),
		RegressedIssuers: gauge("crl_regressed_issuers", "CRL 编号或内容倒退的签发者数"),
		Reloads:          vector("config_reloads", "接入配置热加载结果", "kind", "result"),
		TraceFailures:    counter("trace_publish_failures", "连接日志发布失败数"),
		Frames:           vector("telemetry_frames", "遥测帧的提交结果，逐条结果见 uplink_results", "result"),
		FramingPartitions: gauge("telemetry_partitions",
			"本节点当前写入遥测日志的分区数"),
		SwitchAge: gauge("telemetry_switch_age_seconds", "距上次成功读取遥测日志开关的时间，未启用时为 0"),
	}
	m.initCounters()
	return m
}

// 为依赖 increase() 的告警预先建立零值，确保重启后的第一条失败也能被观测。
func (m *Metrics) initCounters() {
	for _, result := range []string{
		"accepted", "bad_protocol", "bad_client_id", "auth_failed", "not_authorized",
		"unsupported", "banned", "rate_limited", "tenant_suspended", "uplink_unavailable",
		"dependency_unavailable", "registry_unavailable", "superseded", "overloaded", "draining", "aborted",
	} {
		m.Connects.WithLabelValues(result)
	}
	for _, kind := range []string{"tls", "blocklist"} {
		m.Reloads.WithLabelValues(kind, "failed")
	}
	results := []string{
		"committed", "unavailable", "denied", "rate_limited", "invalid",
		"malformed", "superseded", "unsupported",
	}
	for _, qos := range []string{"0", "1", "2"} {
		for _, result := range results {
			m.Uplink.WithLabelValues(qos, result)
		}
	}
	for _, result := range []string{"sent", "retry", "dropped"} {
		m.SecurityReports.WithLabelValues(result)
	}
	for _, result := range []string{"committed", "unavailable", "invalid"} {
		m.Frames.WithLabelValues(result)
	}
	m.Downlink.WithLabelValues("ERROR")
}

// Logger 限制相同依赖故障的日志频率。调用者只能以稳定的原因作为 key。
type Logger struct {
	*slog.Logger
	clock clock.Clock
	mu    sync.Mutex
	last  map[string]time.Time
}

// NewLogger 构造每个原因每十秒最多一条的告警日志。
func NewLogger(l *slog.Logger, clk clock.Clock) *Logger {
	return &Logger{Logger: l, clock: clk, last: make(map[string]time.Time)}
}

// Failure 在传输或存储边界记录故障，调用方不得传入报文正文、口令或签名。
func (l *Logger) Failure(ctx context.Context, reason string, err error) {
	l.mu.Lock()
	now := l.clock.Now()
	last, ok := l.last[reason]
	if ok && now.Sub(last) < 10*time.Second {
		l.mu.Unlock()
		return
	}
	l.last[reason] = now
	l.mu.Unlock()
	l.WarnContext(ctx, "接入依赖故障", "reason", reason, "error", err)
}

// SecurityReport 统计不带租户或节点标签的上报结果。
func (m *Metrics) SecurityReport(result string) { m.SecurityReports.WithLabelValues(result).Inc() }
