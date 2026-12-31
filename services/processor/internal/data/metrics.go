package data

import (
	"context"
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/metrics"
)

// Metrics 只使用枚举值与配置中有限的池名，启动时预置各标签，确保第一次错误可以触发告警。
type Metrics struct {
	ingestMetrics
	latency, stage                                                             *prometheus.HistogramVec
	messages, points, dedup, debounce, degraded, retries, rejected, bestEffort *prometheus.CounterVec
	dedupErrors, cancelFailures, syncFailures, auditFailures                   prometheus.Counter
	product, overrides                                                         prometheus.Gauge
	open                                                                       *prometheus.GaugeVec
}

func counter(name, help string, labels ...string) *prometheus.CounterVec {
	return prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: metrics.Namespace, Subsystem: "processor", Name: name, Help: help,
	}, labels)
}

func gauge(name, help string, labels ...string) *prometheus.GaugeVec {
	return prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: metrics.Namespace, Subsystem: "processor", Name: name, Help: help,
	}, labels)
}

func histogram(name, help, label string) *prometheus.HistogramVec {
	return prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: metrics.Namespace, Subsystem: "processor", Name: name, Help: help,
		Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, .75, 1, 1.5, 2.5, 5, 10, 30, 60, 300},
	}, []string{label})
}

// NewMetrics 注册上行处理、离线防抖、脚本转存、依赖熔断与人工干预指标。
func NewMetrics(reg prometheus.Registerer, pools []string) (*Metrics, error) {
	m := &Metrics{
		ingestMetrics:  newIngestMetrics(pools),
		latency:        histogram("process_duration_seconds", "从接收上报到事件全部确认的耗时。", "source"),
		stage:          histogram("batch_stage_duration_seconds", "每组在各个处理阶段耗时。", "stage"),
		messages:       counter("messages_total", "上行信封按处理结果统计的条数。", "result"),
		points:         counter("points_total", "处理的数据点。", "kind", "result"),
		dedup:          counter("dedup_total", "设备重发去重窗口命中情况。", "result"),
		debounce:       counter("debounce_total", "离线防抖登记与到期判定结果。", "result"),
		degraded:       counter("debounce_degraded_total", "离线防抖降级。", "cause"),
		retries:        counter("script_retry_total", "转存至脚本重试流的信封。", "pool", "reason"),
		rejected:       counter("script_overload_rejected_total", "租户过载且超出转存上限。", "pool"),
		bestEffort:     counter("best_effort_failures_total", "应答、实时推送及追踪发布失败。", "target"),
		dedupErrors:    counter("dedup_errors_total", "去重窗口读写失败。").WithLabelValues(),
		cancelFailures: counter("timer_cancel_failures_total", "离线定时器取消失败。").WithLabelValues(),
		syncFailures:   counter("script_override_sync_failures_total", "人工干预控制表轮询失败。").WithLabelValues(),
		auditFailures:  counter("audit_result_failures_total", "人工干预的结果审计写入失败。").WithLabelValues(),
		product:        gauge("product_circuit_open", "产品回源熔断是否打开。").WithLabelValues(),
		overrides:      gauge("script_overrides", "控制表中人工打开的记录数。").WithLabelValues(),
		open:           gauge("circuit_open", "各依赖熔断是否打开。", "dependency"),
	}
	m.init(pools)
	if reg != nil {
		for _, collector := range []prometheus.Collector{
			m.latency, m.stage, m.messages, m.points, m.dedup, m.debounce, m.degraded, m.retries, m.rejected,
			m.bestEffort, m.dedupErrors, m.cancelFailures, m.syncFailures,
			m.auditFailures, m.product, m.overrides, m.open,
			m.rulePoints, m.ingestFailures, m.planUsage, m.planBytes, m.planParts,
			m.receiptBatches, m.receiptItems, m.verifyItems, m.planMemory,
			m.planReads, m.planSize, m.receiptSize, m.verifyDuration,
			m.ioDuration, m.ioItems, m.planFresh,
		} {
			if err := reg.Register(collector); err != nil {
				return nil, fmt.Errorf("processor: 注册指标: %w", err)
			}
		}
	}
	return m, nil
}

func initLabels(v *prometheus.CounterVec, labels ...string) {
	for _, label := range labels {
		v.WithLabelValues(label)
	}
}

func (m *Metrics) init(pools []string) {
	m.latency.WithLabelValues("uplink")
	m.latency.WithLabelValues("script_retry")
	m.latency.WithLabelValues("telemetry")
	for _, name := range []string{
		"admit", "open", "resolve", "script", "dedup", "recheck", "select",
		"publish", "record", "encode", "defer", "receipt", "decide",
	} {
		m.stage.WithLabelValues(name)
	}
	initLabels(m.messages, "ok", "device_error", "unsupported", "duplicate", "script_error", "forbidden",
		"deferred", "retry", "hold", "invalid")
	for _, name := range []string{"property", "event"} {
		m.points.WithLabelValues(name, "accepted")
		m.points.WithLabelValues(name, "dropped")
	}
	initLabels(m.dedup, "hit", "miss")
	initLabels(m.debounce, "scheduled", "superseded", "offline", "reconnected")
	initLabels(m.degraded, "product_config", "scheduler", "quota", "session_read")
	initLabels(m.bestEffort, "trace", "realtime", "reply")
	for _, pool := range pools {
		m.retries.WithLabelValues(pool, "platform")
		m.retries.WithLabelValues(pool, "tenant_overload")
		m.rejected.WithLabelValues(pool)
	}
	for _, name := range []string{"events", "script_retry", "scheduler", "valkey"} {
		m.open.WithLabelValues(name)
	}
}

// Message 按最终消费结论计数。
func (m *Metrics) Message(ctx context.Context, result string, parent *trace.SpanContext) {
	c := m.messages.WithLabelValues(result)
	if parent == nil || !parent.IsSampled() {
		c.Inc()
		return
	}
	metrics.AddCtx(messageContext(ctx, parent), c, 1)
}

// Latency 记录已提交的上报处理时延。
func (m *Metrics) Latency(ctx context.Context, source string, parent *trace.SpanContext, d time.Duration) {
	metrics.ObserveCtx(messageContext(ctx, parent), m.latency.WithLabelValues(source), d.Seconds())
}

// Stage 记录组内某阶段的耗时。
func (m *Metrics) Stage(ctx context.Context, name string, d time.Duration) {
	metrics.ObserveCtx(ctx, m.stage.WithLabelValues(name), d.Seconds())
}

// Points 累计成功或丢弃的数据点。
func (m *Metrics) Points(kind, result string, n int) {
	if kind == "rule" {
		m.rulePoints.WithLabelValues(result).Add(float64(n))
		return
	}
	if n > 0 {
		m.points.WithLabelValues(kind, result).Add(float64(n))
	}
}

// Dedup 记录重发窗口的查询结果。
func (m *Metrics) Dedup(hit bool) {
	if hit {
		m.dedup.WithLabelValues("hit").Inc()
	} else {
		m.dedup.WithLabelValues("miss").Inc()
	}
}

// DedupError 记录去重读写降级。
func (m *Metrics) DedupError() { m.dedupErrors.Inc() }

// Debounce 记录正常离线判定。
func (m *Metrics) Debounce(result string) { m.debounce.WithLabelValues(result).Inc() }

// Degraded 统计各类离线降级。
func (m *Metrics) Degraded(cause string) { m.degraded.WithLabelValues(cause).Inc() }

// CancelFailure 记录尽力取消失败。
func (m *Metrics) CancelFailure() { m.cancelFailures.Inc() }

// ScriptRetry 统计已获确认的转存。
func (m *Metrics) ScriptRetry(pool, reason string) { m.retries.WithLabelValues(pool, reason).Inc() }

// OverloadRejected 统计超出转存上限的消息。
func (m *Metrics) OverloadRejected(pool string) { m.rejected.WithLabelValues(pool).Inc() }

// SetOverrides 记录当前人工干预数量。
func (m *Metrics) SetOverrides(n int) { m.overrides.Set(float64(n)) }

// OverrideSyncFailure 记录干预表轮询失败。
func (m *Metrics) OverrideSyncFailure() { m.syncFailures.Inc() }

// AuditResultFailure 记录干预结果审计写入失败。
func (m *Metrics) AuditResultFailure() { m.auditFailures.Inc() }

func (m *Metrics) circuit(name string, opened bool) {
	var value float64
	if opened {
		value = 1
	}
	if name == "product" {
		m.product.Set(value)
		return
	}
	m.open.WithLabelValues(name).Set(value)
}
