package server

import (
	"context"
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

type writerMetrics struct {
	*ingestMetrics
	messages, requests, cache, routes, backfills  *prometheus.CounterVec
	batch, latency                                *prometheus.HistogramVec
	td, valkey, product, compensation, age, queue prometheus.Gauge
	stale, unknown                                prometheus.Counter
	checked, drifts                               *prometheus.GaugeVec
}

func newWriterMetrics(reg prometheus.Registerer) (*writerMetrics, error) {
	counter := func(name, help string) prometheus.CounterOpts {
		return prometheus.CounterOpts{Namespace: metrics.Namespace, Subsystem: "data", Name: name, Help: help}
	}
	gauge := func(name, help string) prometheus.GaugeOpts {
		return prometheus.GaugeOpts{Namespace: metrics.Namespace, Subsystem: "data", Name: name, Help: help}
	}
	hist := func(name, help string, buckets []float64) *prometheus.HistogramVec {
		return prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: metrics.Namespace, Subsystem: "data", Name: name, Help: help, Buckets: buckets,
		}, []string{"consumer"})
	}
	m := &writerMetrics{
		messages: prometheus.NewCounterVec(counter("writer_messages_total", "写入消息处理结果。"),
			[]string{"consumer", "result"}),
		batch: hist("writer_batch_duration_seconds", "处理一次写入批次的耗时。", prometheus.DefBuckets),
		latency: hist("writer_end_to_end_seconds", "消息首次进入 JetStream 到写入成功的耗时。",
			[]float64{.01, .025, .05, .1, .25, .5, .75, 1, 1.5, 2.5, 5, 10, 30, 60, 300, 1800, 3600}),
		td:           prometheus.NewGauge(gauge("tdengine_circuit_state", "时序写入熔断状态，0 关闭、1 恢复中、2 打开。")),
		valkey:       prometheus.NewGauge(gauge("valkey_circuit_open", "最新值写入熔断是否打开。")),
		product:      prometheus.NewGauge(gauge("product_circuit_open", "产品回源熔断是否打开。")),
		compensation: prometheus.NewGauge(gauge("schema_request_circuit_open", "结构补偿熔断是否打开。")),
		stale:        prometheus.NewCounter(counter("cmdlog_stale_revisions_total", "跳过的旧指令版本数。")),
		requests: prometheus.NewCounterVec(counter("schema_requests_total", "时序表结构更新结果。"),
			[]string{"source", "result"}),
		age:     prometheus.NewGauge(gauge("schema_request_age_seconds", "最早的待补偿请求等待时长。")),
		drifts:  prometheus.NewGaugeVec(gauge("schema_drifts", "未处置的时序表结构差异数。"), []string{"kind"}),
		checked: prometheus.NewGaugeVec(gauge("schema_check_timestamp_seconds", "最近一次完整核对表结构的时间。"), nil),
		cache: prometheus.NewCounterVec(counter("schema_cache_refreshes_total", "存储结构缓存回源次数。"),
			[]string{"trigger"}),
		routes: prometheus.NewCounterVec(counter("route_refreshes_total", "各触发条件下的租户档位对账结果。"),
			[]string{"trigger", "result"}),
		unknown:   prometheus.NewCounter(counter("route_unknown_tenant_total", "对账后仍然未知的租户次数。")),
		backfills: prometheus.NewCounterVec(counter("latest_backfills_total", "最新值异步回填结果。"), []string{"result"}),
		queue:     prometheus.NewGauge(gauge("latest_backfill_queue_length", "等待回填最新值的设备数。")),
	}
	for _, c := range []prometheus.Collector{
		m.messages, m.batch, m.latency, m.td, m.valkey, m.product, m.compensation,
		m.stale, m.requests, m.age, m.drifts, m.checked, m.cache, m.routes, m.unknown, m.backfills, m.queue,
	} {
		if err := reg.Register(c); err != nil {
			return nil, fmt.Errorf("data: 注册写入指标: %w", err)
		}
	}
	m.preload()
	m.ingestMetrics = newIngestMetrics(reg)
	return m, nil
}

func (m *writerMetrics) preload() {
	for _, name := range []string{service.WriterTD, service.WriterTrace, service.WriterCommand, service.WriterLatest} {
		for _, result := range []string{"written", "skipped", "expired", "invalid", "retry", "held"} {
			m.messages.WithLabelValues(name, result)
		}
		m.batch.WithLabelValues(name)
		m.latency.WithLabelValues(name)
	}
	for _, source := range []string{schema.Startup, schema.Published, schema.Compensation} {
		for _, result := range []string{
			"succeeded", "pending", "PRODUCT_NOT_FOUND", "DATABASE_MISSING",
			"SCHEMA_CONFLICT", "ROW_BUDGET_EXCEEDED",
		} {
			m.requests.WithLabelValues(source, result)
		}
	}
	for _, trigger := range []string{"startup", "periodic", "updated", "unknown"} {
		m.routes.WithLabelValues(trigger, "succeeded")
		m.routes.WithLabelValues(trigger, "failed")
	}
	for _, trigger := range []string{"miss", "version", "unknown", "compensation"} {
		m.cache.WithLabelValues(trigger)
	}
	for _, r := range []string{
		"succeeded", "tdengine_open", "wait_timeout", "product_open", "route_error",
		"schema_error", "query_error", "valkey_error", "queue_full",
	} {
		m.backfills.WithLabelValues(r)
	}
}

// Batch 记录批次时间。
func (m *writerMetrics) Batch(ctx context.Context, name string, duration time.Duration) {
	metrics.ObserveCtx(ctx, m.batch.WithLabelValues(name), duration.Seconds())
}

// Message 只有真正写入的消息才计入延迟，跳过与重试另计。
func (m *writerMetrics) Message(ctx context.Context, name, result string, latency time.Duration) {
	metrics.AddCtx(ctx, m.messages.WithLabelValues(name, result), 1)
	if result == "written" && latency >= 0 {
		metrics.ObserveCtx(ctx, m.latency.WithLabelValues(name), latency.Seconds())
	}
}

func (m *writerMetrics) route(trigger string, err error) {
	result := "succeeded"
	if err != nil {
		result = "failed"
	}
	m.routes.WithLabelValues(trigger, result).Inc()
}

func (m *writerMetrics) refreshed(trigger string) { m.cache.WithLabelValues(trigger).Inc() }

func (m *writerMetrics) release() {
	m.drifts.Reset()
	m.checked.Reset()
	m.age.Set(0)
}

func (m *writerMetrics) drift(now time.Time, counts map[string]int, complete bool) {
	for kind, n := range counts {
		m.drifts.WithLabelValues(kind).Set(float64(n))
	}
	if complete {
		m.checked.WithLabelValues().Set(float64(now.Unix()))
	}
}
