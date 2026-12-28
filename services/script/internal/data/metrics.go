package data

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/services/script/internal/biz"
)

// Metrics 的序列数量与租户数无关。只有结构化日志携带租户及产品标识。
type Metrics struct {
	clk                                              clock.Clock
	log                                              *slog.Logger
	mu                                               sync.Mutex
	warned                                           map[uuid.UUID]time.Time
	pruneAt                                          time.Time
	duration, queue                                  prometheus.Histogram
	startFailed, opened                              prometheus.Counter
	busy                                             prometheus.Gauge
	failed, rejected, exits, source, draft, internal *prometheus.CounterVec
}

// NewMetrics 在服务启动时注册并预置告警所需的全部固定标签组合。
func NewMetrics(reg prometheus.Registerer, clk clock.Clock, log *slog.Logger, pool string, slots int,
) (*Metrics, error) {
	const prefix = metrics.Namespace + "_script_"
	labels := prometheus.Labels{"pool": pool}
	reason := func(name, help, label string, values ...string) *prometheus.CounterVec {
		c := prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: prefix + name, Help: help, ConstLabels: labels,
		}, []string{label})
		for _, v := range values {
			c.WithLabelValues(v)
		}
		return c
	}
	m := &Metrics{
		clk: clk, log: log.With("pool", pool), warned: make(map[uuid.UUID]time.Time),
		duration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: prefix + "exec_duration_seconds", Help: "已发布脚本逐条执行耗时。", ConstLabels: labels,
			Buckets: []float64{0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25},
		}),
		queue: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: prefix + "queue_wait_seconds", Help: "脚本等待执行槽位的耗时。", ConstLabels: labels,
		}),
		startFailed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: prefix + "worker_start_failures_total", Help: "执行子进程启动失败次数。", ConstLabels: labels,
		}),
		opened: prometheus.NewCounter(prometheus.CounterOpts{
			Name: prefix + "circuit_open_total", Help: "脚本熔断打开次数。", ConstLabels: labels,
		}),
		busy: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: prefix + "worker_busy", Help: "正在执行批次的子进程数。", ConstLabels: labels,
		}),
		failed: reason("exec_failures_total", "已发布脚本逐条执行失败次数。", "reason",
			biz.ReasonException, biz.ReasonTimeout, biz.ReasonMemory,
			biz.ReasonCrash, biz.ReasonInvalid, biz.ReasonTooLarge, biz.ReasonBatchOutput, biz.ReasonBatchBudget),
		rejected: reason("rejections_total", "已发布脚本整批拒绝次数。", "reason",
			"circuit_open", "compile_failed", "tenant_busy", "overloaded"),
		exits: reason("worker_exits_total", "执行子进程退出次数。", "reason",
			"timeout", "memory", "crash", "recycle"),
		source: reason("source_loads_total", "源码缓存查询与回源次数。", "result",
			"hit", "loaded", "not_found", "mismatch", "error"),
		draft: reason("draft_runs_total", "草稿运行次数。", "result",
			"ok", "failed", "compile_error", "rejected"),
		internal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: prefix + "internal_calls_total", Help: "服务身份调用内部接口授权判定次数。",
		}, []string{"caller", "method", "result"}),
	}
	capacity := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: prefix + "worker_slots", Help: "配置的执行槽位数。", ConstLabels: labels,
	})
	capacity.Set(float64(slots))
	for _, c := range []prometheus.Collector{
		m.duration, m.queue, m.startFailed, m.opened, m.busy, capacity,
		m.failed, m.rejected, m.exits, m.source, m.draft, m.internal,
	} {
		if err := reg.Register(c); err != nil {
			return nil, fmt.Errorf("script: 注册指标: %w", err)
		}
	}
	return m, nil
}

func (m *Metrics) logger(k biz.Key, fn biz.Function) *slog.Logger {
	if k.IsRule() {
		return m.log.With("tenant_id", k.TenantID.String(), "rule_id", k.RuleID.String(),
			"version_id", k.VersionID.String(), "node_id", k.NodeID, "function", fn.String())
	}
	return m.log.With("tenant_id", k.TenantID.String(), "product_id", k.ProductID.String(),
		"script_version", k.Version, "function", fn.String())
}

// InitInternalCall 预置白名单内外服务身份的授权计数。
func (m *Metrics) InitInternalCall(caller, method string) {
	m.internal.WithLabelValues(caller, method, "allowed")
	m.internal.WithLabelValues(caller, method, "denied")
}

// InternalCall 记录调用方白名单鉴权结果。
func (m *Metrics) InternalCall(caller, method, result string) {
	m.internal.WithLabelValues(caller, method, result).Inc()
}

// Execution 记录逐条失败。预算不足而没有执行的条目不进入执行耗时分布。
func (m *Metrics) Execution(ctx context.Context, r biz.Result) {
	if r.Duration > 0 {
		metrics.ObserveCtx(ctx, m.duration, r.Duration.Seconds())
	}
	if r.Reason != "" {
		metrics.AddCtx(ctx, m.failed.WithLabelValues(r.Reason), 1)
	}
}

// Draft 记录草稿运行结果。
func (m *Metrics) Draft(result string) { m.draft.WithLabelValues(result).Inc() }

// QueueWait 记录准备好源码到取得执行槽位的耗时。
func (m *Metrics) QueueWait(ctx context.Context, d time.Duration) {
	metrics.ObserveCtx(ctx, m.queue, d.Seconds())
	if span := trace.SpanFromContext(ctx); span.IsRecording() {
		span.SetAttributes(attribute.Int64("script.queue_wait_ns", d.Nanoseconds()))
	}
}

// Rejection 记录未返回逐条结果的批级拒绝。
func (m *Metrics) Rejection(k biz.Key, fn biz.Function, reason string) {
	m.rejected.WithLabelValues(reason).Inc()
	if reason == "tenant_busy" && m.shouldWarn(k.TenantID) {
		m.logger(k, fn).Warn("租户的脚本执行配额已满")
	}
}

func (m *Metrics) shouldWarn(id uuid.UUID) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.clk.Now()
	if !now.Before(m.pruneAt) {
		for tenant, until := range m.warned {
			if !now.Before(until) {
				delete(m.warned, tenant)
			}
		}
		m.pruneAt = now.Add(time.Minute)
	}
	if now.Before(m.warned[id]) || len(m.warned) >= 10000 {
		return false
	}
	m.warned[id] = now.Add(time.Minute)
	return true
}

// Circuit 记录服务端熔断变化。
func (m *Metrics) Circuit(k biz.Key, fn biz.Function, open bool, category, reason string) {
	if open {
		m.opened.Inc()
		m.logger(k, fn).Warn("脚本熔断打开", "category", category, "reason", reason)
		return
	}
	m.logger(k, fn).Info("脚本熔断关闭")
}

// WorkerBusy 按已分配的槽位计数。
func (m *Metrics) WorkerBusy(delta int) { m.busy.Add(float64(delta)) }

// WorkerStartFailed 区分子进程未启动与执行脚本时意外退出。
func (m *Metrics) WorkerStartFailed(err error) {
	m.startFailed.Inc()
	m.log.Error("执行子进程不能启动", "error", err)
}

// WorkerExit 记录资源超限与异常退出，detail 为超时时的耗时或截断的运行时错误首行。
// 正常的批末回收只计数。
func (m *Metrics) WorkerExit(k biz.Key, fn biz.Function, reason string, detail ...slog.Attr) {
	m.exits.WithLabelValues(reason).Inc()
	level, message := slog.LevelWarn, "脚本执行子进程资源超限"
	switch reason {
	case biz.ReasonTimeout, biz.ReasonMemory:
	case biz.ReasonCrash:
		level, message = slog.LevelError, "脚本执行子进程异常退出"
	default:
		return
	}
	if k.IsRule() {
		// 原生函数或运行时异常的 stderr 可能包含租户字符串，只保留固定原因。
		detail = nil
	}
	attrs := append([]slog.Attr{slog.String("reason", reason)}, detail...)
	m.logger(k, fn).LogAttrs(context.Background(), level, message, attrs...)
}
