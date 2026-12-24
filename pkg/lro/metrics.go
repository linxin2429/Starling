package lro

import (
	"errors"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/metrics"
)

// 指标子系统名，指标全名为 iot_lro_<名称>。
const metricsSubsystem = "lro"

// 步骤处理结果（iot_lro_steps_total 的 result 标签）。
const (
	resultAdvanced  = "advanced"  // 推进到下一步
	resultFinishing = "finishing" // 排入收尾步骤（含运行中看到取消标记）
	resultEnded     = "ended"     // 步骤结果使任务进入终态
	resultSkipped   = "skipped"   // 任务已结束、已删除或步骤号不一致，ack 跳过
	resultFailed    = "failed"    // 永久错误或最后一次投递失败，任务已置为失败
	resultError     = "error"     // 出错：按退避重投，或无法定位任务、置失败未成功时进入 DLQ
)

// 清理动作（iot_lro_cleanup_tasks_total 的 action 标签）。
const (
	cleanupDeleted = "deleted"
	cleanupFailed  = "failed"
)

// Metrics 汇总 pkg/lro 输出的指标。同一 Registry 只注册一次，重复创建时复用已有收集器
// （allinone 中多个服务共用一个 Registry）。
type Metrics struct {
	created     *prometheus.CounterVec
	steps       *prometheus.CounterVec
	stepSeconds *prometheus.HistogramVec
	finished    *prometheus.CounterVec
	afterErrors *prometheus.CounterVec
	pushErrors  *prometheus.CounterVec
	cleaned     *prometheus.CounterVec
}

// NewMetrics 创建并注册指标；reg 为 nil 时只创建不注册。
func NewMetrics(reg prometheus.Registerer) *Metrics {
	ns, sub := metrics.Namespace, metricsSubsystem
	m := &Metrics{
		created: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Subsystem: sub, Name: "tasks_created_total",
			Help: "创建的长任务数。",
		}, []string{"svc", "kind"}),
		steps: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Subsystem: sub, Name: "steps_total",
			Help: "任务步骤消息的处理结果（advanced / finishing / ended / skipped / failed / error）。",
		}, []string{"svc", "kind", "result"}),
		stepSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: ns, Subsystem: sub, Name: "step_duration_seconds",
			Help: "单条任务步骤消息的处理耗时（秒，含 Prepare 与事务）。", Buckets: metrics.DurationBuckets,
		}, []string{"svc", "kind"}),
		finished: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Subsystem: sub, Name: "tasks_finished_total",
			Help: "进入终态的任务数（事务提交后计数），path 为 step / cancel / error / max_deliver / cleanup。",
		}, []string{"svc", "kind", "state", "path"}),
		afterErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Subsystem: sub, Name: "after_terminal_errors_total",
			Help: "AfterTerminal 钩子（事务外的清理，如中止分片上传）失败次数，不重试。",
		}, []string{"svc", "kind"}),
		pushErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Subsystem: sub, Name: "push_errors_total",
			Help: "任务状态或进度提交后实时推送失败的次数，不重试。",
		}, []string{"svc", "kind"}),
		cleaned: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: ns, Subsystem: sub, Name: "cleanup_tasks_total",
			Help: "清理任务处理的任务数（deleted：删除过期任务；failed：卡住的任务置为失败）。",
		}, []string{"svc", "action"}),
	}
	if reg != nil {
		m.created = register(reg, m.created)
		m.steps = register(reg, m.steps)
		m.stepSeconds = register(reg, m.stepSeconds)
		m.finished = register(reg, m.finished)
		m.afterErrors = register(reg, m.afterErrors)
		m.pushErrors = register(reg, m.pushErrors)
		m.cleaned = register(reg, m.cleaned)
	}
	return m
}

// register 注册收集器；已注册过同名收集器时返回已有实例。
func register[T prometheus.Collector](reg prometheus.Registerer, c T) T {
	if err := reg.Register(c); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			if existing, ok := are.ExistingCollector.(T); ok {
				return existing
			}
		}
		panic(err) // 同名不同类型属于编程错误，与 MustRegister 一致
	}
	return c
}

// preinit 预置服务的计数器为 0，使首次出现时 increase() 可以观察到。
func (m *Metrics) preinit(svc string) {
	m.cleaned.WithLabelValues(svc, cleanupDeleted)
	m.cleaned.WithLabelValues(svc, cleanupFailed)
}
