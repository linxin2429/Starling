// Package metrics 提供基于 Prometheus 的指标注册与导出（详见 docs/standards/observability.md）。
//
// 约定：
//
//   - 每个进程使用独立的 Registry（不使用全局 DefaultRegisterer），便于测试与 allinone 合并部署；
//   - 指标命名为 iot_<子系统>_<名称>_<单位>，命名空间固定为 Namespace；
//   - 标签只允许低基数取值（禁止 device_id 等高基数字段）；
//   - 直方图与计数器可通过 ObserveCtx / AddCtx 附带 trace_id exemplar，用于在 Grafana 中跳转到 Tempo。
package metrics

import (
	"context"
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel/trace"

	"github.com/dengxinlin/iot-platform/pkg/buildinfo"
)

// Namespace 是平台全部指标的命名空间前缀。
const Namespace = "iot"

// NewRegistry 创建进程级指标注册表，预置 Go 运行时、进程与构建信息指标。
func NewRegistry(service string) *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	info := buildinfo.Get()
	build := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: Namespace,
		Name:      "build_info",
		Help:      "服务构建信息，取值恒为 1。",
	}, []string{"service", "version", "commit", "goversion"})
	build.WithLabelValues(service, info.Version, info.Commit, info.GoVersion).Set(1)
	reg.MustRegister(build)
	return reg
}

// Handler 返回指标导出 HTTP 处理器（启用 OpenMetrics 以支持 exemplar）。
func Handler(reg *prometheus.Registry) http.Handler {
	return promhttp.HandlerFor(reg, promhttp.HandlerOpts{
		EnableOpenMetrics: true,
		Registry:          reg,
	})
}

// ExemplarLabels 返回 context 中当前 span 的 trace_id 标签；无有效 span 时返回 nil。
func ExemplarLabels(ctx context.Context) prometheus.Labels {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() || !sc.IsSampled() {
		return nil
	}
	return prometheus.Labels{"trace_id": sc.TraceID().String()}
}

// ObserveCtx 记录观测值，若 context 中有采样的 span 则附带 exemplar。
func ObserveCtx(ctx context.Context, o prometheus.Observer, v float64) {
	if labels := ExemplarLabels(ctx); labels != nil {
		if eo, ok := o.(prometheus.ExemplarObserver); ok {
			eo.ObserveWithExemplar(v, labels)
			return
		}
	}
	o.Observe(v)
}

// AddCtx 增加计数，若 context 中有采样的 span 则附带 exemplar。
func AddCtx(ctx context.Context, c prometheus.Counter, v float64) {
	if labels := ExemplarLabels(ctx); labels != nil {
		if ea, ok := c.(prometheus.ExemplarAdder); ok {
			ea.AddWithExemplar(v, labels)
			return
		}
	}
	c.Add(v)
}

// DurationBuckets 是请求耗时直方图的默认桶（秒），覆盖 1ms 到 30s。
var DurationBuckets = []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}
