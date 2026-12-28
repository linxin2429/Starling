package metrics

import (
	"context"
	"math"
	"slices"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Scope 只向指定注册表登记同一子系统的业务指标。标签在构造时确定，未登记的值统一归入 other。
type Scope struct {
	factory   promauto.Factory
	subsystem string
}

// NewScope 创建服务内的指标构造器。reg 为 nil 时不注册，便于组件测试。
func NewScope(reg prometheus.Registerer, subsystem string) Scope {
	return Scope{factory: promauto.With(reg), subsystem: subsystem}
}

// Label 声明指标标签及有限取值集，避免将业务标识或错误原文带入时间序列。
type Label struct {
	name   string
	values []string
}

// Enum 用空格分隔允许的标签值。不区分大小写，输出使用声明的拼写。
func Enum(name, allowed string) Label {
	values := strings.Fields(allowed)
	return Label{name: name, values: append(values, "other")}
}

// series 将标签定义与已注册的收集器绑定，调用方无法绕过取值校验。
type series[T any] struct {
	labels []Label
	with   func(...string) T
}

func (s series[T]) get(values ...string) T {
	if len(values) != len(s.labels) {
		panic("metrics: 标签个数与声明不符")
	}
	normalized := values
	copied := false
	for i, label := range s.labels {
		if slices.Contains(label.values, values[i]) {
			continue
		}
		// 调用方可能复用同一切片，只有需要改写时才复制。
		if !copied {
			normalized = slices.Clone(values)
			copied = true
		}
		normalized[i] = "other"
		for _, v := range label.values {
			if strings.EqualFold(v, values[i]) {
				normalized[i] = v
				break
			}
		}
	}
	return s.with(normalized...)
}

// names 在启动时检查 OBS-12，直方图每个标签组合还包含 +Inf、sum、count。
func names(labels []Label, size int) []string {
	const maxSeries = 1000
	if size > maxSeries {
		panic("metrics: 直方图超过 1000 条序列")
	}
	result := make([]string, len(labels))
	for i, label := range labels {
		if len(label.values) == 0 || size > maxSeries/len(label.values) {
			panic("metrics: 标签未初始化或单指标超过 1000 条序列")
		}
		size *= len(label.values)
		result[i] = label.name
	}
	return result
}

// Counter 按有限标签集记录带追踪样本的计数器。
type Counter struct{ series[prometheus.Counter] }

// Counter 创建以 _total 结尾的计数器。登记时预置全部受限组合，让 increase 能发现首个失败。
func (s Scope) Counter(name, help string, labels ...Label) Counter {
	vec := s.factory.NewCounterVec(prometheus.CounterOpts{
		Namespace: Namespace, Subsystem: s.subsystem, Name: name + "_total", Help: help,
	}, names(labels, 1))
	counter := Counter{series[prometheus.Counter]{labels: slices.Clone(labels), with: vec.WithLabelValues}}
	counter.seed(make([]string, len(labels)), 0)
	return counter
}

func (c Counter) seed(values []string, index int) {
	if index == len(values) {
		c.with(values...)
		return
	}
	for _, value := range c.labels[index].values {
		values[index] = value
		c.seed(values, index+1)
	}
}

// Inc 将一次事件计入对应序列。
func (c Counter) Inc(ctx context.Context, labels ...string) {
	c.Add(ctx, 1, labels...)
}

// Add 记录已提交的批量增量，空批次不写入。
func (c Counter) Add(ctx context.Context, n int64, labels ...string) {
	if n > 0 {
		AddCtx(ctx, c.get(labels...), float64(n))
	}
}

// Gauge 只在取得真实快照后才产生序列。
type Gauge struct{ series[prometheus.Gauge] }

// Gauge 创建有界标签的瞬时值。
func (s Scope) Gauge(name, help string, labels ...Label) Gauge {
	vec := s.factory.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: Namespace, Subsystem: s.subsystem, Name: name, Help: help,
	}, names(labels, 1))
	return Gauge{series[prometheus.Gauge]{labels: slices.Clone(labels), with: vec.WithLabelValues}}
}

// Set 更新对应序列的当前值。
func (g Gauge) Set(value float64, labels ...string) {
	g.get(labels...).Set(value)
}

// Histogram 记录时延和数量等非负分布。
type Histogram struct{ series[prometheus.Observer] }

// Histogram 创建有界标签的直方图。省略桶时采用 DurationBuckets。
func (s Scope) Histogram(name, help string, buckets []float64, labels ...Label) Histogram {
	if len(buckets) == 0 {
		buckets = DurationBuckets
	}
	vec := s.factory.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: Namespace, Subsystem: s.subsystem, Name: name, Help: help, Buckets: slices.Clone(buckets),
	}, names(labels, len(buckets)+3))
	return Histogram{series[prometheus.Observer]{labels: slices.Clone(labels), with: vec.WithLabelValues}}
}

// Observe 将有效样本和当前追踪关联。负时延、非有限值不作为成功观测。
func (h Histogram) Observe(ctx context.Context, value float64, labels ...string) {
	if value >= 0 && !math.IsInf(value, 0) {
		ObserveCtx(ctx, h.get(labels...), value)
	}
}
