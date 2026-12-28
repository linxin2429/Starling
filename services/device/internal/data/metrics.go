package data

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 本文件是 device 业务指标的共享部分（设计第 15 节）：注册与预置辅助、内部接口按调用方的计数，以及多个任务共用的三个业务指标
// （配额拒绝、查询超时、查询并发拒绝，预置全部标签组合）。其余业务指标由各任务在 metrics_<domain>.go 中用这里的辅助定义并预置。
// 标签有界，不含租户、设备与产品（OBS-11）。

// deviceMetricSubsystem 是 device 指标的子系统（iot_device_*）。
const deviceMetricSubsystem = "device"

// 查询超时的类别（iot_device_query_timeouts_total 的 op）：北向列表与计数、导出的计数与分页读取、设备集合解析。
const (
	QueryTimeoutList    = "list"
	QueryTimeoutExport  = "export"
	QueryTimeoutTargets = "targets"
)

// internalCallDenied 是 iot_device_internal_calls_total 的拒绝结果（authz.CallObserver 的 result）。
const internalCallDenied = "denied"

// 预置的标签取值。
var (
	queryTimeoutOps   = []string{QueryTimeoutList, QueryTimeoutExport, QueryTimeoutTargets}
	queryRejectionOps = []string{string(biz.QueryOpList), string(biz.QueryOpTargets)}
)

// newCounterVec 创建 iot_device_<name> 计数器（未注册）。
func newCounterVec(name, help string, labels ...string) *prometheus.CounterVec {
	return prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: metrics.Namespace, Subsystem: deviceMetricSubsystem, Name: name, Help: help,
	}, labels)
}

// newHistogramVec 创建 iot_device_<name> 直方图（未注册）。
func newHistogramVec(name, help string, buckets []float64, labels ...string) *prometheus.HistogramVec {
	return prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: metrics.Namespace, Subsystem: deviceMetricSubsystem, Name: name, Help: help, Buckets: buckets,
	}, labels)
}

// registerCollectors 把指标注册到 reg（reg 为 nil 时只创建不注册，测试中可不导出）。
func registerCollectors(reg prometheus.Registerer, cs ...prometheus.Collector) error {
	if reg == nil {
		return nil
	}
	for _, c := range cs {
		if err := reg.Register(c); err != nil {
			return fmt.Errorf("device: 注册指标: %w", err)
		}
	}
	return nil
}

// preinit 把计数器的固定标签组合预先输出为 0：带标签的计数器在首次计数时才出现，从无到 1 的变化 increase() 观察不到，
// 告警按「增长」判断的标签组合须在启动时预置。dims 按标签顺序给出每个标签的取值，预置它们的笛卡尔积，例如
// preinit(tasks, kinds, results) 预置 {kind,result} 的全部组合；dims 个数须等于标签个数，任一维为空时不预置。
func preinit(vec *prometheus.CounterVec, dims ...[]string) {
	combo := make([]string, len(dims))
	var fill func(i int)
	fill = func(i int) {
		if i == len(dims) {
			vec.WithLabelValues(combo...)
			return
		}
		for _, v := range dims[i] {
			combo[i] = v
			fill(i + 1)
		}
	}
	fill(0)
}

// Metrics 是 T1 定义的 device 业务指标。方法对 nil 接收者安全（测试中可不注册指标）。
type Metrics struct {
	securityWindows *prometheus.CounterVec
	quotaRejections *prometheus.CounterVec
	queryTimeouts   *prometheus.CounterVec
	queryRejections *prometheus.CounterVec
	internalCalls   *prometheus.CounterVec
}

// NewMetrics 创建并注册 T1 的指标（reg 为 nil 时只创建不注册），并预置全部标签组合。
func NewMetrics(reg prometheus.Registerer) (*Metrics, error) {
	m := &Metrics{
		securityWindows: newCounterVec("security_windows_total", "设备安全分钟窗口总数，按启动实例覆盖完整性统计。", "result"),
		quotaRejections: newCounterVec("quota_rejections_total",
			"配额拒绝次数，quota 为 devices_per_tenant / device_groups_per_tenant / devices_per_static_group / "+
				"active_tasks_per_tenant / import_uploads_per_tenant_per_day / export_tasks_per_tenant_per_day。",
			"quota"),
		queryTimeouts: newCounterVec("query_timeouts_total",
			"范围查询超过语句超时的次数，op 为 list / export / targets。", "op"),
		queryRejections: newCounterVec("query_rejections_total",
			"按租户的范围查询并发超出被拒的次数（RATE_LIMITED），op 为 list / targets。", "op"),
		internalCalls: newCounterVec("internal_calls_total",
			"服务主体调用内部接口的次数，caller 为登记的服务名或 unknown，result 为 allowed / denied。",
			"caller", "method", "result"),
	}
	err := registerCollectors(reg, m.securityWindows, m.quotaRejections, m.queryTimeouts,
		m.queryRejections, m.internalCalls)
	if err != nil {
		return nil, err
	}
	preinit(m.securityWindows, []string{"complete", "incomplete"})
	preinit(m.quotaRejections, biz.Quotas)
	preinit(m.queryTimeouts, queryTimeoutOps)
	preinit(m.queryRejections, queryRejectionOps)
	return m, nil
}

// QuotaRejected 记录一次配额拒绝（quota 取 biz.Quota*）。
func (m *Metrics) QuotaRejected(quota string) {
	if m != nil {
		m.quotaRejections.WithLabelValues(quota).Inc()
	}
}

// QueryTimedOut 记录一次查询超时（op 取 QueryTimeout*）。
func (m *Metrics) QueryTimedOut(op string) {
	if m != nil {
		m.queryTimeouts.WithLabelValues(op).Inc()
	}
}

// QueryRejected 记录一次按租户的范围查询并发拒绝。
func (m *Metrics) QueryRejected(op biz.QueryOp) {
	if m != nil {
		m.queryRejections.WithLabelValues(string(op)).Inc()
	}
}

// InitInternalCallDenial 预先输出一个「调用方 × 内部方法」组合 result="denied" 的计数（值为 0），
// 使首次越权调用也能被 increase(...) > 0 捕获（组合由 authz.CallerAuthorizer.Series 枚举）。
func (m *Metrics) InitInternalCallDenial(caller, method string) {
	if m != nil {
		m.internalCalls.WithLabelValues(caller, method, internalCallDenied)
	}
}

// InternalCall 记录服务主体调用内部接口的判定结果（authz.CallObserver）。
func (m *Metrics) InternalCall(caller, method, result string) {
	if m != nil {
		m.internalCalls.WithLabelValues(caller, method, result).Inc()
	}
}

// SecurityWindow 只在规范窗口首次提交后记录覆盖结果。
func (m *Metrics) SecurityWindow(complete bool) {
	if m == nil {
		return
	}
	result := "incomplete"
	if complete {
		result = "complete"
	}
	m.securityWindows.WithLabelValues(result).Inc()
}
