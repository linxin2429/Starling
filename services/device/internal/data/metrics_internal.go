package data

import (
	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 内部接口的业务指标（设计第 15 节，T6）：认证上下文的查询结果。内部接口按调用方的计数 iot_device_internal_calls_total
// 由 T1 的 metrics.go 定义，调用方白名单鉴权器计数。

// 认证上下文查询的结果（iot_device_auth_context_lookups_total 的 result）。
const (
	authLookupFound    = "found"
	authLookupNotFound = "not_found"
)

// InternalMetrics 是内部接口的业务指标。方法对 nil 接收者安全（测试中可不注册指标）。
type InternalMetrics struct {
	authLookups *prometheus.CounterVec
}

var _ biz.AuthContextMetrics = (*InternalMetrics)(nil)

// NewInternalMetrics 创建并注册内部接口的指标（reg 为 nil 时只创建不注册），并预置全部标签取值。
func NewInternalMetrics(reg prometheus.Registerer) (*InternalMetrics, error) {
	m := &InternalMetrics{
		authLookups: newCounterVec("auth_context_lookups_total",
			"认证上下文查询次数，result 为 found / not_found（not_found 含设备与产品不存在、已删除、墓碑）。", "result"),
	}
	if err := registerCollectors(reg, m.authLookups); err != nil {
		return nil, err
	}
	preinit(m.authLookups, []string{authLookupFound, authLookupNotFound})
	return m, nil
}

// AuthContextLookup 实现 biz.AuthContextMetrics。
func (m *InternalMetrics) AuthContextLookup(found bool) {
	if m == nil {
		return
	}
	result := authLookupNotFound
	if found {
		result = authLookupFound
	}
	m.authLookups.WithLabelValues(result).Inc()
}
