package data

import (
	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 产品删除处理（T3）的业务指标（设计第 15 节）：iot_device_product_deletions_total{result}（预置全部取值，
// IotDeviceProductDeleteUnverified 按增长判断）与 iot_device_product_tombstone_retained_devices_total（无标签，
// IotDeviceRetainedUnderDeletedProduct 按增长判断）。

// ProductDeletedMetrics 实现 biz.ProductDeletedMetrics。方法对 nil 接收者安全。
type ProductDeletedMetrics struct {
	deletions *prometheus.CounterVec
	retained  prometheus.Counter
}

var _ biz.ProductDeletedMetrics = (*ProductDeletedMetrics)(nil)

// NewProductDeletedMetrics 创建并注册产品删除处理指标（reg 为 nil 时只创建不注册），并预置全部结果。
func NewProductDeletedMetrics(reg prometheus.Registerer) (*ProductDeletedMetrics, error) {
	m := &ProductDeletedMetrics{
		deletions: newCounterVec("product_deletions_total",
			"device-dom-product 的处理结果，result 为 cleaned / unverified / retry。", "result"),
		retained: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: deviceMetricSubsystem,
			Name: "product_tombstone_retained_devices_total",
			Help: "墓碑产品下保留的存量设备数（删除窗口之前创建、未被删除；重投时重复上报）。",
		}),
	}
	if err := registerCollectors(reg, m.deletions, m.retained); err != nil {
		return nil, err
	}
	preinit(m.deletions, biz.ProductDeletionResults)
	return m, nil
}

// ProductDeletion 实现 biz.ProductDeletedMetrics。
func (m *ProductDeletedMetrics) ProductDeletion(result string) {
	if m != nil {
		m.deletions.WithLabelValues(result).Inc()
	}
}

// RetainedDevices 实现 biz.ProductDeletedMetrics。
func (m *ProductDeletedMetrics) RetainedDevices(n int64) {
	if m != nil && n > 0 {
		m.retained.Add(float64(n))
	}
}
