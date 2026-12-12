package data

import (
	"errors"
	"fmt"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 设备子领域（T2）的业务指标（设计第 15 节）：创建与删除的设备数、密钥操作、被拒的 DSL。标签有界，预置全部组合。

// 预置的标签取值。
var (
	createSources = []string{biz.CreateSourceAPI, biz.CreateSourceBatch, biz.CreateSourceImport}
	deleteCauses  = []string{biz.DeleteCauseUser, biz.DeleteCauseProductDeleted}
	secretOps     = []string{biz.SecretOpReveal, biz.SecretOpReset}
)

// DeviceMetrics 实现 biz.DeviceMetrics：T2 的设备指标，查询超时转交 T1 的共享指标。方法对 nil 接收者安全。
type DeviceMetrics struct {
	shared           *Metrics
	created          *prometheus.CounterVec
	deleted          *prometheus.CounterVec
	secretOperations *prometheus.CounterVec
	filterRejections *prometheus.CounterVec
}

var _ biz.DeviceMetrics = (*DeviceMetrics)(nil)

// NewDeviceMetrics 创建并注册设备指标（reg 为 nil 时只创建不注册），并预置全部标签组合；shared 为 T1 的共享指标
// （查询超时）。可重复调用：已在 reg 中注册的同名指标直接复用（产品墓碑清理（T3）按 cause=product_deleted 计数同一个
// iot_device_devices_deleted_total）。
func NewDeviceMetrics(reg prometheus.Registerer, shared *Metrics) (*DeviceMetrics, error) {
	m := &DeviceMetrics{shared: shared}
	var err error
	if m.created, err = registerOrReuse(reg, newCounterVec("devices_created_total",
		"创建的设备数，source 为 api / batch / import。", "source")); err != nil {
		return nil, err
	}
	if m.deleted, err = registerOrReuse(reg, newCounterVec("devices_deleted_total",
		"删除的设备数（软删除行的增长），cause 为 user / product_deleted。", "cause")); err != nil {
		return nil, err
	}
	if m.secretOperations, err = registerOrReuse(reg, newCounterVec("secret_operations_total",
		"按设备计的密钥操作数，op 为 reveal / reset。", "op")); err != nil {
		return nil, err
	}
	if m.filterRejections, err = registerOrReuse(reg, newCounterVec("filter_rejections_total",
		"被拒的设备检索 DSL，rule 为设计第 5.5.4 节的规则。", "rule")); err != nil {
		return nil, err
	}
	preinit(m.created, createSources)
	preinit(m.deleted, deleteCauses)
	preinit(m.secretOperations, secretOps)
	preinit(m.filterRejections, biz.FilterRules)
	return m, nil
}

// registerOrReuse 注册计数器；reg 中已有同名同标签的计数器时返回已注册的那一个。
func registerOrReuse(reg prometheus.Registerer, vec *prometheus.CounterVec) (*prometheus.CounterVec, error) {
	if reg == nil {
		return vec, nil
	}
	err := reg.Register(vec)
	if err == nil {
		return vec, nil
	}
	var are prometheus.AlreadyRegisteredError
	if errors.As(err, &are) {
		if existing, ok := are.ExistingCollector.(*prometheus.CounterVec); ok {
			return existing, nil
		}
	}
	return nil, fmt.Errorf("device: 注册指标: %w", err)
}

// DevicesCreated 实现 biz.DeviceMetrics。
func (m *DeviceMetrics) DevicesCreated(source string, n int) {
	if m != nil && n > 0 {
		m.created.WithLabelValues(source).Add(float64(n))
	}
}

// DevicesDeleted 实现 biz.DeviceMetrics。
func (m *DeviceMetrics) DevicesDeleted(cause string, n int) {
	if m != nil && n > 0 {
		m.deleted.WithLabelValues(cause).Add(float64(n))
	}
}

// SecretOperations 实现 biz.DeviceMetrics。
func (m *DeviceMetrics) SecretOperations(op string, n int) {
	if m != nil && n > 0 {
		m.secretOperations.WithLabelValues(op).Add(float64(n))
	}
}

// FilterRejected 实现 biz.DeviceMetrics。
func (m *DeviceMetrics) FilterRejected(rule string) {
	if m != nil {
		m.filterRejections.WithLabelValues(rule).Inc()
	}
}

// QueryTimedOut 实现 biz.DeviceMetrics（iot_device_query_timeouts_total，T1 定义）。
func (m *DeviceMetrics) QueryTimedOut(op string) {
	if m != nil {
		m.shared.QueryTimedOut(op)
	}
}
