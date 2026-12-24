package data

import (
	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 状态落库（T3）的业务指标（设计第 15 节）：iot_device_status_events_total{result,state}，预置全部取值（IotDeviceStatusInvalid、
// IotDeviceStatusStaleSpike 按增长判断）。

// ConnectivityMetrics 实现 biz.ConnectivityMetrics。方法对 nil 接收者安全。
type ConnectivityMetrics struct {
	events *prometheus.CounterVec
}

var _ biz.ConnectivityMetrics = (*ConnectivityMetrics)(nil)

// NewConnectivityMetrics 创建并注册状态落库指标（reg 为 nil 时只创建不注册），并预置全部结果。
func NewConnectivityMetrics(reg prometheus.Registerer) (*ConnectivityMetrics, error) {
	m := &ConnectivityMetrics{events: newCounterVec("status_events_total",
		"状态事件处理结果与状态。非法事件（含租户不一致）的状态为 unknown。", "result", "state")}
	if err := registerCollectors(reg, m.events); err != nil {
		return nil, err
	}
	preinit(m.events, []string{biz.StatusApplied, biz.StatusStale, biz.StatusIgnored},
		[]string{string(biz.ConnOnline), string(biz.ConnSleeping), string(biz.ConnOffline)})
	m.events.WithLabelValues(biz.StatusInvalid, "unknown")
	return m, nil
}

// StatusEvent 实现 biz.ConnectivityMetrics。
func (m *ConnectivityMetrics) StatusEvent(result string, state biz.ConnState) {
	if m == nil {
		return
	}
	if result == biz.StatusInvalid || state.Rank() == 0 {
		m.events.WithLabelValues(biz.StatusInvalid, "unknown").Inc()
		return
	}
	m.events.WithLabelValues(result, string(state)).Inc()
}
