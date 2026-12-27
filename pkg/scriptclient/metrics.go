package scriptclient

import (
	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/metrics"
)

type signals struct {
	registry *prometheus.Registry
	poolOpen *prometheus.GaugeVec
	suspect  *prometheus.CounterVec
	keyOpen  *prometheus.CounterVec
}

func newSignals() *signals {
	const sub = "scriptclient"
	labels := []string{"pool"}
	m := &signals{
		registry: prometheus.NewRegistry(),
		poolOpen: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: metrics.Namespace, Subsystem: sub, Name: "pool_circuit_open",
			Help: "脚本池熔断状态，1 为打开。",
		}, labels),
		suspect: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: sub, Name: "suspect_total",
			Help: "普通批在途中断导致脚本版本被标为疑似的次数。",
		}, labels),
		keyOpen: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: sub, Name: "tenant_circuit_open_total",
			Help: "调用方侧脚本版本熔断打开的次数，包括半开探测失败后重新打开。",
		}, labels),
	}
	m.registry.MustRegister(m.poolOpen, m.suspect, m.keyOpen)
	return m
}

func (m *signals) initPool(name string) prometheus.Gauge {
	m.suspect.WithLabelValues(name)
	m.keyOpen.WithLabelValues(name)
	return m.poolOpen.WithLabelValues(name)
}
