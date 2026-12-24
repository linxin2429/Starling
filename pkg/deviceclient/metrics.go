package deviceclient

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/metrics"
)

const (
	positive = "positive"
	negative = "negative"
	observed = "observed"
	success  = "success"
	failure  = "error"
)

type cacheMetrics struct {
	evictions   *prometheus.CounterVec
	regressions prometheus.Counter
	refreshes   *prometheus.CounterVec
	rechecks    *prometheus.CounterVec
}

func newMetrics(reg prometheus.Registerer) (cacheMetrics, error) {
	counter := func(name, help string) prometheus.CounterOpts {
		return prometheus.CounterOpts{Namespace: metrics.Namespace, Subsystem: "deviceclient", Name: name, Help: help}
	}
	m := cacheMetrics{
		evictions:   prometheus.NewCounterVec(counter("evictions_total", "认证缓存因容量限制淘汰的条目数。"), []string{"cache"}),
		regressions: prometheus.NewCounter(counter("revision_regressions_total", "同一设备重新读取后仍低于已观测版本的次数。")),
		refreshes:   prometheus.NewCounterVec(counter("refreshes_total", "认证缓存待复核条目的后台刷新次数。"), []string{"result"}),
		rechecks:    prometheus.NewCounterVec(counter("rechecks_total", "验签失败后实际发起的认证信息复核次数。"), []string{"result"}),
	}
	for _, k := range []string{positive, negative, observed} {
		m.evictions.WithLabelValues(k)
	}
	for _, r := range []string{success, failure} {
		m.refreshes.WithLabelValues(r)
		m.rechecks.WithLabelValues(r)
	}
	if reg != nil {
		for _, collector := range []prometheus.Collector{m.evictions, m.regressions, m.refreshes, m.rechecks} {
			if err := reg.Register(collector); err != nil {
				return cacheMetrics{}, fmt.Errorf("deviceclient: 注册指标: %w", err)
			}
		}
	}
	return m, nil
}

func outcome(err error) string {
	if err == nil || notFound(err) {
		return success
	}
	return failure
}
