package ratelimit

import (
	"context"
	"fmt"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/dengxinlin/iot-platform/pkg/metrics"
)

// Metrics 是限流指标；同一个 Registerer 只应创建一次，多个限流器可共用（以 name 区分）。
type Metrics struct {
	requests *prometheus.CounterVec
}

// NewMetrics 创建并注册限流指标 iot_ratelimit_requests_total{limiter, result}，result 为 allowed / limited / error。
func NewMetrics(reg prometheus.Registerer) (*Metrics, error) {
	m := &Metrics{requests: prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: metrics.Namespace, Subsystem: "ratelimit", Name: "requests_total",
		Help: "限流判定次数，limiter 为限流器名称（低基数，如 api_tenant），result 为 allowed / limited / error。",
	}, []string{"limiter", "result"})}
	if err := reg.Register(m.requests); err != nil {
		return nil, fmt.Errorf("ratelimit: 注册指标: %w", err)
	}
	return m, nil
}

// Instrument 返回带指标的限流器；name 作为 limiter 标签，必须是固定的低基数名称（不得含 key）。
func Instrument(l Limiter, m *Metrics, name string) Limiter {
	return &instrumented{next: l, m: m, name: name}
}

type instrumented struct {
	next Limiter
	m    *Metrics
	name string
}

func (i *instrumented) AllowN(ctx context.Context, key string, limit Limit, n int) (Result, error) {
	res, err := i.next.AllowN(ctx, key, limit, n)
	result := "allowed"
	switch {
	case err != nil:
		result = "error"
	case !res.Allowed:
		result = "limited"
	}
	i.m.requests.WithLabelValues(i.name, result).Inc()
	return res, err
}
