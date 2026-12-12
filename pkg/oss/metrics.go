package oss

import (
	"errors"
	"fmt"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/metrics"
)

// 指标子系统名（OBS-01：iot_oss_*）。
const subsystem = "oss"

// 请求结果标签取值。not_found 单独计数：对象不存在是可预期的业务结果（如上传未完成），不计入错误率。
const (
	resultOK       = "ok"
	resultNotFound = "not_found"
	resultError    = "error"
)

// ossMetrics 是对象存储客户端指标。标签只用低基数取值：op 为操作名，不含 bucket 与对象键。
type ossMetrics struct {
	requests *prometheus.CounterVec
	duration *prometheus.HistogramVec
}

func newMetrics(reg prometheus.Registerer) (*ossMetrics, error) {
	m := &ossMetrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: subsystem, Name: "requests_total",
			Help: "对象存储操作次数（含 SDK 重试后的最终结果），result 取 ok、not_found、error。",
		}, []string{"op", "result"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: metrics.Namespace, Subsystem: subsystem, Name: "request_duration_seconds",
			Help:    "对象存储操作耗时（含重试与读取响应体）。",
			Buckets: metrics.DurationBuckets,
		}, []string{"op"}),
	}
	if reg == nil {
		return m, nil
	}
	if err := reg.Register(m.requests); err != nil {
		return nil, registerError(err)
	}
	if err := reg.Register(m.duration); err != nil {
		reg.Unregister(m.requests)
		return nil, registerError(err)
	}
	return m, nil
}

// registerError 说明注册失败的原因：同一注册表上重复创建客户端会使计数分裂，因此直接报错。
func registerError(err error) error {
	var are prometheus.AlreadyRegisteredError
	if errors.As(err, &are) {
		return fmt.Errorf("oss: 指标已注册，同一注册表只能创建一个 oss 客户端（多个 bucket 共用一个客户端）: %w", err)
	}
	return fmt.Errorf("oss: 注册指标: %w", err)
}
