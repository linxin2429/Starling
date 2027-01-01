package data

import (
	"context"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/protocol/alink"
)

// RequestMetrics 按协议的固定方法名归集。请求内容和设备标识不作为标签。
type RequestMetrics struct {
	requests, replies *prometheus.CounterVec
	elapsed           *prometheus.HistogramVec
}

// NewRequestMetrics 注册三个消费者共用的指标。
func NewRequestMetrics(reg prometheus.Registerer) (*RequestMetrics, error) {
	m := &RequestMetrics{
		requests: newCounterVec("requests_total", "处理完成的设备请求数。", "method", "code"),
		replies:  newCounterVec("request_replies_total", "设备请求的应答结果。", "method", "result"),
		elapsed: newHistogramVec("request_duration_seconds", "从设备请求接入到发出应答的耗时。",
			[]float64{.01, .025, .05, .1, .25, .5, 1, 2, 5, 10, 20, 30}, "method"),
	}
	if err := registerCollectors(reg, m.requests, m.replies, m.elapsed); err != nil {
		return nil, err
	}
	return m, nil
}

// Request 统计已得到业务结果的请求，包括无需应答的请求。
func (m *RequestMetrics) Request(method string, code alink.Code) {
	m.requests.WithLabelValues(method, strconv.Itoa(int(code))).Inc()
}

// Reply 仅统计实际发出的应答耗时。
func (m *RequestMetrics) Reply(ctx context.Context, method, result string, elapsed time.Duration) {
	m.replies.WithLabelValues(method, result).Inc()
	if result == "sent" {
		metrics.ObserveCtx(ctx, m.elapsed.WithLabelValues(method), max(0, elapsed.Seconds()))
	}
}
