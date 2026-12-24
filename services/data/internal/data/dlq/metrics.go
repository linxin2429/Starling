package dlq

import (
	"context"
	"fmt"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/services/data/internal/biz/dlq"
)

type counters struct {
	operations *prometheus.CounterVec
	published  *prometheus.CounterVec
}

// NewMetrics 注册并预置每个 durable 的重放计数，第一次重放也可被 increase 统计。
func NewMetrics(reg prometheus.Registerer) (dlq.Metrics, error) {
	c := &counters{
		operations: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "iot_data_dlq_operations_total", Help: "死信操作次数，批量重放逐条统计。",
		}, []string{"operation", "result"}),
		published: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "iot_data_dlq_replay_published_total", Help: "各消费者预计收到的重放消息数。",
		}, []string{"consumer"}),
	}
	for _, label := range dlq.MetricConsumers() {
		c.published.WithLabelValues(label)
	}
	for _, op := range []string{"view", "replay", "discard"} {
		for _, result := range []string{"succeeded", "failed"} {
			c.operations.WithLabelValues(op, result)
		}
	}
	c.operations.WithLabelValues("replay", "duplicate")
	c.operations.WithLabelValues("delete", "failed")
	for _, collector := range []prometheus.Collector{c.operations, c.published} {
		if err := reg.Register(collector); err != nil {
			return nil, fmt.Errorf("data: 注册死信指标: %w", err)
		}
	}
	return c, nil
}

func (c *counters) Operation(ctx context.Context, op, result string) {
	metrics.AddCtx(ctx, c.operations.WithLabelValues(op, result), 1)
}

func (c *counters) Published(ctx context.Context, consumer string) {
	metrics.AddCtx(ctx, c.published.WithLabelValues(consumer), 1)
}
