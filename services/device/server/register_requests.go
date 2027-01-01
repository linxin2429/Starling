package server

import (
	"fmt"
	"time"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/downlink"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/device/internal/data"
	"github.com/linxin2429/Starling/services/device/internal/service"
)

// registerRequests 在生产者开放之前建立订阅。首次就绪取所有分区的交集。
func registerRequests(w *wireCtx) ([]app.Component, error) {
	metrics, err := data.NewRequestMetrics(w.app.Metrics())
	if err != nil {
		return nil, err
	}
	client := downlink.NewClient(w.mq, downlink.ClientOptions{Service: data.ServiceName})
	handler := &service.RequestConsumer{
		Clock: w.clock, IDs: w.ids, Partitions: w.cfg.Partitions(),
		Metrics: metrics, Send: client.Reply, Limiter: w.requestLimit,
		Limits: map[string]ratelimit.Limit{
			"shadow": w.cfg.Shadow.WriteLimit,
			"tag":    w.cfg.ReportedTag.WriteLimit,
			"file":   w.cfg.File.InitLimit,
			"topo":   {Rate: 5, Burst: 40, Period: time.Second},
		},
	}
	var components []app.Component
	specs := requestSpecs(handler)
	for i := range specs {
		spec := &specs[i]
		c, err := mq.NewConsumer(w.mq, *spec)
		if err != nil {
			return nil, fmt.Errorf("device: 创建 %s 消费者: %w", spec.Durable, err)
		}
		w.app.Health().Register(consumerStartup(spec.Durable, c.Ready()))
		components = append(components, c)
	}
	return components, nil
}

func requestSpecs(h *service.RequestConsumer) []mq.ConsumerSpec {
	specs := []mq.ConsumerSpec{
		{
			Durable: "device-shadow", FilterSubjects: requestFilters("shadow"),
			MaxDeliver: 20, MaxAckPending: 500, BatchSize: 50, Concurrency: 1,
			MaxBatch: 50, MaxWait: 50 * time.Millisecond, BatchHandler: h.HandleShadow,
		},
		{
			Durable: "device-request", FilterSubjects: requestFilters("config", "tag", "topo"),
			MaxDeliver: 8, MaxAckPending: 128, BatchSize: 8, Concurrency: 8, Handler: h.Handle,
		},
		{
			Durable: "device-file", FilterSubjects: requestFilters("file"),
			MaxDeliver: 10, MaxAckPending: 64, BatchSize: 10, Concurrency: 2, Handler: h.Handle,
		},
	}
	for i := range specs {
		specs[i].Service = data.ServiceName
		specs[i].Streams = mq.EventsStreamNames(h.Partitions)
		specs[i].AckWait = 30 * time.Second
		specs[i].HandlerTimeout = 10 * time.Second
	}
	return specs
}

func requestFilters(names ...string) []string {
	filters := make([]string, len(names))
	for i, name := range names {
		filters[i] = mq.EventTypeFilter(mq.RequestEventType(name))
	}
	return filters
}
