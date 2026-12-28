package server

import (
	"context"
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/latest"
	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/client"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/data/tdengine"
	"github.com/linxin2429/Starling/services/data/internal/data/valkey"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

func (w *wiring) queries() tdengine.Queries {
	reg := pg.Registry{DB: w.db, IDs: idgen.V7{}, Clock: w.app.Clock()}
	return tdengine.Queries{Reader: w.reader, Logger: w.app.Logger(), Repair: reg.Enqueue}
}

// registerQuery 仅由 data-api 装配。查询与探测均来自独立的只读连接。
func registerQuery(w *wiring) error {
	cfg, clk := w.cfg.Query, w.app.Clock()
	m, err := newQueryMetrics(w.app.Metrics())
	if err != nil {
		return err
	}
	visibility := query.NewVisibility(client.Devices{RPC: w.device}, cfg.Timeout, clk)
	breaker := query.NewBreaker(query.BreakerOptions{
		Failures: cfg.Breaker.Failures, OpenDuration: cfg.Breaker.OpenDuration, ProbeTimeout: cfg.Breaker.ProbeTimeout,
		Clock: clk, Probe: w.reader.ServerStatus, OnChange: m.change,
	})
	executor := query.NewExecutor(cfg.ConcurrencyPerTenant, cfg.RequestParallelism, breaker,
		func(delta int) { m.abandoned.Add(float64(delta)) })
	trace, _ := tdx.LookupDatabase(schema.TraceDatabase)
	data := &query.Service{
		Clock: clk, Visibility: visibility, Routes: w.routes, Executor: executor, MaxBytes: cfg.MaxResponseBytes,
		Catalog:         client.DeviceCatalog{Configs: w.products, Schemas: w.schemas},
		AggregateModels: w.evidence,
		Live:            valkey.Snapshots{Reader: latest.NewReader(w.cache)},
		Store:           w.queries(),
		TraceDB:         route.Database{Name: trace.Name, KeepDays: trace.KeepDays},
	}
	svc, err := service.NewQueryService(data, service.QueryOptions{
		Key: w.cfg.Pagination.Key, PreviousKey: w.cfg.Pagination.PreviousKey, Timeout: cfg.Timeout, Observe: m.observe,
	})
	if err != nil {
		return fmt.Errorf("data: 创建查询服务: %w", err)
	}
	datav1.RegisterPropertyServiceServer(w.grpc.GRPC(), svc)
	datav1.RegisterDeviceLogServiceServer(w.grpc.GRPC(), svc)
	datav1.RegisterMessageTraceServiceServer(w.grpc.GRPC(), svc)
	if err := w.registerAnalytics(svc, data); err != nil {
		visibility.Close()
		executor.Close()
		return err
	}
	w.app.Add(app.ComponentFunc("query-breaker", breaker.Run))
	w.app.OnStop("query", func(context.Context) error {
		visibility.Close()
		executor.Close()
		return nil
	})
	return nil
}

type queryMetrics struct {
	count             *prometheus.CounterVec
	duration          *prometheus.HistogramVec
	opened, abandoned prometheus.Gauge
}

func newQueryMetrics(reg prometheus.Registerer) (*queryMetrics, error) {
	m := &queryMetrics{
		count: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: "data", Name: "queries_total",
			Help: "各类查询结果次数，含降级、不完整、拒绝和超时。",
		}, []string{"query", "result"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: metrics.Namespace, Subsystem: "data", Name: "query_duration_seconds",
			Help:    "鉴权后至查询返回的时延，包含设备可见性解析与排队。",
			Buckets: []float64{.005, .010, .025, .05, .1, .25, .5, 1, 1.5, 2, 2.5, 4, 5},
		}, []string{"query"}),
		opened: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: metrics.Namespace, Subsystem: "data", Name: "query_circuit_open", Help: "查询熔断器是否打开。",
		}),
		abandoned: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: metrics.Namespace, Subsystem: "data", Name: "queries_abandoned",
			Help: "请求已返回超时但仍占用驱动查询名额的语句数。",
		}),
	}
	for _, c := range []prometheus.Collector{m.count, m.duration, m.opened, m.abandoned} {
		if err := reg.Register(c); err != nil {
			return nil, fmt.Errorf("data: 注册查询指标: %w", err)
		}
	}
	return m, nil
}

func (m *queryMetrics) change(open bool) {
	if open {
		m.opened.Set(1)
	} else {
		m.opened.Set(0)
	}
}

func (m *queryMetrics) observe(ctx context.Context, kind, result string, d time.Duration) {
	metrics.AddCtx(ctx, m.count.WithLabelValues(kind, result), 1)
	metrics.ObserveCtx(ctx, m.duration.WithLabelValues(kind), d.Seconds())
}
