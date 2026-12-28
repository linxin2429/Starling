package server

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/conf"
)

func TestQueryRegistry(t *testing.T) {
	cfg := conf.DefaultConfig()
	cfg.App.Env = app.EnvTest
	cfg.App.Admin.Addr = ""
	cfg.App.Shutdown.DrainDelay = 0
	cfg.Pagination.Key = strings.Repeat("q", 32)
	ctx := t.Context()
	a, err := app.New(ctx, cfg.App, app.WithoutDefaultLogger(), app.WithLogWriter(io.Discard))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, a.Close(context.Background())) })
	srv, err := grpcx.NewServer(cfg.GRPC, grpcx.ServerDeps{Logger: a.Logger(), Domain: "data.iot"})
	require.NoError(t, err)
	w := &wiring{app: a, cfg: &cfg, grpc: srv, reader: &tdx.Reader{}}
	require.NoError(t, registerQuery(w))
	info := srv.GRPC().GetServiceInfo()
	require.Len(t, info[datav1.PropertyService_ServiceDesc.ServiceName].Methods, 4)
	require.Len(t, info[datav1.DeviceLogService_ServiceDesc.ServiceName].Methods, 4)
	require.Len(t, info[datav1.MessageTraceService_ServiceDesc.ServiceName].Methods, 1)
	require.Len(t, info[datav1.AnalysisService_ServiceDesc.ServiceName].Methods, 3)
	require.Len(t, info[datav1.RollupPolicyService_ServiceDesc.ServiceName].Methods, 4)
	require.Len(t, info[datav1.InternalService_ServiceDesc.ServiceName].Methods, 3)
	require.Error(t, registerQuery(w))
}

func TestQueryMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	m, err := newQueryMetrics(reg)
	require.NoError(t, err)
	m.change(true)
	m.abandoned.Add(2)
	m.observe(t.Context(), "latest", "fallback", time.Second)
	vals, err := reg.Gather()
	require.NoError(t, err)
	require.Len(t, vals, 4)
	for _, v := range vals {
		require.Len(t, v.Metric, 1)
		item := v.Metric[0]
		switch v.GetName() {
		case "iot_data_queries_total":
			require.Equal(t, "latest", item.Label[0].GetValue())
			require.Equal(t, "fallback", item.Label[1].GetValue())
			require.Equal(t, 1.0, item.Counter.GetValue())
		case "iot_data_query_duration_seconds":
			require.Equal(t, 1.0, item.Histogram.GetSampleSum())
		case "iot_data_query_circuit_open":
			require.Equal(t, 1.0, item.Gauge.GetValue())
		case "iot_data_queries_abandoned":
			require.Equal(t, 2.0, item.Gauge.GetValue())
		default:
			t.Errorf("未登记的查询指标 %q", v.GetName())
		}
	}
	m.change(false)
}
