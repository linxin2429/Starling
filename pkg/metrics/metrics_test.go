package metrics_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/dengxinlin/iot-platform/pkg/metrics"
)

func sampledCtx(t *testing.T, sampled bool) context.Context {
	t.Helper()
	tid, err := trace.TraceIDFromHex("0102030405060708090a0b0c0d0e0f10")
	require.NoError(t, err)
	sid, err := trace.SpanIDFromHex("0102030405060708")
	require.NoError(t, err)
	cfg := trace.SpanContextConfig{TraceID: tid, SpanID: sid}
	if sampled {
		cfg.TraceFlags = trace.FlagsSampled
	}
	return trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(cfg))
}

func TestRegistryAndHandler(t *testing.T) {
	t.Parallel()
	reg := metrics.NewRegistry("device")
	srv := httptest.NewServer(metrics.Handler(reg))
	t.Cleanup(srv.Close)

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, http.NoBody)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	assert.Contains(t, string(body), `iot_build_info{`)
	assert.Contains(t, string(body), `service="device"`)
	assert.Contains(t, string(body), "go_goroutines")
}

func TestExemplars(t *testing.T) {
	t.Parallel()
	assert.Nil(t, metrics.ExemplarLabels(context.Background()))
	assert.Nil(t, metrics.ExemplarLabels(sampledCtx(t, false)), "未采样的 span 不附带 exemplar")
	assert.Equal(t, prometheus.Labels{"trace_id": "0102030405060708090a0b0c0d0e0f10"},
		metrics.ExemplarLabels(sampledCtx(t, true)))

	hist := prometheus.NewHistogram(prometheus.HistogramOpts{Name: "h", Buckets: metrics.DurationBuckets})
	metrics.ObserveCtx(sampledCtx(t, true), hist, 0.2)
	metrics.ObserveCtx(context.Background(), hist, 0.3)
	assert.Equal(t, 1, testutil.CollectAndCount(hist))

	ctr := prometheus.NewCounter(prometheus.CounterOpts{Name: "c"})
	metrics.AddCtx(sampledCtx(t, true), ctr, 2)
	metrics.AddCtx(context.Background(), ctr, 3)
	assert.InDelta(t, 5.0, testutil.ToFloat64(ctr), 1e-9)
}
