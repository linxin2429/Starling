package metrics

import (
	"math"
	"strings"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

func TestRestrictedLabels(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	scope := NewScope(reg, "test")
	labels := []Label{Enum("stage", "read write"), Enum("result", "ok denied")}
	events := scope.Counter("events", "事件数量。", labels...)
	age := scope.Gauge("age_seconds", "持有时间。")
	dist := scope.Histogram("wait_seconds", "等待时间。", nil, labels[0])
	labels[0] = Enum("other", "injected")
	families, err := reg.Gather()
	require.NoError(t, err)
	require.Len(t, families, 1)
	require.Equal(t, "iot_test_events_total", families[0].GetName())
	require.Len(t, families[0].Metric, 9)
	for _, m := range families[0].Metric {
		assert.Zero(t, m.Counter.GetValue())
	}

	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(t.Context(), sc)
	values := []string{"READ", "private-device-id"}
	events.Inc(ctx, values...)
	events.Add(ctx, 3, "read", "invalid-url")
	events.Add(ctx, -1, "read", "denied")
	assert.Equal(t, []string{"READ", "private-device-id"}, values)
	age.Set(8)
	for _, n := range []float64{-1, math.NaN(), math.Inf(1), 3} {
		dist.Observe(ctx, n, "write")
	}
	families, err = reg.Gather()
	require.NoError(t, err)
	require.Len(t, families, 3)
	require.Equal(t, 8.0, families[0].Metric[0].Gauge.GetValue())
	var count float64
	for _, m := range families[1].Metric {
		if m.Counter.GetValue() > 0 {
			require.Equal(t, "other", m.Label[0].GetValue())
			require.Equal(t, "read", m.Label[1].GetValue())
			require.Equal(t, sc.TraceID().String(), m.Counter.Exemplar.Label[0].GetValue())
		}
		count += m.Counter.GetValue()
	}
	assert.Equal(t, 4.0, count)
	hist := families[2].Metric[0].Histogram
	assert.Equal(t, uint64(1), hist.GetSampleCount())
	assert.Equal(t, 3.0, hist.GetSampleSum())
	assert.Len(t, hist.Bucket, len(DurationBuckets))
}

func TestSeriesLimits(t *testing.T) {
	t.Parallel()
	label := Enum("kind", "a b c d e f g h i")
	scope := NewScope(nil, "test")
	require.Panics(t, func() { scope.Histogram("test", "", nil, label, label) })
	require.Panics(t, func() { scope.Histogram("test", "", make([]float64, 1000)) })
	require.Panics(t, func() { scope.Gauge("test", "", Label{}) })
	require.Panics(t, func() { scope.Counter("test", "", label).Inc(t.Context()) })
	require.Len(t, names([]Label{label, label, label}, 1), 3)
}

func TestSeriesConcurrentUse(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	counter := NewScope(reg, "test").Counter("calls", "调用次数。", Enum("result", "ok"))
	const n = 50
	input := []string{strings.Repeat("x", 1024)}
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() { counter.Inc(t.Context(), input...) })
	}
	wg.Wait()
	families, err := reg.Gather()
	require.NoError(t, err)
	require.Len(t, families[0].Metric, 2)
	assert.Equal(t, float64(n), families[0].Metric[1].Counter.GetValue())
}
