package data

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/mq"
)

// BenchmarkMessageContexts 覆盖单条信封的批次链接、事件、实时推送、追踪、应答和时延上下文。
func BenchmarkMessageContexts(b *testing.B) {
	h := nats.Header{mq.HeaderTraceparent: {"00-7f55eac7dddb454981f24503d66c3141-fc4efd1cb48876cf-00"}}
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		base := trace.ContextWithSpanContext(ctx, trace.SpanContext{})
		link := trace.SpanContextFromContext(mq.ExtractTrace(base, h))
		for range 5 {
			got := trace.SpanContextFromContext(messageContext(ctx, &link))
			if got.TraceID() != link.TraceID() || !got.IsValid() {
				b.Fatal("未延续信封链路")
			}
		}
	}
}

func TestHistogramTraceExemplars(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m, err := NewMetrics(reg, []string{"p0", "p1"})
	require.NoError(t, err)
	_, err = NewMetrics(reg, nil)
	require.Error(t, err)
	const (
		batchID    = "9b50637fdd9f4f1ba8222be9ccec1822"
		envelopeID = "7f55eac7dddb454981f24503d66c3141"
		span       = "-fc4efd1cb48876cf-01"
	)
	parent := func(header string) *trace.SpanContext {
		h := nats.Header{mq.HeaderTraceparent: {header}}
		sc := trace.SpanContextFromContext(mq.ExtractTrace(t.Context(), h))
		return &sc
	}
	ctx := messageContext(t.Context(), parent("00-"+batchID+span))
	m.Stage(ctx, "resolve", 100*time.Millisecond)
	m.Latency(ctx, "uplink", parent("00-"+envelopeID+span), time.Second)
	m.Latency(ctx, "script_retry", parent("00-"+envelopeID+"-fc4efd1cb48876cf-00"), time.Second)
	families, err := reg.Gather()
	require.NoError(t, err)
	exemplars := map[string]string{}
	for _, family := range families {
		for _, metric := range family.Metric {
			for _, bucket := range metric.GetHistogram().GetBucket() {
				if ex := bucket.GetExemplar(); ex != nil {
					require.Len(t, ex.Label, 1)
					require.Equal(t, "trace_id", ex.Label[0].GetName())
					require.NotContains(t, exemplars, family.GetName())
					exemplars[family.GetName()] = ex.Label[0].GetValue()
				}
			}
		}
	}
	require.Equal(t, map[string]string{
		"iot_processor_process_duration_seconds":     envelopeID,
		"iot_processor_batch_stage_duration_seconds": batchID,
	}, exemplars)
}

func TestCounters(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m, err := NewMetrics(reg, []string{"p0", "p1"})
	require.NoError(t, err)
	m.DedupError()
	m.Debounce("reconnected")
	m.Degraded("session_read")
	m.CancelFailure()
	m.OverloadRejected("p0")
	m.AuditResultFailure()
	m.OverrideSyncFailure()
	m.SetOverrides(2)
	m.Points("event", "accepted", 3)
	m.ScriptRetry("p0", "tenant_overload")
	families, err := reg.Gather()
	require.NoError(t, err)
	totals := map[string]float64{}
	for _, family := range families {
		for _, metric := range family.Metric {
			n := metric.GetGauge().GetValue() + metric.GetCounter().GetValue()
			if n > 0 {
				totals[family.GetName()] += n
			}
		}
	}
	require.Equal(t, map[string]float64{
		"iot_processor_dedup_errors_total":                  1,
		"iot_processor_debounce_total":                      1,
		"iot_processor_debounce_degraded_total":             1,
		"iot_processor_timer_cancel_failures_total":         1,
		"iot_processor_script_overload_rejected_total":      1,
		"iot_processor_audit_result_failures_total":         1,
		"iot_processor_script_override_sync_failures_total": 1,
		"iot_processor_script_overrides":                    2,
		"iot_processor_points_total":                        3,
		"iot_processor_script_retry_total":                  1,
	}, totals)
}
