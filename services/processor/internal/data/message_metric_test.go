package data

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestUplinkMessageExemplar(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m, err := NewMetrics(reg, nil)
	require.NoError(t, err)
	sample := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID(idgen.New()), SpanID: trace.SpanID{1}, TraceFlags: trace.FlagsSampled,
	})
	unsampled := sample.WithTraceFlags(0)
	ctx := trace.ContextWithSpanContext(t.Context(), sample)
	m.Message(ctx, "ok", &sample)
	m.Message(ctx, "ok", nil)
	m.Message(ctx, "device_error", &unsampled)
	all, err := reg.Gather()
	require.NoError(t, err)
	found := map[string]string{}
	for _, family := range all {
		if family.GetName() != "iot_processor_messages_total" {
			continue
		}
		for _, metric := range family.Metric {
			counter := metric.GetCounter()
			if counter.GetValue() == 0 {
				continue
			}
			name := metric.Label[0].GetValue()
			found[name] = ""
			if e := counter.GetExemplar(); e != nil {
				require.Len(t, e.Label, 1)
				require.Equal(t, "trace_id", e.Label[0].GetName())
				found[name] = e.Label[0].GetValue()
				require.Equal(t, 2.0, counter.GetValue())
			}
		}
	}
	require.Equal(t, map[string]string{"ok": sample.TraceID().String(), "device_error": ""}, found)
}
