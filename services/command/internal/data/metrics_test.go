package data

import (
	"log/slog"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

func TestMetricExemplars(t *testing.T) {
	reg := prometheus.NewRegistry()
	m, err := NewMetrics(reg, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{9}, SpanID: trace.SpanID{4}, TraceFlags: trace.FlagsSampled})
	ctx := trace.ContextWithSpanContext(t.Context(), sc)
	c := biz.Command{Ref: biz.Ref{TenantID: idgen.New(), ID: idgen.New(), DeviceID: idgen.New()}, TraceParent: parentTrace(ctx)}
	require.NotEmpty(t, c.TraceParent)
	for _, trigger := range []string{biz.RequestTrigger, biz.SweepTrigger, biz.RetryTrigger, biz.ResendTrigger} {
		_, end := m.Begin(ctx, trigger, c)
		end(biz.Written, 50*time.Millisecond)
	}
	m.Dispatch(ctx, biz.RequestTrigger, biz.Unknown, time.Second)
	before := c
	c.SentAt = clock.Real().Now()
	c.RepliedAt = c.SentAt.Add(100 * time.Millisecond)
	c.State = biz.Succeeded
	m.transition(ctx, &before, &c)
	m.transition(ctx, &c, &c)
	families, err := reg.Gather()
	require.NoError(t, err)
	samples := map[string]float64{}
	for _, family := range families {
		switch family.GetName() {
		case "iot_command_dispatch_duration_seconds", "iot_command_rtt_seconds":
			series := family.GetMetric()[0].GetHistogram()
			require.Equal(t, uint64(1), series.GetSampleCount())
			for _, b := range series.GetBucket() {
				for _, label := range b.GetExemplar().GetLabel() {
					if label.GetName() == "trace_id" {
						require.Equal(t, sc.TraceID().String(), label.GetValue())
						samples[family.GetName()] = b.GetExemplar().GetValue()
					}
				}
			}
		case "iot_command_results_total":
			require.Equal(t, float64(1), family.GetMetric()[0].GetCounter().GetValue())
		}
	}
	require.Equal(t, map[string]float64{
		"iot_command_dispatch_duration_seconds": 0.05,
		"iot_command_rtt_seconds":               0.1,
	}, samples)
}

func TestLeaderMetrics(t *testing.T) {
	ctx := t.Context()
	reg := prometheus.NewRegistry()
	m, err := NewMetrics(reg, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	counts := func() map[string]int {
		t.Helper()
		families, err := reg.Gather()
		require.NoError(t, err)
		got := map[string]int{}
		for _, f := range families {
			got[f.GetName()] = len(f.GetMetric())
		}
		return got
	}
	initial := counts()
	require.Equal(t, 14, initial["iot_command_failures_total"])
	require.Equal(t, 35, initial["iot_command_rule_dispatch_total"])
	require.Equal(t, 4, initial["iot_command_queue_rebuilds_total"])
	require.Equal(t, 2, initial["iot_command_publish_failures_total"])
	require.NotContains(t, initial, "iot_command_overdue")
	m.MarkersMissing(5)
	m.ObserveStats(ctx, &biz.Stats{Queued: 3, Overdue: 1, Pending: 4, Lag: map[string]time.Duration{biz.TimerRPC: time.Minute}})
	observed := counts()
	require.Equal(t, 1, observed["iot_command_queue_markers_not_ready"])
	require.Equal(t, 1, observed["iot_command_overdue"])
	require.Equal(t, 4, observed["iot_command_timer_intent_lag_seconds"])
	m.ObserveStats(ctx, nil)
	failed := counts()
	require.NotContains(t, failed, "iot_command_overdue")
	require.NotContains(t, failed, "iot_command_timer_intent_lag_seconds")
	require.Equal(t, 1, failed["iot_command_queue_markers_not_ready"])
	m.ClearLeader(ctx)
	require.Equal(t, initial, counts())
}
