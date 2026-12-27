package data

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/script/internal/biz"
)

func TestMetricsAndLogs(t *testing.T) {
	var logs bytes.Buffer
	clk := clock.NewFake(time.Unix(5000, 0))
	reg := prometheus.NewPedanticRegistry()
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	m, err := NewMetrics(reg, clk, logger, "p1", 4)
	require.NoError(t, err)
	_, err = NewMetrics(reg, clk, logger, "p1", 4)
	require.Error(t, err)
	m.InitInternalCall("product", "RunDraftScript")
	m.InternalCall("product", "RunDraftScript", "allowed")
	k := biz.Key{TenantID: uuid.UUID{1}, ProductID: uuid.UUID{2}, Version: 4}
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	ctx, span := tp.Tracer("script").Start(t.Context(), "script.Execute")
	m.QueueWait(ctx, 3*time.Millisecond)
	m.Execution(ctx, biz.Result{Duration: 4 * time.Millisecond, Reason: biz.ReasonInvalid})
	m.Execution(ctx, biz.Result{Reason: biz.ReasonBatchBudget})
	span.End()
	require.NoError(t, tp.Shutdown(t.Context()))
	require.Len(t, recorder.Ended(), 1)
	require.Contains(t, recorder.Ended()[0].Attributes(), attribute.Int64("script.queue_wait_ns", 3_000_000))
	m.Draft("rejected")
	m.Circuit(k, biz.Decode, true, "resource", "timeout")
	m.Circuit(k, biz.Decode, false, "", "")
	for range 8 {
		m.Rejection(k, biz.Encode, "tenant_busy")
	}
	clk.Advance(time.Minute)
	m.Rejection(k, biz.Encode, "tenant_busy")
	m.WorkerBusy(1)
	m.WorkerBusy(-1)
	m.WorkerStartFailed(errors.New("worker"))
	m.WorkerExit(k, biz.Decode, "crash", slog.String("runtime_error", "panic"))
	m.WorkerExit(k, biz.Decode, "timeout", slog.Float64("cpu_ms", 1.5))
	m.WorkerExit(k, biz.Decode, "recycle", slog.String("unused", "recycled"))
	require.Contains(t, logs.String(), k.ProductID.String())
	require.Contains(t, logs.String(), `"reason":"crash","runtime_error":"panic"`)
	require.Contains(t, logs.String(), `"reason":"timeout","cpu_ms":1.5`)
	require.NotContains(t, logs.String(), "recycled")
	require.Equal(t, 2, strings.Count(logs.String(), "配额已满"))
	families, err := reg.Gather()
	require.NoError(t, err)
	require.Len(t, families, 12)
	for _, family := range families {
		switch family.GetName() {
		case "iot_script_exec_failures_total":
			require.Len(t, family.GetMetric(), 8)
		case "iot_script_exec_duration_seconds", "iot_script_queue_wait_seconds":
			hist := family.GetMetric()[0].GetHistogram()
			require.Equal(t, uint64(1), hist.GetSampleCount())
			var traceIDs []string
			for _, bucket := range hist.GetBucket() {
				for _, label := range bucket.GetExemplar().GetLabel() {
					if label.GetName() == "trace_id" {
						traceIDs = append(traceIDs, label.GetValue())
					}
				}
			}
			require.Equal(t, []string{span.SpanContext().TraceID().String()}, traceIDs)
		case "iot_script_worker_busy":
			require.Zero(t, family.GetMetric()[0].GetGauge().GetValue())
		case "iot_script_worker_slots":
			require.InDelta(t, 4, family.GetMetric()[0].GetGauge().GetValue(), 0)
		}
		for _, series := range family.GetMetric() {
			for _, label := range series.GetLabel() {
				require.NotContains(t, label.GetValue(), k.TenantID.String())
				require.NotContains(t, label.GetValue(), k.ProductID.String())
			}
		}
	}
}
