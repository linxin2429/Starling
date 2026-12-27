package otelx

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

func TestDeviceMessageSampling(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		ratio         float64
		parentSampled bool
		debug         bool
		sampled       bool
	}{
		{name: "伪造采样头不能提高比例", parentSampled: true},
		{name: "外部拒绝采样不能覆盖普通根比例", ratio: 1, sampled: true},
		{name: "服务端调试即使比例为零也采样", debug: true, sampled: true},
		{name: "普通未采样消息"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rec := tracetest.NewSpanRecorder()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(sampler(tc.ratio)), sdktrace.WithSpanProcessor(rec))
			defer func() { require.NoError(t, tp.Shutdown(t.Context())) }()
			tracer := tp.Tracer("test")
			flags := "00"
			if tc.parentSampled {
				flags = "01"
			}
			in := propagation.MapCarrier{
				"traceparent": "00-0102030405060708090a0b0c0d0e0f10-0102030405060708-" + flags,
				"tracestate":  "debug=1",
				"baggage":     "iot.debug_enabled=true,debug=true",
			}
			parent := Propagator().Extract(t.Context(), in)
			sc := trace.SpanContextFromContext(parent)
			require.True(t, sc.IsValid())
			require.True(t, sc.IsRemote())
			require.Equal(t, 2, baggage.FromContext(parent).Len())
			// 普通 RPC 仍遵从远端父级。伪造的同名 span 属性不能触发调试。
			_, rpc := tracer.Start(parent, "rpc", trace.WithAttributes(attribute.Bool("iot.debug_enabled", true)))
			assert.Equal(t, tc.parentSampled, rpc.SpanContext().IsSampled())
			assert.Equal(t, sc.TraceID(), rpc.SpanContext().TraceID())
			rpc.End()
			ctx, span := StartDeviceMessage(parent, tracer, "mqtt.publish", tc.debug,
				trace.WithAttributes(attribute.Bool("iot.debug_enabled", true)), trace.WithSpanKind(trace.SpanKindServer))
			root := span.SpanContext()
			assert.True(t, root.IsValid())
			assert.NotEqual(t, sc.TraceID(), root.TraceID())
			assert.Equal(t, tc.sampled, root.IsSampled())
			assert.False(t, root.IsRemote())
			assert.Empty(t, root.TraceState().String())
			assert.Zero(t, baggage.FromContext(ctx).Len())
			assert.True(t, root.Equal(trace.SpanContextFromContext(ctx)))
			assert.Equal(t, tc.sampled, span.IsRecording())
			out := propagation.MapCarrier{}
			Propagator().Inject(ctx, out)
			require.Contains(t, out, "traceparent")
			assert.NotContains(t, out, "tracestate")
			assert.NotContains(t, out, "baggage")
			assert.NotEqual(t, in["traceparent"], out["traceparent"])
			// 本地子 span、异步下游均只继承新的父级。
			for _, childCtx := range []context.Context{ctx, Propagator().Extract(t.Context(), out)} {
				_, child := tracer.Start(childCtx, "child")
				assert.Equal(t, root.TraceID(), child.SpanContext().TraceID())
				assert.Equal(t, tc.sampled, child.SpanContext().IsSampled())
				child.End()
			}
			_, next := tracer.Start(ctx, "next", trace.WithNewRoot())
			assert.Equal(t, tc.ratio == 1, next.SpanContext().IsSampled())
			next.End()
			span.End()
			for _, recorded := range rec.Ended() {
				if recorded.Name() == "mqtt.publish" {
					assert.False(t, recorded.Parent().IsValid())
					assert.Equal(t, trace.SpanKindServer, recorded.SpanKind())
				}
			}
		})
	}
}

func TestDeviceSamplingRatio(t *testing.T) {
	t.Parallel()
	s := sampler(0.01)
	assert.Contains(t, s.Description(), "DeviceDebugOr")
	ratio := sdktrace.TraceIDRatioBased(0.01)
	for _, id := range []trace.TraceID{{15: 1}, {8: 0xff, 15: 0xff}} {
		p := sdktrace.SamplingParameters{ParentContext: t.Context(), TraceID: id}
		assert.Equal(t, ratio.ShouldSample(p), s.ShouldSample(p))
	}
}

func TestDeviceMessageTracingDisabled(t *testing.T) {
	t.Parallel()
	parent := Propagator().Extract(t.Context(), propagation.MapCarrier{
		"traceparent": "00-0102030405060708090a0b0c0d0e0f10-0102030405060708-01",
		"baggage":     "debug=true",
	})
	for _, debug := range []bool{true, false} {
		ctx, span := StartDeviceMessage(parent, noop.NewTracerProvider().Tracer("test"), "mqtt.publish", debug)
		out := propagation.MapCarrier{}
		Propagator().Inject(ctx, out)
		assert.Empty(t, out)
		assert.False(t, span.IsRecording())
		span.End()
	}
}
