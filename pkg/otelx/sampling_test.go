package otelx

import (
	"context"
	"encoding/binary"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// 与 pkg/mq.processBatch 的 Start 参数一致。这里直接使用消息层实际写入的键名。
func batchOptions(count int, links ...trace.Link) []trace.SpanStartOption {
	return []trace.SpanStartOption{
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithLinks(links...),
		trace.WithAttributes(
			attribute.String("messaging.system", "nats"),
			attribute.String("messaging.operation.type", "process"),
			attribute.String("messaging.consumer.group.name", "processor-uplink"),
			attribute.Int("messaging.batch.message_count", count),
		),
	}
}

func testTracer(t *testing.T, ratio float64, limits sdktrace.SpanLimits) (trace.Tracer, *tracetest.SpanRecorder) {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(sampler(ratio)), sdktrace.WithRawSpanLimits(limits),
		sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { require.NoError(t, tp.Shutdown(context.WithoutCancel(t.Context()))) })
	return tp.Tracer("mq"), rec
}

// 使用真实的设备采样和 W3C 注入、提取生成批次输入。上游的 tracestate 只应保留在 link 上。
func deviceLink(t *testing.T, tracer trace.Tracer, debug bool) trace.Link {
	t.Helper()
	ctx, span := StartDeviceMessage(t.Context(), tracer, "mqtt.publish", debug)
	defer span.End()
	out := propagation.MapCarrier{}
	Propagator().Inject(ctx, out)
	out.Set("tracestate", "vendor=source")
	sc := trace.SpanContextFromContext(Propagator().Extract(t.Context(), out))
	require.True(t, sc.IsValid())
	require.True(t, sc.IsRemote())
	require.Equal(t, debug, sc.IsSampled())
	require.Equal(t, "vendor=source", sc.TraceState().String())
	return trace.Link{SpanContext: sc}
}

func TestBatchRootSampling(t *testing.T) {
	t.Parallel()
	input, _ := testTracer(t, 0, sdktrace.NewSpanLimits())
	normal := deviceLink(t, input, false)
	debug := deviceLink(t, input, true)
	invalid := trace.Link{SpanContext: trace.NewSpanContext(trace.SpanContextConfig{TraceFlags: trace.FlagsSampled})}
	for _, tc := range []struct {
		name   string
		ratio  float64
		links  []trace.Link
		sample bool
	}{
		{"全未采样覆盖本地全采样", 1, []trace.Link{normal, normal}, false},
		{"一条消息的批次", 1, []trace.Link{normal}, false},
		{"调试消息在末尾", 0, []trace.Link{normal, debug}, true},
		{"调试消息在开头仍保留后续链接", 0, []trace.Link{debug, normal}, true},
		{"无效采样位不能影响有效来源", 1, []trace.Link{invalid, normal}, false},
		{"仅有无效链接回退比例", 1, []trace.Link{invalid}, true},
		{"仅有无效链接不强制采样", 0, []trace.Link{invalid}, false},
		{"没有来源回退比例", 1, nil, true},
		{"没有来源且比例为零", 0, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			limits := sdktrace.NewSpanLimits()
			limits.LinkCountLimit = 2
			tracer, rec := testTracer(t, tc.ratio, limits)
			ctx, span := tracer.Start(t.Context(), "process processor-uplink", batchOptions(max(1, len(tc.links)), tc.links...)...)
			sc := span.SpanContext()
			require.True(t, sc.IsValid())
			assert.Equal(t, tc.sample, sc.IsSampled())
			assert.Equal(t, tc.sample, span.IsRecording())
			assert.Empty(t, sc.TraceState().String())
			_, child := tracer.Start(ctx, "processor.HandleBatch", trace.WithLinks(debug))
			assert.Equal(t, sc.TraceID(), child.SpanContext().TraceID())
			assert.Equal(t, tc.sample, child.SpanContext().IsSampled())
			child.End()
			span.End()

			if !tc.sample {
				require.Empty(t, rec.Ended())
				return
			}
			require.Len(t, rec.Ended(), 2)
			root := rec.Ended()[1]
			assert.False(t, root.Parent().IsValid())
			assert.Equal(t, trace.SpanKindConsumer, root.SpanKind())
			var kept []trace.SpanContext
			for _, link := range tc.links {
				if link.SpanContext.IsValid() {
					kept = append(kept, link.SpanContext)
				}
			}
			require.Len(t, root.Links(), len(kept))
			for i, l := range root.Links() {
				assert.True(t, l.SpanContext.Equal(kept[i]))
				assert.NotEqual(t, sc.TraceID(), l.SpanContext.TraceID())
			}
		})
	}
}

func TestBatchRealParentsTakePrecedence(t *testing.T) {
	t.Parallel()
	for _, remote := range []bool{false, true} {
		for _, sampled := range []bool{false, true} {
			flags := trace.TraceFlags(0).WithSampled(sampled)
			parent := trace.NewSpanContext(trace.SpanContextConfig{
				TraceID: trace.TraceID{1}, SpanID: trace.SpanID{1}, Remote: remote, TraceFlags: flags,
			})
			ctx := trace.ContextWithSpanContext(t.Context(), parent)
			other := parent.WithTraceID(trace.TraceID{2}).WithTraceFlags(flags.WithSampled(!sampled))
			link := trace.Link{SpanContext: other}
			tracer, _ := testTracer(t, 0, sdktrace.NewSpanLimits())
			_, span := tracer.Start(ctx, "process processor-uplink", batchOptions(1, link)...)
			assert.Equal(t, sampled, span.SpanContext().IsSampled())
			assert.Equal(t, parent.TraceID(), span.SpanContext().TraceID())
			span.End()
		}
	}
}

func TestOtherLinksUseRootRatio(t *testing.T) {
	t.Parallel()
	nats := attribute.String("messaging.system", "nats")
	process := attribute.String("messaging.operation.type", "process")
	size := attribute.Int("messaging.batch.message_count", 2)
	for _, tc := range []struct {
		name  string
		kind  trace.SpanKind
		attrs []attribute.KeyValue
	}{
		{"普通后台操作", trace.SpanKindInternal, []attribute.KeyValue{nats, process, size}},
		{"消息发布", trace.SpanKindProducer, []attribute.KeyValue{nats, process, size}},
		{"单条处理", trace.SpanKindConsumer, []attribute.KeyValue{nats, process}},
		{"其他操作", trace.SpanKindConsumer, []attribute.KeyValue{nats, process.Key.String("receive"), size}},
		{"其他消息系统", trace.SpanKindConsumer, []attribute.KeyValue{process, size}},
		{"非正批量", trace.SpanKindConsumer, []attribute.KeyValue{nats, process, size.Key.Int(0)}},
		{"不合法类型", trace.SpanKindConsumer, []attribute.KeyValue{nats, process, size.Key.Bool(true)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			for _, ratio := range []float64{0, 1} {
				linked := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}})
				p := sdktrace.SamplingParameters{
					ParentContext: t.Context(), Kind: tc.kind, Attributes: tc.attrs,
					Links: []trace.Link{{SpanContext: linked.WithTraceFlags(trace.TraceFlags(0).WithSampled(ratio == 0))}},
				}
				want := sdktrace.TraceIDRatioBased(ratio).ShouldSample(p)
				require.Equal(t, want, sampler(ratio).ShouldSample(p))
			}
		})
	}
}

func TestBatchLinkLimits(t *testing.T) {
	const env = "OTEL_SPAN_LINK_COUNT_LIMIT"
	t.Setenv("OTEL_SPAN_EVENT_COUNT_LIMIT", "7")
	links := make([]trace.Link, 1000)
	for i := range links {
		id := trace.SpanID{}
		binary.BigEndian.PutUint64(id[:], uint64(i+1))
		links[i].SpanContext = trace.NewSpanContext(trace.SpanContextConfig{
			TraceID: trace.TraceID{1}, SpanID: id, Remote: true,
			TraceFlags: trace.TraceFlags(0).WithSampled(i == 0),
		})
	}
	for _, tc := range []struct {
		name, value string
		limit       int
	}{
		{"缺省", "", 1000},
		{"空值", "", 1000},
		{"非法", "abc", 1000},
		{"溢出", "99999999999999999999999999999", 1000},
		{"显式零", "0", 0},
		{"显式等于 SDK 默认值", "128", 128},
		{"较小上限", "64", 64},
		{"较大上限", "2000", 2000},
		{"SDK 无上限", "-1", -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(env, tc.value)
			if tc.name == "缺省" {
				require.NoError(t, os.Unsetenv(env))
			}
			limits := spanLimits()
			require.Equal(t, tc.limit, limits.LinkCountLimit)
			require.Equal(t, 7, limits.EventCountLimit)
			tracer, rec := testTracer(t, 0, limits)
			_, span := tracer.Start(t.Context(), "process data-writer-tdengine", batchOptions(len(links), links...)...)
			span.End()
			// SDK 先按完整链接决定采样，再截断已记录的链接。即使第一条被截断也应采样。
			require.True(t, span.SpanContext().IsSampled())
			require.Len(t, rec.Ended(), 1)
			kept := len(links)
			if tc.limit >= 0 {
				kept = min(kept, tc.limit)
			}
			r := rec.Ended()[0]
			require.Len(t, r.Links(), kept)
			// 零上限时 SDK 的导出快照完全省略 links 及其截断数。
			if kept > 0 {
				require.Equal(t, len(links)-kept, r.DroppedLinks())
			}
			for i, l := range r.Links() {
				require.True(t, l.SpanContext.Equal(links[len(links)-kept+i].SpanContext))
			}
		})
	}
}
