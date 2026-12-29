package otelx_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/otelx"
)

func TestValidate(t *testing.T) {
	t.Parallel()
	assert.NoError(t, otelx.Config{SampleRatio: 0.5}.Validate())
	assert.Error(t, otelx.Config{SampleRatio: 1.5}.Validate())
	assert.Error(t, otelx.Config{SampleRatio: -0.1}.Validate())
	assert.Error(t, otelx.Config{Enabled: true}.Validate(), "启用时必须配置 endpoint")
}

// 以下用例修改 OTel 全局状态，不可并行。

func TestSetupDisabled(t *testing.T) {
	stop, err := otelx.Setup(context.Background(), otelx.Config{}, otelx.Resource{Service: "svc"})
	require.NoError(t, err)
	require.NoError(t, stop(context.Background()))

	// 禁用导出时仍应透传上游上下文
	carrier := propagation.MapCarrier{"traceparent": "00-0102030405060708090a0b0c0d0e0f10-0102030405060708-01"}
	ctx := otel.GetTextMapPropagator().Extract(context.Background(), carrier)
	out := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, out)
	assert.Equal(t, carrier["traceparent"], out["traceparent"])

	_, span := otelx.Tracer("test").Start(ctx, "noop")
	span.End()
}

func TestSetupEnabled(t *testing.T) {
	t.Setenv("OTEL_SPAN_LINK_COUNT_LIMIT", "0")
	// 目标端口 0 不会连接到本机正在运行的 Collector。
	cfg := otelx.Config{Enabled: true, Endpoint: "127.0.0.1:0", Insecure: true, SampleRatio: 1, ExportTimeout: time.Second}
	stop, err := otelx.Setup(context.Background(), cfg, otelx.Resource{Service: "svc", Version: "v1", Env: "test", Instance: "i1"})
	require.NoError(t, err)

	linked := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{1}})
	_, span := otelx.Tracer("test").Start(t.Context(), "op", trace.WithLinks(trace.Link{SpanContext: linked}))
	assert.True(t, span.SpanContext().IsSampled())
	recorded, ok := span.(sdktrace.ReadOnlySpan)
	require.True(t, ok)
	assert.Empty(t, recorded.Links(), "Setup 应保留显式零上限")
	attrs := map[string]string{}
	for _, kv := range recorded.Resource().Attributes() {
		attrs[string(kv.Key)] = kv.Value.String()
	}
	assert.Equal(t, "svc", attrs["service.name"], "平台属性优先于 SDK 默认值")
	assert.Equal(t, "test", attrs["deployment.environment.name"])
	// SDK 与仓库使用的 semconv 版本可以不同，默认资源（含 OTEL_RESOURCE_ATTRIBUTES 注入的属性）仍须合并。
	assert.Equal(t, "opentelemetry", attrs["telemetry.sdk.name"])
	span.End()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = stop(ctx) // 本地无 Collector，导出失败不影响关闭流程

	_, err = otelx.Setup(context.Background(), otelx.Config{SampleRatio: 2}, otelx.Resource{})
	require.Error(t, err)
}
