package otelx_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"

	"github.com/dengxinlin/iot-platform/pkg/otelx"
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
	cfg := otelx.Config{Enabled: true, Endpoint: "127.0.0.1:4317", Insecure: true, SampleRatio: 1, ExportTimeout: time.Second}
	stop, err := otelx.Setup(context.Background(), cfg, otelx.Resource{Service: "svc", Version: "v1", Env: "test", Instance: "i1"})
	require.NoError(t, err)

	_, span := otelx.Tracer("test").Start(context.Background(), "op")
	assert.True(t, span.SpanContext().IsSampled())
	span.End()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = stop(ctx) // 本地无 Collector，导出失败不影响关闭流程

	_, err = otelx.Setup(context.Background(), otelx.Config{SampleRatio: 2}, otelx.Resource{})
	require.Error(t, err)
}
