package otelx

import (
	"context"

	"go.opentelemetry.io/otel/baggage"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// debugSampleKey 只在本进程启动设备根 span 时设置，传播器不会读写此标记。
type debugSampleKey struct{}

// StartDeviceMessage 为上行设备消息建立独立追踪。debugEnabled 只能取自服务端已核验的产品配置，
// 不能取自报文、用户属性或设备传入的请求头。普通消息沿用接入服务的采样比例。
// 返回的上下文用于注入消息头，调用方负责结束 span。
func StartDeviceMessage(
	ctx context.Context, tracer trace.Tracer, name string, debugEnabled bool, opts ...trace.SpanStartOption,
) (context.Context, trace.Span) {
	// 即使禁用导出也不能透传外部父级。noop.Tracer 会保留父级，单用 WithNewRoot 不足以隔离。
	ctx = baggage.ContextWithoutBaggage(ctx)
	ctx = trace.ContextWithSpanContext(ctx, trace.SpanContext{})
	if !debugEnabled {
		return tracer.Start(ctx, name, opts...)
	}

	ctx, span := tracer.Start(context.WithValue(ctx, debugSampleKey{}, true), name, opts...)
	// 子 span 正常继承父级。之后在同一上下文开启其他根追踪时重新按比例决策。
	return context.WithValue(ctx, debugSampleKey{}, false), span
}

type rootSampler struct {
	ratio sdktrace.Sampler
}

func sampler(ratio float64) sdktrace.Sampler {
	return sdktrace.ParentBased(rootSampler{ratio: sdktrace.TraceIDRatioBased(ratio)})
}

// ShouldSample 只对可信代码标记的根请求强制头部采样，不读取 span 属性或传播字段。
func (s rootSampler) ShouldSample(p sdktrace.SamplingParameters) sdktrace.SamplingResult {
	if p.ParentContext != nil && p.ParentContext.Value(debugSampleKey{}) == true {
		return sdktrace.SamplingResult{Decision: sdktrace.RecordAndSample}
	}
	return s.ratio.ShouldSample(p)
}

// Description 返回采样器名称和普通请求的采样策略。
func (s rootSampler) Description() string {
	return "DeviceDebugOr(" + s.ratio.Description() + ")"
}
