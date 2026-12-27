package otelx

import (
	"os"
	"strconv"

	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
)

// data-writer 的最大交付批次是 1000 条。保留 SDK 对其他上限的配置，只调整 link 默认值。
// SDK 对未设置、空串和非法整数均回退为 128，不能只比较结果，否则会覆盖显式的 128。
func spanLimits() sdktrace.SpanLimits {
	limits := sdktrace.NewSpanLimits()
	if _, err := strconv.Atoi(os.Getenv("OTEL_SPAN_LINK_COUNT_LIMIT")); err != nil {
		limits.LinkCountLimit = 1000
	}
	return limits
}

type rootSampler struct {
	ratio sdktrace.Sampler
}

func sampler(ratio float64) sdktrace.Sampler {
	return sdktrace.ParentBased(rootSampler{ratio: sdktrace.TraceIDRatioBased(ratio)})
}

// ShouldSample 仅处理没有有效父级的根。设备调试只信任本进程标记。
// 消费批次使用链接的采样位，不从任一输入复制 trace ID 或 tracestate（OBS-43）。
func (s rootSampler) ShouldSample(p sdktrace.SamplingParameters) sdktrace.SamplingResult {
	if p.ParentContext != nil && p.ParentContext.Value(debugSampleKey{}) == true {
		return sdktrace.SamplingResult{Decision: sdktrace.RecordAndSample}
	}
	if isNATSBatch(p) {
		valid := false
		for _, link := range p.Links {
			if !link.SpanContext.IsValid() {
				continue
			}
			if link.SpanContext.IsSampled() {
				return sdktrace.SamplingResult{Decision: sdktrace.RecordAndSample}
			}
			valid = true
		}
		if valid {
			return sdktrace.SamplingResult{Decision: sdktrace.Drop}
		}
	}
	return s.ratio.ShouldSample(p)
}

// isNATSBatch 只识别 pkg/mq.processBatch 在 Start 时设置的消费属性。
// 普通带链接的操作、单条处理和没有上游来源的批次继续使用根采样比例。
func isNATSBatch(p sdktrace.SamplingParameters) bool {
	if p.Kind != trace.SpanKindConsumer || len(p.Links) == 0 {
		return false
	}
	var nats, process, batch bool
	for _, attr := range p.Attributes {
		switch attr.Key {
		case semconv.MessagingSystemKey:
			nats = attr.Value.Type() == attribute.STRING && attr.Value.AsString() == "nats"
		case semconv.MessagingOperationTypeKey:
			process = attr.Value.Type() == attribute.STRING && attr.Value.AsString() == "process"
		case semconv.MessagingBatchMessageCountKey:
			batch = attr.Value.Type() == attribute.INT64 && attr.Value.AsInt64() > 0
		}
	}
	return nats && process && batch
}

// Description 返回根采样器的决策顺序。
func (s rootSampler) Description() string {
	return "DeviceDebugOr(NATSBatchOr(" + s.ratio.Description() + "))"
}
