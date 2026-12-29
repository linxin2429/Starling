// Package otelx 初始化 OpenTelemetry 追踪（详见 ADR-0011 与 docs/standards/observability.md）。
//
// 追踪数据经 OTLP gRPC 发送到 OpenTelemetry Collector，由 Collector 做尾部采样后写入 Tempo。
// 进程内用 ParentBased 继承上游采样决策。根 span 默认按比例采样，调试设备消息强制采样，NATS 消费批次按有效输入采样。
// 传播格式为 W3C TraceContext + Baggage，适用于 gRPC、HTTP 与 NATS 消息头。
//
// OpenTelemetry 的全局 TracerProvider / Propagator 是社区约定的进程级单例，
// 由 Setup 在启动时设置一次，属于规范允许的全局状态。
package otelx

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// Config 是追踪配置。
type Config struct {
	// Enabled 为 false 时不导出追踪，但仍设置传播器以透传上游上下文。
	Enabled bool `koanf:"enabled"`
	// Endpoint 为 OTLP gRPC 端点，例如 otel-collector:4317。
	Endpoint string `koanf:"endpoint"`
	// Insecure 为 true 时不使用 TLS（仅限集群内部或开发环境）。
	Insecure bool `koanf:"insecure"`
	// SampleRatio 为根 span 采样比例，取值 [0, 1]。
	SampleRatio float64 `koanf:"sample_ratio"`
	// ExportTimeout 为单次导出超时。
	ExportTimeout time.Duration `koanf:"export_timeout"`
}

// Validate 校验配置。
func (c Config) Validate() error {
	if c.SampleRatio < 0 || c.SampleRatio > 1 {
		return fmt.Errorf("otelx: sample_ratio 必须在 [0,1] 内，实际为 %v", c.SampleRatio)
	}
	if c.Enabled && c.Endpoint == "" {
		return errors.New("otelx: 启用追踪时必须配置 endpoint")
	}
	return nil
}

// Resource 描述被观测的服务实例。
type Resource struct {
	Service  string
	Version  string
	Env      string
	Instance string
}

// ShutdownFunc 刷新并关闭追踪导出。
type ShutdownFunc func(ctx context.Context) error

// Setup 根据配置初始化全局 TracerProvider 与传播器，返回关闭函数。
func Setup(ctx context.Context, cfg Config, res Resource) (ShutdownFunc, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	otel.SetTextMapPropagator(Propagator())
	if !cfg.Enabled {
		otel.SetTracerProvider(noop.NewTracerProvider())
		return func(context.Context) error { return nil }, nil
	}
	opts := []otlptracegrpc.Option{otlptracegrpc.WithEndpoint(cfg.Endpoint)}
	if cfg.Insecure {
		opts = append(opts, otlptracegrpc.WithInsecure())
	}
	if cfg.ExportTimeout > 0 {
		opts = append(opts, otlptracegrpc.WithTimeout(cfg.ExportTimeout))
	}
	exp, err := otlptracegrpc.New(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("otelx: 创建 OTLP 导出器: %w", err)
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp),
		sdktrace.WithResource(newResource(res)),
		sdktrace.WithSampler(sampler(cfg.SampleRatio)),
		sdktrace.WithRawSpanLimits(spanLimits()),
	)
	otel.SetTracerProvider(tp)
	return tp.Shutdown, nil
}

// Propagator 返回平台统一的上下文传播器（W3C TraceContext + Baggage）。
func Propagator() propagation.TextMapPropagator {
	return propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})
}

// Tracer 返回指定名称（通常为包路径）的 Tracer。
func Tracer(name string) trace.Tracer {
	return otel.Tracer(name)
}

// newResource 在 SDK 默认资源上追加平台属性，同名时以平台属性为准。沿用默认资源的 schema URL，
// 避免 SDK 升级 semconv 后两者版本不同而无法合并。
func newResource(r Resource) *resource.Resource {
	base := resource.Default()
	return resource.NewWithAttributes(base.SchemaURL(), append(base.Attributes(),
		semconv.ServiceName(r.Service),
		semconv.ServiceVersion(r.Version),
		semconv.DeploymentEnvironmentNameKey.String(r.Env),
		semconv.ServiceInstanceID(r.Instance),
	)...)
}
