package obsdemo

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	testingv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/testing/v1"
	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/metrics"
	"github.com/dengxinlin/iot-platform/pkg/principal"
)

// 错误原因。
const (
	// ReasonRequestedFailure 是 Fail 未指定 reason 时返回的错误原因。
	ReasonRequestedFailure = "OBSDEMO_REQUESTED_FAILURE"
)

// 业务指标的 method 标签取值（低基数，OBS-10）。
const (
	methodEcho         = "Echo"
	methodPublicEcho   = "PublicEcho"
	methodInternalEcho = "InternalEcho"
	methodUndeclared   = "UndeclaredEcho"
	methodFail         = "Fail"
)

// echoMetrics 是示例服务的业务指标，均通过 metrics.AddCtx / ObserveCtx 记录以附带 trace_id exemplar（OBS-20）。
type echoMetrics struct {
	requests *prometheus.CounterVec
	duration *prometheus.HistogramVec
}

func newEchoMetrics(reg prometheus.Registerer) (*echoMetrics, error) {
	m := &echoMetrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: Name, Name: "echo_requests_total",
			Help: "示例服务处理的回显请求数（method 为 RPC 方法名，result 为 ok / error）。",
		}, []string{"method", "result"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: metrics.Namespace, Subsystem: Name, Name: "echo_duration_seconds",
			Help: "示例服务业务处理耗时（秒），桶为 metrics.DurationBuckets。", Buckets: metrics.DurationBuckets,
		}, []string{"method"}),
	}
	for _, c := range []prometheus.Collector{m.requests, m.duration} {
		if err := reg.Register(c); err != nil {
			return nil, fmt.Errorf("obsdemo: 注册指标: %w", err)
		}
	}
	return m, nil
}

// echoServer 实现 iot.testing.v1.EchoService。
type echoServer struct {
	testingv1.UnimplementedEchoServiceServer

	logger  *slog.Logger
	tracer  trace.Tracer
	clock   clock.Clock
	metrics *echoMetrics
}

// observe 为一次业务处理创建子 span，并在结束时记录业务指标与业务日志（均关联当前 trace）。
// fn panic 时不 recover（保留原始栈，交由 grpcx Recover 映射为 INTERNAL），只在延迟函数中补记
// span 错误状态、result="error" 指标与业务日志，随后 panic 继续向上传播。
func (s *echoServer) observe(ctx context.Context, method string, fn func(ctx context.Context) error) (err error) {
	ctx, span := s.tracer.Start(ctx, "obsdemo."+method, trace.WithAttributes(attribute.String("rpc.method", method)))
	defer span.End()
	if p, ok := principal.From(ctx); ok && p.TenantID != "" {
		span.SetAttributes(attribute.String("iot.tenant_id", p.TenantID))
	}
	start := s.clock.Now()
	returned := false
	defer func() {
		result := "ok"
		switch {
		case !returned:
			result = "error"
			span.SetStatus(codes.Error, "panic")
			span.SetAttributes(attribute.Bool("panic", true))
		case err != nil:
			result = "error"
			span.RecordError(err)
			span.SetStatus(codes.Error, errorx.ReasonOf(err))
			span.SetAttributes(attribute.String("code", errorx.CodeOf(err).String()),
				attribute.String("reason", errorx.ReasonOf(err)))
		}
		metrics.AddCtx(ctx, s.metrics.requests.WithLabelValues(method, result), 1)
		metrics.ObserveCtx(ctx, s.metrics.duration.WithLabelValues(method), s.clock.Since(start).Seconds())
		// 业务日志在 span 内记录，pkg/log 自动注入 trace_id / span_id，供 Loki 按 trace_id 关联
		s.logger.InfoContext(ctx, "示例服务处理回显请求", "method", method, "result", result, "panic", !returned)
	}()
	err = fn(ctx)
	returned = true
	return err
}

// Echo 回显消息（需要 testing:echo:read 权限），并返回调用主体。
func (s *echoServer) Echo(ctx context.Context, req *testingv1.EchoRequest) (*testingv1.EchoResponse, error) {
	resp := &testingv1.EchoResponse{Message: req.GetMessage()}
	err := s.observe(ctx, methodEcho, func(ctx context.Context) error {
		if p, ok := principal.From(ctx); ok {
			resp.PrincipalId, resp.TenantId = p.ID, p.TenantID
		}
		return nil
	})
	return resp, err
}

// PublicEcho 匿名回显消息；携带有效令牌时返回调用主体 ID。
func (s *echoServer) PublicEcho(ctx context.Context, req *testingv1.PublicEchoRequest,
) (*testingv1.PublicEchoResponse, error) {
	resp := &testingv1.PublicEchoResponse{Message: req.GetMessage()}
	err := s.observe(ctx, methodPublicEcho, func(ctx context.Context) error {
		if p, ok := principal.From(ctx); ok {
			resp.PrincipalId = p.ID
		}
		return nil
	})
	return resp, err
}

// InternalEcho 回显消息，仅供内部服务主体调用（由 grpcx 按方法注解拦截）。
func (s *echoServer) InternalEcho(ctx context.Context, req *testingv1.InternalEchoRequest,
) (*testingv1.InternalEchoResponse, error) {
	resp := &testingv1.InternalEchoResponse{Message: req.GetMessage()}
	return resp, s.observe(ctx, methodInternalEcho, func(context.Context) error { return nil })
}

// UndeclaredEcho 回显消息。方法未声明访问规则，grpcx 会在到达这里之前拒绝（安全默认）。
func (s *echoServer) UndeclaredEcho(ctx context.Context, req *testingv1.UndeclaredEchoRequest,
) (*testingv1.UndeclaredEchoResponse, error) {
	resp := &testingv1.UndeclaredEchoResponse{Message: req.GetMessage()}
	return resp, s.observe(ctx, methodUndeclared, func(context.Context) error { return nil })
}

// Fail 按请求返回指定的错误或触发 panic，用于演示错误追踪（尾部采样全量保留错误）与错误映射。
func (s *echoServer) Fail(ctx context.Context, req *testingv1.FailRequest) (*testingv1.FailResponse, error) {
	err := s.observe(ctx, methodFail, func(context.Context) error {
		if req.GetPanic() {
			panic("obsdemo: 按请求触发 panic")
		}
		return requestedError(req.GetCode(), req.GetReason())
	})
	return nil, err
}

// requestedError 构造 Fail 请求指定的错误；code 必须是非 OK 的 google.rpc.Code，reason 为空时使用默认值。
func requestedError(code int32, reason string) error {
	c := errorx.Code(code)
	if code <= int32(errorx.CodeOK) || code > int32(errorx.CodeUnauthenticated) {
		return errorx.InvalidArgument(errorx.ReasonInvalidArgument, "code 必须是 1–16 之间的 google.rpc.Code").
			WithMetadata("field.code", "取值超出范围")
	}
	if reason == "" {
		reason = ReasonRequestedFailure
	}
	if !reasonPattern.MatchString(reason) {
		return errorx.InvalidArgument(errorx.ReasonInvalidArgument, "reason 必须是 UPPER_SNAKE_CASE").
			WithMetadata("field.reason", "格式非法")
	}
	return errorx.New(c, reason, "按请求返回的错误")
}
