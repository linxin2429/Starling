package server

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
)

func start(ctx context.Context, name string) (context.Context, trace.Span) {
	return otel.Tracer("github.com/linxin2429/Starling/services/notify/server").Start(ctx, name)
}

// 只记录固定错误类型，避免把含地址、端点或第三方原文的错误链传入追踪后端。
func failure(span trace.Span, err error) {
	reason := errorx.ReasonOf(err)
	span.SetAttributes(attribute.String("iot.reason", reason))
	code := errorx.CodeOf(err)
	if code == errorx.CodeInternal || code == errorx.CodeUnavailable || code == errorx.CodeDataLoss {
		span.SetStatus(codes.Error, reason)
	}
}

func dispatchTrace(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	var name string
	switch info.FullMethod {
	case v1.InternalService_ArmDispatch_FullMethodName:
		name = "notify.Arm"
	case v1.InternalService_ReportDispatch_FullMethodName:
		name = "notify.Report"
	case v1.InternalService_GetDispatchMaterial_FullMethodName:
		name = "notify.Authorize"
	default:
		return handler(ctx, req)
	}
	ctx, span := start(ctx, name)
	defer span.End()
	resp, err := handler(ctx, req)
	if err != nil {
		failure(span, err)
	}
	return resp, err
}

// 每次重排独立计时。只链接接管时的上游跨度，绝不复制原请求的认证材料或 baggage。
func resolveSpan(ctx context.Context, parent string) (context.Context, trace.Span) {
	prior := propagation.TraceContext{}.Extract(context.Background(), propagation.MapCarrier{"traceparent": parent})
	sc := trace.SpanContextFromContext(prior)
	if !sc.IsValid() {
		return start(ctx, "notify.Resolve")
	}
	return otel.Tracer("github.com/linxin2429/Starling/services/notify/server").Start(ctx, "notify.Resolve",
		trace.WithLinks(trace.Link{SpanContext: sc}))
}
