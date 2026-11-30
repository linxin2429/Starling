package server

import (
	"context"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

// tracerName 是 iam 业务 span 的 instrumentation scope（取包路径）。
const tracerName = "github.com/linxin2429/Starling/services/iam/server"

// iamServicePrefix 是 iam 自身 gRPC 服务完整方法名的前缀（proto 包 iot.iam.v1 等）。
const iamServicePrefix = "/iot.iam."

// 业务 span 属性：iot.* 为平台业务上下文（OBS-41），状态码遵循 OpenTelemetry RPC 语义约定。
const (
	attrTenantID   = attribute.Key("iot.tenant_id")
	attrReason     = attribute.Key("iot.reason")
	attrStatusCode = attribute.Key("rpc.grpc.status_code")
)

// tracing 为 iam 的 RPC 用例与 leader 后台任务建立业务 span（设计第 15 节）：span 名 iam.<用例>，带 iot.tenant_id；
// 预期内的失败只记录状态码与 reason，不标 Error（OBS-42）。
type tracing struct {
	tracer trace.Tracer
}

// newTracing 创建业务追踪；tp 为 nil 时使用 otelx.Setup 设置的全局提供者。
func newTracing(tp trace.TracerProvider) *tracing {
	if tp == nil {
		tp = otel.GetTracerProvider()
	}
	return &tracing{tracer: tp.Tracer(tracerName)}
}

// unary 是挂在 grpcx 拦截器链最内层的 unary 拦截器（主体已注入、请求已校验）：只为 iam 自身的服务（iot.iam.*）建 span，
// 健康检查等基础服务不建；span 名取 RPC 方法名（iam.Login），租户取自主体；匿名方法（Login 等）由用例在确定租户后补充。
// handler 返回的是映射为 gRPC status 之前的 errorx 错误。
func (t *tracing) unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler,
) (any, error) {
	if !strings.HasPrefix(info.FullMethod, iamServicePrefix) {
		return handler(ctx, req)
	}
	ctx, span := t.tracer.Start(ctx, "iam."+rpcMethod(info.FullMethod))
	defer span.End()
	if p, ok := principal.From(ctx); ok && p.TenantID != "" {
		span.SetAttributes(attrTenantID.String(p.TenantID))
	}
	resp, err := handler(ctx, req)
	code := errorx.CodeOf(err)
	span.SetAttributes(attrStatusCode.Int(int(code)))
	if err != nil {
		reason := errorx.ReasonOf(err)
		span.SetAttributes(attrReason.String(reason))
		if !expectedFailure(code) {
			span.RecordError(err)
			span.SetStatus(codes.Error, reason)
		}
	}
	return resp, err
}

// startJob 为 leader 后台任务的一轮执行建立 span iam.<name>，返回的 end 记录结果并结束 span：失败标 Error；
// ctx 取消（停机或失去 leadership）导致的中断只记录 reason。
func (t *tracing) startJob(ctx context.Context, name string) (context.Context, func(err error)) {
	ctx, span := t.tracer.Start(ctx, "iam."+name)
	return ctx, func(err error) {
		defer span.End()
		if err == nil {
			return
		}
		reason := errorx.ReasonOf(err)
		span.SetAttributes(attrReason.String(reason))
		if ctx.Err() == nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, reason)
		}
	}
}

// rpcMethod 返回 gRPC 完整方法名（/iot.iam.v1.AuthService/Login）的方法段。
func rpcMethod(fullMethod string) string {
	return fullMethod[strings.LastIndexByte(fullMethod, '/')+1:]
}

// expectedFailure 判断错误类别是否为预期内的失败：由调用方的输入、状态、身份、权限或配额导致，以及调用方取消。
func expectedFailure(c errorx.Code) bool {
	switch c {
	case errorx.CodeInvalidArgument, errorx.CodeNotFound, errorx.CodeAlreadyExists, errorx.CodeFailedPrecondition,
		errorx.CodeUnauthenticated, errorx.CodePermissionDenied, errorx.CodeAborted, errorx.CodeOutOfRange,
		errorx.CodeResourceExhausted, errorx.CodeCanceled:
		return true
	default:
		return false
	}
}
