package server

import (
	"context"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"

	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/pki/internal/data"
)

// tracerName 是 pki 业务 span 的 instrumentation scope（取包路径）。
const tracerName = "github.com/linxin2429/Starling/services/pki/server"

// pkiServicePrefix 是 pki 自身 gRPC 服务完整方法名的前缀（proto 包 iot.pki.v1）。
const pkiServicePrefix = "/iot.pki."

// tracing 仅记录受控的租户、方法和结果标签，不记录 CSR、密钥、证书、原始错误或请求内容。
type tracing struct {
	tracer  trace.Tracer
	metrics *data.Metrics
}

func newTracing(tp trace.TracerProvider, m *data.Metrics) *tracing {
	if tp == nil {
		tp = otel.GetTracerProvider()
	}
	for _, svc := range []*grpc.ServiceDesc{
		&pkiv1.DeviceCertificateService_ServiceDesc,
		&pkiv1.InternalService_ServiceDesc,
	} {
		for _, method := range svc.Methods {
			for _, result := range []string{"ok", "rejected", "error"} {
				m.Operation(method.MethodName, result, 0)
			}
		}
	}
	return &tracing{tracer: tp.Tracer(tracerName), metrics: m}
}

func (t *tracing) unary(ctx context.Context, req any, info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (any, error) {
	if !strings.HasPrefix(info.FullMethod, pkiServicePrefix) {
		return handler(ctx, req)
	}
	method := rpcMethod(info.FullMethod)
	ctx, span := t.tracer.Start(ctx, "pki."+method)
	defer span.End()
	if p, ok := principal.From(ctx); ok && p.TenantID != "" {
		span.SetAttributes(attribute.String("iot.tenant_id", p.TenantID))
	} else if r, ok := req.(*pkiv1.ResolveCertificateBindingRequest); ok {
		span.SetAttributes(attribute.String("iot.tenant_id", r.GetTenantId()))
	}
	resp, err := handler(ctx, req)
	code := errorx.CodeOf(err)
	span.SetAttributes(attribute.Int("rpc.grpc.status_code", int(code)))
	result := "ok"
	if err != nil {
		result = "rejected"
		reason := errorx.ReasonOf(err)
		span.SetAttributes(attribute.String("iot.reason", reason))
		if !expectedFailure(code) {
			result = "error"
			span.SetStatus(codes.Error, reason)
		}
	}
	t.metrics.Operation(method, result, 1)
	return resp, err
}

// rpcMethod 返回 gRPC 完整方法名（/iot.pki.v1.DeviceCertificateService/GetDeviceCertificate）的方法段。
func rpcMethod(fullMethod string) string {
	return fullMethod[strings.LastIndexByte(fullMethod, '/')+1:]
}

// expectedFailure 判断错误类别是否为预期内的失败：由调用方的输入、状态、身份、权限、配额或限流导致，以及调用方取消。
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
