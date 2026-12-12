package server

import (
	"context"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

// tracerName 是 device 业务 span 的 instrumentation scope（取包路径）。
const tracerName = "github.com/linxin2429/Starling/services/device/server"

// deviceServicePrefix 是 device 自身 gRPC 服务完整方法名的前缀（proto 包 iot.device.v1）。
const deviceServicePrefix = "/iot.device."

// 业务 span 属性：iot.* 为平台业务上下文（OBS-41），状态码遵循 OpenTelemetry RPC 语义约定。
const (
	attrTenantID   = attribute.Key("iot.tenant_id")
	attrDeviceID   = attribute.Key("iot.device_id")
	attrReason     = attribute.Key("iot.reason")
	attrStatusCode = attribute.Key("rpc.grpc.status_code")
)

// tracing 为 device 的 RPC 用例建立业务 span（设计第 15 节）：span 名 device.<RPC>，带 iot.tenant_id、iot.device_id；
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

// unary 是挂在 grpcx 拦截器链最内层的 unary 拦截器（主体已注入、请求已校验）：只为 device 自身的服务建 span，
// 健康检查等基础服务不建。租户取自主体，内部接口（服务主体不带租户）取自请求的 tenant_id；设备 ID 取自资源名
// devices/{device}。handler 返回的是映射为 gRPC status 之前的 errorx 错误。
func (t *tracing) unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler,
) (any, error) {
	if !strings.HasPrefix(info.FullMethod, deviceServicePrefix) {
		return handler(ctx, req)
	}
	ctx, span := t.tracer.Start(ctx, "device."+rpcMethod(info.FullMethod))
	defer span.End()
	tenantID, deviceID := requestScope(req)
	if p, ok := principal.From(ctx); ok && p.TenantID != "" {
		tenantID = p.TenantID
	}
	if tenantID != "" {
		span.SetAttributes(attrTenantID.String(tenantID))
	}
	if deviceID != "" {
		span.SetAttributes(attrDeviceID.String(deviceID))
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

// requestScope 从请求中取租户与设备 ID：顶层的 tenant_id 字段（内部接口），以及资源名中的 devices/{device} 段。
func requestScope(req any) (tenantID, deviceID string) {
	m, ok := req.(proto.Message)
	if !ok {
		return "", ""
	}
	r := m.ProtoReflect()
	if fd := r.Descriptor().Fields().ByName("tenant_id"); isString(fd) {
		tenantID = r.Get(fd).String()
	}
	for _, name := range resourceNames(r) {
		if rest, ok := strings.CutPrefix(name, "devices/"); ok {
			deviceID, _, _ = strings.Cut(rest, "/")
			break
		}
	}
	return tenantID, deviceID
}

// resourceNames 返回请求的资源名：顶层的 name 字段，以及更新类请求中资源消息（如 UpdateDeviceRequest.device）的 name 字段。
func resourceNames(r protoreflect.Message) []string {
	fields := r.Descriptor().Fields()
	var out []string
	if fd := fields.ByName("name"); isString(fd) {
		out = append(out, r.Get(fd).String())
	}
	for i := range fields.Len() {
		fd := fields.Get(i)
		if fd.Kind() != protoreflect.MessageKind || fd.IsList() || fd.IsMap() || !r.Has(fd) {
			continue
		}
		sub := r.Get(fd).Message()
		if nf := sub.Descriptor().Fields().ByName("name"); isString(nf) {
			out = append(out, sub.Get(nf).String())
		}
	}
	return out
}

// isString 判断字段是单值 string 字段。
func isString(fd protoreflect.FieldDescriptor) bool {
	return fd != nil && fd.Kind() == protoreflect.StringKind && !fd.IsList() && !fd.IsMap()
}

// rpcMethod 返回 gRPC 完整方法名（/iot.device.v1.DeviceService/GetDevice）的方法段。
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
