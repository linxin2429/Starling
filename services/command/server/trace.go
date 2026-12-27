package server

import (
	"context"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"google.golang.org/grpc"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

// 只记录经鉴权和校验后的资源标识，不读取参数、应答或负载。
func traceRPC(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
	if !strings.HasPrefix(info.FullMethod, "/iot.command.v1.") {
		return h(ctx, req)
	}
	tracer := otel.Tracer("github.com/linxin2429/Starling/services/command/server")
	method := info.FullMethod[strings.LastIndexByte(info.FullMethod, '/')+1:]
	ctx, span := tracer.Start(ctx, "command."+method)
	defer span.End()
	if p, ok := principal.From(ctx); ok {
		span.SetAttributes(attribute.String("iot.tenant_id", p.TenantID))
	}
	if target, ok := req.(interface{ GetDevice() string }); ok {
		span.SetAttributes(attribute.String("iot.device_id", strings.TrimPrefix(target.GetDevice(), "devices/")))
	}
	resp, err := h(ctx, req)
	code := errorx.CodeOf(err)
	span.SetAttributes(attribute.Int("rpc.grpc.status_code", int(code)))
	if err != nil {
		reason := errorx.ReasonOf(err)
		span.SetAttributes(attribute.String("iot.reason", reason))
		if code == errorx.CodeInternal || code == errorx.CodeUnavailable {
			span.SetStatus(codes.Error, reason)
		}
	}
	return resp, err
}
