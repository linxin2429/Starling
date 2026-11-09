package grpcx

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"

	"buf.build/go/protovalidate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/common/v1"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/log"
	"github.com/dengxinlin/iot-platform/pkg/principal"
)

// unaryAccessLog 记录每次调用：成功为 Debug，客户端错误为 Info，服务端错误为 Error。
// 请求 ID 写入 context 日志字段，供下游日志关联。
func (s *Server) unaryAccessLog(ctx context.Context, req any, info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (any, error) {
	if rid := RequestID(ctx); rid != "" {
		ctx = log.WithFields(ctx, slog.String(log.KeyRequestID, rid))
	}
	start := time.Now()
	resp, err := handler(ctx, req)
	code := status.Code(err)
	attrs := []any{"method", info.FullMethod, "code", code.String(), "duration_ms", time.Since(start).Milliseconds()}
	switch FromGRPCCode(code) {
	case errorx.CodeOK:
		s.deps.Logger.DebugContext(ctx, "gRPC 调用", attrs...)
	case errorx.CodeInternal, errorx.CodeUnknown, errorx.CodeDataLoss, errorx.CodeUnavailable,
		errorx.CodeDeadlineExceeded:
		s.deps.Logger.ErrorContext(ctx, "gRPC 调用失败", append(attrs, log.Err(err))...)
	default:
		s.deps.Logger.InfoContext(ctx, "gRPC 调用被拒绝", append(attrs, log.Err(err))...)
	}
	return resp, err
}

// unaryErrorMapping 把 handler 返回的 errorx 错误转换为带 ErrorInfo 的 gRPC status。
// 内部错误在转换前记录原始原因（转换后对调用方隐藏细节）。
func (s *Server) unaryErrorMapping(ctx context.Context, req any, _ *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (any, error) {
	resp, err := handler(ctx, req)
	if err != nil {
		return nil, s.toStatusError(ctx, err)
	}
	return resp, nil
}

func (s *Server) streamErrorMapping(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo,
	handler grpc.StreamHandler,
) error {
	if err := handler(srv, ss); err != nil {
		return s.toStatusError(ss.Context(), err)
	}
	return nil
}

func (s *Server) toStatusError(ctx context.Context, err error) error {
	if _, isStatus := status.FromError(err); isStatus && !isErrorx(err) {
		return err // 已是 gRPC status（如下游透传），保持原样
	}
	return ToStatus(err, s.deps.Domain, s.deps.Catalog, Languages(ctx)).Err()
}

func isErrorx(err error) bool {
	var e *errorx.Error
	return errors.As(err, &e)
}

func (s *Server) unaryAuth(ctx context.Context, req any, info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (any, error) {
	ctx, err := s.authenticate(ctx, info.FullMethod)
	if err != nil {
		return nil, err
	}
	return handler(ctx, req)
}

func (s *Server) streamAuth(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo,
	handler grpc.StreamHandler,
) error {
	ctx, err := s.authenticate(ss.Context(), info.FullMethod)
	if err != nil {
		return err
	}
	return handler(srv, &wrappedStream{ServerStream: ss, ctx: ctx})
}

type wrappedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (w *wrappedStream) Context() context.Context { return w.ctx }

// authenticate 按方法声明的 AuthRule 完成认证与鉴权，返回携带主体与客户端信息的 context。
func (s *Server) authenticate(ctx context.Context, fullMethod string) (context.Context, error) {
	if s.public[fullMethod] {
		return ctx, nil
	}
	rule := s.rules.get(fullMethod)
	if rule == nil {
		return ctx, errorx.PermissionDenied(errorx.ReasonPermissionDenied, "接口未声明访问规则").
			WithMetadata("method", fullMethod)
	}
	md, _ := metadata.FromIncomingContext(ctx)
	token := firstValue(md, HeaderPrincipal)
	if token == "" || s.deps.Verifier == nil {
		ctx = WithClientInfo(ctx, resolveClientInfo(ctx, md, nil, nil))
		if rule.GetAllowAnonymous() {
			return ctx, nil
		}
		return ctx, errorx.Unauthenticated(errorx.ReasonUnauthenticated, "缺少有效的调用凭据")
	}
	p, err := s.deps.Verifier.VerifyPrincipalToken(ctx, token)
	if err != nil {
		ctx = WithClientInfo(ctx, resolveClientInfo(ctx, md, nil, nil))
		if rule.GetAllowAnonymous() {
			return ctx, nil // 公开方法忽略无效凭据
		}
		return ctx, errorx.Unauthenticated(errorx.ReasonUnauthenticated, "调用凭据无效或已过期").WithCause(err)
	}
	ctx = WithClientInfo(ctx, resolveClientInfo(ctx, md, p, s.deps.TrustedClientInfoIssuers))
	ctx = principal.WithToken(principal.WithPrincipal(ctx, p), token)
	ctx = log.WithFields(ctx, slog.String(log.KeyTenantID, p.TenantID), slog.String(log.KeyUserID, p.ID))
	if rule.GetAllowAnonymous() {
		return ctx, nil
	}
	if err := checkPrincipalType(rule, p); err != nil {
		return ctx, err
	}
	if perm := rule.GetPermission(); perm != "" {
		if s.deps.Authorizer == nil {
			return ctx, errorx.PermissionDenied(errorx.ReasonPermissionDenied, "未配置鉴权器，拒绝访问")
		}
		if err := s.deps.Authorizer.Authorize(ctx, p, perm); err != nil {
			return ctx, err
		}
	}
	return ctx, nil
}

// 未声明 principal_types 时的默认允许类型（API-121）。
var (
	defaultPrincipalTypes = []commonv1.PrincipalType{
		commonv1.PrincipalType_PRINCIPAL_TYPE_USER, commonv1.PrincipalType_PRINCIPAL_TYPE_APP,
	}
	internalPrincipalTypes = []commonv1.PrincipalType{commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE}
)

// checkPrincipalType 校验主体类型（API-121）：internal 方法只允许内部服务；未声明 principal_types 时，
// internal 方法只允许 SERVICE，其他方法只允许 USER 与 APP。
func checkPrincipalType(rule *commonv1.AuthRule, p *principal.Principal) error {
	if rule.GetInternal() && p.Type != principal.TypeService {
		return errorx.PermissionDenied(errorx.ReasonPermissionDenied, "该接口仅供平台内部服务调用")
	}
	allowed := rule.GetPrincipalTypes()
	if len(allowed) == 0 {
		allowed = defaultPrincipalTypes
		if rule.GetInternal() {
			allowed = internalPrincipalTypes
		}
	}
	if !slices.Contains(allowed, commonv1.PrincipalType(p.Type)) {
		return errorx.PermissionDenied(errorx.ReasonPermissionDenied, "调用主体类型不被允许").
			WithMetadata("principal_type", p.Type.String())
	}
	return nil
}

// validator 用 protovalidate 校验请求消息，失败时返回带字段违例的 INVALID_ARGUMENT。
type validator struct {
	v   protovalidate.Validator
	err error
}

func newValidator() *validator {
	v, err := protovalidate.New()
	return &validator{v: v, err: err}
}

func (val *validator) unary(ctx context.Context, req any, _ *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (any, error) {
	msg, ok := req.(proto.Message)
	if !ok {
		return handler(ctx, req)
	}
	if val.err != nil {
		return nil, errorx.Internal(errorx.ReasonInternal, "参数校验器初始化失败").WithCause(val.err)
	}
	if err := val.v.Validate(msg); err != nil {
		return nil, validationError(err)
	}
	return handler(ctx, req)
}

func validationError(err error) error {
	var verr *protovalidate.ValidationError
	if !errors.As(err, &verr) {
		return errorx.Internal(errorx.ReasonInternal, "参数校验执行失败").WithCause(err)
	}
	kv := make([]string, 0, len(verr.Violations)*2)
	for _, v := range verr.Violations {
		field := protovalidate.FieldPathString(v.Proto.GetField())
		if field == "" {
			field = "_"
		}
		kv = append(kv, FieldViolationPrefix+field, v.Proto.GetMessage())
	}
	return errorx.InvalidArgument(errorx.ReasonInvalidArgument, "请求参数校验失败").WithMetadata(kv...)
}
