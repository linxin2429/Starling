package grpcx

import (
	"context"
	"errors"
	"sort"
	"strings"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/protoadapt"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

// 平台约定的 gRPC metadata 键。
const (
	// HeaderPrincipal 携带入口签发的短期内部主体令牌。
	HeaderPrincipal = "x-iot-principal"
	// HeaderRequestID 携带请求 ID，贯穿网关与各服务日志。
	HeaderRequestID = "x-request-id"
	// HeaderAcceptLanguage 携带调用方语言偏好（用于错误消息本地化）。
	HeaderAcceptLanguage = "accept-language"
	// gatewayPrefix 是 grpc-gateway 转发 HTTP 头时添加的前缀。
	gatewayPrefix = "grpcgateway-"
)

// FieldViolationPrefix 是表示字段校验失败的元数据键前缀：metadata["field.<路径>"] = 描述。
// 转换为 gRPC status 时会生成 google.rpc.BadRequest 详情。
const FieldViolationPrefix = "field."

// SupportedLanguages 是错误消息支持的语言，按优先级排列。
var SupportedLanguages = []string{errorx.LangZhCN, errorx.LangEnUS}

// ToStatus 将错误转换为 gRPC status，附带 ErrorInfo、LocalizedMessage 与（如有）BadRequest 详情。
// 服务端内部错误（INTERNAL / UNKNOWN / DATA_LOSS）不向调用方暴露原始消息。
func ToStatus(err error, domain string, catalog *errorx.Catalog, langs []string) *status.Status {
	e := errorx.From(err)
	if e == nil {
		return status.New(codes.OK, "")
	}
	display := e
	switch e.Code() {
	case errorx.CodeInternal, errorx.CodeUnknown, errorx.CodeDataLoss:
		display = errorx.Internal(errorx.ReasonInternal, "服务内部错误，请稍后重试")
	default:
	}
	msg := display.Message()
	locale := ""
	if catalog != nil && len(langs) > 0 {
		msg = catalog.Localize(display, langs...)
		locale = langs[0]
	}
	st := status.New(toGRPCCode(e.Code()), msg)
	md := e.Metadata()
	details := []protoadapt.MessageV1{&errdetails.ErrorInfo{Reason: e.Reason(), Domain: domain, Metadata: md}}
	if locale != "" {
		details = append(details, &errdetails.LocalizedMessage{Locale: locale, Message: msg})
	}
	if br := badRequest(md); br != nil {
		details = append(details, br)
	}
	withDetails, derr := st.WithDetails(details...)
	if derr != nil {
		return st
	}
	return withDetails
}

func badRequest(md map[string]string) *errdetails.BadRequest {
	var fields []string
	for k := range md {
		if strings.HasPrefix(k, FieldViolationPrefix) {
			fields = append(fields, k)
		}
	}
	if len(fields) == 0 {
		return nil
	}
	sort.Strings(fields)
	br := &errdetails.BadRequest{}
	for _, k := range fields {
		br.FieldViolations = append(br.FieldViolations, &errdetails.BadRequest_FieldViolation{
			Field:       strings.TrimPrefix(k, FieldViolationPrefix),
			Description: md[k],
		})
	}
	return br
}

// FromGRPCCode 把 gRPC 状态码转换为 errorx 类别（两者取值一致，越界时为 UNKNOWN）。
func FromGRPCCode(c codes.Code) errorx.Code {
	if c > codes.Unauthenticated {
		return errorx.CodeUnknown
	}
	return errorx.Code(int32(c))
}

func toGRPCCode(c errorx.Code) codes.Code {
	if c < 0 || c > errorx.CodeUnauthenticated {
		return codes.Unknown
	}
	return codes.Code(uint32(c))
}

// FromError 将 gRPC 调用返回的错误还原为 errorx 错误，读取 ErrorInfo 中的 reason 与 metadata。
// 非 gRPC status 错误按 errorx.From 规则归一化。
func FromError(err error) *errorx.Error {
	if err == nil {
		return nil
	}
	var e *errorx.Error
	if errors.As(err, &e) {
		return e
	}
	st, ok := status.FromError(err)
	if !ok {
		return errorx.From(err)
	}
	code := FromGRPCCode(st.Code())
	reason := code.String()
	var kv []string
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok {
			if info.GetReason() != "" {
				reason = info.GetReason()
			}
			for k, v := range info.GetMetadata() {
				kv = append(kv, k, v)
			}
		}
	}
	return errorx.New(code, reason, st.Message()).WithMetadata(kv...).WithCause(err)
}

// Languages 从入站 metadata 中解析调用方语言偏好（兼容 grpc-gateway 转发的头）。
func Languages(ctx context.Context) []string {
	md, _ := metadata.FromIncomingContext(ctx)
	header := firstValue(md, HeaderAcceptLanguage, gatewayPrefix+HeaderAcceptLanguage)
	if header == "" {
		return []string{errorx.LangZhCN}
	}
	langs := errorx.ParseAcceptLanguage(header, SupportedLanguages...)
	if len(langs) == 0 {
		return []string{errorx.LangZhCN}
	}
	return langs
}

// RequestID 从入站 metadata 中读取请求 ID（兼容 grpc-gateway 转发的头）。
func RequestID(ctx context.Context) string {
	md, _ := metadata.FromIncomingContext(ctx)
	return firstValue(md, HeaderRequestID, gatewayPrefix+HeaderRequestID)
}

func firstValue(md metadata.MD, keys ...string) string {
	for _, k := range keys {
		if v := md.Get(k); len(v) > 0 && v[0] != "" {
			return v[0]
		}
	}
	return ""
}
