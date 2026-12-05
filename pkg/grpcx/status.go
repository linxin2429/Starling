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

	"github.com/linxin2429/Starling/pkg/errorx"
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
// ErrorInfo.domain 优先取错误自带的来源域（转发下游错误时保留来源），没有时取 domain。
func ToStatus(err error, domain string, catalog *errorx.Catalog, langs []string) *status.Status {
	e := errorx.From(err)
	if e == nil {
		return status.New(codes.OK, "")
	}
	if d := e.Domain(); d != "" {
		domain = d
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

// FromError 将 gRPC 调用返回的错误还原为 errorx 错误，读取 ErrorInfo 中的 reason、domain 与 metadata。
// 非 gRPC status 错误按 errorx.From 规则归一化。
//
// status 不带 ErrorInfo 时说明它不是由对端服务按平台约定返回的，而是本端 gRPC 库产生的（截止时间到、
// 调用方取消、连接失败等）：所有类别的消息都使用平台默认消息、不带来源域，由调用方的消息目录本地化，
// gRPC 原文（可能含内部地址）只保留在 cause 中（ERR-31）；codes.DeadlineExceeded 与 codes.Canceled 的 reason
// 分别映射为平台的 TIMEOUT 与 CANCELED，其余类别的 reason 取类别名。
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
	var info *errdetails.ErrorInfo
	for _, d := range st.Details() {
		if i, ok := d.(*errdetails.ErrorInfo); ok {
			info = i
			break
		}
	}
	if info == nil {
		switch code {
		case errorx.CodeDeadlineExceeded:
			return errorx.DeadlineExceeded(errorx.ReasonTimeout, "请求超时").WithCause(err)
		case errorx.CodeCanceled:
			return errorx.Canceled(errorx.ReasonCanceled, "请求已取消").WithCause(err)
		default:
			return errorx.New(code, code.String(), localStatusMessage(code)).WithCause(err)
		}
	}
	reason := info.GetReason()
	if reason == "" {
		reason = code.String()
	}
	kv := make([]string, 0, 2*len(info.GetMetadata()))
	for k, v := range info.GetMetadata() {
		kv = append(kv, k, v)
	}
	out := errorx.New(code, reason, st.Message()).WithMetadata(kv...).WithCause(err)
	if info.GetDomain() != "" {
		out = out.WithDomain(info.GetDomain())
	}
	return out
}

// localStatusMessage 返回不带 ErrorInfo 的 status 对应的平台默认消息；gRPC 原文（可能含内部地址）只保留在 cause 中（ERR-31）。
func localStatusMessage(c errorx.Code) string {
	switch c {
	case errorx.CodeUnavailable:
		return "服务暂不可用，请稍后重试"
	case errorx.CodeResourceExhausted:
		return "请求过多或超出限制，请稍后重试"
	case errorx.CodeUnimplemented:
		return "不支持的操作"
	default:
		return "请求处理失败"
	}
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
