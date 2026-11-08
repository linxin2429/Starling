package httpx

import (
	"context"
	"net/http"
	"regexp"
	"strings"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/grpcx"
)

// forwardedHeaders 是允许从 HTTP 请求转发为 gRPC metadata 的请求头白名单（小写）。
//
// 安全要点：grpc-gateway 默认会把 Grpc-Metadata-* 头转发为 metadata，客户端可借此伪造
// x-iot-principal 冒充任意主体。因此只转发白名单内的头，主体令牌只能由 apigw 认证后自行注入。
var forwardedHeaders = map[string]string{
	"x-request-id":    grpcx.HeaderRequestID,
	"accept-language": grpcx.HeaderAcceptLanguage,
	"idempotency-key": "idempotency-key",
	"if-match":        "if-match",
	"x-tenant-id":     "x-tenant-id",
}

// IncomingHeaderMatcher 只转发白名单内的请求头。
func IncomingHeaderMatcher(key string) (string, bool) {
	k, ok := forwardedHeaders[strings.ToLower(key)]
	return k, ok
}

// GatewayOptions 返回平台统一的 grpc-gateway ServeMux 选项：
// 统一错误响应、protojson（lowerCamelCase、输出零值、忽略未知字段）、请求头白名单、路由模板回填。
func GatewayOptions(ew ErrorWriter) []runtime.ServeMuxOption {
	return []runtime.ServeMuxOption{
		runtime.WithErrorHandler(func(_ context.Context, _ *runtime.ServeMux, _ runtime.Marshaler,
			w http.ResponseWriter, r *http.Request, err error,
		) {
			ew.Write(w, r, grpcx.FromError(err))
		}),
		runtime.WithRoutingErrorHandler(func(_ context.Context, _ *runtime.ServeMux, _ runtime.Marshaler,
			w http.ResponseWriter, r *http.Request, status int,
		) {
			switch status {
			case http.StatusMethodNotAllowed:
				ew.WriteStatus(w, r, http.StatusMethodNotAllowed,
					errorx.FailedPrecondition("METHOD_NOT_ALLOWED", "请求方法不被允许"))
			case http.StatusBadRequest:
				ew.Write(w, r, errorx.InvalidArgument(errorx.ReasonInvalidArgument, "请求格式错误"))
			default:
				ew.Write(w, r, errorx.NotFound("ROUTE_NOT_FOUND", "接口不存在"))
			}
		}),
		runtime.WithMarshalerOption(runtime.MIMEWildcard, &runtime.HTTPBodyMarshaler{
			Marshaler: &runtime.JSONPb{
				MarshalOptions:   protojson.MarshalOptions{EmitUnpopulated: true},
				UnmarshalOptions: protojson.UnmarshalOptions{DiscardUnknown: true},
			},
		}),
		runtime.WithIncomingHeaderMatcher(IncomingHeaderMatcher),
		runtime.WithMetadata(func(ctx context.Context, _ *http.Request) metadata.MD {
			if id := RequestIDFrom(ctx); id != "" {
				return metadata.Pairs(grpcx.HeaderRequestID, id)
			}
			return nil
		}),
		runtime.WithMiddlewares(func(next runtime.HandlerFunc) runtime.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request, params map[string]string) {
				if route := gatewayRoute(r.Context()); route != "" {
					SetRoute(r.Context(), route)
				}
				next(w, r, params)
			}
		}),
	}
}

// singleSegmentVar 匹配路由模板中的单段变量写法 {name=*}，规范化为 {name}（与 proto 中 google.api.http 的写法一致）。
var singleSegmentVar = regexp.MustCompile(`\{([^=}]+)=\*\}`)

// gatewayRoute 返回 grpc-gateway 匹配到的路由模板。
//
// ServeMux 在调用中间件前只把匹配到的 runtime.Pattern 放入 context（字符串形式的 HTTPPathPattern
// 要到生成的 handler 内部才设置），因此优先取字符串形式，取不到时由 Pattern 还原。
func gatewayRoute(ctx context.Context) string {
	if pattern, ok := runtime.HTTPPathPattern(ctx); ok {
		return pattern
	}
	if p, ok := runtime.HTTPPattern(ctx); ok {
		return singleSegmentVar.ReplaceAllString(p.String(), "{$1}")
	}
	return ""
}
