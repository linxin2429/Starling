package httpx

import (
	"context"
	"net/http"
	"regexp"
	"strings"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
)

// forwardedHeaders 是允许从 HTTP 请求转发为 gRPC metadata 的请求头白名单（小写）。
//
// 安全要点：grpc-gateway 默认会把 Grpc-Metadata-* 头转发为 metadata，客户端可借此伪造
// x-iot-principal 冒充任意主体。因此只转发白名单内的头，主体令牌只能由 apigw 认证后自行注入。
// Idempotency-Key 与 X-Tenant-Id 由网关自身处理（幂等、代租户改写主体），不转发给后端。
var forwardedHeaders = map[string]string{
	"x-request-id":    grpcx.HeaderRequestID,
	"accept-language": grpcx.HeaderAcceptLanguage,
	"if-match":        "if-match",
}

// IncomingHeaderMatcher 只转发白名单内的请求头。
func IncomingHeaderMatcher(key string) (string, bool) {
	k, ok := forwardedHeaders[strings.ToLower(key)]
	return k, ok
}

// rejectAll 拒绝全部 metadata：后端的 header / trailer metadata 不回给 HTTP 客户端。
func rejectAll(string) (string, bool) { return "", false }

// GatewayOptions 返回平台统一的 grpc-gateway ServeMux 选项：
//
//   - 统一错误响应：路由不存在为 ROUTE_NOT_FOUND（404），路径存在但方法不允许为 METHOD_NOT_ALLOWED（405）；
//   - 请求方法不可改写：禁用 X-HTTP-Method-Override 与 path length fallback，mux 只按请求方法匹配，
//     form POST 到只有 GET 的路径返回 405，不会进入 GET handler；
//   - protojson（lowerCamelCase、输出零值、忽略未知字段）；
//   - 请求头白名单（IncomingHeaderMatcher），后端的 header / trailer metadata 一律不回传；
//   - 路由模板回填（SetRoute），供访问日志、指标与追踪使用。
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
				ew.Write(w, r, errorx.Unimplemented(errorx.ReasonMethodNotAllowed, "请求方法不被允许"))
			case http.StatusBadRequest:
				ew.Write(w, r, errorx.InvalidArgument(errorx.ReasonInvalidArgument, "请求格式错误"))
			default:
				ew.Write(w, r, errorx.NotFound(errorx.ReasonRouteNotFound, "接口不存在"))
			}
		}),
		runtime.WithDisableHTTPMethodOverride(),
		runtime.WithDisablePathLengthFallback(),
		runtime.WithMarshalerOption(runtime.MIMEWildcard, &runtime.HTTPBodyMarshaler{
			Marshaler: &runtime.JSONPb{
				MarshalOptions:   protojson.MarshalOptions{EmitUnpopulated: true},
				UnmarshalOptions: protojson.UnmarshalOptions{DiscardUnknown: true},
			},
		}),
		runtime.WithIncomingHeaderMatcher(IncomingHeaderMatcher),
		runtime.WithOutgoingHeaderMatcher(rejectAll),
		runtime.WithOutgoingTrailerMatcher(rejectAll),
		runtime.WithMetadata(func(ctx context.Context, _ *http.Request) metadata.MD {
			if id := RequestIDFrom(ctx); id != "" {
				return metadata.Pairs(grpcx.HeaderRequestID, id)
			}
			return nil
		}),
		runtime.WithMiddlewares(func(next runtime.HandlerFunc) runtime.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request, params map[string]string) {
				if route := GatewayRoute(r.Context()); route != "" {
					SetRoute(r.Context(), route)
				}
				next(w, r, params)
			}
		}),
	}
}

// singleSegmentVar 匹配路由模板中的单段变量写法 {name=*}，规范化为 {name}（与 proto 中 google.api.http 的写法一致）。
var singleSegmentVar = regexp.MustCompile(`\{([^=}]+)=\*\}`)

// GatewayRoute 返回 grpc-gateway 匹配到的路由模板（如 /api/v1/users/{user_id}）；未经 grpc-gateway 匹配时为空。
// 可在 runtime.WithMiddlewares 的中间件与生成的 handler 内调用。
//
// ServeMux 在调用中间件前只把匹配到的 runtime.Pattern 放入 context（字符串形式的 HTTPPathPattern
// 要到生成的 handler 内部才设置），因此优先取字符串形式，取不到时由 Pattern 还原。
func GatewayRoute(ctx context.Context) string {
	if pattern, ok := runtime.HTTPPathPattern(ctx); ok {
		return pattern
	}
	if p, ok := runtime.HTTPPattern(ctx); ok {
		return singleSegmentVar.ReplaceAllString(p.String(), "{$1}")
	}
	return ""
}
