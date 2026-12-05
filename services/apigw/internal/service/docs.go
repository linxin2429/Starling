package service

import (
	"io/fs"
	"net/http"
	"strings"

	"github.com/swaggest/swgui"
	"github.com/swaggest/swgui/v5/static"
	"github.com/swaggest/swgui/v5emb"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/httpx"
)

// 北向文档路径（设计第 8.1 节），由 features.api_docs 控制是否注册。
const (
	// DocsPrefix 为 Swagger UI 页面与静态资源的路径前缀；也是 /docs/ 下全部请求的指标与追踪 route。
	DocsPrefix = "/docs/"
	// OpenAPIPath 为合并后的 OpenAPI 2.0 文档。
	OpenAPIPath = "/docs/openapi.json"
)

// RegisterDocs 在北向 ServeMux 上注册 OpenAPI 文档与 Swagger UI（swgui v5emb，静态资源内嵌）。
// 两者匿名可读，只接受 GET / HEAD；页面与内嵌资源以外的路径返回 404 ROUTE_NOT_FOUND。Swagger UI 不启用 swgui 的代理
// （服务内不发起出站请求，SEC-72），只能以 Bearer 令牌在线调试，AK/SK 需要签名，不能在浏览器中调用。
func RegisterDocs(mux *http.ServeMux, title string, doc []byte, ew httpx.ErrorWriter) {
	ui := v5emb.NewHandlerWithConfig(swgui.Config{
		Title: title, SwaggerJSON: OpenAPIPath, BasePath: DocsPrefix,
		// swgui 的代理会用 http.DefaultTransport 原样转发 ?proxy=<url> 及请求头，绕过 pkg/egress（SEC-72），必须关闭
		Proxy: false,
	})
	mux.Handle(OpenAPIPath, docsOnly(ew, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(doc) // 写出失败只可能是客户端已断开，无可补救
	})))
	mux.Handle(DocsPrefix, docsOnly(ew, knownAsset(ew, ui)))
}

// docsOnly 回填 route（/docs/ 下所有路径只占一个 route 标签），并拒绝 GET / HEAD 以外的方法（405 METHOD_NOT_ALLOWED）。
func docsOnly(ew httpx.ErrorWriter, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpx.SetRoute(r.Context(), DocsPrefix)
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			ew.Write(w, r, errorx.Unimplemented(errorx.ReasonMethodNotAllowed, "请求方法不被允许"))
			return
		}
		next.ServeHTTP(w, r)
	})
}

// knownAsset 让 /docs/ 下页面与内嵌静态资源以外的路径返回统一错误体 404 ROUTE_NOT_FOUND；
// swgui 内部的 statigz 未找到资源时用 http.NotFound 输出纯文本，且无法配置。
func knownAsset(ew httpx.ErrorWriter, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != DocsPrefix && !assetExists(strings.TrimPrefix(r.URL.Path, DocsPrefix)) {
			ew.Write(w, r, errorx.NotFound(errorx.ReasonRouteNotFound, "接口不存在"))
			return
		}
		next.ServeHTTP(w, r)
	})
}

// assetExists 判断 name 是否为内嵌静态资源。statigz 把资源存为 .gz，按需解压输出，因此原名与 name+".gz" 都算存在；
// fs.Stat 对非法名称（如末尾带 / 的 foo/）返回错误，这类路径一并按不存在处理。
func assetExists(name string) bool {
	for _, n := range []string{name, name + ".gz"} {
		if fi, err := fs.Stat(static.FS, n); err == nil && !fi.IsDir() {
			return true
		}
	}
	return false
}
