package service

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/httpx"
)

func TestRegisterDocs(t *testing.T) {
	t.Parallel()
	mux := http.NewServeMux()
	doc := []byte(`{"swagger":"2.0"}`)
	RegisterDocs(mux, "Starling API", doc, httpx.ErrorWriter{Catalog: errorx.NewCatalog(), Domain: "apigw.iot"})
	reg := prometheus.NewRegistry()
	metricsMW, err := httpx.Metrics(reg, "api")
	require.NoError(t, err)
	// 北向链路中 Metrics 与 ServeMux 之间的中间件会复制请求（WithContext），route 只能经 SetRoute 回填
	copyRequest := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { next.ServeHTTP(w, r.WithContext(r.Context())) })
	}
	h := httpx.Chain(mux, metricsMW, copyRequest)

	cases := []struct {
		name, method, path string
		status             int
		contentType, body  string
	}{
		{"文档", http.MethodGet, OpenAPIPath, http.StatusOK, "application/json", string(doc)},
		{"文档 HEAD", http.MethodHead, OpenAPIPath, http.StatusOK, "application/json", ""},
		{"Swagger UI 页面", http.MethodGet, DocsPrefix, http.StatusOK, "text/html", "Starling API - Swagger UI"},
		{"静态资源", http.MethodGet, DocsPrefix + "swagger-ui-bundle.js", http.StatusOK, "javascript", ""},
		{
			"文档不接受 POST", http.MethodPost, OpenAPIPath, http.StatusMethodNotAllowed, "application/json",
			errorx.ReasonMethodNotAllowed,
		},
		{
			"页面不接受 DELETE", http.MethodDelete, DocsPrefix, http.StatusMethodNotAllowed, "application/json",
			errorx.ReasonMethodNotAllowed,
		},
		{"未知路径", http.MethodGet, DocsPrefix + "nope", http.StatusNotFound, "application/json", errorx.ReasonRouteNotFound},
		{"非法资源名", http.MethodGet, DocsPrefix + "nope/", http.StatusNotFound, "application/json", errorx.ReasonRouteNotFound},
		{
			"未知路径不接受 POST", http.MethodPost, DocsPrefix + "nope", http.StatusMethodNotAllowed, "application/json",
			errorx.ReasonMethodNotAllowed,
		},
	}
	// 子测试共享指标注册表，按顺序执行，不并行
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequestWithContext(context.Background(), c.method, c.path, http.NoBody))
			assert.Equal(t, c.status, w.Code)
			assert.Contains(t, w.Header().Get("Content-Type"), c.contentType)
			assert.Contains(t, w.Body.String(), c.body)
			if c.status == http.StatusMethodNotAllowed {
				assert.Equal(t, "GET, HEAD", w.Header().Get("Allow"))
			}
		})
	}

	// /docs/ 下的请求只占一个 route 标签
	want := `
# HELP iot_http_requests_total HTTP 请求总数。
# TYPE iot_http_requests_total counter
iot_http_requests_total{code="200",method="GET",route="/docs/",server="api"} 3
iot_http_requests_total{code="200",method="HEAD",route="/docs/",server="api"} 1
iot_http_requests_total{code="404",method="GET",route="/docs/",server="api"} 2
iot_http_requests_total{code="405",method="DELETE",route="/docs/",server="api"} 1
iot_http_requests_total{code="405",method="POST",route="/docs/",server="api"} 2
`
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(want), "iot_http_requests_total"))
}

// TestRegisterDocsNoProxy 断言 Swagger UI 不代理 ?proxy=<url>：服务内不得发起出站请求（SEC-72）。
func TestRegisterDocsNoProxy(t *testing.T) {
	t.Parallel()
	var hits atomic.Int32
	probe := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	t.Cleanup(probe.Close)
	mux := http.NewServeMux()
	RegisterDocs(mux, "Starling API", []byte(`{}`), httpx.ErrorWriter{Catalog: errorx.NewCatalog(), Domain: "apigw.iot"})
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequestWithContext(context.Background(), http.MethodGet,
		DocsPrefix+"?proxy="+url.QueryEscape(probe.URL), http.NoBody))
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Contains(t, w.Header().Get("Content-Type"), "text/html")
	assert.Contains(t, w.Body.String(), "Starling API - Swagger UI")
	assert.Zero(t, hits.Load(), "Swagger UI 不得代理出站请求（SEC-72）")
}
