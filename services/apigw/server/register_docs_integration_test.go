//go:build integration

package server

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/apigw/conf"
	"github.com/linxin2429/Starling/services/apigw/internal/service"
)

// TestDocsEndpoints 经完整的北向处理链访问文档（设计第 8.1 节）：开启 features.api_docs 后，/docs/openapi.json 的操作
// 与路由表逐条对应，Swagger UI 页面与静态资源可用，未知路径为 404 ROUTE_NOT_FOUND，非 GET / HEAD 为 405，
// 指标的 route 统一为 /docs/。
func TestDocsEndpoints(t *testing.T) {
	t.Parallel()
	e := startEnv(t, envOptions{mutate: func(c *conf.Config) { c.Features.APIDocs = true }})

	r := e.do(t, http.MethodGet, service.OpenAPIPath, "", nil)
	require.Equal(t, http.StatusOK, r.status, r.raw)
	assert.Equal(t, "application/json", r.header.Get("Content-Type"))
	assert.Equal(t, "nosniff", r.header.Get("X-Content-Type-Options"), "经过安全头中间件")
	var doc apiDoc
	require.NoError(t, json.Unmarshal([]byte(r.raw), &doc))
	routes := gatewayRoutes(t)
	ops := map[string]bool{}
	for _, item := range doc.Paths {
		for _, op := range item {
			ops[op.OperationID] = true
		}
	}
	require.Len(t, ops, routes.Len(), "合并结果只含已登记路由，且每条路由恰好一个操作")
	backendOps := map[string]int{}
	for _, rt := range routes.Routes() {
		assert.True(t, ops[operationID(t, rt.RPC)], rt.RPC)
		backendOps[rt.Backend]++
	}
	assert.Equal(t, map[string]int{"iam": 65, "product": 29, "device": 29, "pki": 5}, backendOps,
		"聚合文档包含 product、device 与 pki 的全部路由")

	r = e.do(t, http.MethodGet, service.DocsPrefix, "", nil)
	require.Equal(t, http.StatusOK, r.status)
	assert.Contains(t, r.raw, "Swagger UI")
	assert.Contains(t, r.raw, service.OpenAPIPath)
	r = e.do(t, http.MethodGet, service.DocsPrefix+"swagger-ui.css", "", nil)
	assert.Equal(t, http.StatusOK, r.status)
	r = e.do(t, http.MethodGet, service.DocsPrefix+"nope", "", nil)
	assert.Equal(t, http.StatusNotFound, r.status)
	assert.Equal(t, errorx.ReasonRouteNotFound, r.body.Reason, "/docs/ 下未知路径为统一错误体")

	r = e.do(t, http.MethodPost, service.OpenAPIPath, "{}", nil)
	assert.Equal(t, http.StatusMethodNotAllowed, r.status)
	assert.Equal(t, errorx.ReasonMethodNotAllowed, r.body.Reason)

	m := e.metrics(t)
	assert.Contains(t, m, `iot_http_requests_total{code="200",method="GET",route="/docs/",server="api"} 3`)
	assert.Contains(t, m, `iot_http_requests_total{code="404",method="GET",route="/docs/",server="api"} 1`)
	assert.Contains(t, m, `iot_http_requests_total{code="405",method="POST",route="/docs/",server="api"} 1`)
}

// TestDocsDisabled：默认配置（features.api_docs = false）不注册 /docs/，返回 404 ROUTE_NOT_FOUND。
func TestDocsDisabled(t *testing.T) {
	t.Parallel()
	e := startEnv(t, envOptions{})
	for _, p := range []string{service.OpenAPIPath, service.DocsPrefix} {
		r := e.do(t, http.MethodGet, p, "", nil)
		assert.Equal(t, http.StatusNotFound, r.status, p)
		assert.Equal(t, errorx.ReasonRouteNotFound, r.body.Reason, p)
	}
}
