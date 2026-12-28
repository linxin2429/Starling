package httpx_test

import (
	"net/http"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/pkg/metrics"
)

func TestMetricsDurationBucketsAndMethod(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	mw, err := httpx.Metrics(reg, "api", httpx.WithDurationBuckets([]float64{0.1, 1, 5}))
	require.NoError(t, err)
	h := mw(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	do(t, h, http.MethodGet, "/", "", nil)
	do(t, h, "PROPFIND", "/", "", nil)
	do(t, h, "X-CUSTOM", "/", "", nil)

	assert.Equal(t, 2, testutil.CollectAndCount(reg, "iot_http_requests_total"), "集合外的方法合并为 OTHER")
	want := `
# HELP iot_http_requests_total HTTP 请求总数。
# TYPE iot_http_requests_total counter
iot_http_requests_total{code="204",method="GET",route="unmatched",server="api"} 1
iot_http_requests_total{code="204",method="OTHER",route="unmatched",server="api"} 2
`
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(want), "iot_http_requests_total"))
	mfs, err := reg.Gather()
	require.NoError(t, err)
	for _, mf := range mfs {
		if mf.GetName() != "iot_http_request_duration_seconds" {
			continue
		}
		assert.Contains(t, mf.GetHelp(), "自定义桶", "帮助文本说明入口可使用自定义桶（OBS-14）")
		assert.Len(t, mf.GetMetric()[0].GetHistogram().GetBucket(), 3)
	}

	for _, bad := range [][]float64{nil, {}, {1, 1}, {2, 1}} {
		_, err := httpx.Metrics(prometheus.NewRegistry(), "api", httpx.WithDurationBuckets(bad))
		require.Error(t, err, "%v", bad)
	}
}

func TestMetricsDefaultAndCustomBucketsShareRegistry(t *testing.T) {
	t.Parallel()
	// allinone 中多个入口共用一个 Registry：默认桶（iam 的 http）与自定义桶（apigw 的 api）须能同时注册。
	reg := prometheus.NewRegistry()
	httpMW, err := httpx.Metrics(reg, "http")
	require.NoError(t, err)
	apiMW, err := httpx.Metrics(reg, "api", httpx.WithDurationBuckets([]float64{0.1, 1, 5}))
	require.NoError(t, err)
	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	do(t, httpMW(ok), http.MethodGet, "/", "", nil)
	do(t, apiMW(ok), http.MethodGet, "/", "", nil)

	mfs, err := reg.Gather()
	require.NoError(t, err)
	buckets := map[string]int{}
	for _, mf := range mfs {
		if mf.GetName() != "iot_http_request_duration_seconds" {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "server" {
					buckets[l.GetValue()] = len(m.GetHistogram().GetBucket())
				}
			}
		}
	}
	assert.Equal(t, map[string]int{"http": len(metrics.DurationBuckets), "api": 3}, buckets)
}

func TestMetricsDurationRouteWildcardSharesRegistry(t *testing.T) {
	t.Parallel()
	// allinone 中 apigw 的 api 入口（route 固定为 *）与其他服务的默认入口共用一个 Registry，须能同时注册。
	reg := prometheus.NewRegistry()
	httpMW, err := httpx.Metrics(reg, "http")
	require.NoError(t, err)
	apiMW, err := httpx.Metrics(reg, "api", httpx.WithDurationBuckets([]float64{0.1, 1, 5}),
		httpx.WithDurationRouteWildcard())
	require.NoError(t, err)
	routed := func(route string) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			httpx.SetRoute(r.Context(), route)
			w.WriteHeader(http.StatusNoContent)
		})
	}
	do(t, httpMW(routed("/healthz")), http.MethodGet, "/healthz", "", nil)
	api := apiMW(routed("/api/v1/products/{id}"))
	do(t, api, http.MethodGet, "/api/v1/products/p1", "", nil)
	do(t, apiMW(routed("/api/v1/devices/{id}")), http.MethodGet, "/api/v1/devices/d1", "", nil)

	// 耗时 histogram：api 入口的 route 固定为 *，默认入口照常取路由模板；标签名集合相同。
	mfs, err := reg.Gather()
	require.NoError(t, err)
	durations := map[string]uint64{}
	for _, mf := range mfs {
		if mf.GetName() != "iot_http_request_duration_seconds" {
			continue
		}
		for _, m := range mf.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			assert.Len(t, labels, 3, "标签为 method、route 与常量标签 server")
			durations[labels["server"]+" "+labels["method"]+" "+labels["route"]] = m.GetHistogram().GetSampleCount()
		}
	}
	assert.Equal(t, map[string]uint64{
		"http GET /healthz":              1,
		"api GET " + httpx.RouteWildcard: 2,
	}, durations)

	// 请求计数照常按路由模板区分。
	want := `
# HELP iot_http_requests_total HTTP 请求总数。
# TYPE iot_http_requests_total counter
iot_http_requests_total{code="204",method="GET",route="/api/v1/devices/{id}",server="api"} 1
iot_http_requests_total{code="204",method="GET",route="/api/v1/products/{id}",server="api"} 1
iot_http_requests_total{code="204",method="GET",route="/healthz",server="http"} 1
`
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(want), "iot_http_requests_total"))
}

func TestMetricsRequestRouteGroups(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	groups := map[string]string{"/new": "/group/*", "/other": "/group/*"}
	mw, err := httpx.Metrics(reg, "api", httpx.WithRequestRouteGroups(groups), httpx.WithDurationSkipRoutes("/new"))
	require.NoError(t, err)
	clear(groups)
	h := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpx.SetRoute(r.Context(), r.URL.Path)
		w.WriteHeader(http.StatusBadRequest)
	}))
	for _, path := range []string{"/new", "/other", "/existing"} {
		do(t, h, http.MethodGet, path, "", nil)
	}
	do(t, h, http.MethodPost, "/other", "", nil)
	want := `
# HELP iot_http_requests_total HTTP 请求总数。
# TYPE iot_http_requests_total counter
iot_http_requests_total{code="400",method="GET",route="/existing",server="api"} 1
iot_http_requests_total{code="400",method="GET",route="/group/*",server="api"} 2
iot_http_requests_total{code="400",method="POST",route="/group/*",server="api"} 1
`
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(want), "iot_http_requests_total"))
	assert.Equal(t, 3, testutil.CollectAndCount(reg, "iot_http_request_duration_seconds"))
}

func TestMetricsDurationSkipRoutes(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	routes := []string{"/sync", "/other"}
	mw, err := httpx.Metrics(reg, "api", httpx.WithDurationSkipRoutes(routes...), httpx.WithDurationRouteWildcard())
	require.NoError(t, err)
	routes[0] = "/async" // 调用方后续修改列表不影响正在工作的中间件。
	h := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpx.SetRoute(r.Context(), r.URL.Path)
		w.WriteHeader(http.StatusGatewayTimeout)
	}))
	do(t, h, http.MethodPost, "/sync", "", nil)
	do(t, h, http.MethodPost, "/other", "", nil)
	assert.Equal(t, 0, testutil.CollectAndCount(reg, "iot_http_request_duration_seconds"))
	do(t, h, http.MethodPost, "/async", "", nil)
	want := `
# HELP iot_http_requests_total HTTP 请求总数。
# TYPE iot_http_requests_total counter
iot_http_requests_total{code="504",method="POST",route="/async",server="api"} 1
iot_http_requests_total{code="504",method="POST",route="/other",server="api"} 1
iot_http_requests_total{code="504",method="POST",route="/sync",server="api"} 1
`
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(want), "iot_http_requests_total"))
	assert.Equal(t, 1, testutil.CollectAndCount(reg, "iot_http_request_duration_seconds"))
}
