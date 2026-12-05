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
