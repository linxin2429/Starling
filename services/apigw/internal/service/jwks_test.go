package service

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/httpx"
)

func TestJWKSHandler(t *testing.T) {
	t.Parallel()
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	ks, err := authn.NewKeySet(&k)
	require.NoError(t, err)
	upstream := httptest.NewServer(authn.JWKSHandler(ks, time.Minute))
	t.Cleanup(upstream.Close)
	rj, err := authn.NewRemoteJWKS(authn.DefaultRemoteJWKSConfig(upstream.URL), nil, clock.Real())
	require.NoError(t, err)
	require.NoError(t, rj.Refresh(context.Background()))

	reg := prometheus.NewRegistry()
	metricsMW, err := httpx.Metrics(reg, "api")
	require.NoError(t, err)
	h := httpx.Chain(JWKSHandler(rj, 5*time.Minute, httpx.ErrorWriter{Domain: "apigw.iot"}), metricsMW)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequestWithContext(context.Background(), http.MethodGet, JWKSPath, http.NoBody))
	require.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "public, max-age=300", w.Header().Get("Cache-Control"))
	var set authn.JWKS
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &set))
	assert.Equal(t, ks.JWKS(), set, "内容与 iam 相同")

	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequestWithContext(context.Background(), http.MethodPost, JWKSPath, http.NoBody))
	assert.Equal(t, http.StatusMethodNotAllowed, w.Code)

	// 指标的 route 标签为 JWKSPath（不是 unmatched）
	want := `
# HELP iot_http_requests_total HTTP 请求总数。
# TYPE iot_http_requests_total counter
iot_http_requests_total{code="200",method="GET",route="/.well-known/jwks.json",server="api"} 1
iot_http_requests_total{code="405",method="POST",route="/.well-known/jwks.json",server="api"} 1
`
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(want), "iot_http_requests_total"))
}

func TestJWKSHandlerUnavailable(t *testing.T) {
	t.Parallel()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "down", http.StatusServiceUnavailable)
	}))
	t.Cleanup(upstream.Close)
	rj, err := authn.NewRemoteJWKS(authn.DefaultRemoteJWKSConfig(upstream.URL), nil, clock.Real())
	require.NoError(t, err)

	// 首次拉取尚未成功：503 UNAVAILABLE，并带 Retry-After（设计第 8.4 节）
	h := JWKSHandler(rj, 5*time.Minute, httpx.ErrorWriter{Domain: "apigw.iot"})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequestWithContext(context.Background(), http.MethodGet, JWKSPath, http.NoBody))
	assert.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
	assert.Equal(t, "1", w.Header().Get("Retry-After"))
	assert.Contains(t, w.Body.String(), `"UNAVAILABLE"`)

	// 其余错误不加 Retry-After
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequestWithContext(context.Background(), http.MethodPost, JWKSPath, http.NoBody))
	assert.Equal(t, http.StatusMethodNotAllowed, w.Code)
	assert.Empty(t, w.Header().Get("Retry-After"))
}
