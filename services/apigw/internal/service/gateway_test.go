package service

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	testingv1 "github.com/linxin2429/Starling/api/gen/go/iot/testing/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// transportKeys 是 gRPC 传输层自身产生、不属于 apigw 白名单的 metadata 键（进程内注册了压缩器时 gRPC 自带
// grpc-accept-encoding，与 server 集成测试的 transportKeys 一致）。
var transportKeys = []string{":authority", "content-type", "user-agent", "grpc-accept-encoding"}

// whitelist 是设计第 8.3 节的出站 metadata 白名单。
var whitelist = []string{
	"x-iot-principal", "x-request-id", "accept-language", "if-match", "x-iot-client-ip", "x-iot-user-agent",
}

// assertWhitelisted 断言后端收到的 metadata 只有白名单项（与传输层自带的键）。
func assertWhitelisted(t *testing.T, md metadata.MD) {
	t.Helper()
	for k := range md {
		assert.True(t, slices.Contains(whitelist, k) || slices.Contains(transportKeys, k), "后端收到白名单外的键 %s", k)
	}
}

type response struct {
	status int
	header http.Header
	body   httpx.ErrorBody
	raw    string
}

func do(t *testing.T, h http.Handler, method, target, body string, headers map[string]string) response {
	t.Helper()
	r := httptest.NewRequestWithContext(context.Background(), method, target, strings.NewReader(body))
	if body != "" {
		r.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		r.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	res := response{status: w.Code, header: w.Header(), raw: w.Body.String()}
	if w.Code >= 400 {
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &res.body), res.raw)
	}
	return res
}

func TestGatewayUserToken(t *testing.T) {
	t.Parallel()
	e := newGatewayEnv(t, gatewayOptions{})
	res := do(t, e.handler, http.MethodPost, "/api/v1/testing/echo", `{"message":"hi"}`, map[string]string{
		"Authorization":                 "Bearer good",
		"Grpc-Metadata-X-Iot-Principal": "forged",
		"Grpc-Metadata-X-Iot-Client-Ip": "6.6.6.6",
		"X-Iot-Client-Ip":               "6.6.6.6",
		"X-Forwarded-For":               "6.6.6.6",
		"X-Forwarded-Host":              "evil",
		"Idempotency-Key":               "k1",
		"X-Request-Id":                  "req-1",
		"Accept-Language":               "en",
		"If-Match":                      `"v1"`,
		"Cookie":                        "sid=x",
		"Grpc-Timeout":                  "1n",
		"X-Http-Method-Override":        "DELETE",
		"User-Agent":                    "agent/1.0",
	})
	require.Equal(t, http.StatusOK, res.status, res.raw)
	assert.JSONEq(t, `{"message":"hi","principalId":"","tenantId":""}`, res.raw)
	md := e.backend.last(t)
	assertWhitelisted(t, md)
	assert.Equal(t, []string{"p:user:u1:t1"}, md.Get("x-iot-principal"), "主体令牌由 apigw 签发")
	assert.Equal(t, []string{"192.0.2.1"}, md.Get("x-iot-client-ip"), "客户端 IP 取对端，忽略伪造的头")
	assert.Equal(t, []string{"agent/1.0"}, md.Get("x-iot-user-agent"))
	assert.Equal(t, []string{"req-1"}, md.Get("x-request-id"))
	assert.Equal(t, []string{"en"}, md.Get("accept-language"))
	assert.Equal(t, []string{`"v1"`}, md.Get("if-match"))
	auth, issued, _ := e.metrics.snapshot()
	assert.Equal(t, []string{"jwt/ok"}, auth)
	assert.Equal(t, []string{"iam/user/ok"}, issued)
}

func TestGatewayAuthFailures(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		headers map[string]string
		status  int
		reason  string
		metric  string
	}{
		{"缺少凭据", nil, http.StatusUnauthorized, "UNAUTHENTICATED", "jwt/missing"},
		{
			"Bearer 与 AK 并存",
			map[string]string{"Authorization": "Bearer good", "X-Iot-AccessKey": "ak1"},
			http.StatusUnauthorized, "UNAUTHENTICATED", "jwt/missing",
		},
		{
			"不是 Bearer 形式",
			map[string]string{"Authorization": "Basic Zm9v"},
			http.StatusUnauthorized,
			"TOKEN_INVALID", "jwt/token_invalid",
		},
		{
			"令牌无效",
			map[string]string{"Authorization": "Bearer bad"},
			http.StatusUnauthorized,
			"TOKEN_INVALID", "jwt/token_invalid",
		},
		{
			"JWKS 不可用",
			map[string]string{"Authorization": "Bearer down"},
			http.StatusServiceUnavailable,
			"UNAVAILABLE", "jwt/unavailable",
		},
		{
			"代租户（UserGuard 拒绝）",
			map[string]string{"Authorization": "Bearer good", "X-Tenant-Id": "t9"},
			http.StatusForbidden, "TENANT_MISMATCH", "jwt/tenant_mismatch",
		},
		{
			"AK 签名无效",
			map[string]string{"X-Iot-AccessKey": "ak1", "X-Iot-Signature": "bad"},
			http.StatusUnauthorized, "SIGNATURE_INVALID", "aksk/signature_invalid",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newGatewayEnv(t, gatewayOptions{})
			res := do(t, e.handler, http.MethodPost, "/api/v1/testing/echo", `{"message":"hi"}`, c.headers)
			assert.Equal(t, c.status, res.status, res.raw)
			assert.Equal(t, c.reason, res.body.Reason)
			assert.Zero(t, e.backend.count(), "认证失败不转发")
			auth, _, _ := e.metrics.snapshot()
			assert.Equal(t, []string{c.metric}, auth)
		})
	}
}

func TestGatewayAccessKey(t *testing.T) {
	t.Parallel()
	e := newGatewayEnv(t, gatewayOptions{})
	res := do(t, e.handler, http.MethodPost, "/api/v1/testing/echo", `{"message":"hi"}`, map[string]string{
		"X-Iot-AccessKey": "ak1", "X-Iot-Timestamp": "1", "X-Iot-Nonce": "n", "X-Iot-Signature": "ok",
		"X-Iot-Signature-Version": "v1",
	})
	require.Equal(t, http.StatusOK, res.status, res.raw)
	md := e.backend.last(t)
	assertWhitelisted(t, md)
	assert.Equal(t, []string{"p:app:app1:t2"}, md.Get("x-iot-principal"))
	auth, issued, _ := e.metrics.snapshot()
	assert.Equal(t, []string{"aksk/ok"}, auth)
	assert.Equal(t, []string{"iam/app/ok"}, issued)
}

func TestGatewayAnonymous(t *testing.T) {
	t.Parallel()
	var seen AuthResult
	after := func(next runtime.HandlerFunc) runtime.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request, p map[string]string) {
			seen, _ = AuthResultFrom(r.Context())
			for _, k := range []string{"Authorization", "X-Tenant-Id", "Idempotency-Key", "X-Iot-Signature"} {
				assert.Empty(t, r.Header.Get(k), "匿名路由应删除 %s", k)
			}
			next(w, r, p)
		}
	}
	e := newGatewayEnv(t, gatewayOptions{after: []runtime.Middleware{after}})
	res := do(t, e.handler, http.MethodGet, "/api/v1/testing/public-echo/hello", "", map[string]string{
		"Authorization": "Bearer bad", "X-Tenant-Id": "t9", "Idempotency-Key": "k", "X-Iot-Signature": "x",
	})
	require.Equal(t, http.StatusOK, res.status, res.raw)
	md := e.backend.last(t)
	assertWhitelisted(t, md)
	assert.Equal(t, []string{"svc"}, md.Get("x-iot-principal"), "匿名路由只附 apigw 服务令牌")
	assert.True(t, seen.Anonymous())
	assert.Equal(t, biz.AuthAnonymous, seen.Auth)
	assert.Equal(t, "/iot.testing.v1.EchoService/PublicEcho", seen.Route.RPC)
	auth, issued, _ := e.metrics.snapshot()
	assert.Equal(t, []string{"anonymous/ok"}, auth)
	assert.Equal(t, []string{"iam/service/ok"}, issued)
}

func TestGatewayRateLimited(t *testing.T) {
	t.Parallel()
	limited := ratelimit.Result{RetryAfter: 1500 * time.Millisecond}.Err()
	e := newGatewayEnv(t, gatewayOptions{limiter: fakeLimiter{anonymous: limited, principal: limited}})
	for _, c := range []struct {
		method, target, body string
		headers              map[string]string
	}{
		{http.MethodGet, "/api/v1/testing/public-echo/x", "", nil},
		{http.MethodPost, "/api/v1/testing/echo", `{"message":"hi"}`, map[string]string{"Authorization": "Bearer good"}},
	} {
		res := do(t, e.handler, c.method, c.target, c.body, c.headers)
		assert.Equal(t, http.StatusTooManyRequests, res.status, res.raw)
		assert.Equal(t, "RATE_LIMITED", res.body.Reason)
		assert.Equal(t, "2", res.header.Get("Retry-After"))
	}
	assert.Zero(t, e.backend.count())
}

// TestGatewayAccessKeyResolveLimited：AK 回源被 akres 层拒绝时返回 429，属于限流结果，不计入认证结果。
func TestGatewayAccessKeyResolveLimited(t *testing.T) {
	t.Parallel()
	e := newGatewayEnv(t, gatewayOptions{})
	res := do(t, e.handler, http.MethodPost, "/api/v1/testing/echo", `{"message":"hi"}`, map[string]string{
		"X-Iot-AccessKey": "ak1", "X-Iot-Timestamp": "1", "X-Iot-Nonce": "n", "X-Iot-Signature": "limited",
		"X-Iot-Signature-Version": "v1",
	})
	assert.Equal(t, http.StatusTooManyRequests, res.status, res.raw)
	assert.Equal(t, "RATE_LIMITED", res.body.Reason)
	assert.Zero(t, e.backend.count())
	auth, _, _ := e.metrics.snapshot()
	assert.Empty(t, auth, "限流结果不计入认证结果")
}

func TestGatewayRoutingErrors(t *testing.T) {
	t.Parallel()
	e := newGatewayEnv(t, gatewayOptions{})
	// 路由已注册但不在路由表中：实现缺陷，fail closed
	res := do(t, e.handler, http.MethodPost, "/api/v1/testing/fail", `{"code":3}`, nil)
	assert.Equal(t, http.StatusInternalServerError, res.status, res.raw)
	assert.Equal(t, "INTERNAL", res.body.Reason)

	// form POST 到只有 GET 的路由：405，不进入认证中间件
	r := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/testing/public-echo/x",
		strings.NewReader("a=b"))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	w := httptest.NewRecorder()
	e.handler.ServeHTTP(w, r)
	assert.Equal(t, http.StatusMethodNotAllowed, w.Code, w.Body.String())
	assert.Contains(t, w.Body.String(), "METHOD_NOT_ALLOWED")

	res = do(t, e.handler, http.MethodGet, "/api/v1/testing/nope", "", nil)
	assert.Equal(t, http.StatusNotFound, res.status)
	assert.Equal(t, "ROUTE_NOT_FOUND", res.body.Reason)
	assert.Zero(t, e.backend.count())
	auth, _, _ := e.metrics.snapshot()
	assert.Empty(t, auth, "路由错误不计认证结果")
}

func TestGatewayTimeout(t *testing.T) {
	t.Parallel()
	e := newGatewayEnv(t, gatewayOptions{block: true, timeout: 200 * time.Millisecond})
	res := do(t, e.handler, http.MethodPost, "/api/v1/testing/echo", `{"message":"hi"}`,
		map[string]string{"Authorization": "Bearer good", "Accept-Language": "en"})
	assert.Equal(t, http.StatusGatewayTimeout, res.status, res.raw)
	assert.Equal(t, "TIMEOUT", res.body.Reason)
	assert.Equal(t, "Request timed out", res.body.Message)
}

func TestGatewayBypassAuthFailsClosed(t *testing.T) {
	t.Parallel()
	e := newGatewayEnv(t, gatewayOptions{})
	// 不经认证中间件直接调用后端连接：TokenSource 没有认证结果，拒绝签发，不发出请求
	_, err := testingv1.NewEchoServiceClient(e.conn).Echo(context.Background(), &testingv1.EchoRequest{Message: "x"})
	require.Error(t, err)
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
	assert.Zero(t, e.backend.count())
	_, _, missing := e.metrics.snapshot()
	assert.Equal(t, 1, missing)
}

func TestNewGatewayMuxValidation(t *testing.T) {
	t.Parallel()
	_, err := NewGatewayMux(GatewayConfig{})
	assert.Error(t, err)
	users, err := biz.NewAuthenticator(fakeVerifier{}, passGuard{})
	require.NoError(t, err)
	valid := GatewayConfig{
		BackendTimeouts: map[string]time.Duration{"t": 5 * time.Second},
		Routes:          echoRoutes(t), Users: users, AccessKeys: fakeAccessKeys{}, Limiter: fakeLimiter{},
		Metrics: &fakeMetrics{}, Clock: clock.Real(),
	}
	_, err = NewGatewayMux(valid)
	assert.NoError(t, err)
	noMetrics := valid
	noMetrics.Metrics = nil
	_, err = NewGatewayMux(noMetrics)
	assert.Error(t, err, "缺少指标时构造即失败，而不是在第一个请求时 panic")
}

func TestNotFound(t *testing.T) {
	t.Parallel()
	res := do(t, NotFound(httpx.ErrorWriter{Domain: "apigw.iot"}), http.MethodGet, "/x", "", nil)
	assert.Equal(t, http.StatusNotFound, res.status)
	assert.Equal(t, errorx.ReasonRouteNotFound, res.body.Reason)
}

func TestBearerToken(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"Bearer abc":   "abc",
		"bearer  abc ": "abc",
		"Basic abc":    "",
		"Bearer":       "",
		"":             "",
	}
	for in, want := range cases {
		assert.Equal(t, want, bearerToken(in), in)
	}
}
