package httpx_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	testingv1 "github.com/linxin2429/Starling/api/gen/go/iot/testing/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/httpx"
)

func discard() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func do(t *testing.T, h http.Handler, method, target, body string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequestWithContext(context.Background(), method, target, strings.NewReader(body))
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func decodeError(t *testing.T, rec *httptest.ResponseRecorder) httpx.ErrorBody {
	t.Helper()
	var body httpx.ErrorBody
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body), rec.Body.String())
	return body
}

func TestRequestIDAndRecover(t *testing.T) {
	t.Parallel()
	ew := httpx.ErrorWriter{Domain: "test.iot"}
	h := httpx.Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/panic" {
			panic("boom")
		}
		_, _ = w.Write([]byte(httpx.RequestIDFrom(r.Context())))
	}), httpx.RequestID(), httpx.Recover(discard(), ew))

	rec := do(t, h, http.MethodGet, "/", "", map[string]string{httpx.HeaderRequestID: "abc-123"})
	assert.Equal(t, "abc-123", rec.Body.String())
	assert.Equal(t, "abc-123", rec.Header().Get(httpx.HeaderRequestID))

	rec = do(t, h, http.MethodGet, "/", "", map[string]string{httpx.HeaderRequestID: "bad id\nwith newline"})
	assert.NotContains(t, rec.Body.String(), "newline", "非法请求 ID 被替换")
	assert.Len(t, rec.Body.String(), 36)

	rec = do(t, h, http.MethodGet, "/panic", "", nil)
	assert.Equal(t, http.StatusInternalServerError, rec.Code)
	body := decodeError(t, rec)
	assert.Equal(t, errorx.ReasonInternal, body.Reason)
	assert.NotEmpty(t, body.RequestID)
}

func TestRecoverRethrowsAbortHandler(t *testing.T) {
	t.Parallel()
	h := httpx.Recover(discard(), httpx.ErrorWriter{})(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic(http.ErrAbortHandler)
	}))
	assert.PanicsWithValue(t, http.ErrAbortHandler, func() { do(t, h, http.MethodGet, "/", "", nil) })
}

func TestServeMuxRouteWithAccessLogOnly(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	mux := http.NewServeMux()
	mux.Handle("GET /items/{id}", httpx.ServeMuxRoute(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "42", r.PathValue("id"))
		w.WriteHeader(http.StatusNoContent)
	})))
	h := httpx.Chain(mux, httpx.AccessLog(logger, slog.LevelInfo))
	do(t, h, http.MethodGet, "/items/42", "", nil)
	assert.Contains(t, logs.String(), `"route":"/items/{id}"`)
}

func TestAccessLogAndMetrics(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	reg := prometheus.NewRegistry()
	mw, err := httpx.Metrics(reg, "api")
	require.NoError(t, err)
	_, err = httpx.Metrics(reg, "api")
	require.Error(t, err, "重复注册应报错")

	mux := http.NewServeMux()
	mux.HandleFunc("GET /items/{id}", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("GET /boom", func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "x", http.StatusBadGateway) })
	mux.HandleFunc("GET /bad", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusUnauthorized) })
	h := httpx.Chain(mux, mw, httpx.AccessLog(logger, slog.LevelInfo))

	do(t, h, http.MethodGet, "/items/1", "", nil)
	do(t, h, http.MethodGet, "/items/2", "", nil)
	do(t, h, http.MethodGet, "/boom", "", nil)
	do(t, h, http.MethodGet, "/bad", "", nil)

	count, err := testutil.GatherAndCount(reg, "iot_http_requests_total")
	require.NoError(t, err)
	assert.Equal(t, 3, count, "按路由模板聚合：/items/{id}、/boom、/bad")
	assert.Contains(t, logs.String(), `"route":"GET /items/{id}"`)
	assert.Contains(t, logs.String(), `"level":"ERROR"`)
	assert.Contains(t, logs.String(), `"level":"WARN"`)
	assert.Contains(t, logs.String(), `"level":"INFO"`, "成功请求按 successLevel 记录")
}

func TestCORSAndSecurity(t *testing.T) {
	t.Parallel()
	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	h := httpx.Chain(ok, httpx.SecurityHeaders(), httpx.CORS(httpx.CORSConfig{
		AllowedOrigins: []string{"https://console.example.com"}, AllowCredentials: true, MaxAge: time.Hour,
	}))

	rec := do(t, h, http.MethodOptions, "/", "", map[string]string{
		"Origin": "https://console.example.com", "Access-Control-Request-Method": "POST",
	})
	assert.Equal(t, http.StatusNoContent, rec.Code)
	assert.Equal(t, "https://console.example.com", rec.Header().Get("Access-Control-Allow-Origin"))
	assert.Equal(t, "true", rec.Header().Get("Access-Control-Allow-Credentials"))
	assert.Equal(t, "3600", rec.Header().Get("Access-Control-Max-Age"))

	rec = do(t, h, http.MethodGet, "/", "", map[string]string{"Origin": "https://evil.example.com"})
	assert.Empty(t, rec.Header().Get("Access-Control-Allow-Origin"), "未授权来源不返回 CORS 头")
	assert.Equal(t, "nosniff", rec.Header().Get("X-Content-Type-Options"))

	star := httpx.CORS(httpx.CORSConfig{AllowedOrigins: []string{"*"}})(ok)
	rec = do(t, star, http.MethodGet, "/", "", map[string]string{"Origin": "https://any.example.com"})
	assert.Equal(t, "*", rec.Header().Get("Access-Control-Allow-Origin"))

	rec = do(t, h, http.MethodGet, "/", "", map[string]string{"Origin": "https://console.example.com"})
	assert.Equal(t, httpx.HeaderRequestID, rec.Header().Get("Access-Control-Expose-Headers"), "默认只暴露 X-Request-Id")
	exposed := httpx.CORS(httpx.CORSConfig{
		AllowedOrigins: []string{"https://console.example.com"},
		ExposedHeaders: []string{httpx.HeaderRequestID, "Retry-After", "Idempotent-Replayed"},
	})(ok)
	rec = do(t, exposed, http.MethodGet, "/", "", map[string]string{"Origin": "https://console.example.com"})
	assert.Equal(t, "X-Request-Id, Retry-After, Idempotent-Replayed", rec.Header().Get("Access-Control-Expose-Headers"))
}

func TestErrorWriter(t *testing.T) {
	t.Parallel()
	catalog := errorx.NewCatalog()
	catalog.Register(errorx.LangEnUS, map[string]string{"DEVICE_NOT_FOUND": "device {id} not found"})
	ew := httpx.ErrorWriter{Catalog: catalog, Domain: "device.iot"}
	write := func(err error, lang string) httpx.ErrorBody {
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { ew.Write(w, r, err) })
		return decodeError(t, do(t, h, http.MethodGet, "/", "", map[string]string{"Accept-Language": lang}))
	}

	body := write(errorx.NotFound("DEVICE_NOT_FOUND", "设备不存在").WithMetadata("id", "d1"), "en-US")
	assert.Equal(t, http.StatusNotFound, body.Code)
	assert.Equal(t, "device d1 not found", body.Message)
	assert.Len(t, body.Details, 1)

	body = write(errorx.InvalidArgument(errorx.ReasonInvalidArgument, "参数错误").
		WithMetadata("field.name", "必填", "field.age", "须为正数", "hint", "x"), "fr")
	assert.Equal(t, "参数错误", body.Message, "不支持的语言回退默认消息")
	require.Len(t, body.Details, 2, "ErrorInfo + BadRequest")

	body = write(errorx.Internal("DB_DOWN", "连接 10.0.0.1 失败"), "")
	assert.Equal(t, "DB_DOWN", body.Reason)
	assert.NotContains(t, body.Message, "10.0.0.1")

	body = write(nil, "")
	assert.Equal(t, http.StatusInternalServerError, body.Code)
}

type echoImpl struct {
	testingv1.UnimplementedEchoServiceServer
}

func (echoImpl) PublicEcho(ctx context.Context, req *testingv1.PublicEchoRequest) (*testingv1.PublicEchoResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	// 若伪造的主体头被转发，这里会回显出来
	return &testingv1.PublicEchoResponse{Message: req.GetMessage(), PrincipalId: strings.Join(md.Get(grpcx.HeaderPrincipal), ",")}, nil
}

func (echoImpl) Fail(_ context.Context, req *testingv1.FailRequest) (*testingv1.FailResponse, error) {
	return nil, errorx.New(errorx.Code(req.GetCode()), req.GetReason(), "失败")
}

func TestGatewayMux(t *testing.T) {
	t.Parallel()
	ew := httpx.ErrorWriter{Domain: "testing.iot"}
	mux := runtime.NewServeMux(httpx.GatewayOptions(ew)...)
	require.NoError(t, testingv1.RegisterEchoServiceHandlerServer(context.Background(), mux, echoImpl{}))
	reg := prometheus.NewRegistry()
	metricsMW, err := httpx.Metrics(reg, "gw")
	require.NoError(t, err)
	h := httpx.Chain(mux, httpx.RequestID(), metricsMW, httpx.Tracing("gw"))

	rec := do(t, h, http.MethodGet, "/api/v1/testing/public-echo/hello", "", map[string]string{
		"Grpc-Metadata-X-Iot-Principal": "forged", "X-Iot-Principal": "forged",
	})
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var resp map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	assert.Equal(t, "hello", resp["message"])
	assert.Empty(t, resp["principalId"], "伪造的主体头不得转发到后端")

	rec = do(t, h, http.MethodPost, "/api/v1/testing/fail", `{"code":5,"reason":"DEVICE_NOT_FOUND"}`, nil)
	assert.Equal(t, http.StatusNotFound, rec.Code)
	assert.Equal(t, "DEVICE_NOT_FOUND", decodeError(t, rec).Reason)

	rec = do(t, h, http.MethodGet, "/api/v1/nothing", "", nil)
	assert.Equal(t, http.StatusNotFound, rec.Code)
	assert.Equal(t, "ROUTE_NOT_FOUND", decodeError(t, rec).Reason)

	rec = do(t, h, http.MethodDelete, "/api/v1/testing/fail", "", nil)
	assert.Equal(t, http.StatusMethodNotAllowed, rec.Code, "路径存在但方法不允许应返回 405")
	assert.Equal(t, "METHOD_NOT_ALLOWED", decodeError(t, rec).Reason)

	rec = do(t, h, http.MethodPost, "/api/v1/testing/fail", `{bad json`, nil)
	assert.Equal(t, http.StatusBadRequest, rec.Code)

	count, err := testutil.GatherAndCount(reg, "iot_http_requests_total")
	require.NoError(t, err)
	assert.Positive(t, count)
}

func TestIncomingHeaderMatcher(t *testing.T) {
	t.Parallel()
	tests := []struct {
		header string
		want   string
		ok     bool
	}{
		{header: "X-Request-Id", want: grpcx.HeaderRequestID, ok: true},
		{header: "Accept-Language", want: grpcx.HeaderAcceptLanguage, ok: true},
		{header: "If-Match", want: "if-match", ok: true},
		// apigw 自身处理（代租户改写主体、幂等），不得转发给后端（apigw 设计 D3、第 8.3 节）
		{header: "X-Tenant-Id"},
		{header: "Idempotency-Key"},
		// 主体令牌只能由 apigw 认证后注入
		{header: "X-Iot-Principal"},
		{header: "Authorization"},
	}
	for _, tt := range tests {
		t.Run(tt.header, func(t *testing.T) {
			t.Parallel()
			got, ok := httpx.IncomingHeaderMatcher(tt.header)
			assert.Equal(t, tt.ok, ok)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestServerLifecycle(t *testing.T) {
	t.Parallel()
	cfg := httpx.DefaultServerConfig()
	cfg.Addr = "127.0.0.1:0"
	srv := httpx.NewServer("api", cfg, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("pong"))
	}), discard())
	assert.Equal(t, "http-api", srv.Name())
	assert.Empty(t, srv.Addr())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx) }()
	require.Eventually(t, func() bool { return srv.Addr() != "" }, 5*time.Second, 5*time.Millisecond)

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+srv.Addr(), http.NoBody)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	b, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	assert.Equal(t, "pong", string(b))

	cancel()
	require.NoError(t, <-done)

	bad := httpx.DefaultServerConfig()
	bad.Addr = "256.0.0.1:1"
	require.Error(t, httpx.NewServer("bad", bad, http.NotFoundHandler(), discard()).Run(context.Background()))
}
