package httpx_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	testingv1 "github.com/linxin2429/Starling/api/gen/go/iot/testing/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/httpx"
)

// countingEcho 记录 PublicEcho（只注册了 GET）的调用次数，并设置 header / trailer metadata。
type countingEcho struct {
	testingv1.UnimplementedEchoServiceServer
	publicCalls atomic.Int32
	echoCalls   atomic.Int32
	routes      chan string
}

func (c *countingEcho) PublicEcho(ctx context.Context, req *testingv1.PublicEchoRequest,
) (*testingv1.PublicEchoResponse, error) {
	c.publicCalls.Add(1)
	_ = grpc.SetHeader(ctx, metadata.Pairs("x-backend-header", "secret"))   // 测试替身：失败不影响断言
	_ = grpc.SetTrailer(ctx, metadata.Pairs("x-backend-trailer", "secret")) // 测试替身：失败不影响断言
	c.routes <- httpx.GatewayRoute(ctx)
	return &testingv1.PublicEchoResponse{Message: req.GetMessage()}, nil
}

func (c *countingEcho) Echo(context.Context, *testingv1.EchoRequest) (*testingv1.EchoResponse, error) {
	c.echoCalls.Add(1)
	return &testingv1.EchoResponse{}, nil
}

func newGateway(t *testing.T, impl testingv1.EchoServiceServer, mws ...httpx.Middleware) http.Handler {
	t.Helper()
	mux := runtime.NewServeMux(httpx.GatewayOptions(httpx.ErrorWriter{Domain: "testing.iot"})...)
	require.NoError(t, testingv1.RegisterEchoServiceHandlerServer(context.Background(), mux, impl))
	return httpx.Chain(mux, mws...)
}

func TestGatewayMethodCannotBeRewritten(t *testing.T) {
	t.Parallel()
	impl := &countingEcho{routes: make(chan string, 4)}
	h := newGateway(t, impl)

	tests := []struct {
		name    string
		method  string
		target  string
		body    string
		headers map[string]string
	}{
		{
			name: "form POST 到只有 GET 的路径", method: http.MethodPost, target: "/api/v1/testing/public-echo/hello",
			body: "message=x", headers: map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
		},
		{
			name: "X-HTTP-Method-Override 不改写方法", method: http.MethodPost, target: "/api/v1/testing/public-echo/hello",
			body: "message=x", headers: map[string]string{
				"Content-Type": "application/x-www-form-urlencoded", "X-HTTP-Method-Override": "GET",
			},
		},
		{
			name: "DELETE 到只有 POST 的路径", method: http.MethodDelete, target: "/api/v1/testing/echo",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := do(t, h, tt.method, tt.target, tt.body, tt.headers)
			assert.Equal(t, http.StatusMethodNotAllowed, rec.Code, rec.Body.String())
			body := decodeError(t, rec)
			assert.Equal(t, errorx.ReasonMethodNotAllowed, body.Reason)
			assert.Equal(t, http.StatusMethodNotAllowed, body.Code)
		})
	}
	assert.Zero(t, impl.publicCalls.Load(), "GET handler 不得被调用")
	assert.Zero(t, impl.echoCalls.Load())

	rec := do(t, h, http.MethodGet, "/api/v1/testing/public-echo/hello", "", nil)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Equal(t, int32(1), impl.publicCalls.Load())
	assert.Equal(t, "/api/v1/testing/public-echo/{message}", <-impl.routes, "GatewayRoute 返回路由模板")
	for k := range rec.Header() {
		assert.NotContains(t, strings.ToLower(k), "backend", "后端 header metadata 不得回给客户端：%s", k)
	}
}

func TestGatewayDropsBackendTrailers(t *testing.T) {
	t.Parallel()
	impl := &countingEcho{routes: make(chan string, 1)}
	h := newGateway(t, impl)

	// grpc-gateway 只在请求带 TE: trailers 时转发 trailer；带上它才能证明 OutgoingTrailerMatcher 拒绝了后端 trailer metadata。
	rec := do(t, h, http.MethodGet, "/api/v1/testing/public-echo/hello", "", map[string]string{"TE": "trailers"})
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Equal(t, "/api/v1/testing/public-echo/{message}", <-impl.routes)
	assert.Empty(t, rec.Header().Values("Trailer"), "不得声明后端 trailer")
	for k := range rec.Header() {
		assert.NotContains(t, strings.ToLower(k), "backend", "后端 trailer metadata 不得回给客户端：%s", k)
	}
	assert.Empty(t, rec.Result().Trailer)
}

// unavailableEcho 的 Echo 返回不带 ErrorInfo 的 status，模拟后端不可达时 gRPC 库产生的错误（原文含内部地址）。
type unavailableEcho struct {
	testingv1.UnimplementedEchoServiceServer
}

func (unavailableEcho) Echo(context.Context, *testingv1.EchoRequest) (*testingv1.EchoResponse, error) {
	return nil, status.Error(codes.Unavailable,
		"connection error: desc = \"transport: Error while dialing: dial tcp 10.1.2.3:9000: connect: connection refused\"")
}

func TestGatewayHidesLocalStatusMessage(t *testing.T) {
	t.Parallel()
	catalog := errorx.NewCatalog()
	catalog.Register(errorx.LangEnUS, map[string]string{errorx.ReasonInternal: "Internal error"})
	mux := runtime.NewServeMux(httpx.GatewayOptions(httpx.ErrorWriter{Catalog: catalog, Domain: "testing.iot"})...)
	require.NoError(t, testingv1.RegisterEchoServiceHandlerServer(context.Background(), mux, unavailableEcho{}))

	for _, lang := range []string{"zh-CN", "en"} {
		t.Run(lang, func(t *testing.T) {
			t.Parallel()
			rec := do(t, mux, http.MethodPost, "/api/v1/testing/echo", `{}`, map[string]string{"Accept-Language": lang})
			assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
			assert.NotContains(t, rec.Body.String(), "10.1.2.3", "gRPC 原文中的内部地址不得回给客户端")
			body := decodeError(t, rec)
			assert.Equal(t, "UNAVAILABLE", body.Reason)
			assert.NotEmpty(t, body.Message)
		})
	}
}

func TestGatewayRoutingErrors(t *testing.T) {
	t.Parallel()
	var logs strings.Builder
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	h := newGateway(t, &countingEcho{routes: make(chan string, 1)}, httpx.AccessLog(logger, slog.LevelInfo))

	rec := do(t, h, http.MethodGet, "/api/v1/nothing", "", nil)
	assert.Equal(t, http.StatusNotFound, rec.Code)
	assert.Equal(t, errorx.ReasonRouteNotFound, decodeError(t, rec).Reason)

	rec = do(t, h, http.MethodPost, "/api/v1/testing/echo", "{bad", nil)
	assert.Equal(t, http.StatusBadRequest, rec.Code)

	assert.Contains(t, logs.String(), `"error_reason":"ROUTE_NOT_FOUND"`)
	assert.Contains(t, logs.String(), `"msg":"HTTP 请求被拒绝"`)
	assert.Contains(t, logs.String(), `"level":"INFO"`, "404 / 400 记 INFO")
	assert.NotContains(t, logs.String(), `"level":"WARN"`)
}

// 正文是完整的 JSON 但其后还有内容时，请求不得到达服务。
func TestGatewayBodyTrailingData(t *testing.T) {
	t.Parallel()
	impl := &countingEcho{routes: make(chan string, 1)}
	h := newGateway(t, impl)
	for _, body := range []string{`{} {}`, `{}x`, `{}]`} {
		rec := do(t, h, http.MethodPost, "/api/v1/testing/echo", body, nil)
		assert.Equal(t, http.StatusBadRequest, rec.Code, body)
	}
	assert.Zero(t, impl.echoCalls.Load())

	rec := do(t, h, http.MethodPost, "/api/v1/testing/echo", "{} \r\n", nil)
	assert.Equal(t, http.StatusOK, rec.Code, "正文之后可以有空白")
}

func TestGatewayBodyTooLarge(t *testing.T) {
	t.Parallel()
	impl := &countingEcho{routes: make(chan string, 1)}
	h := newGateway(t, impl, httpx.BodyLimit(16))

	rec := do(t, h, http.MethodPost, "/api/v1/testing/echo", `{"message":"`+strings.Repeat("x", 64)+`"}`, nil)
	assert.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, rec.Body.String())
	body := decodeError(t, rec)
	assert.Equal(t, errorx.ReasonRequestBodyTooLarge, body.Reason)
	info, ok := body.Details[0].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, map[string]any{"limit_bytes": "16"}, info["metadata"])
	assert.Zero(t, impl.echoCalls.Load())

	rec = do(t, h, http.MethodPost, "/api/v1/testing/echo", `{}`, nil)
	assert.Equal(t, http.StatusOK, rec.Code, "未超限的请求不受影响")
}

func TestBodyTooLarge(t *testing.T) {
	t.Parallel()
	limit, exceeded := httpx.BodyTooLarge(context.Background())
	assert.Zero(t, limit)
	assert.False(t, exceeded, "没有 BodyLimit 时不超限")

	ew := httpx.ErrorWriter{Domain: "testing.iot"}
	h := httpx.BodyLimit(4)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, err := io.ReadAll(r.Body)
		limit, exceeded := httpx.BodyTooLarge(r.Context())
		assert.Equal(t, int64(4), limit)
		if err != nil {
			assert.True(t, exceeded)
			// 读取方把超限错误包装成其他错误（如 AK/SK 读体失败）时仍输出 413。
			ew.Write(w, r, errorx.Internal(errorx.ReasonInternal, "读取请求体失败").WithCause(err))
			return
		}
		assert.False(t, exceeded)
		w.WriteHeader(http.StatusNoContent)
	}))
	rec := do(t, h, http.MethodPost, "/", "12345678", nil)
	assert.Equal(t, http.StatusRequestEntityTooLarge, rec.Code)
	assert.Equal(t, errorx.ReasonRequestBodyTooLarge, decodeError(t, rec).Reason)
	assert.Equal(t, http.StatusNoContent, do(t, h, http.MethodPost, "/", "1234", nil).Code)
}
