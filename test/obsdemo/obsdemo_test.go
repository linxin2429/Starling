package obsdemo

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	testingv1 "github.com/linxin2429/Starling/api/gen/go/iot/testing/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/app/cli"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/principal"
)

const testToken = "test-obsdemo-token-0123456789"

// syncBuffer 是并发安全的日志缓冲区。
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func testConfig() Config {
	cfg := DefaultConfig()
	cfg.App.Admin.Addr = "127.0.0.1:0"
	cfg.App.Shutdown.DrainDelay = 0
	cfg.GRPC.Addr = "127.0.0.1:0"
	cfg.HTTP.Addr = "127.0.0.1:0"
	cfg.Demo.APIToken = testToken
	return cfg
}

// startServer 启动示例服务并等待就绪，用例结束时取消 ctx 并等待退出。管理端口先于就绪标记打开，不能只等端口。
func startServer(t *testing.T) (*Server, *syncBuffer) {
	t.Helper()
	logs := &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	s, err := New(ctx, testConfig(), app.WithLogWriter(logs), app.WithoutDefaultLogger())
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
	})
	require.Eventually(t, func() bool {
		return s.AdminAddr() != "" && s.app.Health().Readiness(t.Context()).Up()
	}, 5*time.Second, 5*time.Millisecond)
	return s, logs
}

func doHTTP(t *testing.T, method, url, body string, headers map[string]string) (int, map[string]any) {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), method, url, strings.NewReader(body))
	require.NoError(t, err)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	out := map[string]any{}
	if len(raw) > 0 && raw[0] == '{' {
		require.NoError(t, json.Unmarshal(raw, &out), string(raw))
	}
	return resp.StatusCode, out
}

func TestServerREST(t *testing.T) {
	t.Parallel()
	s, logs := startServer(t)
	base := "http://" + s.HTTPAddr()
	bearer := map[string]string{"Authorization": "Bearer " + testToken}

	tests := []struct {
		name       string
		method     string
		path       string
		body       string
		headers    map[string]string
		wantStatus int
		want       map[string]any
	}{
		{
			"匿名回显", http.MethodGet, "/api/v1/testing/public-echo/hello", "", nil, http.StatusOK,
			map[string]any{"message": "hello", "principalId": ""},
		},
		{
			"匿名回显携带令牌时返回主体", http.MethodGet, "/api/v1/testing/public-echo/hello", "", bearer, http.StatusOK,
			map[string]any{"principalId": "obsdemo-user"},
		},
		{
			"伪造主体头不被转发", http.MethodGet, "/api/v1/testing/public-echo/x", "",
			map[string]string{"Grpc-Metadata-X-Iot-Principal": "forged", "X-Iot-Principal": "forged"},
			http.StatusOK,
			map[string]any{"principalId": ""},
		},
		{
			"带令牌回显", http.MethodPost, "/api/v1/testing/echo", `{"message":"hi"}`, bearer, http.StatusOK,
			map[string]any{"message": "hi", "principalId": "obsdemo-user", "tenantId": DefaultConfig().Demo.TenantID},
		},
		{
			"缺少令牌", http.MethodPost, "/api/v1/testing/echo", `{"message":"hi"}`, nil, http.StatusUnauthorized,
			map[string]any{"reason": errorx.ReasonUnauthenticated},
		},
		{
			"令牌错误", http.MethodPost, "/api/v1/testing/echo", `{"message":"hi"}`,
			map[string]string{"Authorization": "Bearer wrong"},
			http.StatusUnauthorized,
			map[string]any{"reason": errorx.ReasonUnauthenticated},
		},
		{
			"非 Bearer 认证", http.MethodPost, "/api/v1/testing/echo", `{"message":"hi"}`,
			map[string]string{"Authorization": "Basic eDp5"},
			http.StatusUnauthorized, nil,
		},
		{
			"参数校验失败", http.MethodPost, "/api/v1/testing/echo", `{"message":"01234567890123456"}`, bearer,
			http.StatusBadRequest,
			map[string]any{"reason": errorx.ReasonInvalidArgument},
		},
		{
			"按请求返回错误", http.MethodPost, "/api/v1/testing/fail", `{"code":5,"reason":"DEVICE_NOT_FOUND"}`, nil,
			http.StatusNotFound,
			map[string]any{"reason": "DEVICE_NOT_FOUND"},
		},
		{
			"默认错误原因", http.MethodPost, "/api/v1/testing/fail", `{"code":14}`, nil,
			http.StatusServiceUnavailable,
			map[string]any{"reason": ReasonRequestedFailure},
		},
		{"错误码越界", http.MethodPost, "/api/v1/testing/fail", `{"code":0}`, nil, http.StatusBadRequest, nil},
		{
			"错误原因格式非法", http.MethodPost, "/api/v1/testing/fail", `{"code":5,"reason":"bad"}`, nil,
			http.StatusBadRequest, nil,
		},
		{
			"panic 被恢复为内部错误", http.MethodPost, "/api/v1/testing/fail", `{"panic":true}`, nil,
			http.StatusInternalServerError,
			map[string]any{"reason": errorx.ReasonInternal},
		},
		{
			"路由不存在", http.MethodGet, "/api/v1/nothing", "", nil, http.StatusNotFound,
			map[string]any{"reason": "ROUTE_NOT_FOUND"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			status, body := doHTTP(t, tt.method, base+tt.path, tt.body, tt.headers)
			require.Equal(t, tt.wantStatus, status, body)
			for k, v := range tt.want {
				assert.Equal(t, v, body[k], k)
			}
		})
	}

	// 指标：gRPC、HTTP 标准指标与业务指标均已导出（OpenMetrics）
	_, _ = doHTTP(t, http.MethodGet, base+"/api/v1/testing/public-echo/metrics", "", nil)
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+s.AdminAddr()+"/metrics",
		http.NoBody)
	require.NoError(t, err)
	req.Header.Set("Accept", "application/openmetrics-text")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	for _, want := range []string{
		`grpc_server_handling_seconds_bucket{grpc_method="PublicEcho"`,
		`iot_http_request_duration_seconds_bucket{method="GET",route="/api/v1/testing/public-echo/{message}"`,
		`iot_obsdemo_echo_requests_total{method="Echo",result="ok"}`,
		`iot_obsdemo_echo_duration_seconds_bucket{method="Fail"`,
	} {
		assert.Contains(t, string(raw), want)
	}
	assert.Contains(t, logs.String(), "示例服务处理回显请求")
	assert.Contains(t, logs.String(), `"route":"/api/v1/testing/echo"`, "访问日志带路由模板")
}

func TestServerGRPCAuthRules(t *testing.T) {
	t.Parallel()
	s, _ := startServer(t)
	conn, err := grpcx.Dial(grpcx.DefaultClientConfig(s.GRPCAddr()), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	c := testingv1.NewEchoServiceClient(conn)
	ctx := context.Background()

	_, err = c.InternalEcho(ctx, &testingv1.InternalEchoRequest{Message: "x"})
	assert.True(t, errorx.IsCode(err, errorx.CodeUnauthenticated), "内部方法需要凭据：%v", err)
	_, err = c.UndeclaredEcho(ctx, &testingv1.UndeclaredEchoRequest{Message: "x"})
	assert.True(t, errorx.IsCode(err, errorx.CodePermissionDenied), "未声明访问规则的方法被拒绝：%v", err)
	resp, err := c.PublicEcho(ctx, &testingv1.PublicEchoRequest{Message: "grpc"})
	require.NoError(t, err)
	assert.Equal(t, "grpc", resp.GetMessage())
}

func TestNewFailsOnPortConflict(t *testing.T) {
	t.Parallel()
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	tests := []struct {
		name string
		mut  func(*Config)
	}{
		{"gRPC 端口冲突", func(c *Config) { c.GRPC.Addr = ln.Addr().String() }},
		{"HTTP 端口冲突", func(c *Config) { c.HTTP.Addr = ln.Addr().String() }},
		{"配置非法", func(c *Config) { c.App.Env = "bad" }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := testConfig()
			tt.mut(&cfg)
			_, err := New(context.Background(), cfg, app.WithLogWriter(io.Discard), app.WithoutDefaultLogger())
			require.Error(t, err)
		})
	}

	t.Run("装配失败后已监听的端口被释放", func(t *testing.T) {
		grpcAddr := freeAddr(t)
		cfg := testConfig()
		cfg.GRPC.Addr = grpcAddr
		cfg.HTTP.Addr = ln.Addr().String()
		_, err := New(context.Background(), cfg, app.WithLogWriter(io.Discard), app.WithoutDefaultLogger())
		require.Error(t, err)
		again, err := lc.Listen(context.Background(), "tcp", grpcAddr)
		require.NoError(t, err, "gRPC 端口应已关闭")
		require.NoError(t, again.Close())
	})
}

// freeAddr 返回一个当前空闲的回环地址（监听后立即关闭）。
func freeAddr(t *testing.T) string {
	t.Helper()
	var lc net.ListenConfig
	l, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())
	return addr
}

// TestEchoExemplarAndTraceLog 校验业务处理：创建子 span，业务指标附带当前 trace 的 exemplar，日志带 trace_id。
func TestEchoExemplarAndTraceLog(t *testing.T) {
	t.Parallel()
	spans := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans), sdktrace.WithSampler(sdktrace.AlwaysSample()))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	logs := &syncBuffer{}
	logger, _, err := log.New(log.Config{Level: "info", Format: "json"}, logs)
	require.NoError(t, err)
	reg := prometheus.NewRegistry()
	em, err := newEchoMetrics(reg)
	require.NoError(t, err)
	_, err = newEchoMetrics(reg)
	require.Error(t, err, "重复注册应失败")
	srv := &echoServer{logger: logger, tracer: tp.Tracer("test"), clock: clock.NewFake(time.Unix(0, 0)), metrics: em}

	ctx, root := tp.Tracer("test").Start(context.Background(), "root")
	ctx = principal.WithPrincipal(ctx, &principal.Principal{Type: principal.TypeUser, ID: "u1", TenantID: "t1"})
	traceID := root.SpanContext().TraceID().String()

	tests := []struct {
		name    string
		call    func() error
		method  string
		wantErr bool
	}{
		{"Echo", func() error {
			resp, err := srv.Echo(ctx, &testingv1.EchoRequest{Message: "m"})
			assert.Equal(t, "t1", resp.GetTenantId())
			return err
		}, methodEcho, false},
		{"InternalEcho", func() error {
			_, err := srv.InternalEcho(ctx, &testingv1.InternalEchoRequest{Message: "m"})
			return err
		}, methodInternalEcho, false},
		{"UndeclaredEcho", func() error {
			_, err := srv.UndeclaredEcho(ctx, &testingv1.UndeclaredEchoRequest{Message: "m"})
			return err
		}, methodUndeclared, false},
		{"Fail", func() error {
			_, err := srv.Fail(ctx, &testingv1.FailRequest{Code: int32(errorx.CodeAborted)})
			return err
		}, methodFail, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.call()
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, traceID, exemplar(t, reg, "iot_obsdemo_echo_duration_seconds", tt.method))
		})
	}
	root.End()
	require.Len(t, spans.Ended(), len(tests)+1)
	assert.Equal(t, "obsdemo.Echo", spans.Ended()[0].Name())
	assert.Contains(t, logs.String(), `"trace_id":"`+traceID+`"`)
}

// TestFailPanicRecordsObservability 校验 fn panic 时：panic 原样向上传播（交由 grpcx Recover），
// 但业务 span 已标记错误状态，result="error" 计数、耗时直方图与业务日志仍被记录。
func TestFailPanicRecordsObservability(t *testing.T) {
	t.Parallel()
	spans := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans), sdktrace.WithSampler(sdktrace.AlwaysSample()))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	logs := &syncBuffer{}
	logger, _, err := log.New(log.Config{Level: "info", Format: "json"}, logs)
	require.NoError(t, err)
	reg := prometheus.NewRegistry()
	em, err := newEchoMetrics(reg)
	require.NoError(t, err)
	srv := &echoServer{logger: logger, tracer: tp.Tracer("test"), clock: clock.NewFake(time.Unix(0, 0)), metrics: em}

	ctx, root := tp.Tracer("test").Start(context.Background(), "root")
	traceID := root.SpanContext().TraceID().String()
	assert.PanicsWithValue(t, "obsdemo: 按请求触发 panic", func() {
		_, _ = srv.Fail(ctx, &testingv1.FailRequest{Panic: true})
	})
	root.End()

	require.Len(t, spans.Ended(), 2)
	biz := spans.Ended()[0]
	assert.Equal(t, "obsdemo.Fail", biz.Name())
	assert.Equal(t, codes.Error, biz.Status().Code)
	assert.InDelta(t, 1.0, testutil.ToFloat64(em.requests.WithLabelValues(methodFail, "error")), 0)
	assert.InDelta(t, 0.0, testutil.ToFloat64(em.requests.WithLabelValues(methodFail, "ok")), 0)
	assert.Equal(t, traceID, exemplar(t, reg, "iot_obsdemo_echo_duration_seconds", methodFail))
	assert.Contains(t, logs.String(), `"panic":true`)
}

func exemplar(t *testing.T, reg *prometheus.Registry, name, method string) string {
	t.Helper()
	mfs, err := reg.Gather()
	require.NoError(t, err)
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			if !hasLabel(m.GetLabel(), "method", method) {
				continue
			}
			for _, b := range m.GetHistogram().GetBucket() {
				for _, lp := range b.GetExemplar().GetLabel() {
					if lp.GetName() == "trace_id" {
						return lp.GetValue()
					}
				}
			}
		}
	}
	return ""
}

func hasLabel(labels []*dto.LabelPair, name, value string) bool {
	for _, l := range labels {
		if l.GetName() == name && l.GetValue() == value {
			return true
		}
	}
	return false
}

func TestConfig(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		env     []string
		wantErr bool
		check   func(t *testing.T, c Config)
	}{
		{"默认值", nil, false, func(t *testing.T, c Config) {
			assert.Equal(t, Name, c.App.Name)
			assert.InDelta(t, 1.0, c.App.Telemetry.SampleRatio, 0)
			assert.Equal(t, ":9000", c.GRPC.Addr)
			assert.Equal(t, ":8080", c.HTTP.Addr)
		}},
		{
			"环境变量覆盖",
			[]string{"IOT_OBSDEMO_DEMO__API_TOKEN=abc", "IOT_OBSDEMO_HTTP__ADDR=:18080"},
			false,
			func(t *testing.T, c Config) {
				assert.Equal(t, "abc", c.Demo.APIToken)
				assert.Equal(t, ":18080", c.HTTP.Addr)
			},
		},
		{"地址为空", []string{"IOT_OBSDEMO_GRPC__ADDR="}, true, nil},
		{"租户为空", []string{"IOT_OBSDEMO_DEMO__TENANT_ID="}, true, nil},
		{"令牌有效期非法", []string{"IOT_OBSDEMO_DEMO__TOKEN_TTL=0s"}, true, nil},
		{"生产环境拒绝弱令牌", []string{"IOT_OBSDEMO_APP__ENV=prod", "IOT_OBSDEMO_DEMO__API_TOKEN=dev-token"}, true, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			env := tt.env
			c, err := LoadConfig("", conf.WithEnviron(func() []string { return env }))
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			tt.check(t, c)
			assert.False(t, c.IsProd())
		})
	}
}

func TestLoopbackTarget(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		addr net.Addr
		want string
	}{
		{"IPv4 通配", &net.TCPAddr{IP: net.IPv4zero, Port: 9000}, "127.0.0.1:9000"},
		{"IPv6 通配", &net.TCPAddr{IP: net.IPv6unspecified, Port: 9000}, "127.0.0.1:9000"},
		{"未指定 IP", &net.TCPAddr{Port: 9000}, "127.0.0.1:9000"},
		{"具体地址", &net.TCPAddr{IP: net.ParseIP("10.0.0.1"), Port: 9000}, "10.0.0.1:9000"},
		{"非 TCP", &net.UnixAddr{Name: "/run/x.sock", Net: "unix"}, "/run/x.sock"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, loopbackTarget(tt.addr))
		})
	}
}

// TestProbe 用 pkg/app/cli 内置的 probe 子命令探测运行中的示例服务（compose healthcheck 的用法）。
func TestProbe(t *testing.T) {
	t.Parallel()
	s, _ := startServer(t)
	admin := "http://" + s.AdminAddr()
	tests := []struct {
		name    string
		args    []string
		wantErr bool
	}{
		{"就绪", []string{"--url", admin + "/readyz"}, false},
		{"非 2xx", []string{"--url", admin + "/nothing"}, true},
		{"连接失败", []string{"--url", "http://127.0.0.1:1/readyz", "--timeout", "1s"}, true},
		{"地址非法", []string{"--url", "http://[::1"}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cmd := cli.ProbeCommand("")
			cmd.SetArgs(tt.args)
			cmd.SetOut(io.Discard)
			cmd.SetErr(io.Discard)
			err := cmd.ExecuteContext(context.Background())
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
