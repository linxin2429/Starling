package grpcx_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	testingv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/testing/v1"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/grpcx"
	"github.com/dengxinlin/iot-platform/pkg/health"
	"github.com/dengxinlin/iot-platform/pkg/principal"
)

// fakeVerifier 令牌格式：<type>:<tenant>:<id>:<role>，"bad" 表示无效令牌；
// type 为 user、service、app，或 gw（由 apigw 签发的服务主体，IssuedBy 为 apigw）。
type fakeVerifier struct{}

func (fakeVerifier) VerifyPrincipalToken(_ context.Context, token string) (*principal.Principal, error) {
	parts := strings.Split(token, ":")
	if len(parts) != 4 {
		return nil, errors.New("令牌无效")
	}
	p := &principal.Principal{Type: principal.TypeUser, TenantID: parts[1], ID: parts[2], Roles: []string{parts[3]}}
	switch parts[0] {
	case "service":
		p.Type = principal.TypeService
	case "app":
		p.Type = principal.TypeApp
	case "gw":
		p.Type, p.IssuedBy = principal.TypeService, "apigw"
	}
	return p, nil
}

// fakeAuthorizer：reader 角色或内部服务放行。
type fakeAuthorizer struct{}

func (fakeAuthorizer) Authorize(_ context.Context, p *principal.Principal, _ string) error {
	if p.HasRole("reader") || p.IsService() {
		return nil
	}
	return errorx.PermissionDenied(errorx.ReasonPermissionDenied, "无权限")
}

type echoServer struct {
	testingv1.UnimplementedEchoServiceServer
}

func (echoServer) Echo(ctx context.Context, req *testingv1.EchoRequest) (*testingv1.EchoResponse, error) {
	p, _ := principal.From(ctx)
	return &testingv1.EchoResponse{Message: req.GetMessage(), PrincipalId: p.ID, TenantId: p.TenantID}, nil
}

func (echoServer) PublicEcho(ctx context.Context, req *testingv1.PublicEchoRequest,
) (*testingv1.PublicEchoResponse, error) {
	resp := &testingv1.PublicEchoResponse{Message: req.GetMessage()}
	if p, ok := principal.From(ctx); ok {
		resp.PrincipalId = p.ID
	}
	return resp, nil
}

func (echoServer) InternalEcho(_ context.Context, req *testingv1.InternalEchoRequest,
) (*testingv1.InternalEchoResponse, error) {
	return &testingv1.InternalEchoResponse{Message: req.GetMessage()}, nil
}

func (echoServer) UndeclaredEcho(_ context.Context, req *testingv1.UndeclaredEchoRequest,
) (*testingv1.UndeclaredEchoResponse, error) {
	return &testingv1.UndeclaredEchoResponse{Message: req.GetMessage()}, nil
}

func (echoServer) Fail(_ context.Context, req *testingv1.FailRequest) (*testingv1.FailResponse, error) {
	if req.GetPanic() {
		panic("测试 panic")
	}
	return nil, errorx.New(errorx.Code(req.GetCode()), req.GetReason(), "失败原因：数据库主机 10.0.0.1").
		WithMetadata("k", "v")
}

type staticTokens string

func (s staticTokens) Token(context.Context) (string, error) { return string(s), nil }

type env struct {
	client testingv1.EchoServiceClient
	health grpc_health_v1.HealthClient
}

func newEnv(t *testing.T, tokens grpcx.TokenSource) env {
	t.Helper()
	catalog := errorx.NewCatalog()
	catalog.Register(errorx.LangEnUS, map[string]string{errorx.ReasonInvalidArgument: "invalid request"})
	reg := health.NewRegistry(time.Second, 0)
	reg.SetReady(true)
	srv, err := grpcx.NewServer(grpcx.DefaultServerConfig(), grpcx.ServerDeps{
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		Registry:   prometheus.NewRegistry(),
		Health:     reg,
		Verifier:   fakeVerifier{},
		Authorizer: fakeAuthorizer{},
		Catalog:    catalog,
		Domain:     "testing.iot",
	})
	require.NoError(t, err)
	testingv1.RegisterEchoServiceServer(srv.GRPC(), echoServer{})

	ln := bufconn.Listen(1 << 20)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, ln) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
	})

	conn, err := grpcx.Dial(grpcx.DefaultClientConfig("passthrough:///bufnet"), tokens,
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return ln.DialContext(ctx) }))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return env{client: testingv1.NewEchoServiceClient(conn), health: grpc_health_v1.NewHealthClient(conn)}
}

func withToken(token string) context.Context {
	return metadata.AppendToOutgoingContext(context.Background(), grpcx.HeaderPrincipal, token)
}

func TestAuthentication(t *testing.T) {
	t.Parallel()
	e := newEnv(t, nil)
	req := &testingv1.EchoRequest{Message: "hi"}

	_, err := e.client.Echo(context.Background(), req)
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err), "缺少凭据")

	_, err = e.client.Echo(withToken("bad"), req)
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err), "无效凭据")

	_, err = e.client.Echo(withToken("user:t1:u1:viewer"), req)
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), "无权限")

	resp, err := e.client.Echo(withToken("user:t1:u1:reader"), req)
	require.NoError(t, err)
	assert.Equal(t, "u1", resp.GetPrincipalId())
	assert.Equal(t, "t1", resp.GetTenantId())
}

func TestPublicInternalAndUndeclared(t *testing.T) {
	t.Parallel()
	e := newEnv(t, nil)

	pub, err := e.client.PublicEcho(context.Background(), &testingv1.PublicEchoRequest{Message: "x"})
	require.NoError(t, err)
	assert.Empty(t, pub.GetPrincipalId())
	pub, err = e.client.PublicEcho(withToken("user:t1:u9:viewer"), &testingv1.PublicEchoRequest{Message: "x"})
	require.NoError(t, err)
	assert.Equal(t, "u9", pub.GetPrincipalId(), "公开方法也解析有效凭据")
	_, err = e.client.PublicEcho(withToken("bad"), &testingv1.PublicEchoRequest{Message: "x"})
	require.NoError(t, err, "公开方法忽略无效凭据")

	_, err = e.client.InternalEcho(withToken("user:t1:u1:reader"), &testingv1.InternalEchoRequest{Message: "x"})
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), "用户不能调用内部接口")
	_, err = e.client.InternalEcho(withToken("service:t1:rule:svc"), &testingv1.InternalEchoRequest{Message: "x"})
	require.NoError(t, err)

	_, err = e.client.UndeclaredEcho(withToken("service:t1:rule:svc"), &testingv1.UndeclaredEchoRequest{Message: "x"})
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), "未声明规则的方法一律拒绝")
}

// TestDefaultPrincipalTypes 覆盖 API-121：未声明 principal_types 时，internal 方法只允许 SERVICE，其他方法只允许 USER 与 APP。
func TestDefaultPrincipalTypes(t *testing.T) {
	t.Parallel()
	e := newEnv(t, nil)
	tests := []struct {
		name  string
		token string
		call  func(ctx context.Context) error
		want  errorx.Code
	}{
		{name: "普通方法允许用户", token: "user:t1:u1:reader", want: errorx.CodeOK, call: func(ctx context.Context) error {
			_, err := e.client.Echo(ctx, &testingv1.EchoRequest{Message: "x"})
			return err
		}},
		{name: "普通方法允许应用", token: "app:t1:a1:reader", want: errorx.CodeOK, call: func(ctx context.Context) error {
			_, err := e.client.Echo(ctx, &testingv1.EchoRequest{Message: "x"})
			return err
		}},
		{
			name: "普通方法拒绝服务主体", token: "service:t1:rule:svc", want: errorx.CodePermissionDenied,
			call: func(ctx context.Context) error {
				_, err := e.client.Echo(ctx, &testingv1.EchoRequest{Message: "x"})
				return err
			},
		},
		{
			name: "internal 方法允许服务主体", token: "service::rule:svc", want: errorx.CodeOK,
			call: func(ctx context.Context) error {
				_, err := e.client.InternalEcho(ctx, &testingv1.InternalEchoRequest{Message: "x"})
				return err
			},
		},
		{
			name: "internal 方法拒绝应用", token: "app:t1:a1:reader", want: errorx.CodePermissionDenied,
			call: func(ctx context.Context) error {
				_, err := e.client.InternalEcho(ctx, &testingv1.InternalEchoRequest{Message: "x"})
				return err
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, errorx.CodeOf(tt.call(withToken(tt.token))))
		})
	}
}

func TestValidationAndLocalization(t *testing.T) {
	t.Parallel()
	e := newEnv(t, nil)
	ctx := withToken("user:t1:u1:reader")

	_, err := e.client.Echo(ctx, &testingv1.EchoRequest{Message: ""})
	ex := errorx.From(err)
	assert.Equal(t, errorx.CodeInvalidArgument, ex.Code())
	assert.Equal(t, errorx.ReasonInvalidArgument, ex.Reason())
	assert.Contains(t, ex.Metadata(), "field.message")

	st, ok := status.FromError(ex.Cause())
	require.True(t, ok)
	assert.Len(t, st.Details(), 3, "ErrorInfo + LocalizedMessage + BadRequest")

	enCtx := metadata.AppendToOutgoingContext(ctx, grpcx.HeaderAcceptLanguage, "en-US,en;q=0.9")
	_, err = e.client.Echo(enCtx, &testingv1.EchoRequest{Message: strings.Repeat("x", 20)})
	assert.Equal(t, "invalid request", errorx.From(err).Message())
}

func TestErrorRoundTripAndPanic(t *testing.T) {
	t.Parallel()
	e := newEnv(t, nil)

	_, err := e.client.Fail(context.Background(), &testingv1.FailRequest{
		Code: int32(errorx.CodeNotFound), Reason: "DEVICE_NOT_FOUND",
	})
	ex := errorx.From(err)
	assert.Equal(t, errorx.CodeNotFound, ex.Code())
	assert.Equal(t, "DEVICE_NOT_FOUND", ex.Reason())
	assert.Equal(t, map[string]string{"k": "v"}, ex.Metadata())
	assert.True(t, errorx.IsReason(err, "DEVICE_NOT_FOUND"))

	_, err = e.client.Fail(context.Background(), &testingv1.FailRequest{Code: int32(errorx.CodeInternal), Reason: "DB_DOWN"})
	ex = errorx.From(err)
	assert.Equal(t, errorx.CodeInternal, ex.Code())
	assert.Equal(t, "DB_DOWN", ex.Reason(), "保留原因便于排障")
	assert.NotContains(t, ex.Message(), "10.0.0.1", "内部错误不向调用方暴露细节")

	_, err = e.client.Fail(context.Background(), &testingv1.FailRequest{Panic: true})
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err), "panic 被恢复为 INTERNAL")
}

func TestHealthAndServiceToken(t *testing.T) {
	t.Parallel()
	e := newEnv(t, staticTokens("service:t1:scheduler:svc"))

	resp, err := e.health.Check(context.Background(), &grpc_health_v1.HealthCheckRequest{})
	require.NoError(t, err)
	assert.Equal(t, grpc_health_v1.HealthCheckResponse_SERVING, resp.GetStatus())

	watchCtx, cancel := context.WithCancel(context.Background())
	stream, err := e.health.Watch(watchCtx, &grpc_health_v1.HealthCheckRequest{})
	require.NoError(t, err)
	first, err := stream.Recv()
	require.NoError(t, err)
	assert.Equal(t, grpc_health_v1.HealthCheckResponse_SERVING, first.GetStatus())
	cancel()

	// 无上游主体时使用服务身份令牌，可调用内部接口
	out, err := e.client.InternalEcho(context.Background(), &testingv1.InternalEchoRequest{Message: "job"})
	require.NoError(t, err)
	assert.Equal(t, "job", out.GetMessage())
}

func TestServerRunOnRealPort(t *testing.T) {
	t.Parallel()
	cfg := grpcx.DefaultServerConfig()
	cfg.Addr = "127.0.0.1:0"
	cfg.Reflection = true
	srv, err := grpcx.NewServer(cfg, grpcx.ServerDeps{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	require.NoError(t, err)
	assert.Equal(t, "grpc", srv.Name())
	assert.Empty(t, srv.Addr())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx) }()
	require.Eventually(t, func() bool { return srv.Addr() != "" }, 5*time.Second, 5*time.Millisecond)
	cancel()
	require.NoError(t, <-done)

	bad := grpcx.DefaultServerConfig()
	bad.Addr = "256.0.0.1:1"
	srv2, err := grpcx.NewServer(bad, grpcx.ServerDeps{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	require.NoError(t, err)
	require.Error(t, srv2.Run(context.Background()))

	_, err = grpcx.NewServer(cfg, grpcx.ServerDeps{})
	require.Error(t, err, "缺少 Logger")
}

func TestStatusConversion(t *testing.T) {
	t.Parallel()
	assert.Nil(t, grpcx.FromError(nil))
	assert.Equal(t, codes.OK, grpcx.ToStatus(nil, "d", nil, nil).Code())

	plain := grpcx.FromError(errors.New("boom"))
	assert.Equal(t, errorx.CodeInternal, plain.Code())

	bare := grpcx.FromError(status.Error(codes.Unavailable, "down"))
	assert.Equal(t, errorx.CodeUnavailable, bare.Code())
	assert.Equal(t, "UNAVAILABLE", bare.Reason(), "无 ErrorInfo 时以类别名作为原因")

	domainErr := errorx.NotFound("X", "m")
	assert.Same(t, domainErr, grpcx.FromError(domainErr))

	assert.Nil(t, grpcx.LookupAuthRule("bad"))
	assert.Nil(t, grpcx.LookupAuthRule("/no.such.Service/M"))
	assert.Nil(t, grpcx.LookupAuthRule("/iot.testing.v1.EchoService/NoSuchMethod"))
	assert.Nil(t, grpcx.LookupAuthRule("/iot.testing.v1.EchoService/UndeclaredEcho"))
	rule := grpcx.LookupAuthRule("/iot.testing.v1.EchoService/Echo")
	require.NotNil(t, rule)
	assert.Equal(t, "testing:echo:read", rule.GetPermission())

	assert.Equal(t, []string{errorx.LangZhCN}, grpcx.Languages(context.Background()))
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("grpcgateway-accept-language", "fr"))
	assert.Equal(t, []string{errorx.LangZhCN}, grpcx.Languages(ctx), "不支持的语言回退中文")
}

func TestDialErrors(t *testing.T) {
	t.Parallel()
	_, err := grpcx.Dial(grpcx.ClientConfig{}, nil)
	require.Error(t, err)

	cfg := grpcx.DefaultClientConfig("dns:///x:1")
	cfg.TLS = grpcx.TLSConfig{Enabled: true, CAFile: "/nonexistent/ca.pem"}
	_, err = grpcx.Dial(cfg, nil)
	require.Error(t, err)

	cfg.TLS = grpcx.TLSConfig{Enabled: true, CertFile: "/nonexistent/c.pem", KeyFile: "/nonexistent/k.pem"}
	_, err = grpcx.Dial(cfg, nil)
	require.Error(t, err)

	cfg.TLS = grpcx.TLSConfig{Enabled: true, ServerName: "x"}
	cfg.MaxAttempts = 0
	conn, err := grpcx.Dial(cfg, nil)
	require.NoError(t, err)
	require.NoError(t, conn.Close())
}
