package authn_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"

	testingv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/testing/v1"
	"github.com/dengxinlin/iot-platform/pkg/authn"
	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/grpcx"
	"github.com/dengxinlin/iot-platform/pkg/health"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/pkg/principal"
)

// roleAuthorizer：reader 角色或内部服务放行（authz 由并行任务实现，这里只验证认证链路）。
type roleAuthorizer struct{}

func (roleAuthorizer) Authorize(_ context.Context, p *principal.Principal, _ string) error {
	if p.HasRole("reader") || p.IsService() {
		return nil
	}
	return errorx.PermissionDenied(errorx.ReasonPermissionDenied, "无权限")
}

// echoServer 的 Echo 在消息为 relay 时把请求转发给下游服务，用于验证上游令牌透传。
type echoServer struct {
	testingv1.UnimplementedEchoServiceServer
	downstream testingv1.EchoServiceClient
}

func (s echoServer) Echo(ctx context.Context, req *testingv1.EchoRequest) (*testingv1.EchoResponse, error) {
	if req.GetMessage() == "relay" && s.downstream != nil {
		return s.downstream.Echo(ctx, &testingv1.EchoRequest{Message: "from-upstream"})
	}
	p, _ := principal.From(ctx)
	return &testingv1.EchoResponse{Message: req.GetMessage(), PrincipalId: p.ID, TenantId: p.TenantID}, nil
}

func (echoServer) InternalEcho(ctx context.Context, req *testingv1.InternalEchoRequest,
) (*testingv1.InternalEchoResponse, error) {
	p, _ := principal.From(ctx)
	return &testingv1.InternalEchoResponse{Message: req.GetMessage() + "@" + p.ID}, nil
}

type platform struct {
	clk        *clock.Fake
	keys       *authn.KeySet
	principals *authn.PrincipalTokenIssuer
	users      *authn.UserTokenIssuer
}

func newPlatform(t *testing.T) platform {
	t.Helper()
	clk := clock.NewFake(time.Date(2026, 11, 8, 8, 0, 0, 0, time.UTC))
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	ks, err := authn.NewKeySet(&k)
	require.NoError(t, err)
	pi, err := authn.NewPrincipalTokenIssuer(authn.DefaultPrincipalTokenConfig(), ks, clk, idgen.V7{})
	require.NoError(t, err)
	ui, err := authn.NewUserTokenIssuer(authn.DefaultUserTokenConfig(), ks, clk, idgen.V7{})
	require.NoError(t, err)
	return platform{clk: clk, keys: ks, principals: pi, users: ui}
}

// serve 启动一个使用 PrincipalTokenVerifier 的 grpcx 服务端，返回以 tokens 为服务身份的客户端。
func (p platform) serve(t *testing.T, downstream testingv1.EchoServiceClient, tokens grpcx.TokenSource,
) testingv1.EchoServiceClient {
	t.Helper()
	verifier, err := authn.NewPrincipalTokenVerifier(authn.DefaultPrincipalTokenConfig(), p.keys, p.clk)
	require.NoError(t, err)
	reg := health.NewRegistry(time.Second, 0)
	reg.SetReady(true)
	srv, err := grpcx.NewServer(grpcx.DefaultServerConfig(), grpcx.ServerDeps{
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		Registry:   prometheus.NewRegistry(),
		Health:     reg,
		Verifier:   verifier,
		Authorizer: roleAuthorizer{},
		Domain:     "testing.iot",
	})
	require.NoError(t, err)
	testingv1.RegisterEchoServiceServer(srv.GRPC(), echoServer{downstream: downstream})

	ln := bufconn.Listen(1 << 20)
	ctx, cancel := context.WithCancel(t.Context())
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
	return testingv1.NewEchoServiceClient(conn)
}

func withPrincipalToken(ctx context.Context, token string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, grpcx.HeaderPrincipal, token)
}

func TestGRPCServiceIdentity(t *testing.T) {
	t.Parallel()
	p := newPlatform(t)
	src, err := authn.NewServiceTokenSource(p.principals, "scheduler", authn.DefaultServiceTokenRefreshBefore)
	require.NoError(t, err)
	client := p.serve(t, nil, src)

	// 无上游主体：使用服务身份令牌，可以调用内部接口
	out, err := client.InternalEcho(t.Context(), &testingv1.InternalEchoRequest{Message: "job"})
	require.NoError(t, err)
	assert.Equal(t, "job@scheduler", out.GetMessage())

	// 服务身份令牌过期前自动刷新
	p.clk.Advance(50 * time.Second)
	_, err = client.InternalEcho(t.Context(), &testingv1.InternalEchoRequest{Message: "job"})
	require.NoError(t, err)
	p.clk.Advance(50 * time.Second)
	_, err = client.InternalEcho(t.Context(), &testingv1.InternalEchoRequest{Message: "job"})
	require.NoError(t, err)
}

func TestGRPCPrincipalTokens(t *testing.T) {
	t.Parallel()
	p := newPlatform(t)
	client := p.serve(t, nil, nil)
	reader := &principal.Principal{Type: principal.TypeUser, ID: "u1", TenantID: "t1", Roles: []string{"reader"}}
	readerTok, _, err := p.principals.Issue(reader)
	require.NoError(t, err)

	resp, err := client.Echo(withPrincipalToken(t.Context(), readerTok), &testingv1.EchoRequest{Message: "hi"})
	require.NoError(t, err)
	assert.Equal(t, "u1", resp.GetPrincipalId())
	assert.Equal(t, "t1", resp.GetTenantId())

	_, err = client.InternalEcho(withPrincipalToken(t.Context(), readerTok), &testingv1.InternalEchoRequest{Message: "x"})
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), "用户不能调用内部接口")

	// 外部密钥签发的令牌
	other := newPlatform(t)
	foreignTok, _, err := other.principals.Issue(reader)
	require.NoError(t, err)
	// 用户访问令牌（at+jwt）不能当作内部主体令牌
	userTok, _, err := p.users.Issue(authn.UserClaims{Subject: "u1", TenantID: "t1", Roles: []string{"reader"}})
	require.NoError(t, err)

	for name, tok := range map[string]string{"foreign": foreignTok, "user_access_token": userTok, "garbage": "x.y.z"} {
		_, err := client.Echo(withPrincipalToken(t.Context(), tok), &testingv1.EchoRequest{Message: "hi"})
		assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err), name)
	}

	// 主体令牌约 60 秒有效，过期后被拒绝
	p.clk.Advance(2 * time.Minute)
	_, err = client.Echo(withPrincipalToken(t.Context(), readerTok), &testingv1.EchoRequest{Message: "hi"})
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err), "过期")
}

func TestGRPCUpstreamTokenPropagation(t *testing.T) {
	t.Parallel()
	p := newPlatform(t)
	src, err := authn.NewServiceTokenSource(p.principals, "front", authn.DefaultServiceTokenRefreshBefore)
	require.NoError(t, err)
	backend := p.serve(t, nil, nil)
	front := p.serve(t, backend, src)

	reader := &principal.Principal{Type: principal.TypeUser, ID: "u7", TenantID: "t9", Roles: []string{"reader"}}
	tok, _, err := p.principals.Issue(reader)
	require.NoError(t, err)
	resp, err := front.Echo(withPrincipalToken(t.Context(), tok), &testingv1.EchoRequest{Message: "relay"})
	require.NoError(t, err)
	assert.Equal(t, "from-upstream", resp.GetMessage())
	assert.Equal(t, "u7", resp.GetPrincipalId(), "下游看到的是上游用户主体，而不是 front 的服务身份")
	assert.Equal(t, "t9", resp.GetTenantId())
}
