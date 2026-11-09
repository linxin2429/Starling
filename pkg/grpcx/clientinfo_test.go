package grpcx_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"

	testingv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/testing/v1"
	"github.com/dengxinlin/iot-platform/pkg/grpcx"
)

// clientInfoEcho 在 PublicEcho 中返回服务端看到的客户端信息：「IP|UserAgent|trusted」；
// 配置了 downstream 时把调用转发给下游（验证出站透传）。
type clientInfoEcho struct {
	echoServer
	downstream testingv1.EchoServiceClient
}

func (s clientInfoEcho) PublicEcho(ctx context.Context, req *testingv1.PublicEchoRequest,
) (*testingv1.PublicEchoResponse, error) {
	if s.downstream != nil {
		return s.downstream.PublicEcho(ctx, req)
	}
	ci := grpcx.ClientInfoFrom(ctx)
	trusted := "untrusted"
	if ci.Trusted {
		trusted = "trusted"
	}
	return &testingv1.PublicEchoResponse{Message: ci.IP + "|" + ci.UserAgent + "|" + trusted}, nil
}

func serveEcho(t *testing.T, impl testingv1.EchoServiceServer, trusted []string, tokens grpcx.TokenSource,
) testingv1.EchoServiceClient {
	t.Helper()
	srv, err := grpcx.NewServer(grpcx.DefaultServerConfig(), grpcx.ServerDeps{
		Logger:                   slog.New(slog.NewTextHandler(io.Discard, nil)),
		Verifier:                 fakeVerifier{},
		Authorizer:               fakeAuthorizer{},
		TrustedClientInfoIssuers: trusted,
	})
	require.NoError(t, err)
	testingv1.RegisterEchoServiceServer(srv.GRPC(), impl)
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
	return testingv1.NewEchoServiceClient(conn)
}

func TestClientInfoTrust(t *testing.T) {
	t.Parallel()
	client := serveEcho(t, clientInfoEcho{}, nil, nil)
	forged := func(token string) context.Context {
		kv := []string{grpcx.HeaderClientIP, "203.0.113.7", grpcx.HeaderUserAgent, "curl/8", "x-forwarded-for", "198.51.100.1"}
		if token != "" {
			kv = append(kv, grpcx.HeaderPrincipal, token)
		}
		return metadata.AppendToOutgoingContext(context.Background(), kv...)
	}
	tests := []struct {
		name string
		ctx  context.Context
		want string
	}{
		{name: "apigw 令牌伴随时采信", ctx: forged("gw:t1:apigw:svc"), want: "203.0.113.7|curl/8|trusted"},
		{name: "其他服务令牌不采信", ctx: forged("service:t1:device:svc"), want: "||untrusted"},
		{name: "无令牌不采信", ctx: forged(""), want: "||untrusted"},
		{name: "无效令牌不采信", ctx: forged("bad"), want: "||untrusted"},
		{name: "IP 非法时不采信", want: "||untrusted", ctx: metadata.AppendToOutgoingContext(context.Background(),
			grpcx.HeaderPrincipal, "gw:t1:apigw:svc", grpcx.HeaderClientIP, "not-an-ip")},
		{name: "IPv4 映射地址规范化", want: "192.0.2.1||trusted", ctx: metadata.AppendToOutgoingContext(
			context.Background(), grpcx.HeaderPrincipal, "gw:t1:apigw:svc", grpcx.HeaderClientIP, "::ffff:192.0.2.1")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			resp, err := client.PublicEcho(tt.ctx, &testingv1.PublicEchoRequest{Message: "x"})
			require.NoError(t, err)
			// bufconn 的对端地址不是 IP，不可信时 IP 为空；不读取 x-forwarded-for。
			assert.Equal(t, tt.want, resp.GetMessage())
		})
	}

	// 可信签发方集合可配置：为空集合时任何来源都不可信。
	strict := serveEcho(t, clientInfoEcho{}, []string{}, nil)
	resp, err := strict.PublicEcho(forged("gw:t1:apigw:svc"), &testingv1.PublicEchoRequest{Message: "x"})
	require.NoError(t, err)
	assert.Equal(t, "||untrusted", resp.GetMessage())
}

func TestClientInfoOutgoing(t *testing.T) {
	t.Parallel()
	// 下游只信任 apigw；上游服务透传 apigw 签发的令牌与可信客户端信息。
	down := serveEcho(t, clientInfoEcho{}, nil, nil)
	up := serveEcho(t, clientInfoEcho{downstream: down}, nil, nil)
	ctx := metadata.AppendToOutgoingContext(context.Background(),
		grpcx.HeaderPrincipal, "gw:t1:apigw:svc", grpcx.HeaderClientIP, "2001:db8::1", grpcx.HeaderUserAgent, "ua")
	resp, err := up.PublicEcho(ctx, &testingv1.PublicEchoRequest{Message: "x"})
	require.NoError(t, err)
	assert.Equal(t, "2001:db8::1|ua|trusted", resp.GetMessage())

	// 不可信的客户端信息不透传。
	resp, err = up.PublicEcho(metadata.AppendToOutgoingContext(context.Background(),
		grpcx.HeaderPrincipal, "service:t1:device:svc", grpcx.HeaderClientIP, "2001:db8::1"),
		&testingv1.PublicEchoRequest{Message: "x"})
	require.NoError(t, err)
	assert.Equal(t, "||untrusted", resp.GetMessage())

	// 网关注入：WithClientInfo 的信息随出站调用附带。
	gwCtx := grpcx.WithClientInfo(metadata.AppendToOutgoingContext(context.Background(),
		grpcx.HeaderPrincipal, "gw:t1:apigw:svc"), grpcx.ClientInfo{IP: "198.51.100.9", UserAgent: "app", Trusted: true})
	resp, err = down.PublicEcho(gwCtx, &testingv1.PublicEchoRequest{Message: "x"})
	require.NoError(t, err)
	assert.Equal(t, "198.51.100.9|app|trusted", resp.GetMessage())
}
