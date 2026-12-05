package service

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"

	testingv1 "github.com/linxin2429/Starling/api/gen/go/iot/testing/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/principal"
)

func TestBackendTokens(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	m := &fakeMetrics{}
	tokens, err := NewBackendTokens("internal", fakeIssuer{}, staticTokens("svc"), m,
		slog.New(slog.NewJSONHandler(&logs, nil)))
	require.NoError(t, err)

	// 没有认证结果：INTERNAL、计数并写 ERROR 日志；即使 context 中有其他组件注入的主体也不签发
	ctx := principal.WithPrincipal(context.Background(), &principal.Principal{Type: principal.TypeService, ID: "x"})
	_, err = tokens.Token(ctx)
	require.Error(t, err)
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
	assert.Contains(t, logs.String(), `"level":"ERROR"`)

	tok, err := tokens.Token(WithAuthResult(context.Background(), AuthResult{Auth: "anonymous"}))
	require.NoError(t, err)
	assert.Equal(t, "svc", tok)

	user := &principal.Principal{Type: principal.TypeUser, ID: "u1", TenantID: "t1"}
	tok, err = tokens.Token(WithAuthResult(context.Background(), AuthResult{Auth: "jwt", Principal: user}))
	require.NoError(t, err)
	assert.Equal(t, "p:user:u1:t1", tok)

	failing, err := NewBackendTokens("internal", fakeIssuer{err: errors.New("签名失败")}, staticTokens("svc"), m,
		slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	_, err = failing.Token(WithAuthResult(context.Background(), AuthResult{Principal: user}))
	require.Error(t, err)

	_, issued, missing := m.snapshot()
	assert.Equal(t, 1, missing)
	assert.Equal(t, []string{"internal/service/ok", "internal/user/ok", "internal/user/error"}, issued)

	_, err = NewBackendTokens("", nil, nil, nil, nil)
	assert.Error(t, err)
}

func TestFilterOutgoing(t *testing.T) {
	t.Parallel()
	ctx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs(
		"authorization", "Bearer x", "x-forwarded-for", "1.1.1.1", "x-forwarded-host", "h",
		"x-request-id", "r1", "accept-language", "en", "accept-language", "zh", "if-match", `"e"`,
		"idempotency-key", "k", "x-tenant-id", "t", "x-iot-principal", "forged", "grpcgateway-cookie", "c",
	))
	ctx = metadata.AppendToOutgoingContext(ctx, "x-iot-principal", "real", "x-request-id", "r1",
		grpcx.HeaderClientIP, "203.0.113.9", grpcx.HeaderUserAgent, "ua")
	assert.Equal(t, metadata.MD{
		"x-iot-principal":  {"real"},
		"x-request-id":     {"r1"},
		"x-iot-client-ip":  {"203.0.113.9"},
		"x-iot-user-agent": {"ua"},
		"accept-language":  {"en", "zh"},
		"if-match":         {`"e"`},
	}, filterOutgoing(ctx))
	assert.Empty(t, filterOutgoing(context.Background()))
}

func TestProbe(t *testing.T) {
	t.Parallel()
	h := ProbeHandler{}
	ctx, p := WithProbe(context.Background())
	ctx = h.TagRPC(ctx, &stats.RPCTagInfo{})
	assert.False(t, p.RequestSent())
	h.HandleRPC(ctx, &stats.OutPayload{Client: true})
	assert.True(t, p.RequestSent())
	assert.False(t, p.StatusFromBackend())
	h.HandleRPC(ctx, &stats.InTrailer{Client: true})
	assert.True(t, p.StatusFromBackend())
	h.HandleRPC(context.Background(), &stats.OutPayload{}) // 没有探针时忽略
	h.HandleRPC(ctx, &stats.End{})
	assert.Equal(t, ctx, h.TagConn(ctx, &stats.ConnTagInfo{}))
	h.HandleConn(ctx, &stats.ConnBegin{})
}

// TestProbeOverConnection 经真实连接验证探针：请求写出后记录 OutPayload，后端返回后记录 InTrailer。
func TestProbeOverConnection(t *testing.T) {
	t.Parallel()
	e := newGatewayEnv(t, gatewayOptions{})
	ctx := WithAuthResult(context.Background(), AuthResult{Auth: "anonymous"})
	ctx, p := WithProbe(ctx)
	_, err := testingv1.NewEchoServiceClient(e.conn).PublicEcho(ctx, &testingv1.PublicEchoRequest{Message: "x"})
	require.NoError(t, err)
	assert.True(t, p.RequestSent())
	assert.True(t, p.StatusFromBackend())

	// 认证结果缺失时请求未写出
	ctx, p = WithProbe(context.Background())
	_, err = testingv1.NewEchoServiceClient(e.conn).PublicEcho(ctx, &testingv1.PublicEchoRequest{Message: "x"},
		grpc.WaitForReady(false))
	require.Error(t, err)
	assert.False(t, p.RequestSent())
	assert.False(t, p.StatusFromBackend())
}
