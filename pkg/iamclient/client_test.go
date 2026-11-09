package iamclient

import (
	"context"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"

	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/authn"
	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/grpcx"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/pkg/principal"
)

const (
	tenantA = "0190f3c2-7a4b-7c3d-8e5f-0123456789ab"
	deptA   = "0190f3c2-7a4b-7c3d-8e5f-000000000001"
)

// fakeIAM 是假的 iam InternalService，记录调用主体。
type fakeIAM struct {
	iamv1.UnimplementedInternalServiceServer

	mu      sync.Mutex
	callers []*principal.Principal
}

func (f *fakeIAM) record(ctx context.Context) {
	p, _ := principal.From(ctx)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.callers = append(f.callers, p)
}

func (f *fakeIAM) last() *principal.Principal {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.callers[len(f.callers)-1]
}

func (f *fakeIAM) ResolveRolePermissions(ctx context.Context, req *iamv1.ResolveRolePermissionsRequest,
) (*iamv1.ResolveRolePermissionsResponse, error) {
	f.record(ctx)
	if req.GetRole() != "viewer" {
		return nil, errorx.NotFound("ROLE_NOT_FOUND", "角色不存在")
	}
	return &iamv1.ResolveRolePermissionsResponse{Permissions: []string{"device:*:read"}, PermVersion: 7}, nil
}

func (f *fakeIAM) ExpandDepartments(ctx context.Context, req *iamv1.ExpandDepartmentsRequest,
) (*iamv1.ExpandDepartmentsResponse, error) {
	f.record(ctx)
	return &iamv1.ExpandDepartmentsResponse{DepartmentIds: append(req.GetDepartmentIds(), "child"), OrgTreeVersion: 3}, nil
}

// iamEnv 启动一个按 iam 方式校验内部令牌的 gRPC 服务端：受众 iot-internal-iam、kid 与服务名绑定。
type iamEnv struct {
	fake   *fakeIAM
	client *Client
	// userToken 是 apigw 签发、受众为 iot-internal 的用户令牌（模拟 grpcx 透传给业务服务的上游令牌）。
	userToken string
}

func newIAMEnv(t *testing.T) iamEnv {
	t.Helper()
	clk := clock.Real()
	svcKey, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	gwKey, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	verifyKeys, err := authn.NewKeySet(nil, svcKey.Public(), gwKey.Public())
	require.NoError(t, err)
	vcfg := authn.DefaultPrincipalTokenConfig()
	vcfg.Audience = authn.AudienceInternalIAM
	verifier, err := authn.NewPrincipalTokenVerifier(vcfg, verifyKeys, clk, authn.WithKeyPolicies(map[string]authn.KeyPolicy{
		svcKey.ID: {Service: "device", Types: []principal.Type{principal.TypeService}},
		gwKey.ID:  {Service: "apigw", Types: []principal.Type{principal.TypeUser, principal.TypeService}},
	}))
	require.NoError(t, err)

	fake := &fakeIAM{}
	srv, err := grpcx.NewServer(grpcx.DefaultServerConfig(), grpcx.ServerDeps{
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Verifier: verifier, Authorizer: allowAll{},
	})
	require.NoError(t, err)
	iamv1.RegisterInternalServiceServer(srv.GRPC(), fake)
	ln := bufconn.Listen(1 << 20)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, ln) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
	})

	svcKeys, err := authn.NewKeySet(&svcKey)
	require.NoError(t, err)
	tokens, err := NewTokenSource(svcKeys, authn.DefaultPrincipalTokenConfig(), "device", clk, idgen.V7{})
	require.NoError(t, err)
	client, err := Dial(grpcx.DefaultClientConfig("passthrough:///bufnet"), tokens,
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return ln.DialContext(ctx) }))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close(context.Background())) })

	gwKeys, err := authn.NewKeySet(&gwKey)
	require.NoError(t, err)
	gwIssuer, err := authn.NewPrincipalTokenIssuer(authn.DefaultPrincipalTokenConfig(), gwKeys, clk, idgen.V7{})
	require.NoError(t, err)
	userToken, _, err := gwIssuer.Issue(&principal.Principal{
		Type: principal.TypeUser, ID: "u1", TenantID: tenantA, PlatformAdmin: true,
	})
	require.NoError(t, err)
	return iamEnv{fake: fake, client: client, userToken: userToken}
}

type allowAll struct{}

func (allowAll) Authorize(context.Context, *principal.Principal, string) error { return nil }

func TestClientCallsAsService(t *testing.T) {
	t.Parallel()
	e := newIAMEnv(t)

	// 处于用户请求链路中：ctx 带着 grpcx 透传的上游用户令牌（受众 iot-internal）。
	upstream := principal.WithToken(context.Background(), e.userToken)
	g, err := e.client.RolePermissions(upstream, tenantA, "viewer")
	require.NoError(t, err)
	assert.Equal(t, []string{"device:*:read"}, g.Permissions)
	assert.Equal(t, int64(7), g.Version)
	caller := e.fake.last()
	assert.Equal(t, principal.TypeService, caller.Type, "清除上游令牌后以服务身份调用")
	assert.Equal(t, "device", caller.ID)
	assert.Equal(t, "device", caller.IssuedBy)

	_, err = e.client.RolePermissions(context.Background(), tenantA, "ghost")
	assert.Equal(t, errorx.CodeNotFound, errorx.CodeOf(err), "角色不存在为 NOT_FOUND，authz 视为无权限")

	ids, v, err := e.client.ExpandDepartments(upstream, tenantA, []string{deptA})
	require.NoError(t, err)
	assert.Equal(t, []string{deptA, "child"}, ids)
	assert.Equal(t, int64(3), v)
	assert.Equal(t, "device", e.fake.last().ID)
}

func TestUpstreamTokenRejectedByIAMAudience(t *testing.T) {
	t.Parallel()
	e := newIAMEnv(t)
	// 被攻破的业务服务直接重放透传来的用户令牌（受众 iot-internal）：iam 专用受众下被拒。
	conn := New(e.client.conn)
	ctx := metadata.AppendToOutgoingContext(context.Background(), grpcx.HeaderPrincipal, e.userToken)
	_, err := conn.rpc.ResolveRolePermissions(ctx, &iamv1.ResolveRolePermissionsRequest{TenantId: tenantA, Role: "viewer"})
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(grpcx.FromError(err)))
	require.NoError(t, conn.Close(context.Background()), "New 创建的客户端不关闭连接")
}

func TestDialAndTokenSourceErrors(t *testing.T) {
	t.Parallel()
	_, err := Dial(grpcx.DefaultClientConfig("passthrough:///x"), nil)
	require.Error(t, err)
	_, err = Dial(grpcx.ClientConfig{}, staticToken(""))
	require.Error(t, err)

	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	ks, err := authn.NewKeySet(&k)
	require.NoError(t, err)
	_, err = NewTokenSource(ks, authn.PrincipalTokenConfig{}, "device", clock.Real(), idgen.V7{})
	require.Error(t, err, "配置非法")
	_, err = NewTokenSource(ks, authn.DefaultPrincipalTokenConfig(), "", clock.Real(), idgen.V7{})
	require.Error(t, err, "服务名为空")
	ts, err := NewTokenSource(ks, authn.DefaultPrincipalTokenConfig(), "device", clock.Real(), idgen.V7{})
	require.NoError(t, err)
	tok, err := ts.Token(context.Background())
	require.NoError(t, err)
	verifier, err := authn.NewPrincipalTokenVerifier(authn.DefaultPrincipalTokenConfig(), ks, clock.Real())
	require.NoError(t, err)
	_, err = verifier.VerifyPrincipalToken(context.Background(), tok)
	require.ErrorIs(t, err, authn.ErrTokenInvalid, "受众为 iot-internal-iam 的令牌不能用于其他服务")
}

type staticToken string

func (s staticToken) Token(context.Context) (string, error) { return string(s), nil }

// fakeExpander 统计调用次数，返回可配置的版本。
type fakeExpander struct {
	mu      sync.Mutex
	calls   int
	version int64
	err     error
}

func (f *fakeExpander) ExpandDepartments(_ context.Context, _ string, ids []string) ([]string, int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return nil, 0, f.err
	}
	return append(append([]string(nil), ids...), "sub"), f.version, nil
}

func (f *fakeExpander) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *fakeExpander) setVersion(v int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.version = v
}

func TestOrgExpander(t *testing.T) {
	t.Parallel()
	src := &fakeExpander{version: 2}
	clk := clock.NewFake(time.Date(2026, 11, 9, 0, 0, 0, 0, time.UTC))
	e := NewOrgExpander(src, WithExpandCache(100, time.Minute), WithExpanderClock(clk))
	ctx := context.Background()

	got, err := e.Expand(ctx, "t1", []string{"b", "a", "a"})
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b", "sub"}, got, "去重排序后请求")
	got, err = e.Expand(ctx, "t1", []string{"a", "b"})
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b", "sub"}, got)
	assert.Equal(t, 1, src.count(), "相同部门集合命中缓存")

	got, err = e.Expand(ctx, "t1", nil)
	require.NoError(t, err)
	assert.Empty(t, got)
	_, err = e.Expand(ctx, "t1", make([]string, MaxExpandDepartments+1))
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))

	// 更大的部门树版本清除该租户缓存；不更大的版本无操作。
	assert.False(t, e.ObserveOrgTreeVersion("t1", 2))
	assert.False(t, e.ObserveOrgTreeVersion("", 9))
	assert.True(t, e.ObserveOrgTreeVersion("t1", 3))
	_, err = e.Expand(ctx, "t1", []string{"a", "b"})
	require.NoError(t, err)
	assert.Equal(t, 2, src.count())

	// 在途请求返回的旧版本（2 < 3）不写入缓存。
	_, err = e.Expand(ctx, "t1", []string{"a", "b"})
	require.NoError(t, err)
	assert.Equal(t, 3, src.count(), "旧版本结果未缓存")
	src.setVersion(3)
	_, err = e.Expand(ctx, "t1", []string{"a", "b"})
	require.NoError(t, err)
	_, err = e.Expand(ctx, "t1", []string{"a", "b"})
	require.NoError(t, err)
	assert.Equal(t, 4, src.count())

	// TTL 兜底。
	clk.Advance(2 * time.Minute)
	_, err = e.Expand(ctx, "t1", []string{"a", "b"})
	require.NoError(t, err)
	assert.Equal(t, 5, src.count())

	// Purge 清空缓存与版本。
	e.Purge()
	src.setVersion(1)
	_, err = e.Expand(ctx, "t1", []string{"a", "b"})
	require.NoError(t, err)
	_, err = e.Expand(ctx, "t1", []string{"a", "b"})
	require.NoError(t, err)
	assert.Equal(t, 6, src.count(), "Purge 后版本基准重建")

	src.err = errorx.Unavailable(errorx.ReasonUnavailable, "x")
	_, err = e.Expand(ctx, "t2", []string{"z"})
	require.Error(t, err)
}
