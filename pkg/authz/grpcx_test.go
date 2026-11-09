package authz_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"

	testingv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/testing/v1"
	"github.com/dengxinlin/iot-platform/pkg/authz"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/grpcx"
	"github.com/dengxinlin/iot-platform/pkg/principal"
)

// mapVerifier 以令牌字符串查表得到主体。
type mapVerifier map[string]*principal.Principal

func (m mapVerifier) VerifyPrincipalToken(_ context.Context, token string) (*principal.Principal, error) {
	if p, ok := m[token]; ok {
		return p, nil
	}
	return nil, errors.New("令牌无效")
}

type echoServer struct {
	testingv1.UnimplementedEchoServiceServer
}

// Echo 在 handler 内再做一次租户校验与数据范围计算，模拟业务层的 BOLA 防护。
func (echoServer) Echo(ctx context.Context, req *testingv1.EchoRequest) (*testingv1.EchoResponse, error) {
	if err := authz.CheckTenantContext(ctx, "t1"); err != nil {
		return nil, err
	}
	f, err := authz.ScopeFilterFrom(ctx)
	if err != nil {
		return nil, err
	}
	if !f.Allows(authz.Resource{TenantID: "t1", OrgPath: []string{"root", "east"}, CreatorID: "user:u1"}) {
		return nil, errorx.NotFound(errorx.ReasonNotFound, "资源不存在")
	}
	p, _ := principal.From(ctx)
	return &testingv1.EchoResponse{Message: req.GetMessage(), PrincipalId: p.ID, TenantId: p.TenantID}, nil
}

func (echoServer) InternalEcho(_ context.Context, req *testingv1.InternalEchoRequest,
) (*testingv1.InternalEchoResponse, error) {
	return &testingv1.InternalEchoResponse{Message: req.GetMessage()}, nil
}

func newClient(t *testing.T, az grpcx.Authorizer, v grpcx.TokenVerifier) testingv1.EchoServiceClient {
	t.Helper()
	srv, err := grpcx.NewServer(grpcx.DefaultServerConfig(), grpcx.ServerDeps{
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		Registry:   prometheus.NewRegistry(),
		Verifier:   v,
		Authorizer: az,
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
	conn, err := grpcx.Dial(grpcx.DefaultClientConfig("passthrough:///bufnet"), nil,
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return ln.DialContext(ctx) }))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return testingv1.NewEchoServiceClient(conn)
}

func TestWithGRPCServer(t *testing.T) {
	t.Parallel()
	provider := authz.RoleProviderFunc(func(_ context.Context, tenant, role string) (authz.Grant, error) {
		switch tenant + "/" + role {
		case "t1/reader":
			return authz.Grant{Permissions: []string{"testing:*:read"}, Version: 1}, nil
		case "t1/nobody":
			return authz.Grant{Permissions: []string{"device:device:read"}, Version: 1}, nil
		default:
			return authz.Grant{}, errorx.NotFound(errorx.ReasonNotFound, "角色不存在")
		}
	})
	tokens := mapVerifier{
		"reader": {
			Type: principal.TypeUser, ID: "u1", TenantID: "t1", Roles: []string{"reader"},
			DataScope: principal.ScopeOrgAndBelow, OrgIDs: []string{"root"}, PermVersion: 1,
		},
		"reader-west": {
			Type: principal.TypeUser, ID: "u2", TenantID: "t1", Roles: []string{"reader"},
			DataScope: principal.ScopeOrg, OrgIDs: []string{"west"}, PermVersion: 1,
		},
		"no-scope": {Type: principal.TypeUser, ID: "u1", TenantID: "t1", Roles: []string{"reader"}, PermVersion: 0},
		"nobody":   {Type: principal.TypeUser, ID: "u3", TenantID: "t1", Roles: []string{"nobody"}, PermVersion: 1},
		"other-tenant": {
			Type: principal.TypeUser, ID: "u4", TenantID: "t2", Roles: []string{"reader"},
			DataScope: principal.ScopeAll, PermVersion: 1,
		},
		"app": {
			Type: principal.TypeApp, ID: "ak1", TenantID: "t1", Roles: []string{"reader"},
			Scopes: []string{"testing:echo:read"}, DataScope: principal.ScopeAll, PermVersion: 1,
		},
		"app-narrow": {
			Type: principal.TypeApp, ID: "ak2", TenantID: "t1", Roles: []string{"reader"},
			Scopes: []string{"device:*:read"}, DataScope: principal.ScopeAll, PermVersion: 1,
		},
		"padm":    {Type: principal.TypeUser, ID: "root", PlatformAdmin: true},
		"service": {Type: principal.TypeService, ID: "rule", Scopes: []string{"testing:echo:internal"}},
	}
	client := newClient(t, authz.New(provider), tokens)

	tests := []struct {
		name  string
		token string
		code  errorx.Code
		want  string
	}{
		{name: "reader_allowed", token: "reader", want: "u1"},
		{name: "reader_out_of_scope", token: "reader-west", code: errorx.CodeNotFound},
		{name: "no_permission", token: "nobody", code: errorx.CodePermissionDenied},
		{name: "role_not_in_tenant", token: "other-tenant", code: errorx.CodePermissionDenied},
		{name: "app_intersection", token: "app", want: "ak1"},
		{name: "app_scope_denied", token: "app-narrow", code: errorx.CodePermissionDenied},
		{name: "platform_admin", token: "padm", want: "root"},
		{name: "service_scope_denied", token: "service", code: errorx.CodePermissionDenied},
		{name: "data_scope_unspecified", token: "no-scope", code: errorx.CodeNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := metadata.AppendToOutgoingContext(t.Context(), grpcx.HeaderPrincipal, tt.token)
			resp, err := client.Echo(ctx, &testingv1.EchoRequest{Message: "hi"})
			if tt.code != errorx.CodeOK {
				assert.Equal(t, tt.code, errorx.CodeOf(err), "%v", err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, resp.GetPrincipalId())
		})
	}

	ctx := metadata.AppendToOutgoingContext(t.Context(), grpcx.HeaderPrincipal, "service")
	_, err := client.InternalEcho(ctx, &testingv1.InternalEchoRequest{Message: "x"})
	require.NoError(t, err, "内部服务按 Scopes 放行内部接口")

	ctx = metadata.AppendToOutgoingContext(t.Context(), grpcx.HeaderPrincipal, "reader")
	_, err = client.InternalEcho(ctx, &testingv1.InternalEchoRequest{Message: "x"})
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), "用户不能调用内部接口")
}

func TestWithGRPCServerStalePermission(t *testing.T) {
	t.Parallel()
	provider := authz.RoleProviderFunc(func(context.Context, string, string) (authz.Grant, error) {
		return authz.Grant{Permissions: []string{"*"}, Version: 7}, nil
	})
	tokens := mapVerifier{
		"old": {
			Type: principal.TypeUser, ID: "u1", TenantID: "t1", Roles: []string{"r"}, PermVersion: 6,
			DataScope: principal.ScopeAll,
		},
	}
	client := newClient(t, authz.New(provider), tokens)
	ctx := metadata.AppendToOutgoingContext(t.Context(), grpcx.HeaderPrincipal, "old")
	_, err := client.Echo(ctx, &testingv1.EchoRequest{Message: "hi"})
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err), "旧版本令牌需重新获取")
}
