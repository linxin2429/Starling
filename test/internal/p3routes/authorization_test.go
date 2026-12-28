package p3routes_test

import (
	"context"
	"log/slog"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/principal"
	deviceconf "github.com/linxin2429/Starling/services/device/conf"
	iamconf "github.com/linxin2429/Starling/services/iam/conf"
	productconf "github.com/linxin2429/Starling/services/product/conf"
	"github.com/linxin2429/Starling/test/internal/p3routes"
)

// TestP3AuthorizationMatrix 对每个 RPC 穿过真实 gRPC 拦截器和授权器。仅替换令牌校验、
// 角色来源与业务方法，允许用例必须到达处理方法。对象可见性由业务和端到端用例验证。
func TestP3AuthorizationMatrix(t *testing.T) {
	services := map[string][]p3routes.Route{}
	for _, r := range p3routes.All() {
		services[r.Domain] = append(services[r.Domain], r)
	}
	// 共用描述符的解码池和规则池分别检查，避免权限并集掩盖跨池访问。
	services["script-rule"] = services["script"]
	for _, name := range slices.Sorted(maps.Keys(services)) {
		t.Run(name, func(t *testing.T) {
			callers := matrixCallers(t, name)
			routes := services[name]
			cases := make(matrixProbes)
			for _, r := range routes {
				cases.add(r, callers)
			}
			client := matrixServer(t, routes, callers, cases)
			for _, r := range routes {
				t.Run(string(r.Method.FullName()), func(t *testing.T) {
					cases.check(t, client, r)
				})
			}
		})
	}
}

func matrixCallers(t *testing.T, name string) map[string][]string {
	t.Helper()
	var cfg struct {
		Internal struct {
			Callers map[string][]string
		}
	}
	b, err := os.ReadFile(filepath.Join("..", "..", "..", "configs", name+".yaml"))
	require.NoError(t, err)
	require.NoError(t, yaml.Unmarshal(b, &cfg))
	if cfg.Internal.Callers == nil {
		switch name {
		case "iam":
			return iamconf.DefaultConfig().Internal.Callers
		case "device":
			return deviceconf.DefaultConfig().Internal.Callers
		case "product":
			return productconf.DefaultConfig().Internal.Callers
		}
	}
	require.NotEmpty(t, cfg.Internal.Callers)
	return cfg.Internal.Callers
}

type matrixProbe struct {
	identity principal.Principal
	allowed  bool
}

type matrixProbes map[string]map[string]matrixProbe

// VerifyPrincipalToken 用不含密钥的夹具编号取已经验签的测试身份。
func (m matrixProbes) VerifyPrincipalToken(_ context.Context, token string) (*principal.Principal, error) {
	path, id, _ := strings.Cut(token, "#")
	test, ok := m[path][id]
	if !ok {
		return nil, errorx.Unauthenticated(errorx.ReasonUnauthenticated, "测试身份不存在")
	}
	return &test.identity, nil
}

func (m matrixProbes) add(r p3routes.Route, callers map[string][]string) {
	entries := map[string]matrixProbe{}
	m[r.RPC] = entries
	add := func(id string, actor principal.Type, hasRole, hasScope, allowed bool) {
		p := principal.Principal{ID: id, Type: actor, TenantID: "target", PermVersion: 1}
		if hasRole && r.Permission != "" {
			p.Roles = []string{r.Permission}
		}
		if hasScope && r.Permission != "" {
			p.Scopes = []string{r.Permission}
		}
		if id == "delegate" {
			p.HomeTenantID = "platform"
			p.PlatformAdmin = true
		}
		entries[id] = matrixProbe{p, allowed}
	}
	add("user", principal.TypeUser, true, false, r.User)
	add("ungranted", principal.TypeUser, false, false, r.User && r.Permission == "")
	// 仅断言入口权限。代租户的写入限制还要经各业务服务的操作授权。
	add("delegate", principal.TypeUser, true, false, r.User)
	add("app", principal.TypeApp, true, true, r.App)
	add("app-no-scope", principal.TypeApp, true, false, false)
	add("app-no-role", principal.TypeApp, false, true, false)
	add("device-actor", principal.TypeDevice, true, true, false)
	add("outsider", principal.TypeService, true, true, false)
	for caller, perms := range callers {
		add(caller, principal.TypeService, false, false, r.Internal && slices.Contains(perms, r.Permission))
	}
}

func (m matrixProbes) check(t *testing.T, client *grpc.ClientConn, r p3routes.Route) {
	t.Helper()
	for _, id := range slices.Sorted(maps.Keys(m[r.RPC])) {
		ctx := metadata.AppendToOutgoingContext(t.Context(), grpcx.HeaderPrincipal, r.RPC+"#"+id)
		var result wrapperspb.StringValue
		err := client.Invoke(ctx, r.RPC, &emptypb.Empty{}, &result)
		if m[r.RPC][id].allowed {
			require.NoError(t, err, "主体 %s", id)
			require.Equal(t, id, result.GetValue())
		} else {
			require.Equal(t, codes.PermissionDenied, status.Code(err), "主体 %s，实际 %v", id, err)
		}
	}
}

func matrixMethod(r p3routes.Route) grpc.MethodDesc {
	return grpc.MethodDesc{
		MethodName: string(r.Method.Name()),
		Handler: func(srv any, ctx context.Context, dec func(any) error, i grpc.UnaryServerInterceptor) (any, error) {
			msg := &emptypb.Empty{}
			if err := dec(msg); err != nil {
				return nil, err
			}
			info := &grpc.UnaryServerInfo{Server: srv, FullMethod: r.RPC}
			return i(ctx, msg, info, func(ctx context.Context, _ any) (any, error) {
				p, ok := principal.From(ctx)
				if !ok {
					return nil, errorx.Internal(errorx.ReasonInternal, "测试处理器缺少主体")
				}
				return wrapperspb.String(p.ID), nil
			})
		},
	}
}

func matrixServer(t *testing.T, routes []p3routes.Route, callers map[string][]string, cases matrixProbes) *grpc.ClientConn {
	t.Helper()
	methods := map[string][]grpc.MethodDesc{}
	var internal []string
	for _, r := range routes {
		name := string(r.Method.Parent().FullName())
		methods[name] = append(methods[name], matrixMethod(r))
		if r.Internal {
			internal = append(internal, r.RPC)
		}
	}
	// 每个夹具角色只授权一个精确权限，租户不对应时不授权。
	roles := authz.RoleProviderFunc(func(_ context.Context, tenant, role string) (authz.Grant, error) {
		if tenant != "target" {
			return authz.Grant{}, nil
		}
		return authz.Grant{Permissions: []string{role}, Version: 1}, nil
	})
	az, err := authz.NewCallerAuthorizer(authz.New(roles, authz.WithStrictServiceScopes()), callers, internal, func(_, _, _ string) {})
	require.NoError(t, err)
	s, err := grpcx.NewServer(grpcx.DefaultServerConfig(), grpcx.ServerDeps{
		Logger: slog.New(slog.DiscardHandler), Verifier: cases, Authorizer: az, Domain: "matrix.iot",
	})
	require.NoError(t, err)
	for name, ms := range methods {
		desc := &grpc.ServiceDesc{ServiceName: name, HandlerType: (*any)(nil), Methods: ms}
		s.GRPC().RegisterService(desc, struct{}{})
	}
	ln := bufconn.Listen(1 << 20)
	done := make(chan error, 1)
	go func() { done <- s.Serve(t.Context(), ln) }()
	t.Cleanup(func() { require.NoError(t, <-done) })
	cc, err := grpc.NewClient("passthrough:///matrix", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return ln.DialContext(ctx) }))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cc.Close()) })
	return cc
}
