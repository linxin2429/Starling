package server

import (
	"context"
	"io"
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"

	connectorv1 "github.com/linxin2429/Starling/api/gen/go/iot/connector/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/connector/internal/biz/admin"
	"github.com/linxin2429/Starling/services/connector/internal/service"
)

const (
	adminRead = "connector:deviceSession:read"
	adminAll  = "connector:deviceSession:*"
)

type adminEnvironment struct {
	issuer *authn.PrincipalTokenIssuer
	client connectorv1.DeviceSessionServiceClient
}

func adminRole(_ context.Context, _, role string) (authz.Grant, error) {
	switch role {
	case "tenant_admin":
		return authz.Grant{Permissions: []string{adminAll}}, nil
	case "tenant_viewer":
		return authz.Grant{Permissions: []string{adminRead}}, nil
	default:
		return authz.Grant{}, nil
	}
}

func startAdmin(t *testing.T, d adminDeps) adminEnvironment {
	t.Helper()
	ctx := t.Context()
	a, err := app.New(ctx, app.DefaultConfig("connector"), app.WithLogWriter(io.Discard), app.WithoutDefaultLogger())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, a.Close(context.Background())) })
	require.Error(t, registerAdmin(adminDeps{app: a}), "审计发布器缺失时不能注册")
	key, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	keys, err := authn.NewKeySet(&key)
	require.NoError(t, err)
	tokenConfig := authn.DefaultPrincipalTokenConfig()
	issuer, err := authn.NewPrincipalTokenIssuer(tokenConfig, keys, a.Clock(), idgen.V7{})
	require.NoError(t, err)
	verifier, err := authn.NewPrincipalTokenVerifier(tokenConfig, keys, a.Clock(),
		authn.WithKeyPolicies(map[string]authn.KeyPolicy{
			key.ID: {Service: "apigw", Types: []principal.Type{principal.TypeUser, principal.TypeApp, principal.TypeService}},
		}))
	require.NoError(t, err)
	catalog := errorx.NewCatalog()
	service.RegisterMessages(catalog)
	srv, err := grpcx.NewServer(grpcx.DefaultServerConfig(), grpcx.ServerDeps{
		Logger: a.Logger(), Registry: a.Metrics(), Health: a.Health(), Verifier: verifier,
		Authorizer: authz.New(authz.RoleProviderFunc(adminRole), authz.WithStrictServiceScopes()),
		Catalog:    catalog, Domain: "connector.iot",
	})
	require.NoError(t, err)
	d.app, d.grpc = a, srv
	require.NoError(t, registerAdmin(d))
	ln := bufconn.Listen(1 << 20)
	run, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- srv.Serve(run, ln) }()
	t.Cleanup(func() { cancel(); require.NoError(t, <-done) })
	cfg := grpcx.DefaultClientConfig("passthrough:///connector")
	cfg.MaxAttempts = 1
	conn, err := grpcx.Dial(cfg, nil, grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return ln.DialContext(ctx)
	}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return adminEnvironment{issuer: issuer, client: connectorv1.NewDeviceSessionServiceClient(conn)}
}

func (e adminEnvironment) principalContext(t *testing.T, p *principal.Principal) context.Context {
	t.Helper()
	token, _, err := e.issuer.Issue(p)
	require.NoError(t, err)
	return principal.WithToken(t.Context(), token)
}

type invisibleTargets struct{ devicev1.InternalServiceClient }

func (invisibleTargets) ResolveDeviceTargets(context.Context, *devicev1.ResolveDeviceTargetsRequest,
	...grpc.CallOption,
) (*devicev1.ResolveDeviceTargetsResponse, error) {
	return &devicev1.ResolveDeviceTargetsResponse{ExcludedCount: 1}, nil
}

func TestAdminAuthorization(t *testing.T) {
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{mqtest.RunServer(t)}
	conn, err := mq.Connect(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.Background())) })
	e := startAdmin(t, adminDeps{
		device: invisibleTargets{}, publisher: mq.NewPublisher(conn, mq.PublisherOptions{Service: "connector"}),
	})
	name := "deviceSessions/" + idgen.New().String()
	read := &connectorv1.GetDeviceSessionRequest{Name: name}
	kick := &connectorv1.DisconnectDeviceSessionRequest{Name: name}
	_, err = e.client.GetDeviceSession(t.Context(), read)
	require.Equal(t, errorx.ReasonUnauthenticated, errorx.ReasonOf(err))
	hidden := admin.ErrDeviceSessionNotFound.Reason()
	denied := errorx.ReasonPermissionDenied
	for _, tc := range []struct {
		name                    string
		typ                     principal.Type
		role, scope, read, kick string
	}{
		{"管理员", principal.TypeUser, "tenant_admin", "", hidden, hidden},
		{"只读角色", principal.TypeUser, "tenant_viewer", "", hidden, denied},
		{"无权限", principal.TypeUser, "guest", "", denied, denied},
		{"完整应用", principal.TypeApp, "tenant_admin", adminAll, hidden, hidden},
		{"应用范围限制", principal.TypeApp, "tenant_admin", adminRead, hidden, denied},
		{"应用角色限制", principal.TypeApp, "tenant_viewer", adminAll, hidden, denied},
		{"服务主体即使带范围也被拒", principal.TypeService, "tenant_admin", adminAll, denied, denied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &principal.Principal{
				Type: tc.typ, TenantID: idgen.New().String(), ID: idgen.New().String(),
				Roles: []string{tc.role}, DataScope: principal.ScopeAll,
			}
			if tc.typ == principal.TypeService {
				p.ID = "apigw"
			}
			if tc.scope != "" {
				p.Scopes = []string{tc.scope}
			}
			ctx := e.principalContext(t, p)
			_, err := e.client.GetDeviceSession(ctx, read)
			assert.Equal(t, tc.read, errorx.ReasonOf(err))
			if tc.read == hidden {
				assert.Equal(t, name, errorx.From(err).Metadata()["device_session"])
			}
			_, err = e.client.DisconnectDeviceSession(ctx, kick)
			assert.Equal(t, tc.kick, errorx.ReasonOf(err))
		})
	}
}
