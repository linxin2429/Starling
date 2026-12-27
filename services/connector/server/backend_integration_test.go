//go:build integration

package server

import (
	"context"
	"net"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/connector/conf"
)

const (
	nodeProduct = "a1B2c3D4e5F"
	nodeDevice  = "dev-0001"
	nodeClient  = nodeProduct + "." + nodeDevice
)

type testIdentity struct {
	tenantID, productID, deviceID, secret string
	resolves, products, syncs             atomic.Int64
	disabled                              atomic.Bool
	replacement                           atomic.Pointer[testIdentity]
}

type devicesEndpoint struct {
	devicev1.UnimplementedInternalServiceServer
	identity *testIdentity
}

func (s devicesEndpoint) ResolveDeviceAuthContext(_ context.Context, r *devicev1.ResolveDeviceAuthContextRequest,
) (*devicev1.DeviceAuthContext, error) {
	d := s.identity
	if next := d.replacement.Load(); next != nil {
		d = next
	}
	if r.GetProductKey() != nodeProduct || r.GetDeviceName() != nodeDevice {
		return nil, status.Error(codes.NotFound, "设备名错误")
	}
	d.resolves.Add(1)
	revision := int64(4)
	disabled := d.disabled.Load()
	if disabled {
		revision++
	}
	return &devicev1.DeviceAuthContext{
		ProductId: d.productID, TenantId: d.tenantID, DeviceId: d.deviceID, DeviceSecret: d.secret,
		Revision: revision, CredentialRevision: 1, Disabled: disabled,
	}, nil
}

type productsEndpoint struct {
	productv1.UnimplementedInternalServiceServer
	identity *testIdentity
}

func (s productsEndpoint) ResolveProductConfig(_ context.Context, r *productv1.ResolveProductConfigRequest,
) (*productv1.ProductConfig, error) {
	d := s.identity
	if r.GetProductKey() != nodeProduct {
		return nil, status.Error(codes.NotFound, "产品标识错误")
	}
	d.products.Add(1)
	return &productv1.ProductConfig{
		ProductId: d.productID, TenantId: d.tenantID, ProductKey: nodeProduct,
		NodeType: productv1.NodeType_NODE_TYPE_DIRECT, Revision: 8,
		Access: &productv1.AccessConfig{AuthTypes: []productv1.AuthType{productv1.AuthType_AUTH_TYPE_DEVICE_SECRET}},
	}, nil
}

type tenantEndpoint struct {
	iamv1.UnimplementedInternalServiceServer
	identity *testIdentity
}

func (s tenantEndpoint) ListTenantStates(context.Context, *iamv1.ListTenantStatesRequest,
) (*iamv1.ListTenantStatesResponse, error) {
	d := s.identity
	d.syncs.Add(1)
	return &iamv1.ListTenantStatesResponse{TenantStates: []*iamv1.TenantState{{
		TenantId: d.tenantID, State: iamv1.Tenant_STATE_ACTIVE, AggregateVersion: 4,
	}}}, nil
}

// 在测试下游验签服务身份。访问 IAM 的受众与产品、设备接口必须不同。
func serviceAuthentication(t *testing.T, c *conf.Config) grpc.UnaryServerInterceptor {
	t.Helper()
	keys, err := c.SigningKeys()
	require.NoError(t, err)
	cfg := c.PrincipalToken.PrincipalTokenConfig
	standard, err := authn.NewPrincipalTokenVerifier(cfg, keys, clock.Real())
	require.NoError(t, err)
	cfg.Audience = authn.AudienceInternalIAM
	iam, err := authn.NewPrincipalTokenVerifier(cfg, keys, clock.Real())
	require.NoError(t, err)
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		headers := metadata.ValueFromIncomingContext(ctx, grpcx.HeaderPrincipal)
		if len(headers) != 1 {
			return nil, status.Error(codes.Unauthenticated, "缺少唯一主体令牌")
		}
		verifier := standard
		if strings.HasPrefix(info.FullMethod, "/iot.iam.") {
			verifier = iam
		}
		p, err := verifier.VerifyPrincipalToken(ctx, headers[0])
		if err != nil || p.Type != principal.TypeService || p.ID != conf.Name {
			return nil, status.Error(codes.PermissionDenied, "接入服务身份不正确")
		}
		return handler(ctx, req)
	}
}

func launchBackend(t *testing.T, c *conf.Config) *testIdentity {
	t.Helper()
	id := &testIdentity{
		tenantID: idgen.NewString(), productID: idgen.NewString(), deviceID: idgen.NewString(), secret: idgen.Compact(idgen.New()),
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", testAddr)
	require.NoError(t, err)
	address := "passthrough:///" + ln.Addr().String()
	c.IAM.Target, c.Device.Target, c.Product.Target, c.PKI.Target = address, address, address, address
	backend := grpc.NewServer(grpc.UnaryInterceptor(serviceAuthentication(t, c)))
	iamv1.RegisterInternalServiceServer(backend, tenantEndpoint{identity: id})
	productv1.RegisterInternalServiceServer(backend, productsEndpoint{identity: id})
	devicev1.RegisterInternalServiceServer(backend, devicesEndpoint{identity: id})
	finished := make(chan error, 1)
	go func() { finished <- backend.Serve(ln) }()
	t.Cleanup(func() { backend.Stop(); require.NoError(t, <-finished) })
	return id
}
