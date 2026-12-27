//go:build integration

package device

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/conf"
	"github.com/linxin2429/Starling/services/device/server"
)

const (
	apigwKID        = "apigwit1"
	deviceKID       = "deviceit1"
	deviceAdminRole = "device_admin"
)

// signer 以一把内部令牌签名密钥签发主体令牌（受众 iot-internal）。
type signer struct {
	issuer *authn.PrincipalTokenIssuer
	// public 与 private 为公钥与私钥 PEM（公钥登记到 device 的 principal_token.keys，device 自身的私钥经配置注入）。
	public, private string
}

// newSigner 生成 kid 的签名密钥与签发器。
func newSigner(t *testing.T, kid string) *signer {
	t.Helper()
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	priv, err := k.MarshalPEM()
	require.NoError(t, err)
	pub, err := authn.MarshalPublicKeyPEM(k.Public().Key)
	require.NoError(t, err)
	ks, err := authn.NewKeySetFromConfig(authn.KeySetConfig{
		Active: kid, Keys: []authn.KeyConfig{{ID: kid, PrivateKey: string(priv)}},
	})
	require.NoError(t, err)
	iss, err := authn.NewPrincipalTokenIssuer(authn.DefaultPrincipalTokenConfig(), ks, clock.Real(), idgen.V7{})
	require.NoError(t, err)
	return &signer{issuer: iss, public: string(pub), private: string(priv)}
}

// fakeIAM 是 iam InternalService 的替身：deviceAdminRole 拥有全部 product 权限。
type fakeIAM struct {
	iamv1.UnimplementedInternalServiceServer
}

// ResolveRolePermissions 实现 iamv1.InternalServiceServer。
func (fakeIAM) ResolveRolePermissions(_ context.Context, req *iamv1.ResolveRolePermissionsRequest,
) (*iamv1.ResolveRolePermissionsResponse, error) {
	var perms []string
	if req.GetRole() == deviceAdminRole {
		perms = []string{"device:*:*"}
	}
	return &iamv1.ResolveRolePermissionsResponse{Permissions: perms, PermVersion: 1}, nil
}

// catalog 在第一个产品被删除后仍能为第二个产品提供配置。
type catalog struct {
	productv1.UnimplementedInternalServiceServer
	tenant, primary, secondary uuid.UUID
	deleted                    atomic.Bool
}

// ResolveProductConfig 支持按产品 ID 与按 productKey 的两次独立核实。
func (c *catalog) ResolveProductConfig(_ context.Context, req *productv1.ResolveProductConfigRequest,
) (*productv1.ProductConfig, error) {
	ref := req.GetProduct()
	for id, key := range map[uuid.UUID]string{c.primary: "p1111111111", c.secondary: "p2222222222"} {
		if id == c.primary && c.deleted.Load() {
			continue
		}
		if req.GetProductKey() == key || (ref.GetProductId() == id.String() && ref.GetTenantId() == c.tenant.String()) {
			return &productv1.ProductConfig{
				TenantId: c.tenant.String(), ProductId: id.String(), ProductKey: key,
				NodeType: productv1.NodeType_NODE_TYPE_DIRECT, Revision: 1,
			}, nil
		}
	}
	return nil, grpcx.ToStatus(errorx.NotFound("PRODUCT_NOT_FOUND", "产品不存在"), "product.iot", nil, nil).Err()
}

func (c *catalog) start(t *testing.T) string {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s := grpc.NewServer()
	iamv1.RegisterInternalServiceServer(s, fakeIAM{})
	productv1.RegisterInternalServiceServer(s, c)
	go func() { _ = s.Serve(ln) }()
	t.Cleanup(s.Stop)
	return "passthrough:///" + ln.Addr().String()
}

// startStack 迁移独立数据库，启动 device 与测试替身，返回北向用户身份与消息发布连接。
func (c *catalog) startStack(t *testing.T) (*grpc.ClientConn, *mq.Conn, string) {
	t.Helper()
	ctx := t.Context()
	gw, self := newSigner(t, apigwKID), newSigner(t, deviceKID)
	d := pg.NewDatabase(t)
	pool := func(dsn string) db.Config {
		cfg := db.DefaultConfig("device-scenario")
		cfg.DSN, cfg.Password = dsn, d.Password
		return cfg
	}
	cfg := conf.DefaultConfig()
	cfg.App.Log.Level = "warn"
	cfg.App.Admin.Addr, cfg.GRPC.Addr = "127.0.0.1:0", "127.0.0.1:0"
	cfg.App.Shutdown.DrainDelay = 0
	cfg.DB.DSN, cfg.DB.Password = d.AppDSN, d.Password
	cfg.DBPlatform.DSN, cfg.DBPlatform.Password = d.PlatformDSN, d.Password
	cfg.DBPlatform.AllowPlatform = true
	cfg.Migrate.Config = pool(d.MigratorDSN)
	cfg.Migrate.AppRole, cfg.Migrate.PlatformRole = d.AppRole(), d.PlatformRole()
	cfg.NATS.Servers, cfg.NATS.User = []string{natsURL}, ""
	cfg.KMS.Local = crypto.LocalKMSConfig{Primary: 1, Keys: crypto.FormatKeyringEntry(1, crypto.GenerateKey())}
	cfg.OSS.Endpoint, cfg.OSS.AccessKey, cfg.OSS.SecretKey = s3.Endpoint, s3.AppAccessKey, s3.AppSecretKey
	cfg.IAM.Target = c.start(t)
	cfg.Product.Target = cfg.IAM.Target
	cfg.ServiceToken = conf.ServiceTokenConfig{Active: deviceKID, Keys: map[string]conf.ServiceKey{
		deviceKID: {PrivateKey: self.private},
	}}
	cfg.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{
		apigwKID: {PublicKey: gw.public, Service: "apigw", PrincipalTypes: []string{"user", "app", "service"}},
	}
	cfg.Pagination.Key = strings.Repeat("p", 40)
	require.NoError(t, cfg.Validate())
	require.NoError(t, server.RunMigrate(ctx, &cfg, []string{db.MigrateUp}, io.Discard))
	h, err := server.New(ctx, &cfg, app.WithoutDefaultLogger())
	require.NoError(t, err)
	run(t, "device", h.Run)
	require.Eventually(t, func() bool { return ready(ctx, h.AdminAddr()) }, 45*time.Second, 50*time.Millisecond)
	conn, err := grpcx.Dial(grpcx.DefaultClientConfig("passthrough:///"+h.GRPCAddr()), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	bus, err := mq.Connect(ctx, mq.Config{Servers: []string{natsURL}})
	require.NoError(t, err)
	t.Cleanup(func() { _ = bus.Close(context.Background()) })
	token, _, err := gw.issuer.Issue(&principal.Principal{
		Type: principal.TypeUser, ID: idgen.New().String(), TenantID: c.tenant.String(),
		Roles: []string{deviceAdminRole}, DataScope: principal.ScopeAll,
	})
	require.NoError(t, err)
	return conn, bus, token
}

func run(t *testing.T, name string, fn func(context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- fn(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("%s 退出失败: %v", name, err)
			}
		case <-time.After(30 * time.Second):
			t.Errorf("%s 未在 30s 内退出", name)
		}
	})
}

// ready 判断管理端口的 /readyz 是否返回 200。
func ready(ctx context.Context, addr string) bool {
	if addr == "" {
		return false
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/readyz", http.NoBody)
	if err != nil {
		return false
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return false
	}
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}
