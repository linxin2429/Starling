//go:build integration

package server

import (
	"context"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"google.golang.org/protobuf/proto"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/device/conf"
	"github.com/linxin2429/Starling/services/device/internal/data"
)

// VerifyProductSignature 在验证设备服务身份后只为已登记的产品和预定签名返回身份。
func (f *fakeProduct) VerifyProductSignature(ctx context.Context, req *productv1.VerifyProductSignatureRequest,
) (*productv1.VerifyProductSignatureResponse, error) {
	f.add(serviceCaller(ctx, f.verifier))
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, cfg := range f.products {
		if req.GetProductKey() == cfg.GetProductKey() && strings.HasPrefix(req.GetEt(), "00") &&
			req.GetSignature() == strings.Repeat("a", 64) {
			return &productv1.VerifyProductSignatureResponse{
				Valid: true, TenantId: cfg.GetTenantId(), ProductId: cfg.GetProductId(),
				DynamicRegistration: &productv1.DynamicRegistration{Enabled: true},
			}, nil
		}
	}
	return &productv1.VerifyProductSignatureResponse{}, nil
}

// registrationCluster 从部署脚本取出实际 ACL，在开启 Cluster 的单节点容器上验证命令及键权限。
func registrationCluster(t *testing.T) (cache.Config, *cache.Client) {
	t.Helper()
	ctx := t.Context()
	cfg := cache.DefaultConfig("device-test")
	cfg.Password = idgen.NewString()
	ctr, err := testcontainers.Run(ctx, testutil.ValkeyImage,
		testcontainers.WithExposedPorts("6379/tcp"),
		testcontainers.WithCmd("valkey-server", "--cluster-enabled", "yes", "--requirepass", cfg.Password),
		testcontainers.WithWaitStrategy(wait.ForListeningPort("6379/tcp")))
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err)
	addr, err := ctr.PortEndpoint(ctx, "6379/tcp", "")
	require.NoError(t, err)
	cfg.Addrs = []string{addr}
	cfg.MaxRetries = -1
	admin, err := cache.Open(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, admin.Close()) })
	host, port, err := net.SplitHostPort(addr)
	require.NoError(t, err)
	require.NoError(t, admin.ConfigSet(ctx, "cluster-announce-ip", host).Err())
	require.NoError(t, admin.ConfigSet(ctx, "cluster-announce-port", port).Err())
	require.NoError(t, admin.ClusterAddSlotsRange(ctx, 0, cache.SlotCount-1).Err())
	require.Eventually(t, func() bool {
		info, err := admin.ClusterInfo(ctx).Result()
		return err == nil && strings.Contains(info, "cluster_state:ok")
	}, 30*time.Second, 50*time.Millisecond)

	script, err := os.ReadFile("../../../deploy/valkey/start.sh")
	require.NoError(t, err)
	_, suffix, found := strings.Cut(string(script), "\nuser device on >${IOT_VALKEY_DEVICE_PASSWORD} ")
	require.True(t, found)
	rights, _, _ := strings.Cut(suffix, "\n")
	cfg.Mode, cfg.Username, cfg.Password = cache.ModeCluster, "device", idgen.NewString()
	permissions := strings.Fields(rights)
	args := make([]any, 0, 5+len(permissions))
	args = append(args, "ACL", "SETUSER", cfg.Username, "on", ">"+cfg.Password)
	for _, arg := range permissions {
		args = append(args, arg)
	}
	require.NoError(t, admin.Do(ctx, args...).Err())
	client, err := cache.Open(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	data.ProtectRequestWrites(client.UniversalClient)
	require.NoError(t, client.HGetAll(ctx, "iot:sess:{device}").Err())
	require.ErrorContains(t, client.Set(ctx, "iot:sess:{device}", "invalid", 0).Err(), "NOPERM")
	require.ErrorContains(t, client.Get(ctx, "iot:nonce:apigw:forbidden").Err(), "NOPERM")
	t.Run("lost_nonce_reply", func(t *testing.T) { checkLostNonceReply(t, client, admin) })
	return cfg, admin
}

// 在主节点已经执行 SET NX 之后注入丢应答，覆盖 Cluster 在节点之外的重试循环。
type lostNonceReply struct {
	writes atomic.Int32
}

func (*lostNonceReply) DialHook(next redis.DialHook) redis.DialHook { return next }

func (*lostNonceReply) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h *lostNonceReply) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		if cmd.Name() == "set" && h.writes.Add(1) == 1 && err == nil {
			return io.EOF
		}
		return err
	}
}

func checkLostNonceReply(t *testing.T, client, admin *cache.Client) {
	t.Helper()
	ctx := t.Context()
	cluster, ok := client.UniversalClient.(*redis.ClusterClient)
	require.True(t, ok)
	hook := &lostNonceReply{}
	require.NoError(t, cluster.ForEachMaster(ctx, func(_ context.Context, master *redis.Client) error {
		master.AddHook(hook)
		return nil
	}))
	limits := conf.DefaultConfig().Registration
	guard, err := data.NewRegistrationGuard(client, limits.PerIP, limits.PerProduct)
	require.NoError(t, err)
	_, err = guard.Claim(ctx, "a1B2c3D4e5F", "dev:0001", "lost-0001", 15*time.Minute)
	count, readErr := admin.Exists(ctx, "iot:nonce:device:reg:a1B2c3D4e5F:dev:0001:lost-0001").Result()
	require.NoError(t, readErr)
	require.Equal(t, int64(1), count)
	require.Equal(t, int32(1), hook.writes.Load())
	require.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
	require.ErrorIs(t, err, io.EOF)
}

func TestAuthorizeDeviceRegistration(t *testing.T) {
	cfg, admin := registrationCluster(t)
	e := startServer(t, func(c *conf.Config) {
		c.Cache = cfg
		c.Internal.Callers["connector"] = append(c.Internal.Callers["connector"], conf.PermAuthorizeRegistration)
		c.Registration.PerIP.Burst = 1
		c.Registration.PerIP.Rate = 1
		c.Registration.PerProduct.Rate = 1
	})
	tenant, product := idgen.NewString(), idgen.NewString()
	const key = "a1B2c3D4e5F"
	e.product.put(&productv1.ProductConfig{TenantId: tenant, ProductId: product, ProductKey: key})
	client := devicev1.NewInternalServiceClient(e.conn)
	req := &devicev1.AuthorizeDeviceRegistrationRequest{
		ProductKey: key, DeviceName: "dev:0001", ExpireTime: "00" + strconv.FormatInt(clock.Real().Now().Unix(), 10),
		Signature: strings.Repeat("a", 64), Nonce: "nonce-0001", SourceIp: "2001:db8:1::1",
		Channel: devicev1.RegistrationChannel_REGISTRATION_CHANNEL_MQTT,
	}
	_, err := client.AuthorizeDeviceRegistration(serviceCtx(t, e.data), req)
	require.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(grpcx.FromError(err)))
	ctx := serviceCtx(t, e.connector)
	invalid := proto.CloneOf(req)
	invalid.Nonce = "bad"
	_, err = client.AuthorizeDeviceRegistration(ctx, invalid)
	require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(grpcx.FromError(err)))
	count, err := admin.Exists(ctx, "iot:rl:device:reg:ip:{2001:db8:1::}").Result()
	require.NoError(t, err)
	require.Zero(t, count)

	// 同一个签名从不同通道和来源并发提交，必须只有一个验签。
	mirror := proto.CloneOf(req)
	mirror.Channel = devicev1.RegistrationChannel_REGISTRATION_CHANNEL_HTTPS
	mirror.SourceIp = "192.0.2.1"
	type result struct {
		resp *devicev1.AuthorizeDeviceRegistrationResponse
		err  error
	}
	done := make(chan result, 2)
	for _, r := range []*devicev1.AuthorizeDeviceRegistrationRequest{req, mirror} {
		go func() {
			resp, callErr := client.AuthorizeDeviceRegistration(ctx, r)
			done <- result{resp, callErr}
		}()
	}
	a, b := <-done, <-done
	if a.err != nil {
		a, b = b, a
	}
	require.NoError(t, a.err)
	require.Equal(t, tenant, a.resp.GetTenantId())
	require.Equal(t, product, a.resp.GetProductId())
	require.Equal(t, "DEVICE_REGISTRATION_SIGNATURE_INVALID", errorx.ReasonOf(grpcx.FromError(b.err)))
	require.Equal(t, []string{"service:device"}, e.product.seenCallers())
	ttl, err := admin.TTL(ctx, "iot:nonce:device:reg:"+key+":dev:0001:nonce-0001").Result()
	require.NoError(t, err)
	require.Positive(t, ttl)
	require.LessOrEqual(t, ttl, 15*time.Minute)
	count, err = admin.Exists(ctx, "iot:rl:device:reg:pk:{"+key+"}").Result()
	require.NoError(t, err)
	require.Positive(t, count)
	req.Nonce = "nonce-0002"
	req.SourceIp = "2001:db8:1::2"
	_, err = client.AuthorizeDeviceRegistration(ctx, req)
	require.Equal(t, errorx.ReasonRateLimited, errorx.ReasonOf(grpcx.FromError(err)))
	require.NoError(t, admin.Do(ctx, "ACL", "SETUSER", "device", "-eval", "-evalsha").Err())
	_, err = client.AuthorizeDeviceRegistration(ctx, req)
	require.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(grpcx.FromError(err)))
	require.Equal(t, []string{"service:device"}, e.product.seenCallers())
}
