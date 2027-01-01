//go:build integration

package server

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/productclient"
	pkgtestutil "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/device/conf"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/data"
	"github.com/linxin2429/Starling/services/device/internal/testutil"
)

// 本文件是 device 的模块内装配集成测试，也是 T2～T6 共享的测试环境（设计第 19 节「并行约束」）：T2～T6 只在 implemented()
// 中追加本任务实现的方法全名，T3、T5 另在 expectedDurables 中追加本任务创建的 durable，不改其他内容。

// 包级共享的依赖容器（TEST-26：每个测试包启动一次，测试之间用独立的库与 leader bucket 隔离）。
var (
	pg      *pkgtestutil.Postgres
	natsURL string
	s3      *pkgtestutil.SeaweedFS
	seq     atomic.Int64
)

func TestMain(m *testing.M) {
	os.Exit(runMain(m))
}

func runMain(m *testing.M) int {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	var err error
	if pg, err = pkgtestutil.StartPostgres(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = pg.Terminate() }()
	nc, err := tcnats.Run(ctx, pkgtestutil.NATSImage, testcontainers.WithCmd("-js"), pkgtestutil.NATSReady())
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = testcontainers.TerminateContainer(nc) }()
	if natsURL, err = nc.ConnectionString(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if err := ensureStreams(ctx, natsURL, requiredStreams(mq.DefaultPartitions)...); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if s3, err = pkgtestutil.StartSeaweedFS(ctx, ExportsBucket); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = s3.Terminate(context.WithoutCancel(ctx)) }()
	return m.Run()
}

// ensureStreams 创建 stream（生产由部署流程创建，device 启动时只校验）。
func ensureStreams(ctx context.Context, url string, cfgs ...jetstream.StreamConfig) error {
	c, err := nats.Connect(url)
	if err != nil {
		return err
	}
	defer c.Close()
	js, err := jetstream.New(c)
	if err != nil {
		return err
	}
	return mq.EnsureStreams(ctx, js, cfgs...)
}

// serviceCaller 校验入站的内部令牌并返回调用方（type:id）；没有令牌为 anonymous，校验失败为 invalid。
func serviceCaller(ctx context.Context, v *authn.PrincipalTokenVerifier) string {
	md, _ := metadata.FromIncomingContext(ctx)
	vals := md.Get(grpcx.HeaderPrincipal)
	if len(vals) != 1 {
		return "anonymous"
	}
	p, err := v.VerifyPrincipalToken(ctx, vals[0])
	if err != nil {
		return "invalid"
	}
	return p.Type.String() + ":" + p.ID
}

// callerLog 记录替身服务看到的调用方。
type callerLog struct {
	mu      sync.Mutex
	callers []string
}

func (l *callerLog) add(c string) {
	l.mu.Lock()
	l.callers = append(l.callers, c)
	l.mu.Unlock()
}

func (l *callerLog) seenCallers() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.callers)
}

// fakeIAM 是 iam InternalService 的替身：按角色返回权限、按部门树展开部门，并记录调用身份（device 须以自身服务身份调用）。
type fakeIAM struct {
	iamv1.UnimplementedInternalServiceServer
	callerLog
	verifier *authn.PrincipalTokenVerifier
	mu       sync.Mutex
	children map[string][]string // 部门 → 直接下级
}

// rolePermissions 是替身 iam 的角色 → 权限。
var rolePermissions = map[string][]string{
	"device_admin": {"device:*:*"},
	"viewer":       {"device:device:read"},
	"group_reader": {"device:deviceGroup:read"},
}

// ResolveRolePermissions 实现 iamv1.InternalServiceServer。
func (f *fakeIAM) ResolveRolePermissions(ctx context.Context, req *iamv1.ResolveRolePermissionsRequest,
) (*iamv1.ResolveRolePermissionsResponse, error) {
	f.add(serviceCaller(ctx, f.verifier))
	return &iamv1.ResolveRolePermissionsResponse{Permissions: rolePermissions[req.GetRole()], PermVersion: 1}, nil
}

// ExpandDepartments 实现 iamv1.InternalServiceServer：返回部门自身与全部下级（按 setChildren 登记的部门树）。
func (f *fakeIAM) ExpandDepartments(ctx context.Context, req *iamv1.ExpandDepartmentsRequest,
) (*iamv1.ExpandDepartmentsResponse, error) {
	f.add(serviceCaller(ctx, f.verifier))
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	queue := slices.Clone(req.GetDepartmentIds())
	for len(queue) > 0 {
		d := queue[0]
		queue = queue[1:]
		if !slices.Contains(out, d) {
			out = append(out, d)
			queue = append(queue, f.children[d]...)
		}
	}
	return &iamv1.ExpandDepartmentsResponse{DepartmentIds: out, OrgTreeVersion: 1}, nil
}

// setChildren 登记部门 parent 的直接下级。
func (f *fakeIAM) setChildren(parent string, children ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.children[parent] = children
}

// fakeProduct 是 product InternalService 的替身：按产品 ID（含租户）或 productKey 返回 put 登记的产品配置，未登记时返回
// PRODUCT_NOT_FOUND，并记录调用身份（device 须以自身服务身份调用）。
type fakeProduct struct {
	productv1.UnimplementedInternalServiceServer
	callerLog
	verifier *authn.PrincipalTokenVerifier
	mu       sync.Mutex
	products map[string]*productv1.ProductConfig // 产品 ID → 配置
}

// put 登记（或替换）一个产品配置。
func (f *fakeProduct) put(cfg *productv1.ProductConfig) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.products[cfg.GetProductId()] = proto.Clone(cfg).(*productv1.ProductConfig)
}

// remove 删除一个产品（之后返回 PRODUCT_NOT_FOUND）。
func (f *fakeProduct) remove(productID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.products, productID)
}

// ResolveProductConfig 实现 productv1.InternalServiceServer。
func (f *fakeProduct) ResolveProductConfig(ctx context.Context, req *productv1.ResolveProductConfigRequest,
) (*productv1.ProductConfig, error) {
	f.add(serviceCaller(ctx, f.verifier))
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, cfg := range f.products {
		ref := req.GetProduct()
		if req.GetProductKey() != "" && cfg.GetProductKey() == req.GetProductKey() ||
			ref != nil && cfg.GetProductId() == ref.GetProductId() && cfg.GetTenantId() == ref.GetTenantId() {
			return proto.Clone(cfg).(*productv1.ProductConfig), nil
		}
	}
	notFound := errorx.NotFound(productv1.ProductErrorReason_PRODUCT_ERROR_REASON_PRODUCT_NOT_FOUND.Reason(), "产品不存在")
	return nil, grpcx.ToStatus(notFound, "product.iot", nil, nil).Err()
}

// newFakeVerifier 创建替身服务的令牌校验器：只信任 device 的服务身份公钥（受众 audience）。
func newFakeVerifier(t *testing.T, devicePub, audience string) *authn.PrincipalTokenVerifier {
	t.Helper()
	keys, policies, err := authn.NewVerifierKeys(map[string]authn.VerifierKeyConfig{
		"deviceit1": {PublicKey: devicePub, Service: "device", PrincipalTypes: []string{"service"}},
	})
	require.NoError(t, err)
	cfg := authn.DefaultPrincipalTokenConfig()
	cfg.Audience = audience
	v, err := authn.NewPrincipalTokenVerifier(cfg, keys, clock.Real(), authn.WithKeyPolicies(policies))
	require.NoError(t, err)
	return v
}

// serveFake 启动一个替身 gRPC 服务，返回监听地址。
func serveFake(t *testing.T, register func(s *grpc.Server)) string {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s := grpc.NewServer()
	register(s)
	go func() { _ = s.Serve(ln) }()
	t.Cleanup(s.Stop)
	return ln.Addr().String()
}

// startFakes 启动替身 iam（受众 iot-internal-iam）与 product（受众 iot-internal），都只信任 device 的服务身份公钥。
func startFakes(t *testing.T, devicePub string) (*fakeIAM, string, *fakeProduct, string) {
	t.Helper()
	iam := &fakeIAM{verifier: newFakeVerifier(t, devicePub, authn.AudienceInternalIAM), children: map[string][]string{}}
	iamAddr := serveFake(t, func(s *grpc.Server) { iamv1.RegisterInternalServiceServer(s, iam) })
	product := &fakeProduct{
		verifier: newFakeVerifier(t, devicePub, authn.DefaultPrincipalTokenConfig().Audience),
		products: map[string]*productv1.ProductConfig{},
	}
	productAddr := serveFake(t, func(s *grpc.Server) { productv1.RegisterInternalServiceServer(s, product) })
	return iam, iamAddr, product, productAddr
}

// testEnv 是运行中的 device 实例。
type testEnv struct {
	cfg       *conf.Config
	db        *testutil.DB
	handle    *Handle
	iam       *fakeIAM
	product   *fakeProduct
	apigw     *testutil.Signer
	productSv *testutil.Signer // product 服务（CountProductDevices）
	pki       *testutil.Signer
	data      *testutil.Signer
	connector *testutil.Signer
	command   *testutil.Signer
	push      *testutil.Signer
	rule      *testutil.Signer
	alarm     *testutil.Signer
	rogue     *testutil.Signer // kid 已登记、但不在 internal.callers 中
	conn      *grpc.ClientConn
	cancel    context.CancelFunc
	done      chan error
}

// testConfig 构造可通过校验的完整配置（开发值，不用于生产）；signers 为 principal_token.keys 中登记的签发方。
// 返回配置与 device 服务身份的公钥（替身服务据此校验 device 的出站调用）。
func testConfig(t *testing.T, d *pkgtestutil.Database, signers ...*testutil.Signer) (*conf.Config, string) {
	t.Helper()
	n := seq.Add(1)
	cfg := conf.DefaultConfig()
	cfg.App.Admin.Addr = "127.0.0.1:0"
	cfg.App.Log.Level = "error"
	cfg.App.Shutdown.DrainDelay = 0 // 直接连接 gRPC 测试实例，无负载均衡摘流等待。
	cfg.App.Shutdown.Timeout = 20 * time.Second
	cfg.GRPC.Addr = "127.0.0.1:0"
	cfg.DB = testutil.Config(d.AppDSN, d.Password, func(c *db.Config) { c.MaxConns = cfg.DB.MaxConns })
	cfg.DBPlatform = testutil.Config(d.PlatformDSN, d.Password, func(c *db.Config) {
		c.MaxConns, c.AllowPlatform = 2, true
	})
	cfg.Migrate.Config = testutil.Config(d.MigratorDSN, d.Password, nil)
	cfg.Migrate.AppRole, cfg.Migrate.PlatformRole = d.AppRole(), d.PlatformRole()
	cfg.NATS.Servers = []string{natsURL}
	cfg.Leader.Bucket = fmt.Sprintf("device_it_%d", n)
	cfg.KMS.Local = crypto.LocalKMSConfig{Primary: 1, Keys: crypto.FormatKeyringEntry(1, crypto.GenerateKey())}
	cfg.OSS.Endpoint, cfg.OSS.AccessKey, cfg.OSS.SecretKey = s3.Endpoint, s3.AppAccessKey, s3.AppSecretKey
	cfg.IAM.Target, cfg.Product.Target = "127.0.0.1:1", "127.0.0.1:1"
	sk, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	priv, err := sk.MarshalPEM()
	require.NoError(t, err)
	pub, err := authn.MarshalPublicKeyPEM(sk.Public().Key)
	require.NoError(t, err)
	cfg.ServiceToken = conf.ServiceTokenConfig{Active: "deviceit1", Keys: map[string]conf.ServiceKey{
		"deviceit1": {PrivateKey: string(priv)},
	}}
	cfg.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{}
	for _, s := range signers {
		cfg.PrincipalToken.Keys[s.Key.ID] = s.Verifier // kid 取签名密钥的标识（JWK 指纹）
	}
	cfg.Pagination.Key = strings.Repeat("p", 40)
	require.NoError(t, cfg.Validate())
	return &cfg, string(pub)
}

// startServer 迁移测试库并启动 device（替身 iam 与 product 只信任本实例的服务身份），等待就绪；mutate 在启动前修改配置。
func startServer(t *testing.T, mutate ...func(c *conf.Config)) *testEnv {
	t.Helper()
	d := testutil.NewDB(t, pg, clock.Real())
	e := &testEnv{
		db:        d,
		apigw:     testutil.NewSigner(t, "apigw", []string{"user", "app", "service"}, "iot-internal"),
		productSv: testutil.NewSigner(t, "product", []string{"service"}, "iot-internal"),
		pki:       testutil.NewSigner(t, "pki", []string{"service"}, "iot-internal"),
		data:      testutil.NewSigner(t, "data", []string{"service"}, "iot-internal"),
		connector: testutil.NewSigner(t, "connector", []string{"service"}, "iot-internal"),
		command:   testutil.NewSigner(t, "command", []string{"service"}, "iot-internal"),
		push:      testutil.NewSigner(t, "push", []string{"service"}, "iot-internal"),
		rule:      testutil.NewSigner(t, "rule", []string{"service"}, "iot-internal"),
		alarm:     testutil.NewSigner(t, "alarm", []string{"service"}, "iot-internal"),
		rogue:     testutil.NewSigner(t, "rogue", []string{"service"}, "iot-internal"),
	}
	cfg, pub := testConfig(t, d.Database, e.apigw, e.productSv, e.pki, e.data, e.connector, e.command, e.push,
		e.rule, e.alarm, e.rogue)
	var iamAddr, productAddr string
	e.iam, iamAddr, e.product, productAddr = startFakes(t, pub)
	cfg.IAM.Target, cfg.Product.Target = iamAddr, productAddr
	for _, m := range mutate {
		m(cfg)
	}
	e.cfg = cfg
	h, err := New(context.Background(), e.cfg)
	require.NoError(t, err)
	e.handle = h
	runCtx, cancel := context.WithCancel(context.Background())
	e.cancel, e.done = cancel, make(chan error, 1)
	go func() { e.done <- h.Run(runCtx) }()
	t.Cleanup(e.stop)
	require.Eventually(t, func() bool {
		if h.AdminAddr() == "" {
			return false
		}
		status, _ := e.adminGet(t, "/readyz")
		return status == http.StatusOK
	}, 30*time.Second, 50*time.Millisecond, "device 未就绪")
	clientCfg := grpcx.DefaultClientConfig(h.GRPCAddr())
	clientCfg.MaxAttempts = 1 // 与 apigw 一致，北向写请求收到 UNAVAILABLE 后不自动重试。
	e.conn, err = grpcx.Dial(clientCfg, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = e.conn.Close() })
	return e
}

func (e *testEnv) stop() {
	e.cancel()
	select {
	case <-e.done:
	case <-time.After(30 * time.Second):
	}
}

// adminGet 读取管理端口上的资源。
func (e *testEnv) adminGet(t *testing.T, path string) (int, string) {
	t.Helper()
	resp, err := http.Get("http://" + e.handle.AdminAddr() + path) //nolint:noctx // 测试
	if err != nil {
		return 0, ""
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, string(body)
}

// call 以令牌 token（为空表示不带令牌）调用 method，返回错误类别（成功为 CodeOK）。
func (e *testEnv) call(t *testing.T, token, method string, req proto.Message) errorx.Code {
	t.Helper()
	ctx := context.Background()
	if token != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, grpcx.HeaderPrincipal, token)
	}
	err := e.conn.Invoke(ctx, method, req, &emptypb.Empty{})
	if err == nil {
		return errorx.CodeOK
	}
	return errorx.CodeOf(grpcx.FromError(err))
}

// implemented 判断 method 是否已由子领域任务替换为真实实现。T2～T6 实现方法后在这里追加方法全名
// （InternalService 由 T2 追加 CountProductDevices、T6 追加另外三个）。
func implemented(method string) bool {
	return slices.Contains([]string{
		// T2：DeviceService 全部方法与 InternalService.CountProductDevices
		devicev1.DeviceService_GetDevice_FullMethodName,
		devicev1.DeviceService_DebugDevice_FullMethodName,
		devicev1.DeviceService_ListDevices_FullMethodName,
		devicev1.DeviceService_CreateDevice_FullMethodName,
		devicev1.DeviceService_BatchCreateDevices_FullMethodName,
		devicev1.DeviceService_UpdateDevice_FullMethodName,
		devicev1.DeviceService_DeleteDevice_FullMethodName,
		devicev1.DeviceService_EnableDevice_FullMethodName,
		devicev1.DeviceService_DisableDevice_FullMethodName,
		devicev1.DeviceService_ResetDeviceSecret_FullMethodName,
		devicev1.DeviceService_RevealDeviceSecret_FullMethodName,
		devicev1.DeviceService_BatchRevealDeviceSecrets_FullMethodName,
		devicev1.InternalService_CountProductDevices_FullMethodName,
		devicev1.InternalService_AuthorizeDeviceRegistration_FullMethodName,
		// T4：DeviceGroupService 全部方法
		devicev1.DeviceGroupService_GetDeviceGroup_FullMethodName,
		devicev1.DeviceGroupService_ListDeviceGroups_FullMethodName,
		devicev1.DeviceGroupService_CreateDeviceGroup_FullMethodName,
		devicev1.DeviceGroupService_UpdateDeviceGroup_FullMethodName,
		devicev1.DeviceGroupService_DeleteDeviceGroup_FullMethodName,
		devicev1.DeviceGroupService_AddDeviceGroupDevices_FullMethodName,
		devicev1.DeviceGroupService_RemoveDeviceGroupDevices_FullMethodName,
		// T5：DeviceImportTaskService 与 DeviceExportTaskService 全部方法
		devicev1.DeviceImportTaskService_GenerateDeviceImportUploadUrl_FullMethodName,
		devicev1.DeviceImportTaskService_CreateDeviceImportTask_FullMethodName,
		devicev1.DeviceImportTaskService_GetDeviceImportTask_FullMethodName,
		devicev1.DeviceImportTaskService_ListDeviceImportTasks_FullMethodName,
		devicev1.DeviceImportTaskService_CancelDeviceImportTask_FullMethodName,
		devicev1.DeviceImportTaskService_GenerateDeviceImportTaskDownloadUrl_FullMethodName,
		devicev1.DeviceExportTaskService_CreateDeviceExportTask_FullMethodName,
		devicev1.DeviceExportTaskService_GetDeviceExportTask_FullMethodName,
		devicev1.DeviceExportTaskService_ListDeviceExportTasks_FullMethodName,
		devicev1.DeviceExportTaskService_CancelDeviceExportTask_FullMethodName,
		devicev1.DeviceExportTaskService_GenerateDeviceExportTaskDownloadUrl_FullMethodName,
		// T6：InternalService 的认证上下文、设备集合与设备身份
		devicev1.InternalService_ResolveDeviceAuthContext_FullMethodName,
		devicev1.InternalService_ResolveDeviceTargets_FullMethodName,
		devicev1.InternalService_ResolveDeviceIdentity_FullMethodName,
		devicev1.InternalService_BatchGetRuleScope_FullMethodName,
		devicev1.InternalService_ListRuleScope_FullMethodName,
		devicev1.InternalService_ListRuleScopeChanges_FullMethodName,
		devicev1.InternalService_ReportSecurityWindow_FullMethodName,
		devicev1.InternalService_BatchResolveSubDevices_FullMethodName,
		devicev1.InternalService_CheckAttachedProducts_FullMethodName,
		devicev1.InternalService_BatchGetDeviceGateways_FullMethodName,
		devicev1.DeviceService_ListSubDevices_FullMethodName,
		devicev1.DeviceService_AttachSubDevices_FullMethodName,
		devicev1.DeviceService_DetachSubDevices_FullMethodName,
	}, method)
}

// expectedDurables 是 device 创建的 durable，每个 EVENTS 分区使用相同的名字。
func expectedDurables(stream string) []string {
	switch stream {
	case mq.StreamDomain:
		return []string{"device-dom-product"}
	case mq.StreamTasks:
		return []string{"device-task-import", "device-task-export"}
	default:
		return []string{"device-status", "device-shadow", "device-request", "device-file"}
	}
}

// businessCodes 是已实现的方法对随机 ID 的合法请求可能得到的业务结果（成功、资源不存在、参数或前置条件不满足等）；
// 认证鉴权失败、UNIMPLEMENTED、INTERNAL、UNAVAILABLE 等都说明装配或实现有缺陷。
var businessCodes = []errorx.Code{
	errorx.CodeOK, errorx.CodeInvalidArgument, errorx.CodeNotFound, errorx.CodeAlreadyExists,
	errorx.CodeFailedPrecondition, errorx.CodeAborted, errorx.CodeResourceExhausted,
}

// assertPassed 断言调用通过了鉴权并到达处理逻辑：桩返回 UNIMPLEMENTED，已实现的方法返回 businessCodes 之一。
func assertPassed(t *testing.T, method string, code errorx.Code, msg string) {
	t.Helper()
	if !implemented(method) {
		assert.Equal(t, errorx.CodeUnimplemented, code, msg)
		return
	}
	assert.Contains(t, businessCodes, code, msg)
}

// validRequests 返回五个服务全部方法的合法请求（通过 protovalidate，用于确认鉴权放行后到达桩或真实实现）。
func validRequests() map[string]proto.Message {
	end := clock.Real().Now().UTC().Truncate(time.Minute)
	id := idgen.New().String()
	device := "devices/" + id
	group := "deviceGroups/" + id
	importTask := "deviceImportTasks/" + id
	exportTask := "deviceExportTasks/" + id
	product := "products/" + id
	scope := &devicev1.TargetScope{DataScope: iamv1.DataScope_DATA_SCOPE_ALL}
	return map[string]proto.Message{
		devicev1.DeviceService_GetDevice_FullMethodName:   &devicev1.GetDeviceRequest{Name: device},
		devicev1.DeviceService_ListDevices_FullMethodName: &devicev1.ListDevicesRequest{},
		devicev1.DeviceService_CreateDevice_FullMethodName: &devicev1.CreateDeviceRequest{
			Device: &devicev1.Device{Product: product, DeviceName: "dev-0001"},
		},
		devicev1.DeviceService_BatchCreateDevices_FullMethodName: &devicev1.BatchCreateDevicesRequest{
			Requests: []*devicev1.CreateDeviceRequest{{Device: &devicev1.Device{Product: product, DeviceName: "dev-0002"}}},
		},
		devicev1.DeviceService_UpdateDevice_FullMethodName: &devicev1.UpdateDeviceRequest{
			Device:     &devicev1.Device{Name: device, DisplayName: "演示"},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"display_name"}},
		},
		devicev1.DeviceService_DeleteDevice_FullMethodName:       &devicev1.DeleteDeviceRequest{Name: device},
		devicev1.DeviceService_EnableDevice_FullMethodName:       &devicev1.EnableDeviceRequest{Name: device},
		devicev1.DeviceService_DisableDevice_FullMethodName:      &devicev1.DisableDeviceRequest{Name: device},
		devicev1.DeviceService_ResetDeviceSecret_FullMethodName:  &devicev1.ResetDeviceSecretRequest{Name: device},
		devicev1.DeviceService_RevealDeviceSecret_FullMethodName: &devicev1.RevealDeviceSecretRequest{Name: device},
		devicev1.DeviceService_BatchRevealDeviceSecrets_FullMethodName: &devicev1.BatchRevealDeviceSecretsRequest{
			Names: []string{device},
		},
		devicev1.DeviceService_DebugDevice_FullMethodName: &devicev1.DebugDeviceRequest{
			Name: device, Topic: "/sys/pk/dev-0001/thing/property/post", Payload: []byte("{}"),
		},
		devicev1.DeviceService_ListSubDevices_FullMethodName: &devicev1.ListSubDevicesRequest{Parent: device},
		devicev1.DeviceService_AttachSubDevices_FullMethodName: &devicev1.AttachSubDevicesRequest{
			Name: device, SubDevices: []string{"devices/" + idgen.New().String()},
		},
		devicev1.DeviceService_DetachSubDevices_FullMethodName: &devicev1.DetachSubDevicesRequest{
			Name: device, SubDevices: []string{"devices/" + idgen.New().String()},
		},
		devicev1.DeviceGroupService_GetDeviceGroup_FullMethodName:   &devicev1.GetDeviceGroupRequest{Name: group},
		devicev1.DeviceGroupService_ListDeviceGroups_FullMethodName: &devicev1.ListDeviceGroupsRequest{},
		devicev1.DeviceGroupService_CreateDeviceGroup_FullMethodName: &devicev1.CreateDeviceGroupRequest{
			DeviceGroup: &devicev1.DeviceGroup{DisplayName: "演示分组", Type: devicev1.DeviceGroup_TYPE_STATIC},
		},
		devicev1.DeviceGroupService_UpdateDeviceGroup_FullMethodName: &devicev1.UpdateDeviceGroupRequest{
			DeviceGroup: &devicev1.DeviceGroup{Name: group, Description: "x"},
			UpdateMask:  &fieldmaskpb.FieldMask{Paths: []string{"description"}},
		},
		devicev1.DeviceGroupService_DeleteDeviceGroup_FullMethodName: &devicev1.DeleteDeviceGroupRequest{Name: group},
		devicev1.DeviceGroupService_AddDeviceGroupDevices_FullMethodName: &devicev1.AddDeviceGroupDevicesRequest{
			Name: group, Devices: []string{device},
		},
		devicev1.DeviceGroupService_RemoveDeviceGroupDevices_FullMethodName: &devicev1.RemoveDeviceGroupDevicesRequest{
			Name: group, Devices: []string{device},
		},
		devicev1.DeviceImportTaskService_GenerateDeviceImportUploadUrl_FullMethodName: &devicev1.
			GenerateDeviceImportUploadUrlRequest{ContentLengthBytes: 1024},
		devicev1.DeviceImportTaskService_CreateDeviceImportTask_FullMethodName: &devicev1.CreateDeviceImportTaskRequest{
			DeviceImportTask: &devicev1.DeviceImportTask{Product: product, UploadId: id},
		},
		devicev1.DeviceImportTaskService_GetDeviceImportTask_FullMethodName: &devicev1.GetDeviceImportTaskRequest{
			Name: importTask,
		},
		devicev1.DeviceImportTaskService_ListDeviceImportTasks_FullMethodName: &devicev1.ListDeviceImportTasksRequest{},
		devicev1.DeviceImportTaskService_CancelDeviceImportTask_FullMethodName: &devicev1.CancelDeviceImportTaskRequest{
			Name: importTask,
		},
		devicev1.DeviceImportTaskService_GenerateDeviceImportTaskDownloadUrl_FullMethodName: &devicev1.
			GenerateDeviceImportTaskDownloadUrlRequest{
			Name: importTask, File: devicev1.GenerateDeviceImportTaskDownloadUrlRequest_FILE_FAILURES,
		},
		devicev1.DeviceExportTaskService_CreateDeviceExportTask_FullMethodName: &devicev1.CreateDeviceExportTaskRequest{
			DeviceExportTask: &devicev1.DeviceExportTask{Filter: "state=STATE_ONLINE"},
		},
		devicev1.DeviceExportTaskService_GetDeviceExportTask_FullMethodName: &devicev1.GetDeviceExportTaskRequest{
			Name: exportTask,
		},
		devicev1.DeviceExportTaskService_ListDeviceExportTasks_FullMethodName: &devicev1.ListDeviceExportTasksRequest{},
		devicev1.DeviceExportTaskService_CancelDeviceExportTask_FullMethodName: &devicev1.CancelDeviceExportTaskRequest{
			Name: exportTask,
		},
		devicev1.DeviceExportTaskService_GenerateDeviceExportTaskDownloadUrl_FullMethodName: &devicev1.
			GenerateDeviceExportTaskDownloadUrlRequest{Name: exportTask},
		devicev1.InternalService_BatchResolveSubDevices_FullMethodName: &devicev1.BatchResolveSubDevicesRequest{
			TenantId: id, GatewayId: idgen.New().String(),
			Devices: []*devicev1.BatchResolveSubDevicesRequest_Key{{ProductKey: "a1B2c3D4e5F", DeviceName: "sub-0001"}},
		},
		devicev1.InternalService_CheckAttachedProducts_FullMethodName: &devicev1.CheckAttachedProductsRequest{
			TenantId: id, GatewayId: idgen.New().String(), ProductKeys: []string{"a1B2c3D4e5F"},
		},
		devicev1.InternalService_BatchGetDeviceGateways_FullMethodName: &devicev1.BatchGetDeviceGatewaysRequest{
			TenantId: id, DeviceIds: []string{id},
		},
		devicev1.InternalService_AuthorizeDeviceRegistration_FullMethodName: &devicev1.AuthorizeDeviceRegistrationRequest{
			ProductKey: "a1B2c3D4e5F", DeviceName: "dev-0001", ExpireTime: fmt.Sprint(end.Add(5 * time.Minute).Unix()),
			Nonce: "nonce-0001", Signature: strings.Repeat("ab", 32), SourceIp: "192.0.2.1",
			Channel: devicev1.RegistrationChannel_REGISTRATION_CHANNEL_HTTPS,
		},
		devicev1.InternalService_RegisterDevice_FullMethodName: &devicev1.RegisterDeviceRequest{
			TenantId: id, ProductId: id, DeviceName: "dev-0001", SourceIp: "192.0.2.1",
			Channel: devicev1.RegistrationChannel_REGISTRATION_CHANNEL_HTTPS,
		},
		devicev1.InternalService_ProvisionDevice_FullMethodName: &devicev1.ProvisionDeviceRequest{
			TenantId: id, ProductId: id, DeviceName: "dev-0001", TenantCaId: idgen.New().String(), SourceIp: "192.0.2.1",
		},
		devicev1.InternalService_BatchGetDeviceStatus_FullMethodName: &devicev1.BatchGetDeviceStatusRequest{
			TenantId: id, DeviceIds: []string{id},
		},
		devicev1.InternalService_WriteRuleShadow_FullMethodName: &devicev1.WriteRuleShadowRequest{
			TenantId: id, RuleId: id, VersionId: id, ActionId: id, DeviceId: id, Desired: []byte(`{"level":1}`),
			DeadlineTime: timestamppb.New(end.Add(5 * time.Minute)), RootMid: id, CausationMid: id, Hop: 1,
			Grant: &devicev1.RuleShadowGrant{
				AuthorizerId: id, TenantEpoch: 1, PrincipalEpoch: 1, GrantEpoch: 1,
				RequiredPermissions: []string{"device:device:read", "device:deviceShadow:update"},
				MembershipDigest:    make([]byte, 32),
			},
		},
		devicev1.InternalService_GetRuleShadowWrite_FullMethodName: &devicev1.GetRuleShadowWriteRequest{
			TenantId: id, ActionId: id,
		},
		devicev1.InternalService_WriteJobShadow_FullMethodName: &devicev1.WriteJobShadowRequest{
			TenantId: id, JobId: id, Scope: scope, Desired: []byte(`{"level":1}`),
			Items: []*devicev1.JobShadowItem{{ExecutionId: id, DeviceId: id}},
		},
		devicev1.InternalService_BuildConfigPush_FullMethodName: &devicev1.BuildConfigPushRequest{
			TenantId: id, ProductId: id, ConfigId: id,
		},
		devicev1.InternalService_BatchGetTenantUsage_FullMethodName: &commonv1.BatchGetTenantUsageRequest{
			TenantIds: []string{id},
		},
		devicev1.InternalService_SummarizeDevices_FullMethodName: &devicev1.SummarizeDevicesRequest{
			TenantId: id, Scope: scope,
		},
		devicev1.InternalService_ResolvePurge_FullMethodName: &commonv1.ResolvePurgeRequest{
			TenantId: id, PurgeId: idgen.New().String(),
		},
		devicev1.InternalService_ReportPurge_FullMethodName: &commonv1.ReportPurgeRequest{
			TenantId: id, PurgeId: idgen.New().String(), Round: 1, State: commonv1.ReportPurgeRequest_STATE_RUNNING,
		},
		devicev1.InternalService_ListTenantDeviceIds_FullMethodName: &devicev1.ListTenantDeviceIdsRequest{TenantId: id},
		devicev1.InternalService_ListRuleScope_FullMethodName: &devicev1.ListRuleScopeRequest{
			TenantId: id, Section: devicev1.RuleScopeSection_RULE_SCOPE_SECTION_DEVICE,
		},
		devicev1.InternalService_ListRuleScopeChanges_FullMethodName: &devicev1.ListRuleScopeChangesRequest{TenantId: id},
		devicev1.InternalService_BatchGetRuleScope_FullMethodName: &devicev1.BatchGetRuleScopeRequest{
			TenantId: id, DeviceIds: []string{id},
		},
		devicev1.InternalService_ReportSecurityWindow_FullMethodName: &devicev1.ReportSecurityWindowRequest{
			TenantId: id, BootId: id, RequestId: uuid.NewString(), WindowStart: timestamppb.New(end.Add(-time.Minute)),
			WindowEnd: timestamppb.New(end),
		},
		devicev1.InternalService_CountProductDevices_FullMethodName: &devicev1.CountProductDevicesRequest{
			TenantId: id, ProductId: id,
		},
		devicev1.InternalService_ResolveDeviceAuthContext_FullMethodName: &devicev1.ResolveDeviceAuthContextRequest{
			ProductKey: "a1B2c3D4e5F", DeviceName: "dev-0001",
		},
		devicev1.InternalService_ResolveDeviceTargets_FullMethodName: &devicev1.ResolveDeviceTargetsRequest{
			TenantId: id, Target: &devicev1.ResolveDeviceTargetsRequest_Filter{Filter: "state=STATE_ONLINE"},
			Scope: scope,
		},
		devicev1.InternalService_ResolveDeviceIdentity_FullMethodName: &devicev1.ResolveDeviceIdentityRequest{
			TenantId: id, ProductKey: "a1B2c3D4e5F", DeviceName: "dev-0001", Scope: scope,
		},
	}
}

// allMethods 返回五个服务的全部方法全名。
func allMethods() []string {
	var out []string
	for _, desc := range []grpc.ServiceDesc{
		devicev1.DeviceService_ServiceDesc, devicev1.DeviceGroupService_ServiceDesc,
		devicev1.DeviceImportTaskService_ServiceDesc, devicev1.DeviceExportTaskService_ServiceDesc,
		devicev1.InternalService_ServiceDesc,
	} {
		for _, m := range desc.Methods {
			out = append(out, "/"+desc.ServiceName+"/"+m.MethodName)
		}
	}
	return out
}

// userOnly 是只允许用户主体的对外方法（查看密钥，设计 D3、D18）。
var userOnly = map[string]bool{
	devicev1.DeviceService_RevealDeviceSecret_FullMethodName:       true,
	devicev1.DeviceService_BatchRevealDeviceSecrets_FullMethodName: true,
}

// viewerAllowed 是只有 device:device:read 的用户能通过鉴权的方法。
var viewerAllowed = map[string]bool{
	devicev1.DeviceService_GetDevice_FullMethodName:   true,
	devicev1.DeviceService_ListDevices_FullMethodName: true,
}

// internalCaller 返回内部方法在默认白名单中的合法调用方。尚未启用的方法返回 nil。
func (e *testEnv) internalCaller(method string) *testutil.Signer {
	switch method {
	case devicev1.InternalService_CountProductDevices_FullMethodName:
		return e.productSv
	case devicev1.InternalService_ResolveDeviceAuthContext_FullMethodName,
		devicev1.InternalService_ReportSecurityWindow_FullMethodName:
		return e.connector
	case devicev1.InternalService_ListRuleScope_FullMethodName,
		devicev1.InternalService_WriteRuleShadow_FullMethodName, devicev1.InternalService_GetRuleShadowWrite_FullMethodName,
		devicev1.InternalService_ListRuleScopeChanges_FullMethodName, devicev1.InternalService_BatchGetRuleScope_FullMethodName:
		return e.rule
	case devicev1.InternalService_WriteJobShadow_FullMethodName, devicev1.InternalService_BuildConfigPush_FullMethodName:
		return e.command
	case devicev1.InternalService_ResolveDeviceIdentity_FullMethodName:
		return e.pki
	case devicev1.InternalService_ResolveDeviceTargets_FullMethodName:
		return e.data
	default:
		return nil
	}
}

// serviceToken 以签发方 s 登记的服务身份签发令牌。
func serviceToken(t *testing.T, s *testutil.Signer) string {
	t.Helper()
	return s.Token(t, &principal.Principal{Type: principal.TypeService, ID: s.Verifier.Service})
}

// TestServeAllRPCsAuthorized 覆盖全部 RPC 的鉴权矩阵：放行的调用到达桩（UNIMPLEMENTED）或已实现的处理逻辑（业务结果），
// 其余调用被认证或鉴权拒绝；内部方法只接受白名单内的服务主体（D18、N-13）。
func TestServeAllRPCsAuthorized(t *testing.T) {
	e := startServer(t)
	reqs := validRequests()
	methods := allMethods()
	require.Len(t, methods, 57, "DeviceService 15、DeviceGroupService 7、导入 6、导出 5、内部 24")
	require.Len(t, reqs, len(methods), "每个方法都有合法请求")
	tenant := biz.PlatformTenantID.String()

	admin := e.apigw.Token(t, &principal.Principal{
		Type: principal.TypeUser, ID: idgen.New().String(), TenantID: tenant, Roles: []string{"device_admin"},
		DataScope: principal.ScopeAll,
	})
	viewer := e.apigw.Token(t, &principal.Principal{
		Type: principal.TypeUser, ID: idgen.New().String(), TenantID: tenant, Roles: []string{"viewer"},
		DataScope: principal.ScopeAll,
	})
	appToken := e.apigw.Token(t, &principal.Principal{
		Type: principal.TypeApp, ID: idgen.New().String(), TenantID: tenant, Roles: []string{"device_admin"},
		Scopes: []string{"device:*:*"}, DataScope: principal.ScopeAll,
	})
	gwService := serviceToken(t, e.apigw)
	rogue := serviceToken(t, e.rogue)

	for _, method := range methods {
		// 子测试名取「服务_方法」（TEST-09：不含 /）
		name := strings.ReplaceAll(strings.TrimPrefix(method, "/iot.device.v1."), "/", "_")
		t.Run(name, func(t *testing.T) {
			req, ok := reqs[method]
			require.True(t, ok, "缺少请求")
			require.NoError(t, protovalidate.Validate(req), "请求须通过契约校验")
			assert.Equal(t, errorx.CodeUnauthenticated, e.call(t, "", method, req), "无令牌")
			if strings.HasPrefix(method, "/iot.device.v1.InternalService/") {
				assert.Equal(t, errorx.CodePermissionDenied, e.call(t, appToken, method, req), "应用主体")
				assert.Equal(t, errorx.CodePermissionDenied, e.call(t, rogue, method, req), "未登记的调用方")
				assert.Equal(t, errorx.CodePermissionDenied, e.call(t, admin, method, req), "用户主体")
				assert.Equal(t, errorx.CodePermissionDenied, e.call(t, gwService, method, req), "apigw 服务主体")
				if caller := e.internalCaller(method); caller != nil {
					assertPassed(t, method, e.call(t, serviceToken(t, caller), method, req), "白名单调用方")
					return
				}
				// 批次 1 仅发布契约，启用前所有已登记的服务都应在到达处理器前被拒绝。
				for _, signer := range []*testutil.Signer{
					e.productSv, e.pki, e.data, e.connector, e.command, e.push, e.rule, e.alarm,
				} {
					assert.Equal(t, errorx.CodePermissionDenied, e.call(t, serviceToken(t, signer), method, req), signer.Verifier.Service)
				}
				return
			}
			assertPassed(t, method, e.call(t, admin, method, req), "有权限的用户")
			assert.Equal(t, errorx.CodePermissionDenied, e.call(t, gwService, method, req), "服务主体")
			if userOnly[method] {
				assert.Equal(t, errorx.CodePermissionDenied, e.call(t, appToken, method, req), "应用主体")
			} else {
				assertPassed(t, method, e.call(t, appToken, method, req), "应用主体")
			}
			if viewerAllowed[method] {
				assertPassed(t, method, e.call(t, viewer, method, req), "只读权限")
			} else {
				assert.Equal(t, errorx.CodePermissionDenied, e.call(t, viewer, method, req), "无权限码")
			}
		})
	}

	// 服务主体只能调用白名单内的内部方法：product 只能计数，connector 不能读取设备身份
	assert.Equal(t, errorx.CodePermissionDenied, e.call(t, serviceToken(t, e.productSv),
		devicev1.InternalService_ResolveDeviceTargets_FullMethodName,
		reqs[devicev1.InternalService_ResolveDeviceTargets_FullMethodName]))
	assert.Equal(t, errorx.CodePermissionDenied, e.call(t, serviceToken(t, e.connector),
		devicev1.InternalService_ResolveDeviceIdentity_FullMethodName,
		reqs[devicev1.InternalService_ResolveDeviceIdentity_FullMethodName]))

	// 内部接口按调用方计数（拒绝序列预先输出），共用指标预置全部标签组合；角色权限经 iam 以 device 服务身份解析。
	// 未登记的 rogue 与不在白名单中的 apigw 服务主体都计为 unknown
	_, body := e.adminGet(t, "/metrics")
	for _, series := range []string{
		`iot_device_internal_calls_total{caller="unknown",method="/iot.device.v1.InternalService/ResolveDeviceTargets",` +
			`result="denied"} 2`,
		`iot_device_internal_calls_total{caller="product",method="/iot.device.v1.InternalService/ResolveDeviceTargets",` +
			`result="denied"} 1`,
		`iot_device_internal_calls_total{caller="command",method="/iot.device.v1.InternalService/ResolveDeviceIdentity",` +
			`result="denied"} 0`,
		`iot_device_internal_calls_total{caller="pki",method="/iot.device.v1.InternalService/ResolveDeviceIdentity",` +
			`result="allowed"} 1`,
		`iot_device_quota_rejections_total{quota="export_tasks_per_tenant_per_day"} 0`,
		`iot_device_query_timeouts_total{op="targets"} 0`,
		`iot_device_query_rejections_total{op="list"} 0`,
	} {
		assert.Contains(t, body, series)
	}
	callers := e.iam.seenCallers()
	require.NotEmpty(t, callers)
	for _, c := range callers {
		assert.Equal(t, "service:device", c, "调用 iam 时清除上游令牌，以 device 服务身份调用")
	}
}

// TestComponentsOutboxRelayAndBroadcasts 验证 T1 的共享组件：outbox relay（leader outbox.device）发布业务事务写入的事件，
// iam 权限广播与产品缓存广播的 core 订阅已建立；device 只创建 expectedDurables 中登记的 durable。
func TestComponentsOutboxRelayAndBroadcasts(t *testing.T) {
	// 缩短 outbox 统计周期，使优先发布的积压指标（只在配置了优先 subject 时输出）尽快出现
	e := startServer(t, func(c *conf.Config) { c.Outbox.StatsInterval = 200 * time.Millisecond })
	clk := clock.Real()
	dt := data.New(e.db.App, clk, idgen.V7{})
	writer := outbox.NewWriter(outbox.WriterOptions{Service: data.ServiceName, Clock: clk, IDs: idgen.V7{}})
	pub := data.NewEventPublisher(dt, writer, aip.NewCodec("事件载荷"))
	tenant, deviceID := idgen.New(), idgen.New()
	require.NoError(t, data.NewTransactor(dt).InTx(context.Background(), tenant, func(ctx context.Context) error {
		return pub.Publish(ctx,
			biz.Event{TenantID: tenant, AggregateID: deviceID, AggregateVersion: 2, Payload: biz.DeviceChanged{
				ProductID: idgen.New(), ProductKey: "a1B2c3D4e5F", DeviceName: "dev-0001", Revision: 2,
				Change: biz.ChangeDisabled, CredentialRevision: 1,
			}},
			biz.Event{TenantID: tenant, AggregateID: deviceID, AggregateVersion: 2, Payload: biz.DeviceAccessRevoked{
				ProductID: idgen.New(), ProductKey: "a1B2c3D4e5F", DeviceName: "dev-0001",
				Reason: biz.RevokeDisabled, Revision: 2, CredentialRevision: 1,
			}},
		)
	}))
	require.Eventually(t, func() bool {
		var pending int
		err := e.db.Migrator.Conn(context.Background()).Raw("SELECT count(*) FROM mq_outbox WHERE published_at IS NULL").
			Row().Scan(&pending)
		return err == nil && pending == 0
	}, 30*time.Second, 100*time.Millisecond, "outbox relay 应发布全部事件")

	nc, err := nats.Connect(natsURL)
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	require.Eventually(t, func() bool {
		for _, subject := range []string{"dom.iam.permission.changed", productclient.SubjectProductChanged} {
			if err := nc.Publish(subject, []byte("not-a-domain-event")); err != nil {
				return false
			}
		}
		_, body := e.adminGet(t, "/metrics")
		return strings.Contains(body, `iot_leader_is_leader{election="outbox.device"} 1`) &&
			strings.Contains(body, `iot_iamclient_broadcast_messages_total{result="invalid"`) &&
			strings.Contains(body, `iot_productclient_broadcast_messages_total{result="invalid"`) &&
			strings.Contains(body, `iot_mq_outbox_priority_lag_seconds{svc="device"}`)
	}, 30*time.Second, 100*time.Millisecond, "选主、两个广播订阅与优先发布的积压指标")

	// 合成状态事件能写入 EVENTS 分区（testutil.StatusEvent 的 subject 与流配置一致）
	conn, err := mq.Connect(context.Background(), mq.Config{Servers: []string{natsURL}})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	_, err = mq.NewPublisher(conn, mq.PublisherOptions{Service: "processor"}).Publish(context.Background(),
		testutil.StatusEvent(testutil.Status{
			TenantID: tenant, ProductID: idgen.New(), DeviceID: deviceID,
			State: eventv1.ConnectivityState_CONNECTIVITY_STATE_ONLINE, Epoch: 1, Reason: "connect",
			Protocol: eventv1.Protocol_PROTOCOL_MQTT, EventTime: time.Now(), Partitions: e.cfg.Partitions(),
		}))
	require.NoError(t, err)

	// device 的 durable 只有各任务登记的那些（T1 的消费者桩不创建 consumer）
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	for _, stream := range slices.Concat([]string{mq.StreamDomain, mq.StreamTasks},
		mq.EventsStreamNames(e.cfg.Partitions())) {
		s, err := js.Stream(context.Background(), stream)
		require.NoError(t, err)
		var got []string
		for name := range s.ConsumerNames(context.Background()).Name() {
			if strings.HasPrefix(name, "device-") {
				got = append(got, name)
			}
		}
		assert.ElementsMatch(t, expectedDurables(stream), got, stream)
	}
}

// TestPoolsWiring 验证六个连接池与四组 Data / Transactor 的装配：各自运行在自己的池上，
// 查询池的事务内语句超时为 query.statement_timeout、其余为 db.statement_timeout；平台池以平台账号连接；各池都输出
// iot_db_pool_* 指标。
func TestPoolsWiring(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.Real())
	cfg, pub := testConfig(t, d.Database, testutil.NewSigner(t, "apigw", []string{"user"}, "iot-internal"))
	_, iamAddr, _, productAddr := startFakes(t, pub)
	cfg.IAM.Target, cfg.Product.Target = iamAddr, productAddr
	ctx := context.Background()
	a, err := app.New(ctx, cfg.App)
	require.NoError(t, err)
	t.Cleanup(func() { _ = a.Close(context.Background()) })
	in, err := openInfra(ctx, a, cfg)
	require.NoError(t, err)
	w, err := newWireCtx(ctx, a, cfg, in)
	require.NoError(t, err)

	assert.Same(t, in.db, w.data.DB())
	assert.Same(t, in.dbQuery, w.queryData.DB())
	assert.Same(t, in.dbInternal, w.internalData.DB())
	assert.Same(t, in.dbRequest, w.requestData.DB())
	assert.NotSame(t, in.db, in.dbRequest)
	assert.NotNil(t, in.sessions)
	assert.Same(t, in.dbPlatform, w.platform)

	seconds := func(d time.Duration) string { return fmt.Sprintf("%ds", int(d.Seconds())) }
	tenant := idgen.New()
	for _, tt := range []struct {
		name    string
		tx      biz.Transactor
		pool    *data.Data
		timeout string
	}{
		{"business", w.tx, w.data, seconds(cfg.DB.StatementTimeout)},
		{"query", w.queryTx, w.queryData, seconds(cfg.Query.StatementTimeout)},
		{"internal", w.internalTx, w.internalData, seconds(cfg.DB.StatementTimeout)},
		{"request", w.requestTx, w.requestData, seconds(cfg.DB.StatementTimeout)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			run := func(ctx context.Context) error {
				var timeout, user string
				err := tt.pool.DB().Conn(ctx).Raw(`SELECT current_setting('statement_timeout'), current_user`).
					Row().Scan(&timeout, &user)
				if err != nil {
					return err
				}
				assert.Equal(t, tt.timeout, timeout, "语句超时")
				assert.Equal(t, d.Database.AppRole(), user)
				_, inTx := tt.pool.DB().Tx(ctx)
				assert.True(t, inTx, "仓储加入同一个池的事务")
				return nil
			}
			require.NoError(t, tt.tx.InTx(ctx, tenant, run))
			require.NoError(t, tt.tx.InReadOnly(ctx, tenant, run))
			require.NoError(t, tt.tx.InSnapshot(ctx, tenant, run))
		})
	}

	var user string
	require.NoError(t, w.platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		return w.platform.Conn(ctx).Raw("SELECT current_user").Row().Scan(&user)
	}, db.ReadOnly()))
	assert.Equal(t, d.Database.PlatformRole(), user, "平台池使用平台账号")

	families, err := a.Metrics().Gather()
	require.NoError(t, err)
	var pools []string
	for _, f := range families {
		if f.GetName() != "iot_db_pool_max_conns" {
			continue
		}
		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "pool" {
					pools = append(pools, l.GetValue())
				}
			}
		}
	}
	assert.ElementsMatch(t, []string{
		"postgres", "postgres-query", "postgres-internal", "postgres-request", "postgres-dek", "postgres-platform",
	}, pools)
}

// TestReadyWithoutObjectStorage 验证对象存储不在就绪检查中：S3 不可用只影响导入导出（第 13 节）。
func TestReadyWithoutObjectStorage(t *testing.T) {
	e := startServer(t, func(c *conf.Config) { c.OSS.Endpoint = "http://127.0.0.1:1" })
	status, body := e.adminGet(t, "/readyz")
	assert.Equal(t, http.StatusOK, status, body)
}

// TestInfraClientsUseServiceIdentity 验证 infra 的出站客户端：product 客户端与缓存以 device 服务身份（受众 iot-internal）
// 调用，产品不存在映射为 biz.ErrProductNotInCatalog；部门展开以 device 服务身份（受众 iot-internal-iam）调用 iam，
// 数据范围的「本部门及下级」经它展开。
func TestInfraClientsUseServiceIdentity(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.Real())
	cfg, pub := testConfig(t, d.Database, testutil.NewSigner(t, "apigw", []string{"user"}, "iot-internal"))
	iam, iamAddr, product, productAddr := startFakes(t, pub)
	cfg.IAM.Target, cfg.Product.Target = iamAddr, productAddr
	ctx := context.Background()
	a, err := app.New(ctx, cfg.App)
	require.NoError(t, err)
	t.Cleanup(func() { _ = a.Close(context.Background()) })
	in, err := openInfra(ctx, a, cfg)
	require.NoError(t, err)

	tenant, productID := idgen.New(), idgen.New()
	product.put(&productv1.ProductConfig{
		TenantId: tenant.String(), ProductId: productID.String(), ProductKey: "a1B2c3D4e5F",
		NodeType: productv1.NodeType_NODE_TYPE_DIRECT, Revision: 1,
	})
	catalog := data.NewProductCatalog(in.products, in.product)
	got, err := catalog.Product(ctx, tenant, productID)
	require.NoError(t, err)
	assert.Equal(t, biz.Product{
		TenantID: tenant, ID: productID, ProductKey: "a1B2c3D4e5F",
		NodeType: biz.NodeTypeDirect, Revision: 1,
	}, got)
	byKey, err := catalog.ProductByKey(ctx, "a1B2c3D4e5F")
	require.NoError(t, err)
	assert.Equal(t, got, byKey)
	product.remove(productID.String())
	_, err = catalog.VerifyProduct(ctx, tenant, productID)
	require.ErrorIs(t, err, biz.ErrProductNotInCatalog, "核实绕过缓存，经网络的 PRODUCT_NOT_FOUND 映射为目录缺失")
	_, err = catalog.Product(ctx, tenant, idgen.New())
	require.ErrorIs(t, err, biz.ErrProductNotInCatalog)
	for _, c := range product.seenCallers() {
		assert.Equal(t, "service:device", c, "调用 product 时以 device 服务身份调用")
	}

	parent, child := idgen.New().String(), idgen.New().String()
	iam.setChildren(parent, child)
	resolved, err := data.NewScopeResolver(in.expander).Resolve(ctx, authz.ScopeFilter{
		TenantID: tenant.String(), OrgIDs: []string{parent}, IncludeSubOrgs: true,
	})
	require.NoError(t, err)
	assert.False(t, resolved.IncludeSubOrgs)
	assert.ElementsMatch(t, []string{parent, child}, resolved.OrgIDs)
	assert.True(t, biz.Visible(resolved, biz.Owner{TenantID: tenant, OrgID: uuid.MustParse(child)}))
	callers := iam.seenCallers()
	require.NotEmpty(t, callers)
	for _, c := range callers {
		assert.Equal(t, "service:device", c)
	}
}

// TestMigrationJob 从空库验证独立作业仅凭迁移配置建表，可重复执行且生产环境拒绝回退。
func TestMigrationJob(t *testing.T) {
	ctx := t.Context()
	d := pg.NewDatabase(t)
	dir := t.TempDir()
	password := filepath.Join(dir, "migrator")
	require.NoError(t, os.WriteFile(password, []byte(d.Password+"\n"), 0o600))
	t.Setenv(conf.EnvPrefix+"MIGRATE__PASSWORD_FILE", password)
	t.Setenv(conf.EnvPrefix+"DB__PASSWORD_FILE", filepath.Join(dir, "absent"))
	t.Setenv(conf.EnvPrefix+"KMS__LOCAL__KEYS_FILE", filepath.Join(dir, "absent"))
	cfg := fmt.Sprintf("app:\n  env: prod\nmigrate:\n  dsn: %s\n  app_role: %s\n  platform_role: %s\n",
		d.MigratorDSN, d.AppRole(), d.PlatformRole())
	file := filepath.Join(dir, "migration.yaml")
	require.NoError(t, os.WriteFile(file, []byte(cfg), 0o600))
	for range 2 {
		require.NoError(t, Migrate(ctx, file, []string{db.MigrateUp}))
	}
	require.ErrorIs(t, Migrate(ctx, file, []string{db.MigrateDown}), db.ErrDestructiveMigration)
	appDB, err := db.Open(ctx, testutil.Config(d.AppDSN, d.Password, nil))
	require.NoError(t, err)
	t.Cleanup(appDB.Close)
	var n int
	require.NoError(t, appDB.Conn(ctx).Raw("SELECT count(id) FROM mq_outbox").Row().Scan(&n))
	assert.Zero(t, n)
}

func TestMigrateAndConfigFailures(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.Real())
	cfg, _ := testConfig(t, d.Database, testutil.NewSigner(t, "apigw", []string{"user"}, "iot-internal"))
	var out bytes.Buffer
	require.NoError(t, RunMigrate(context.Background(), cfg, []string{db.MigrateStatus}, &out))
	assert.Contains(t, out.String(), "20261207019000")
	require.NoError(t, RunMigrate(context.Background(), cfg, []string{db.MigrateUp}, &out), "已是最新时幂等")
	require.Error(t, RunMigrate(context.Background(), cfg, []string{"bogus"}, &out))
	bad := *cfg
	bad.Migrate.AppRole = ""
	require.Error(t, RunMigrate(context.Background(), &bad, []string{db.MigrateStatus}, &out), "角色名非法")
	bad = *cfg
	bad.Migrate.DSN = "postgres://bad@127.0.0.1:1/x"
	bad.Migrate.ConnectTimeout = 200 * time.Millisecond
	require.Error(t, RunMigrate(context.Background(), &bad, []string{db.MigrateStatus}, &out), "连接失败")

	// 迁移仍要求明确的迁移连接，服务仍需完整运行时配置。
	file := filepath.Join(t.TempDir(), "device.yaml")
	require.NoError(t, os.WriteFile(file, []byte("app:\n  env: dev\n"), 0o600))
	require.Error(t, Migrate(context.Background(), file, []string{db.MigrateStatus}))
	require.Error(t, Serve(context.Background(), file))
}

func TestRegisterFailsFast(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.Real())
	signer := testutil.NewSigner(t, "apigw", []string{"user"}, "iot-internal")
	tests := []struct {
		name   string
		mutate func(t *testing.T, c *conf.Config)
	}{
		{"nats_unavailable", func(_ *testing.T, c *conf.Config) {
			c.NATS.Servers = []string{"nats://127.0.0.1:1"}
			c.NATS.ConnectTimeout = 200 * time.Millisecond
		}},
		// DOMAIN、AUDIT、DLQ 已建而缺少 TASKS 与 EVENTS：VerifyStreams 覆盖 device 需要的全部 stream
		{"missing_tasks_and_events_streams", func(t *testing.T, c *conf.Config) {
			url := startBareNATS(t)
			o := mq.StreamOptions{}
			require.NoError(t, ensureStreams(t.Context(), url, mq.DomainStream(o), mq.AuditStream(o), mq.DLQStream(o)))
			c.NATS.Servers = []string{url}
		}},
		{"missing_sim_subject", func(t *testing.T, c *conf.Config) {
			url := startBareNATS(t)
			streams := requiredStreams(c.Partitions())
			for i := range streams {
				if streams[i].Name == "UPLINK_0" {
					streams[i].Subjects = []string{mq.UplinkSubject(0)}
				}
			}
			require.NoError(t, ensureStreams(t.Context(), url, streams...))
			c.NATS.Servers = []string{url}
		}},
		{"port_in_use", func(t *testing.T, c *conf.Config) {
			var lc net.ListenConfig
			ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
			require.NoError(t, err)
			t.Cleanup(func() { _ = ln.Close() })
			c.GRPC.Addr = ln.Addr().String()
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, _ := testConfig(t, d.Database, signer)
			tt.mutate(t, cfg)
			_, err := New(context.Background(), cfg)
			require.Error(t, err)
		})
	}
}

// startBareNATS 启动一个没有预建 stream 的 NATS（JetStream 开启），返回连接地址。
func startBareNATS(t *testing.T) string {
	t.Helper()
	nc, err := tcnats.Run(t.Context(), pkgtestutil.NATSImage, testcontainers.WithCmd("-js"), pkgtestutil.NATSReady())
	require.NoError(t, err)
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(nc) })
	url, err := nc.ConnectionString(t.Context())
	require.NoError(t, err)
	return url
}
