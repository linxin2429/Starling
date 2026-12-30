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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/principal"
	pkgtestutil "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/product/conf"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/data"
	"github.com/linxin2429/Starling/services/product/internal/testutil"
)

// 包级共享的依赖容器（TEST-26：每个测试包启动一次，测试之间用独立的库与 leader bucket 隔离）。
var (
	pg      *pkgtestutil.Postgres
	natsURL string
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
	if err := ensureStreams(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return m.Run()
}

// ensureStreams 创建 DOMAIN / AUDIT stream（生产由部署流程创建，product 启动时只校验）。
func ensureStreams(ctx context.Context) error {
	c, err := nats.Connect(natsURL)
	if err != nil {
		return err
	}
	defer c.Close()
	js, err := jetstream.New(c)
	if err != nil {
		return err
	}
	return mq.EnsureStreams(ctx, js, mq.DomainStream(mq.StreamOptions{}), mq.AuditStream(mq.StreamOptions{}))
}

// fakeIAM 是 iam InternalService 的替身：按角色返回权限，并记录调用身份（product 须以自身服务身份调用）。
type fakeIAM struct {
	iamv1.UnimplementedInternalServiceServer
	verifier *authn.PrincipalTokenVerifier
	mu       sync.Mutex
	callers  []string
}

// rolePermissions 是替身 iam 的角色 → 权限。
var rolePermissions = map[string][]string{
	"product_admin":   {"product:*:*"},
	"viewer":          {"product:product:read"},
	"category_reader": {"product:category:read"},
}

// ResolveRolePermissions 实现 iamv1.InternalServiceServer。
func (f *fakeIAM) ResolveRolePermissions(ctx context.Context, req *iamv1.ResolveRolePermissionsRequest,
) (*iamv1.ResolveRolePermissionsResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	caller := "anonymous"
	if v := md.Get(grpcx.HeaderPrincipal); len(v) == 1 {
		if p, err := f.verifier.VerifyPrincipalToken(ctx, v[0]); err == nil {
			caller = p.Type.String() + ":" + p.ID
		} else {
			caller = "invalid"
		}
	}
	f.mu.Lock()
	f.callers = append(f.callers, caller)
	f.mu.Unlock()
	return &iamv1.ResolveRolePermissionsResponse{Permissions: rolePermissions[req.GetRole()], PermVersion: 1}, nil
}

func (f *fakeIAM) seenCallers() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.callers...)
}

// fakeDevice 校验计数请求的真实调用方，记录租户与产品以核对转发。
type fakeDevice struct {
	devicev1.UnimplementedInternalServiceServer
	verifier *authn.PrincipalTokenVerifier
	count    atomic.Int64
	calls    atomic.Int64
	request  atomic.Pointer[devicev1.CountProductDevicesRequest]
}

// CountProductDevices 只信任签给 iot-internal 的 product 服务令牌。负数模拟依赖不可用。
func (f *fakeDevice) CountProductDevices(ctx context.Context, req *devicev1.CountProductDevicesRequest,
) (*devicev1.CountProductDevicesResponse, error) {
	f.calls.Add(1)
	tokens := metadata.ValueFromIncomingContext(ctx, grpcx.HeaderPrincipal)
	if len(tokens) != 1 {
		return nil, status.Error(codes.Unauthenticated, "缺少唯一令牌")
	}
	p, err := f.verifier.VerifyPrincipalToken(ctx, tokens[0])
	if err != nil || p.Type != principal.TypeService || p.ID != "product" || p.TenantID != "" {
		return nil, status.Error(codes.PermissionDenied, "调用方不是 product 服务")
	}
	f.request.Store(req)
	count := f.count.Load()
	if count < 0 {
		return nil, status.Error(codes.Unavailable, "device unavailable")
	}
	return &devicev1.CountProductDevicesResponse{DeviceCount: count}, nil
}

// testEnv 是运行中的 product 实例。
type testEnv struct {
	cfg          *conf.Config
	db           *testutil.DB
	handle       *Handle
	iam          *fakeIAM
	counts       *fakeDevice
	runner       *fakeScript
	script       *testutil.Signer
	otherCallers []*testutil.Signer
	apigw        *testutil.Signer
	device       *testutil.Signer
	data         *testutil.Signer
	rogue        *testutil.Signer // kid 已登记、但不在 internal.callers 中
	conn         *grpc.ClientConn
	cancel       context.CancelFunc
	done         chan error
}

// startBackends 启动 iam、device 与 script 替身，各自只接受对应受众的 product 服务令牌。
func (e *testEnv) startBackends(t *testing.T, productPub string) string {
	t.Helper()
	keys, policies, err := authn.NewVerifierKeys(map[string]authn.VerifierKeyConfig{
		"productit1": {PublicKey: productPub, Service: "product", PrincipalTypes: []string{"service"}},
	})
	require.NoError(t, err)
	cfg := authn.DefaultPrincipalTokenConfig()
	cfg.Audience = authn.AudienceInternalIAM
	v, err := authn.NewPrincipalTokenVerifier(cfg, keys, clock.Real(), authn.WithKeyPolicies(policies))
	require.NoError(t, err)
	e.iam = &fakeIAM{verifier: v}
	dv, err := authn.NewPrincipalTokenVerifier(authn.DefaultPrincipalTokenConfig(), keys, clock.Real(),
		authn.WithKeyPolicies(policies))
	require.NoError(t, err)
	e.counts = &fakeDevice{verifier: dv}
	e.runner = &fakeScript{verifier: dv}
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s := grpc.NewServer()
	iamv1.RegisterInternalServiceServer(s, e.iam)
	devicev1.RegisterInternalServiceServer(s, e.counts)
	scriptv1.RegisterInternalServiceServer(s, e.runner)
	go func() { _ = s.Serve(ln) }()
	t.Cleanup(s.Stop)
	return ln.Addr().String()
}

// testConfig 构造可通过校验的完整配置（开发值，不用于生产）；signers 为 principal_token.keys 中登记的签发方。
func testConfig(t *testing.T, d *pkgtestutil.Database, iamAddr string, signers ...*testutil.Signer) (*conf.Config,
	string,
) {
	t.Helper()
	n := seq.Add(1)
	cfg := conf.DefaultConfig()
	cfg.App.Admin.Addr = "127.0.0.1:0"
	cfg.App.Log.Level = "error"
	cfg.App.Shutdown.DrainDelay = 0 // 直接连接测试实例，没有负载均衡需要摘流。
	cfg.App.Shutdown.Timeout = 20 * time.Second
	cfg.GRPC.Addr = "127.0.0.1:0"
	cfg.DB = testutil.Config(d.AppDSN, d.Password, nil)
	cfg.Migrate.Config = testutil.Config(d.MigratorDSN, d.Password, nil)
	cfg.Migrate.AppRole, cfg.Migrate.PlatformRole = d.AppRole(), d.PlatformRole()
	cfg.NATS.Servers = []string{natsURL}
	cfg.Leader.Bucket = fmt.Sprintf("product_it_%d", n)
	cfg.KMS.Local = crypto.LocalKMSConfig{Primary: 1, Keys: crypto.FormatKeyringEntry(1, crypto.GenerateKey())}
	cfg.IAM.Target = iamAddr
	cfg.Script.Pools = map[string]grpcx.ClientConfig{"p0": {Target: iamAddr, MaxAttempts: 1}}
	sk, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	priv, err := sk.MarshalPEM()
	require.NoError(t, err)
	pub, err := authn.MarshalPublicKeyPEM(sk.Public().Key)
	require.NoError(t, err)
	cfg.ServiceToken = conf.ServiceTokenConfig{Active: "productit1", Keys: map[string]conf.ServiceKey{
		"productit1": {PrivateKey: string(priv)},
	}}
	cfg.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{}
	for _, s := range signers {
		cfg.PrincipalToken.Keys[s.Key.ID] = s.Verifier // kid 取签名密钥的标识（JWK 指纹）
	}
	cfg.Pagination.Key = strings.Repeat("p", 40)
	require.NoError(t, cfg.Validate())
	return &cfg, string(pub)
}

// startServer 迁移测试库并启动 product（替身 iam 只信任本实例的服务身份），等待就绪。
func startServer(t *testing.T) *testEnv {
	t.Helper()
	d := testutil.NewDB(t, pg, clock.Real())
	e := &testEnv{
		db:     d,
		apigw:  testutil.NewSigner(t, "apigw", []string{"user", "app", "service"}, "iot-internal"),
		device: testutil.NewSigner(t, "device", []string{"service"}, "iot-internal"),
		data:   testutil.NewSigner(t, "data", []string{"service"}, "iot-internal"),
		script: testutil.NewSigner(t, "script", []string{"service"}, "iot-internal"),
		rogue:  testutil.NewSigner(t, "rogue", []string{"service"}, "iot-internal"),
	}
	// 先占一个地址给替身 iam：配置需要 iam 地址，而替身需要 product 的服务公钥
	signers := make([]*testutil.Signer, 0, 10)
	signers = append(signers, e.apigw, e.device, e.data, e.rogue, e.script)
	for _, svc := range []string{"connector", "processor", "command", "rule", "alarm"} {
		caller := testutil.NewSigner(t, svc, []string{"service"}, "iot-internal")
		e.otherCallers = append(e.otherCallers, caller)
		signers = append(signers, caller)
	}
	cfg, pub := testConfig(t, d.Database, "127.0.0.1:1", signers...)
	addr := e.startBackends(t, pub)
	cfg.IAM.Target, cfg.Device.Target = addr, addr
	cfg.Script.Pools["p0"] = grpcx.ClientConfig{Target: addr, MaxAttempts: 1}
	// 并发写入用例需要同时进入草稿检查，限流另有独立测试。
	cfg.RateLimit.ScriptDraft.Burst = 100
	cfg.RateLimit.ScriptPublish.Burst = 100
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
		httpStatus, _ := e.adminGet(t, "/readyz")
		return httpStatus == http.StatusOK
	}, 30*time.Second, 50*time.Millisecond, "product 未就绪")
	client := grpcx.DefaultClientConfig(h.GRPCAddr())
	client.MaxAttempts = 1 // 与 apigw 一致，避免重试写操作
	e.conn, err = grpcx.Dial(client, nil)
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

// businessCodes 是已实现的方法对随机 ID 的合法请求可能得到的业务结果（成功、资源不存在、参数或前置条件不满足等）；
// 认证鉴权失败、UNIMPLEMENTED、INTERNAL、UNAVAILABLE 等都说明装配或实现有缺陷。
var businessCodes = []errorx.Code{
	errorx.CodeOK, errorx.CodeInvalidArgument, errorx.CodeNotFound, errorx.CodeAlreadyExists,
	errorx.CodeFailedPrecondition, errorx.CodeAborted, errorx.CodeResourceExhausted,
}

// assertPassed 断言调用通过了鉴权并到达处理逻辑，没有被 UNIMPLEMENTED 等平台错误掩盖。
func assertPassed(t *testing.T, method string, code errorx.Code, msg string) {
	t.Helper()
	assert.Contains(t, businessCodes, code, method+" "+msg)
}

// validRequests 返回六个服务全部方法的合法请求（通过 protovalidate，用于确认鉴权放行后到达真实实现）。
func validRequests() map[string]proto.Message {
	id := idgen.New().String()
	product := "products/" + id
	draft := product + "/thingModelDraft"
	scriptDraft := product + "/scriptDraft"
	scriptVersion := product + "/scriptVersions/" + id
	version := product + "/thingModelVersions/" + id
	category := "categories/" + id
	topic := product + "/topicClasses/" + id
	ref := &productv1.ProductRef{TenantId: id, ProductId: id}
	return map[string]proto.Message{
		productv1.CategoryService_GetCategory_FullMethodName:    &productv1.GetCategoryRequest{Name: category},
		productv1.CategoryService_ListCategories_FullMethodName: &productv1.ListCategoriesRequest{},
		productv1.CategoryService_CreateCategory_FullMethodName: &productv1.CreateCategoryRequest{
			Category: &productv1.Category{Code: "demo_category", DisplayName: "演示"},
		},
		productv1.CategoryService_UpdateCategory_FullMethodName: &productv1.UpdateCategoryRequest{
			Category: &productv1.Category{Name: category, DisplayName: "演示"},
		},
		productv1.CategoryService_DeleteCategory_FullMethodName: &productv1.DeleteCategoryRequest{Name: category},
		productv1.ProductService_GetProduct_FullMethodName:      &productv1.GetProductRequest{Name: product},
		productv1.ProductService_ListProducts_FullMethodName:    &productv1.ListProductsRequest{},
		productv1.ProductService_CreateProduct_FullMethodName: &productv1.CreateProductRequest{
			Product: &productv1.Product{DisplayName: "演示", NodeType: productv1.NodeType_NODE_TYPE_DIRECT},
		},
		productv1.ProductService_UpdateProduct_FullMethodName: &productv1.UpdateProductRequest{
			Product: &productv1.Product{Name: product, DisplayName: "演示"},
		},
		productv1.ProductService_DeleteProduct_FullMethodName:       &productv1.DeleteProductRequest{Name: product},
		productv1.ProductService_PublishProduct_FullMethodName:      &productv1.PublishProductRequest{Name: product},
		productv1.ProductService_UnpublishProduct_FullMethodName:    &productv1.UnpublishProductRequest{Name: product},
		productv1.ProductService_CopyProduct_FullMethodName:         &productv1.CopyProductRequest{Name: product, DisplayName: "副本"},
		productv1.ProductService_ResetProductSecret_FullMethodName:  &productv1.ResetProductSecretRequest{Name: product},
		productv1.ProductService_RevealProductSecret_FullMethodName: &productv1.RevealProductSecretRequest{Name: product},
		productv1.ThingModelService_GetThingModelDraft_FullMethodName: &productv1.GetThingModelDraftRequest{
			Name: draft,
		},
		productv1.ThingModelService_UpdateThingModelDraft_FullMethodName: &productv1.UpdateThingModelDraftRequest{
			ThingModelDraft: &productv1.ThingModelDraft{Name: draft},
		},
		productv1.ThingModelService_CheckThingModelDraft_FullMethodName: &productv1.CheckThingModelDraftRequest{
			Name: draft,
		},
		productv1.ThingModelService_PublishThingModelDraft_FullMethodName: &productv1.PublishThingModelDraftRequest{
			Name: draft,
		},
		productv1.ThingModelService_RevertThingModelDraft_FullMethodName: &productv1.RevertThingModelDraftRequest{
			Name: draft, ThingModelVersion: version,
		},
		productv1.ThingModelService_ImportThingModelDraft_FullMethodName: &productv1.ImportThingModelDraftRequest{
			Name: draft, Content: `{"schema":"starling.tsl/v1"}`,
		},
		productv1.ThingModelService_GetThingModelVersion_FullMethodName: &productv1.GetThingModelVersionRequest{
			Name: version,
		},
		productv1.ThingModelService_ListThingModelVersions_FullMethodName: &productv1.ListThingModelVersionsRequest{
			Parent: product,
		},
		productv1.ThingModelService_ExportThingModelVersion_FullMethodName: &productv1.ExportThingModelVersionRequest{
			Name: version,
		},
		productv1.ScriptService_GetScriptDraft_FullMethodName: &productv1.GetScriptDraftRequest{Name: scriptDraft},
		productv1.ScriptService_UpdateScriptDraft_FullMethodName: &productv1.UpdateScriptDraftRequest{
			ScriptDraft: &productv1.ScriptDraft{Name: scriptDraft, Source: "let sample = 1;"},
		},
		productv1.ScriptService_RunScriptDraft_FullMethodName: &productv1.RunScriptDraftRequest{
			Name: scriptDraft, ScriptFunction: productv1.ScriptFunction_SCRIPT_FUNCTION_RAW_TO_PROTOCOL,
		},
		productv1.ScriptService_PublishScriptDraft_FullMethodName: &productv1.PublishScriptDraftRequest{Name: scriptDraft},
		productv1.ScriptService_RevertScriptDraft_FullMethodName: &productv1.RevertScriptDraftRequest{
			Name: scriptDraft, ScriptVersion: scriptVersion,
		},
		productv1.ScriptService_GetScriptVersion_FullMethodName:     &productv1.GetScriptVersionRequest{Name: scriptVersion},
		productv1.ScriptService_ListScriptVersions_FullMethodName:   &productv1.ListScriptVersionsRequest{Parent: product},
		productv1.TopicClassService_GetTopicClass_FullMethodName:    &productv1.GetTopicClassRequest{Name: topic},
		productv1.TopicClassService_ListTopicClasses_FullMethodName: &productv1.ListTopicClassesRequest{Parent: product},
		productv1.TopicClassService_CreateTopicClass_FullMethodName: &productv1.CreateTopicClassRequest{
			Parent: product, TopicClass: &productv1.TopicClass{Path: "telemetry/up", Access: productv1.TopicClass_ACCESS_PUB},
		},
		productv1.TopicClassService_UpdateTopicClass_FullMethodName: &productv1.UpdateTopicClassRequest{
			TopicClass: &productv1.TopicClass{Name: topic, Description: "x"},
		},
		productv1.TopicClassService_DeleteTopicClass_FullMethodName: &productv1.DeleteTopicClassRequest{Name: topic},
		productv1.InternalService_BatchGetTenantUsage_FullMethodName: &commonv1.BatchGetTenantUsageRequest{
			TenantIds: []string{id},
		},
		productv1.InternalService_ResolvePurge_FullMethodName: &commonv1.ResolvePurgeRequest{
			TenantId: id, PurgeId: idgen.New().String(),
		},
		productv1.InternalService_ReportPurge_FullMethodName: &commonv1.ReportPurgeRequest{
			TenantId: id, PurgeId: idgen.New().String(), Round: 1, State: commonv1.ReportPurgeRequest_STATE_RUNNING,
		},
		productv1.InternalService_ResolveProductConfig_FullMethodName: &productv1.ResolveProductConfigRequest{
			Key: &productv1.ResolveProductConfigRequest_ProductKey{ProductKey: "a1B2c3D4e5F"},
		},
		productv1.InternalService_ResolveThingModel_FullMethodName: &productv1.ResolveThingModelRequest{Product: ref},
		productv1.InternalService_ResolveStorageSchema_FullMethodName: &productv1.ResolveStorageSchemaRequest{
			Product: ref,
		},
		productv1.InternalService_VerifyProductSignature_FullMethodName: &productv1.VerifyProductSignatureRequest{
			ProductKey: "a1B2c3D4e5F", DeviceName: "dev-0001", Et: "1765000000000", Nonce: "nonce-0001",
			Signature: strings.Repeat("ab", 32),
		},
		productv1.InternalService_ResolveProductScript_FullMethodName: &productv1.ResolveProductScriptRequest{
			Product: ref, Version: 1,
		},
	}
}

// allMethods 返回六个服务的全部方法全名。
func allMethods() []string {
	var out []string
	for _, desc := range []grpc.ServiceDesc{
		productv1.CategoryService_ServiceDesc, productv1.ProductService_ServiceDesc,
		productv1.ThingModelService_ServiceDesc, productv1.TopicClassService_ServiceDesc,
		productv1.InternalService_ServiceDesc, productv1.ScriptService_ServiceDesc,
	} {
		for _, m := range desc.Methods {
			out = append(out, "/"+desc.ServiceName+"/"+m.MethodName)
		}
	}
	return out
}

// userOnly 是只允许用户主体的对外方法（设计 D18、第 9.3 节）。
var userOnly = map[string]bool{
	productv1.ProductService_ResetProductSecret_FullMethodName:  true,
	productv1.ProductService_RevealProductSecret_FullMethodName: true,
	productv1.CategoryService_CreateCategory_FullMethodName:     true,
	productv1.CategoryService_UpdateCategory_FullMethodName:     true,
	productv1.CategoryService_DeleteCategory_FullMethodName:     true,
}

// internalCaller 是内部方法在默认白名单中的一个合法调用方。
func (e *testEnv) internalCaller(method string) *testutil.Signer {
	switch method {
	case productv1.InternalService_ResolveProductScript_FullMethodName:
		return e.script
	case productv1.InternalService_ResolveProductConfig_FullMethodName,
		productv1.InternalService_VerifyProductSignature_FullMethodName:
		return e.device
	default:
		return e.data
	}
}

// TestServeAllRPCsAuthorized 覆盖全部 RPC 的鉴权矩阵：放行的调用到达处理逻辑（业务结果），
// 其余调用被认证或鉴权拒绝。
func TestServeAllRPCsAuthorized(t *testing.T) {
	e := startServer(t)
	reqs := validRequests()
	methods := allMethods()
	require.Len(t, reqs, len(methods), "每个方法都有合法请求")
	// 主体属于平台租户：品类写方法在鉴权之外另要求平台租户（D3），使「有权限即通过」对全部方法成立
	tenant := biz.PlatformTenantID.String()

	admin := e.apigw.Token(t, &principal.Principal{
		Type: principal.TypeUser, ID: "u-admin", TenantID: tenant, Roles: []string{"product_admin"},
	})
	viewer := e.apigw.Token(t, &principal.Principal{
		Type: principal.TypeUser, ID: "u-viewer", TenantID: tenant, Roles: []string{"viewer"},
	})
	app := e.apigw.Token(t, &principal.Principal{
		Type: principal.TypeApp, ID: "app-1", TenantID: tenant, Roles: []string{"product_admin"},
		Scopes: []string{"product:*:*"},
	})
	gwService := e.apigw.Token(t, &principal.Principal{Type: principal.TypeService, ID: "apigw"})
	rogue := e.rogue.Token(t, &principal.Principal{Type: principal.TypeService, ID: "rogue"})

	for _, method := range methods {
		// 子测试名取「服务_方法」（TEST-09：不含 /）
		name := strings.ReplaceAll(strings.TrimPrefix(method, "/iot.product.v1."), "/", "_")
		t.Run(name, func(t *testing.T) {
			req, ok := reqs[method]
			require.True(t, ok, "缺少请求")
			require.NoError(t, protovalidate.Validate(req), "请求须通过契约校验")
			internal := strings.HasPrefix(method, "/iot.product.v1.InternalService/")
			assert.Equal(t, errorx.CodeUnauthenticated, e.call(t, "", method, req), "无令牌")
			if internal {
				assert.Equal(t, errorx.CodePermissionDenied, e.call(t, app, method, req), "应用主体")
				assert.Equal(t, errorx.CodePermissionDenied, e.call(t, rogue, method, req), "未登记的调用方")
				assert.Equal(t, errorx.CodePermissionDenied, e.call(t, admin, method, req), "用户主体")
				switch method {
				case productv1.InternalService_BatchGetTenantUsage_FullMethodName,
					productv1.InternalService_ResolvePurge_FullMethodName,
					productv1.InternalService_ReportPurge_FullMethodName:
					// 批次 1 仅发布契约，启用前所有服务都应收到明确拒绝，不能到达未实现的处理器。
					for _, signer := range append([]*testutil.Signer{e.apigw, e.device, e.data, e.script}, e.otherCallers...) {
						token := signer.Token(t, &principal.Principal{Type: principal.TypeService, ID: signer.Verifier.Service})
						assert.Equal(t, errorx.CodePermissionDenied, e.call(t, token, method, req), signer.Verifier.Service)
					}
					return
				}
				caller := e.internalCaller(method)
				svc := caller.Token(t, &principal.Principal{Type: principal.TypeService, ID: caller.Verifier.Service})
				assertPassed(t, method, e.call(t, svc, method, req), "白名单调用方")
				if method == productv1.InternalService_ResolveProductScript_FullMethodName {
					for _, signer := range append([]*testutil.Signer{e.device, e.data}, e.otherCallers...) {
						other := signer.Token(t, &principal.Principal{Type: principal.TypeService, ID: signer.Verifier.Service})
						assert.Equal(t, errorx.CodePermissionDenied, e.call(t, other, method, req), signer.Verifier.Service)
					}
				} else {
					script := e.script.Token(t, &principal.Principal{Type: principal.TypeService, ID: "script"})
					assert.Equal(t, errorx.CodePermissionDenied, e.call(t, script, method, req), "脚本服务只可读取源码")
				}
				return
			}
			assertPassed(t, method, e.call(t, admin, method, req), "有权限的用户")
			assert.Equal(t, errorx.CodePermissionDenied, e.call(t, gwService, method, req), "服务主体")
			if userOnly[method] {
				assert.Equal(t, errorx.CodePermissionDenied, e.call(t, app, method, req), "应用主体")
			} else {
				assertPassed(t, method, e.call(t, app, method, req), "应用主体")
			}
			if method != productv1.ProductService_GetProduct_FullMethodName &&
				method != productv1.ProductService_ListProducts_FullMethodName {
				assert.Equal(t, errorx.CodePermissionDenied, e.call(t, viewer, method, req), "无权限码")
			} else {
				assertPassed(t, method, e.call(t, viewer, method, req), "只读权限")
			}
		})
	}

	// 服务主体只能调用白名单内的内部方法：device 不能读取存储 schema
	device := e.device.Token(t, &principal.Principal{Type: principal.TypeService, ID: "device"})
	assert.Equal(t, errorx.CodePermissionDenied, e.call(t, device,
		productv1.InternalService_ResolveStorageSchema_FullMethodName,
		reqs[productv1.InternalService_ResolveStorageSchema_FullMethodName]))

	// 内部接口按调用方计数（拒绝序列预先输出），角色权限经 iam 以 product 服务身份解析
	_, body := e.adminGet(t, "/metrics")
	assert.Contains(t, body, `iot_product_internal_calls_total{caller="unknown",`+
		`method="/iot.product.v1.InternalService/ResolveThingModel",result="denied"} 1`)
	assert.Contains(t, body, `iot_product_internal_calls_total{caller="device",`+
		`method="/iot.product.v1.InternalService/ResolveStorageSchema",result="denied"} 1`)
	assert.Contains(t, body, `iot_product_internal_calls_total{caller="command",`+
		`method="/iot.product.v1.InternalService/VerifyProductSignature",result="denied"} 0`)
	assert.Contains(t, body, `iot_product_internal_calls_total{caller="data",`+
		`method="/iot.product.v1.InternalService/ResolveStorageSchema",result="allowed"} 1`)
	assert.Contains(t, body, `iot_product_tsl_publishes_total{result="published"} 0`)
	callers := e.iam.seenCallers()
	require.NotEmpty(t, callers)
	for _, c := range callers {
		assert.Equal(t, "service:product", c, "调用 iam 时清除上游令牌，以 product 服务身份调用")
	}
}

func TestComponentsOutboxRelayAndBroadcast(t *testing.T) {
	e := startServer(t)
	// outbox relay（leader outbox.product）把业务事务写入的事件发布出去
	clk := clock.Real()
	dt := data.New(e.db.App, clk, idgen.V7{})
	writer := outbox.NewWriter(outbox.WriterOptions{Service: data.ServiceName, Clock: clk, IDs: idgen.V7{}})
	pub := data.NewEventPublisher(dt, writer, aip.NewCodec("事件载荷"))
	tenant := idgen.New()
	require.NoError(t, data.NewTransactor(dt).InTx(context.Background(), tenant, func(ctx context.Context) error {
		return pub.Publish(ctx, biz.Event{
			TenantID: tenant, AggregateID: idgen.New().String(), AggregateVersion: 1,
			Payload: biz.ProductChanged{ProductKey: "a1B2c3D4e5F", Revision: 1, Change: biz.ChangeCreated},
		})
	}))
	require.Eventually(t, func() bool {
		var pending int
		err := e.db.Migrator.Conn(context.Background()).Raw("SELECT count(*) FROM mq_outbox WHERE published_at IS NULL").
			Row().Scan(&pending)
		return err == nil && pending == 0
	}, 30*time.Second, 100*time.Millisecond, "outbox relay 应发布全部事件")

	// iam 权限广播的 core 订阅已建立（非法消息计为 invalid）；选主指标出现
	nc, err := nats.Connect(natsURL)
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	require.Eventually(t, func() bool {
		if err := nc.Publish("dom.iam.permission.changed", []byte("not-a-domain-event")); err != nil {
			return false
		}
		_, body := e.adminGet(t, "/metrics")
		return strings.Contains(body, `iot_leader_is_leader{election="outbox.product"} 1`) &&
			strings.Contains(body, "iot_iamclient_broadcast_messages_total{") &&
			strings.Contains(body, `result="invalid"`)
	}, 30*time.Second, 100*time.Millisecond)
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
	cfg, _ := testConfig(t, d.Database, "127.0.0.1:1",
		testutil.NewSigner(t, "apigw", []string{"user"}, "iot-internal"))
	var out bytes.Buffer
	require.NoError(t, RunMigrate(context.Background(), cfg, []string{db.MigrateStatus}, &out))
	assert.Contains(t, out.String(), "20261206019000")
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
	file := filepath.Join(t.TempDir(), "product.yaml")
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
		{"missing_stream", func(t *testing.T, c *conf.Config) { c.NATS.Servers = []string{startBareNATS(t)} }},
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
			cfg, _ := testConfig(t, d.Database, "127.0.0.1:1", signer)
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
