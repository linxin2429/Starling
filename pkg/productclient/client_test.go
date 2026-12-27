package productclient

import (
	"context"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
)

var (
	tenantA  = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0123456789ab")
	productA = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000a1")
)

// seen 是假 product 收到的一次调用：调用主体、请求与剩余超时。
type seen struct {
	caller   *principal.Principal
	req      proto.Message
	deadline time.Duration
}

// fakeProduct 是假的 product InternalService，记录调用主体、请求与 deadline。
type fakeProduct struct {
	productv1.UnimplementedInternalServiceServer

	mu    sync.Mutex
	calls []seen
}

func (f *fakeProduct) record(ctx context.Context, req proto.Message) {
	p, _ := principal.From(ctx)
	d, _ := ctx.Deadline()
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, seen{caller: p, req: req, deadline: time.Until(d)})
}

func (f *fakeProduct) last() seen {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[len(f.calls)-1]
}

func (f *fakeProduct) ResolveProductConfig(ctx context.Context, req *productv1.ResolveProductConfigRequest,
) (*productv1.ProductConfig, error) {
	f.record(ctx, req)
	switch req.GetProductKey() {
	case "damaged0001":
		return nil, errorx.Internal(errorx.ReasonInternal, "数据损坏").
			WithMetadata("cause", "data_corrupted", "product_id", productA.String())
	case "outage00001":
		return nil, errorx.Internal(errorx.ReasonInternal, "数据库故障")
	case "missing0001":
		return nil, errorx.NotFound(reasonProductNotFound, "产品不存在")
	}
	return &productv1.ProductConfig{ProductKey: req.GetProductKey(), Revision: 3}, nil
}

func (f *fakeProduct) ResolveThingModel(ctx context.Context, req *productv1.ResolveThingModelRequest,
) (*productv1.ResolveThingModelResponse, error) {
	f.record(ctx, req)
	return &productv1.ResolveThingModelResponse{Version: req.GetVersion()}, nil
}

func (f *fakeProduct) ResolveStorageSchema(ctx context.Context, req *productv1.ResolveStorageSchemaRequest,
) (*productv1.StorageSchema, error) {
	f.record(ctx, req)
	return &productv1.StorageSchema{Version: 2}, nil
}

func (f *fakeProduct) ResolveProductScript(ctx context.Context, req *productv1.ResolveProductScriptRequest,
) (*productv1.ProductScript, error) {
	f.record(ctx, req)
	if req.GetVersion() == 42 {
		return nil, errorx.NotFound("PRODUCT_SCRIPT_NOT_FOUND", "脚本不存在")
	}
	return &productv1.ProductScript{Version: req.GetVersion(), Source: "function transformPayload() {}"}, nil
}

func (f *fakeProduct) VerifyProductSignature(ctx context.Context, req *productv1.VerifyProductSignatureRequest,
) (*productv1.VerifyProductSignatureResponse, error) {
	f.record(ctx, req)
	return &productv1.VerifyProductSignatureResponse{Valid: true}, nil
}

type allowAll struct{}

func (allowAll) Authorize(context.Context, *principal.Principal, string) error { return nil }

type clientEnv struct {
	fake   *fakeProduct
	client *Client
	// userToken 是 apigw 签发的用户令牌（模拟 grpcx 透传给业务服务的上游令牌）。
	userToken string
}

// newClientEnv 启动按 product 方式校验内部令牌的 gRPC 服务端（受众 iot-internal，kid 与服务名绑定），
// 客户端以 device 的服务身份连接。
func newClientEnv(t *testing.T, opts ...grpc.DialOption) clientEnv {
	t.Helper()
	clk := clock.Real()
	svcKey, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	gwKey, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	verifyKeys, err := authn.NewKeySet(nil, svcKey.Public(), gwKey.Public())
	require.NoError(t, err)
	cfg := authn.DefaultPrincipalTokenConfig()
	verifier, err := authn.NewPrincipalTokenVerifier(cfg, verifyKeys, clk, authn.WithKeyPolicies(map[string]authn.KeyPolicy{
		svcKey.ID: {Service: "device", Types: []principal.Type{principal.TypeService}},
		gwKey.ID:  {Service: "apigw", Types: []principal.Type{principal.TypeUser, principal.TypeService}},
	}))
	require.NoError(t, err)

	fake := &fakeProduct{}
	srv, err := grpcx.NewServer(grpcx.DefaultServerConfig(), grpcx.ServerDeps{
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Verifier: verifier, Authorizer: allowAll{},
	})
	require.NoError(t, err)
	productv1.RegisterInternalServiceServer(srv.GRPC(), fake)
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
	issuer, err := authn.NewPrincipalTokenIssuer(cfg, svcKeys, clk, idgen.V7{})
	require.NoError(t, err)
	tokens, err := authn.NewServiceTokenSource(issuer, "device", authn.DefaultServiceTokenRefreshBefore)
	require.NoError(t, err)
	opts = append(opts, grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return ln.DialContext(ctx)
	}))
	client, err := Dial(grpcx.DefaultClientConfig("passthrough:///bufnet"), tokens, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close(context.Background())) })

	gwKeys, err := authn.NewKeySet(&gwKey)
	require.NoError(t, err)
	gwIssuer, err := authn.NewPrincipalTokenIssuer(cfg, gwKeys, clk, idgen.V7{})
	require.NoError(t, err)
	userToken, _, err := gwIssuer.Issue(&principal.Principal{Type: principal.TypeUser, ID: "u1", TenantID: tenantA.String()})
	require.NoError(t, err)
	return clientEnv{fake: fake, client: client, userToken: userToken}
}

func TestClientCallsAsServiceWithTimeouts(t *testing.T) {
	t.Parallel()
	// 顺序执行各方法，在进入 gRPC 时读取原始截止时间，避开连接建立和服务端调度耗时。
	var entered, deadline time.Time
	e := newClientEnv(t, grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any,
		cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption,
	) error {
		entered = time.Now()
		deadline, _ = ctx.Deadline()
		return invoke(ctx, method, req, reply, cc, opts...)
	}))
	// 处于用户请求链路中：ctx 带着 grpcx 透传的上游用户令牌。
	upstream := principal.WithToken(context.Background(), e.userToken)
	ref := &productv1.ProductRef{TenantId: tenantA.String(), ProductId: productA.String()}
	verifyReq := &productv1.VerifyProductSignatureRequest{
		ProductKey: "a1B2c3D4e5F", DeviceName: "dev-0002", Et: "1893456000", Nonce: "Qm9vdHN0cmFw0001",
		Signature: "a207cd285e37f2ef8b90f2a3d5dcf94dae0c28fc4099aa451ff0ca0fa284eb51",
	}
	tests := []struct {
		name    string
		call    func() (proto.Message, error)
		want    proto.Message
		timeout time.Duration
	}{
		{
			name: "按 productKey 读取配置", timeout: resolveTimeout,
			call: func() (proto.Message, error) {
				return e.client.ResolveProductConfig(upstream, ByProductKey("a1B2c3D4e5F"))
			},
			want: &productv1.ResolveProductConfigRequest{
				Key: &productv1.ResolveProductConfigRequest_ProductKey{ProductKey: "a1B2c3D4e5F"},
			},
		},
		{
			name: "按租户与产品 ID 读取配置", timeout: resolveTimeout,
			call: func() (proto.Message, error) {
				return e.client.ResolveProductConfig(upstream, ByID(tenantA, productA))
			},
			want: &productv1.ResolveProductConfigRequest{Key: &productv1.ResolveProductConfigRequest_Product{Product: ref}},
		},
		{
			name: "读取物模型", timeout: thingModelTimeout,
			call: func() (proto.Message, error) { return e.client.ResolveThingModel(upstream, tenantA, productA, 4) },
			want: &productv1.ResolveThingModelRequest{Product: ref, Version: 4},
		},
		{
			name: "读取存储 schema", timeout: resolveTimeout,
			call: func() (proto.Message, error) { return e.client.ResolveStorageSchema(upstream, tenantA, productA) },
			want: &productv1.ResolveStorageSchemaRequest{Product: ref},
		},
		{
			name: "读取解析脚本", timeout: resolveTimeout,
			call: func() (proto.Message, error) { return e.client.ResolveProductScript(upstream, tenantA, productA, 3) },
			want: &productv1.ResolveProductScriptRequest{Product: ref, Version: 3},
		},
		{
			name: "校验签名", timeout: resolveTimeout,
			call: func() (proto.Message, error) { return e.client.VerifyProductSignature(upstream, verifyReq) },
			want: verifyReq,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			start := time.Now()
			_, err := tt.call()
			elapsed := time.Since(start)
			require.NoError(t, err)
			assert.WithinRange(t, deadline, start.Add(tt.timeout), entered.Add(tt.timeout), "按方法设置超时")
			got := e.fake.last()
			assert.Equal(t, principal.TypeService, got.caller.Type, "清除上游令牌后以服务身份调用")
			assert.Equal(t, "device", got.caller.ID)
			assert.True(t, proto.Equal(tt.want, got.req), "请求 %v", got.req)
			assert.Positive(t, got.deadline, "服务端接收请求时仍有剩余预算")
			assert.GreaterOrEqual(t, got.deadline, tt.timeout-elapsed, "预算减少量不超过整次调用耗时")
			assert.LessOrEqual(t, got.deadline, tt.timeout)
		})
	}

	_, err := e.client.ResolveProductConfig(upstream, ByProductKey("missing0001"))
	assert.Equal(t, reasonProductNotFound, errorx.ReasonOf(err), "错误还原为 errorx")
	_, err = e.client.ResolveProductConfig(upstream, Key{})
	require.Error(t, err, "键非法时不发起调用")
}

func TestKeyValidation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		key  Key
		ok   bool
	}{
		{"productKey", ByProductKey("a1B2c3D4e5F"), true},
		{"租户与产品 ID", ByID(tenantA, productA), true},
		{"空键", Key{}, false},
		{"缺少产品 ID", Key{TenantID: tenantA}, false},
		{"两种方式同时指定", Key{ProductKey: "a1B2c3D4e5F", TenantID: tenantA, ProductID: productA}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := tt.key.validate()
			if tt.ok {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
	assert.Equal(t, "key:a1B2c3D4e5F", ByProductKey("a1B2c3D4e5F").String())
	assert.Equal(t, "id:"+tenantA.String()+"/"+productA.String(), ByID(tenantA, productA).String())
}

func TestDialAndClose(t *testing.T) {
	t.Parallel()
	_, err := Dial(grpcx.DefaultClientConfig("passthrough:///x"), nil)
	require.Error(t, err, "必须提供服务身份令牌源")
	_, err = Dial(grpcx.ClientConfig{}, staticToken("t"))
	require.Error(t, err, "target 为空")

	c, err := Dial(grpcx.DefaultClientConfig("passthrough:///x"), staticToken("t"))
	require.NoError(t, err)
	require.NoError(t, c.Close(context.Background()))
	require.Error(t, c.Close(context.Background()), "重复关闭返回错误")
	require.NoError(t, New(c.conn).Close(context.Background()), "New 创建的客户端不关闭连接")
}

type staticToken string

func (s staticToken) Token(context.Context) (string, error) { return string(s), nil }

func TestClientProductScript(t *testing.T) {
	t.Parallel()
	e := newClientEnv(t)
	ctx := t.Context()
	for _, id := range []Key{ByID(uuid.Nil, productA), ByID(tenantA, uuid.Nil)} {
		_, err := e.client.ResolveProductScript(ctx, id.TenantID, id.ProductID, 1)
		require.Error(t, err)
	}
	_, err := e.client.ResolveProductScript(ctx, tenantA, productA, 0)
	require.Error(t, err)
	require.Empty(t, e.fake.calls, "无效键与版本不回源")
	m, err := e.client.ResolveProductScript(ctx, tenantA, productA, 2)
	require.NoError(t, err)
	assert.Equal(t, int64(2), m.GetVersion())
	assert.Equal(t, "function transformPayload() {}", m.GetSource())
	_, err = e.client.ResolveProductScript(ctx, tenantA, productA, 42)
	assert.Equal(t, "PRODUCT_SCRIPT_NOT_FOUND", errorx.ReasonOf(err))
}

func TestClientCorruptionClassification(t *testing.T) {
	t.Parallel()
	e := newClientEnv(t)
	_, err := e.client.ResolveProductConfig(t.Context(), ByProductKey("damaged0001"))
	require.ErrorIs(t, err, ErrDataCorrupted)
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
	assert.Equal(t, productA.String(), errorx.From(err).Metadata()["product_id"])
	_, err = e.client.ResolveProductConfig(t.Context(), ByProductKey("outage00001"))
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrDataCorrupted, "没有明确原因的 INTERNAL 属于整体故障")
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
}
