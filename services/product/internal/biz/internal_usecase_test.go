package biz_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/biz/mock"
)

var internalProduct = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000dd")

// 设备协议 §2.6 的测试向量 TV-4。
var tv4 = struct {
	in     biz.SignatureInput
	secret string
	sign   string
}{
	in: biz.SignatureInput{
		ProductKey: "a1B2c3D4e5F", DeviceName: "dev-0002", ET: "1893456000", Nonce: "Qm9vdHN0cmFw0001",
	},
	secret: "DocsOnlyProductSecretNotReal0001",
	sign:   "a207cd285e37f2ef8b90f2a3d5dcf94dae0c28fc4099aa451ff0ca0fa284eb51",
}

type internalEnv struct {
	routes   *mock.MockRouteResolver
	products *mock.MockProductRepo
	classes  *mock.MockTopicClassRepo
	models   *mock.MockThingModelRepo
	secrets  *mock.MockProductSecrets
	metrics  *mock.MockInternalMetrics
	txCalls  []string
	uc       *biz.InternalUsecase
	ctx      context.Context
}

func newInternalEnv(t *testing.T) *internalEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &internalEnv{
		routes: mock.NewMockRouteResolver(ctrl), products: mock.NewMockProductRepo(ctrl),
		classes: mock.NewMockTopicClassRepo(ctrl), models: mock.NewMockThingModelRepo(ctrl),
		secrets: mock.NewMockProductSecrets(ctrl), metrics: mock.NewMockInternalMetrics(ctrl),
		ctx: context.Background(),
	}
	e.uc = biz.NewInternalUsecase(biz.InternalDeps{
		Tx: directTx{calls: &e.txCalls}, Routes: e.routes, Products: e.products, TopicClasses: e.classes,
		ThingModels: e.models, Secrets: e.secrets, Metrics: e.metrics,
	})
	return e
}

func internalRow(version int64) *biz.Product {
	p := storedProduct(internalProduct)
	p.ThingModelVersion = version
	return p
}

func (e *internalEnv) expectRoute() {
	e.routes.EXPECT().ResolveProductKey(gomock.Any(), "a1B2c3D4e5F").
		Return(biz.ProductRoute{TenantID: testTenant, ProductID: internalProduct}, nil)
}

func TestInternalResolveConfig(t *testing.T) {
	t.Parallel()
	classes := func() []*biz.TopicClass {
		return []*biz.TopicClass{
			{ID: uuid.New(), ProductID: internalProduct, Path: "a/b", Access: biz.TopicAccessPub},
			{ID: uuid.New(), ProductID: internalProduct, Path: "c", Access: biz.TopicAccessSub},
		}
	}
	tests := []struct {
		name string
		in   biz.ProductLookup
	}{
		{"按 productKey", biz.ProductLookup{ProductKey: "a1B2c3D4e5F"}},
		{"按租户与产品 ID", biz.ProductLookup{TenantID: testTenant, ProductID: internalProduct}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newInternalEnv(t)
			if tt.in.ProductKey != "" {
				e.expectRoute()
			}
			e.products.EXPECT().GetProduct(gomock.Any(), testTenant, internalProduct, biz.LockNone).
				Return(internalRow(2), nil)
			e.classes.EXPECT().ListTopicClasses(gomock.Any(), testTenant, internalProduct).Return(classes(), nil)
			got, err := e.uc.ResolveConfig(e.ctx, tt.in)
			require.NoError(t, err)
			assert.Equal(t, internalRow(2), got.Product)
			require.Len(t, got.TopicClasses, 2)
			for _, c := range got.TopicClasses {
				assert.Equal(t, "a1B2c3D4e5F", c.ProductKey, "用于生成 Topic 模板")
			}
			assert.Equal(t, "/a1B2c3D4e5F/${deviceName}/user/a/b", got.TopicClasses[0].Template())
			assert.Equal(t, []string{"snapshot:" + testTenant.String()}, e.txCalls, "产品与 Topic 类在同一快照中读取")
		})
	}
}

func TestInternalResolveConfigErrors(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	keyLookup := biz.ProductLookup{ProductKey: "a1B2c3D4e5F"}
	tests := []struct {
		name   string
		setup  func(e *internalEnv)
		reason string
		cause  error
	}{
		{
			name: "路由不存在或已有墓碑", reason: "PRODUCT_NOT_FOUND",
			setup: func(e *internalEnv) {
				e.routes.EXPECT().ResolveProductKey(gomock.Any(), "a1B2c3D4e5F").
					Return(biz.ProductRoute{}, biz.ErrProductNotFound)
			},
		},
		{
			name: "产品已删除", reason: "PRODUCT_NOT_FOUND",
			setup: func(e *internalEnv) {
				e.expectRoute()
				e.products.EXPECT().GetProduct(gomock.Any(), testTenant, internalProduct, biz.LockNone).
					Return(nil, biz.ErrProductNotFound)
			},
		},
		{
			name: "产品行与路由的 productKey 不一致", reason: errorx.ReasonInternal,
			setup: func(e *internalEnv) {
				e.expectRoute()
				p := internalRow(0)
				p.ProductKey = "zzzzzzzzzzz"
				e.products.EXPECT().GetProduct(gomock.Any(), testTenant, internalProduct, biz.LockNone).Return(p, nil)
			},
		},
		{
			name: "读取 Topic 类失败", cause: boom,
			setup: func(e *internalEnv) {
				e.expectRoute()
				e.products.EXPECT().GetProduct(gomock.Any(), testTenant, internalProduct, biz.LockNone).
					Return(internalRow(0), nil)
				e.classes.EXPECT().ListTopicClasses(gomock.Any(), testTenant, internalProduct).Return(nil, boom)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newInternalEnv(t)
			tt.setup(e)
			got, err := e.uc.ResolveConfig(e.ctx, keyLookup)
			require.Error(t, err)
			assert.Nil(t, got)
			if tt.cause != nil {
				require.ErrorIs(t, err, tt.cause)
				return
			}
			assert.Equal(t, tt.reason, errorx.ReasonOf(err))
		})
	}
}

func TestInternalResolveThingModel(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	version := func(n int64) *biz.ThingModelVersion {
		return &biz.ThingModelVersion{
			TenantID: testTenant, ProductID: internalProduct, Version: n,
			Doc: biz.ThingModelDoc{Content: []byte(`{"schema":"starling.tsl/v1"}`), SHA256: "x"}, CreatedAt: testNow,
		}
	}
	tests := []struct {
		name      string
		latest    int64
		request   int64
		load      int64 // 期望读取的版本号；0 表示不读取
		loadErr   error
		reason    string
		metadata  map[string]string
		wantCause error
	}{
		{name: "0 取最新版本", latest: 3, request: 0, load: 3},
		{name: "指定历史版本", latest: 3, request: 2, load: 2},
		{name: "指定最新版本", latest: 3, request: 3, load: 3},
		{
			name: "尚未发布", latest: 0, request: 0, reason: "PRODUCT_TSL_NOT_PUBLISHED",
			metadata: map[string]string{"product_id": internalProduct.String()},
		},
		{
			name: "版本号大于最新版本", latest: 3, request: 4, reason: "PRODUCT_TSL_VERSION_NOT_FOUND",
			metadata: map[string]string{"product_id": internalProduct.String(), "version": "4"},
		},
		{name: "读取版本失败", latest: 3, request: 1, load: 1, loadErr: boom, wantCause: boom},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newInternalEnv(t)
			e.products.EXPECT().GetProduct(gomock.Any(), testTenant, internalProduct, biz.LockNone).
				Return(internalRow(tt.latest), nil)
			if tt.load > 0 {
				var v *biz.ThingModelVersion
				if tt.loadErr == nil {
					v = version(tt.load)
				}
				e.models.EXPECT().GetVersionByNumber(gomock.Any(), testTenant, internalProduct, tt.load, true).
					Return(v, tt.loadErr)
			}
			got, err := e.uc.ResolveThingModel(e.ctx, testTenant, internalProduct, tt.request)
			assert.Equal(t, []string{"snapshot:" + testTenant.String()}, e.txCalls)
			switch {
			case tt.wantCause != nil:
				require.ErrorIs(t, err, tt.wantCause)
			case tt.reason != "":
				require.Error(t, err)
				assert.Equal(t, tt.reason, errorx.ReasonOf(err))
				assert.Equal(t, tt.metadata, errorx.From(err).Metadata())
			default:
				require.NoError(t, err)
				assert.Equal(t, version(tt.load), got)
			}
		})
	}

	t.Run("产品不存在", func(t *testing.T) {
		t.Parallel()
		e := newInternalEnv(t)
		e.products.EXPECT().GetProduct(gomock.Any(), testTenant, internalProduct, biz.LockNone).
			Return(nil, biz.ErrProductNotFound)
		_, err := e.uc.ResolveThingModel(e.ctx, testTenant, internalProduct, 1)
		assert.Equal(t, "PRODUCT_NOT_FOUND", errorx.ReasonOf(err))
	})
}

func TestInternalResolveStorageSchema(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	v2 := ledgerOf(t, modelOf(doubleProp("a")), modelOf(doubleProp("a"), doubleProp("b")))
	tests := []struct {
		name      string
		product   *biz.Product
		productEr error
		ledger    *tsl.Ledger
		ledgerErr error
		reason    string
		cause     error
	}{
		{name: "返回最新台账", product: internalRow(2), ledger: v2},
		{name: "尚未发布", product: internalRow(0), reason: "PRODUCT_TSL_NOT_PUBLISHED"},
		{name: "产品不存在", productEr: biz.ErrProductNotFound, reason: "PRODUCT_NOT_FOUND"},
		{name: "台账版本与产品不一致", product: internalRow(3), ledger: v2, reason: errorx.ReasonInternal},
		{name: "读取台账失败", product: internalRow(2), ledgerErr: boom, cause: boom},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newInternalEnv(t)
			e.products.EXPECT().GetProduct(gomock.Any(), testTenant, internalProduct, biz.LockNone).
				Return(tt.product, tt.productEr)
			if tt.ledger != nil || tt.ledgerErr != nil {
				e.models.EXPECT().GetLedger(gomock.Any(), testTenant, internalProduct).Return(tt.ledger, tt.ledgerErr)
			}
			got, err := e.uc.ResolveStorageSchema(e.ctx, testTenant, internalProduct)
			switch {
			case tt.cause != nil:
				require.ErrorIs(t, err, tt.cause)
			case tt.reason != "":
				require.Error(t, err)
				assert.Equal(t, tt.reason, errorx.ReasonOf(err))
			default:
				require.NoError(t, err)
				assert.Same(t, tt.ledger, got)
				assert.Equal(t, []string{"snapshot:" + testTenant.String()}, e.txCalls)
			}
		})
	}
}

func TestRegisterSignatureVector(t *testing.T) {
	t.Parallel()
	assert.Equal(t, tv4.sign, biz.RegisterSignature(tv4.secret, tv4.in), "设备协议 TV-4")
	other := tv4.in
	other.ProductKey = "b1B2c3D4e5F"
	assert.NotEqual(t, tv4.sign, biz.RegisterSignature(tv4.secret, other), "签名绑定请求中的 productKey")
}

func TestInternalVerifySignature(t *testing.T) {
	t.Parallel()
	sealed := biz.SealedSecret{Cipher: []byte("ct"), KeyVersion: 1}
	enabled := func() *biz.Product {
		p := internalRow(1)
		p.Access.DynamicRegistration = biz.DynamicRegistration{Enabled: true, Mode: biz.RegistrationAutoCreate}
		return p
	}
	withSign := func(sign string) biz.SignatureInput {
		in := tv4.in
		in.Signature = sign
		return in
	}
	tests := []struct {
		name    string
		in      biz.SignatureInput
		product *biz.Product
		secret  string // Open 返回的明文
		metric  string
		want    *biz.SignatureResult
		reason  string
	}{
		{
			name: "签名正确且已开启动态注册", in: withSign(tv4.sign), product: enabled(), secret: tv4.secret,
			metric: biz.SignatureResultValid,
			want: &biz.SignatureResult{
				Valid: true, TenantID: testTenant, ProductID: internalProduct, Revision: 3,
				DynamicRegistration: biz.DynamicRegistration{Enabled: true, Mode: biz.RegistrationAutoCreate},
			},
		},
		{
			name: "签名错误", in: withSign(tv4.sign[:63] + "0"), product: enabled(), secret: tv4.secret,
			metric: biz.SignatureResultInvalid, want: &biz.SignatureResult{},
		},
		{
			name: "密钥已重置：旧签名失效", in: withSign(tv4.sign), product: enabled(),
			secret: "ResetProductSecretNewValue000002", metric: biz.SignatureResultInvalid, want: &biz.SignatureResult{},
		},
		{
			name: "大写十六进制按签名错误处理", in: withSign("A207CD285E37F2EF8B90F2A3D5DCF94DAE0C28FC4099AA451FF0CA0FA284EB51"),
			product: enabled(), secret: tv4.secret, metric: biz.SignatureResultInvalid, want: &biz.SignatureResult{},
		},
		{
			name: "签名正确但未开启动态注册", in: withSign(tv4.sign), product: internalRow(1), secret: tv4.secret,
			metric: biz.SignatureResultDisabled, reason: "PRODUCT_DYNAMIC_REGISTRATION_DISABLED",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newInternalEnv(t)
			e.expectRoute()
			e.products.EXPECT().GetProduct(gomock.Any(), testTenant, internalProduct, biz.LockNone).Return(tt.product, nil)
			e.products.EXPECT().GetSecret(gomock.Any(), testTenant, internalProduct).Return(sealed, nil)
			e.secrets.EXPECT().Open(gomock.Any(), testTenant, internalProduct, sealed).Return(tt.secret, nil)
			e.metrics.EXPECT().SignatureVerified(tt.metric)
			got, err := e.uc.VerifySignature(e.ctx, tt.in)
			if tt.reason != "" {
				require.Error(t, err)
				assert.Equal(t, tt.reason, errorx.ReasonOf(err))
				assert.Nil(t, got)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
			assert.Equal(t, []string{"snapshot:" + testTenant.String()}, e.txCalls, "解密在事务之外")
		})
	}
}

func TestInternalVerifySignatureFailures(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	sealed := biz.SealedSecret{Cipher: []byte("ct"), KeyVersion: 1}
	in := tv4.in
	in.Signature = tv4.sign
	tests := []struct {
		name    string
		setup   func(e *internalEnv)
		invalid bool // 返回 valid=false（与签名错误不可区分）
		reason  string
		cause   error
	}{
		{
			name: "productKey 不存在", invalid: true,
			setup: func(e *internalEnv) {
				e.routes.EXPECT().ResolveProductKey(gomock.Any(), "a1B2c3D4e5F").
					Return(biz.ProductRoute{}, biz.ErrProductNotFound)
				e.metrics.EXPECT().SignatureVerified(biz.SignatureResultInvalid)
			},
		},
		{
			name: "路由存在但产品已删除", invalid: true,
			setup: func(e *internalEnv) {
				e.expectRoute()
				e.products.EXPECT().GetProduct(gomock.Any(), testTenant, internalProduct, biz.LockNone).
					Return(nil, biz.ErrProductNotFound)
				e.metrics.EXPECT().SignatureVerified(biz.SignatureResultInvalid)
			},
		},
		{
			name: "读取路由失败", cause: boom,
			setup: func(e *internalEnv) {
				e.routes.EXPECT().ResolveProductKey(gomock.Any(), "a1B2c3D4e5F").Return(biz.ProductRoute{}, boom)
			},
		},
		{
			name: "读取密文失败", cause: boom,
			setup: func(e *internalEnv) {
				e.expectRoute()
				e.products.EXPECT().GetProduct(gomock.Any(), testTenant, internalProduct, biz.LockNone).
					Return(internalRow(1), nil)
				e.products.EXPECT().GetSecret(gomock.Any(), testTenant, internalProduct).Return(biz.SealedSecret{}, boom)
			},
		},
		{
			name: "解密失败返回 UNAVAILABLE 且不计入校验结果", reason: errorx.ReasonUnavailable,
			setup: func(e *internalEnv) {
				e.expectRoute()
				e.products.EXPECT().GetProduct(gomock.Any(), testTenant, internalProduct, biz.LockNone).
					Return(internalRow(1), nil)
				e.products.EXPECT().GetSecret(gomock.Any(), testTenant, internalProduct).Return(sealed, nil)
				e.secrets.EXPECT().Open(gomock.Any(), testTenant, internalProduct, sealed).Return("", boom)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newInternalEnv(t)
			tt.setup(e)
			got, err := e.uc.VerifySignature(e.ctx, in)
			switch {
			case tt.invalid:
				require.NoError(t, err)
				assert.Equal(t, &biz.SignatureResult{}, got)
			case tt.cause != nil:
				require.ErrorIs(t, err, tt.cause)
			default:
				require.Error(t, err)
				assert.Equal(t, tt.reason, errorx.ReasonOf(err))
			}
		})
	}
}
