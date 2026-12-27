package service

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/biz/mock"
)

var svcTenant = uuid.MustParse("0193a1b2-7a4b-7c3d-8e5f-0123456789ab")

// directTx 直接执行 fn（事务语义由 data 集成测试验证）。
type directTx struct{}

func (directTx) InTx(ctx context.Context, _ uuid.UUID, fn func(context.Context) error) error {
	return fn(ctx)
}

func (directTx) InSnapshot(ctx context.Context, _ uuid.UUID, fn func(context.Context) error) error {
	return fn(ctx)
}

// fixedIDs 按顺序返回固定 ID（第一个为 testProductID）。
type fixedIDs struct{ n int }

func (f *fixedIDs) New() uuid.UUID {
	f.n++
	return uuid.MustParse(fmt.Sprintf("0193a1b2-0000-7000-8000-%012d", f.n))
}

func testPager(t *testing.T) *pagination.Pager {
	t.Helper()
	p, err := pagination.NewPager(strings.Repeat("k", 32), "")
	require.NoError(t, err)
	return p
}

// tenantCtx 返回租户 tenantID 中用户主体的 context。
func tenantCtx(tenantID uuid.UUID) context.Context {
	return principal.WithPrincipal(context.Background(), &principal.Principal{
		Type: principal.TypeUser, ID: "u1", TenantID: tenantID.String(),
	})
}

// productSvcEnv 是 ProductService 的测试环境：真实用例 + mock 仓储。
type productSvcEnv struct {
	products *mock.MockProductRepo
	routes   *mock.MockRouteRepo
	init     *mock.MockProductInitRepo
	usage    *mock.MockUsageRepo
	secrets  *mock.MockProductSecrets
	svc      *ProductService
	ctx      context.Context
}

func newProductSvcEnv(t *testing.T) *productSvcEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &productSvcEnv{
		products: mock.NewMockProductRepo(ctrl), routes: mock.NewMockRouteRepo(ctrl),
		init: mock.NewMockProductInitRepo(ctrl), usage: mock.NewMockUsageRepo(ctrl),
		secrets: mock.NewMockProductSecrets(ctrl), ctx: tenantCtx(svcTenant),
	}
	events, auditor, metrics := mock.NewMockEventPublisher(ctrl), mock.NewMockAuditor(ctrl), mock.NewMockProductMetrics(ctrl)
	events.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	metrics.EXPECT().SecretOperation(gomock.Any()).AnyTimes()
	devices := mock.NewMockDeviceCounter(ctrl)
	devices.EXPECT().CountProductDevices(gomock.Any(), gomock.Any(), gomock.Any()).Return(int64(0), nil).AnyTimes()
	uc := biz.NewProductUsecase(biz.ProductDeps{
		Tx: directTx{}, Events: events, Auditor: auditor, Clock: clock.NewFake(time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC)), IDs: &fixedIDs{},
		Products: e.products, Routes: e.routes, Init: e.init, Usage: e.usage,
		Categories: mock.NewMockCategoryRepo(ctrl), Secrets: e.secrets, Devices: devices, Metrics: metrics,
		Quota: biz.Quota{ProductsPerTenant: 10, TSLBytesPerTenant: 1 << 20},
	})
	e.svc = NewProductService(uc, testPager(t))
	return e
}

// stored 返回已存储（补齐默认值）的产品。
func (e *productSvcEnv) stored() *biz.Product {
	p := testProduct()
	p.TenantID = svcTenant
	return p
}

func (e *productSvcEnv) expectGet(p *biz.Product, lock biz.LockMode) {
	e.products.EXPECT().GetProduct(gomock.Any(), svcTenant, p.ID, lock).Return(p, nil)
}

// expectUpdate 期望一次写库并把写入的产品交给 check，返回 revision + 1 的结果。
func (e *productSvcEnv) expectUpdate(check func(p *biz.Product)) {
	e.products.EXPECT().UpdateProduct(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, p *biz.Product) (*biz.Product, error) {
			check(p)
			out := *p
			out.Revision++
			return &out, nil
		})
}

func TestProductServiceGetAndList(t *testing.T) {
	t.Parallel()
	e := newProductSvcEnv(t)
	p := e.stored()
	e.expectGet(p, biz.LockNone)
	got, err := e.svc.GetProduct(e.ctx, &productv1.GetProductRequest{Name: ProductName(p.ID)})
	require.NoError(t, err)
	assert.Equal(t, p.ProductKey, got.GetProductKey())

	_, err = e.svc.GetProduct(e.ctx, &productv1.GetProductRequest{Name: "products/not-a-uuid"})
	require.ErrorIs(t, err, biz.ErrProductNotFound, "非法资源名按不存在处理")
	_, err = e.svc.GetProduct(context.Background(), &productv1.GetProductRequest{Name: ProductName(p.ID)})
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))

	rows := []*biz.Product{p, p, p}
	e.products.EXPECT().ListProducts(gomock.Any(), svcTenant, gomock.Any()).DoAndReturn(
		func(_ context.Context, _ uuid.UUID, q listing.Query) ([]*biz.Product, error) {
			assert.Equal(t, listing.Page{Limit: 3}, q.Page, "多取 1 条")
			assert.Equal(t, []listing.OrderField{{Field: "display_name", Desc: true}}, q.OrderBy)
			return rows, nil
		})
	e.products.EXPECT().CountProducts(gomock.Any(), svcTenant, gomock.Any()).Return(int64(9), nil)
	resp, err := e.svc.ListProducts(e.ctx, &productv1.ListProductsRequest{
		PageSize: 2, OrderBy: "display_name desc", Filter: `node_type = NODE_TYPE_DIRECT`,
	})
	require.NoError(t, err)
	assert.Len(t, resp.GetProducts(), 2)
	assert.NotEmpty(t, resp.GetNextPageToken())
	assert.Equal(t, int32(9), resp.GetTotalSize())

	for _, req := range []*productv1.ListProductsRequest{
		{Filter: `bogus = 1`}, {OrderBy: "product_key"}, {PageToken: "bad"},
	} {
		_, err := e.svc.ListProducts(e.ctx, req)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), req.String())
	}
}

func TestProductServiceCreate(t *testing.T) {
	t.Parallel()
	e := newProductSvcEnv(t)
	e.secrets.EXPECT().Generate().Return("S")
	e.secrets.EXPECT().Seal(gomock.Any(), svcTenant, testProductID, "S").Return(biz.SealedSecret{KeyVersion: 1}, nil)
	e.routes.EXPECT().AllocateKey(gomock.Any(), svcTenant, testProductID).Return("k1", nil)
	e.products.EXPECT().InsertProduct(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, p *biz.Product, _ biz.SealedSecret) (*biz.Product, error) { return p, nil })
	e.init.EXPECT().InitThingModel(gomock.Any(), svcTenant, testProductID, gomock.Any()).Return(nil)
	e.usage.EXPECT().AddProduct(gomock.Any(), svcTenant, gomock.Any(), gomock.Any()).Return(nil)
	got, err := e.svc.CreateProduct(e.ctx, &productv1.CreateProductRequest{Product: &productv1.Product{
		DisplayName: "温控器", NodeType: productv1.NodeType_NODE_TYPE_DIRECT,
		Runtime: &productv1.RuntimeConfig{DebugEnabled: true},
	}})
	require.NoError(t, err)
	assert.Equal(t, "k1", got.GetProductKey())
	assert.True(t, got.GetRuntime().GetDebugEnabled())
	assert.Equal(t, int64(biz.DefaultOfflineDebounce/time.Second), got.GetRuntime().GetOfflineDebounce().GetSeconds(),
		"未提供的配置取默认值")
	assert.Equal(t, productv1.DataFormat_DATA_FORMAT_ALINK_JSON, got.GetDataFormat())

	_, err = e.svc.CreateProduct(e.ctx, &productv1.CreateProductRequest{Product: &productv1.Product{
		DisplayName: "x", NodeType: productv1.NodeType_NODE_TYPE_DIRECT, Category: "categories/zz",
	}})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	_, err = e.svc.CreateProduct(context.Background(), &productv1.CreateProductRequest{})
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
}

func TestProductServiceUpdate(t *testing.T) {
	t.Parallel()
	t.Run("省略掩码只带 runtime 的单个叶子时兄弟字段不变", func(t *testing.T) {
		t.Parallel()
		e := newProductSvcEnv(t)
		cur := e.stored()
		cur.State = biz.ProductDeveloping
		e.expectGet(cur, biz.LockUpdate)
		e.expectUpdate(func(p *biz.Product) {
			want := cur.ProductSettings
			want.Runtime.NumericIDCompat = true
			assert.Equal(t, want, p.ProductSettings)
		})
		got, err := e.svc.UpdateProduct(e.ctx, &productv1.UpdateProductRequest{Product: &productv1.Product{
			Name: ProductName(cur.ID), Etag: `"7"`, Runtime: &productv1.RuntimeConfig{NumericIdCompat: true},
		}})
		require.NoError(t, err)
		assert.Equal(t, `"8"`, got.GetEtag())
	})

	t.Run("掩码 access.dynamic_registration 整体替换", func(t *testing.T) {
		t.Parallel()
		e := newProductSvcEnv(t)
		cur := e.stored()
		cur.State = biz.ProductDeveloping
		e.expectGet(cur, biz.LockUpdate)
		e.expectUpdate(func(p *biz.Product) {
			assert.Equal(t, biz.DynamicRegistration{Enabled: true, Mode: biz.RegistrationPreRegistered},
				p.Access.DynamicRegistration, "未设置的 mode 恢复为预注册")
			assert.Equal(t, cur.Access.TokenTTL, p.Access.TokenTTL)
		})
		_, err := e.svc.UpdateProduct(e.ctx, &productv1.UpdateProductRequest{
			Product: &productv1.Product{
				Name: ProductName(cur.ID), Access: &productv1.AccessConfig{
					DynamicRegistration: &productv1.DynamicRegistration{Enabled: true},
				},
			},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"access.dynamic_registration"}},
		})
		require.NoError(t, err)
	})

	t.Run("已发布产品只带 access 子集且取值不变", func(t *testing.T) {
		t.Parallel()
		e := newProductSvcEnv(t)
		cur := e.stored()
		e.expectGet(cur, biz.LockUpdate)
		got, err := e.svc.UpdateProduct(e.ctx, &productv1.UpdateProductRequest{Product: &productv1.Product{
			Name: ProductName(cur.ID), Access: &productv1.AccessConfig{
				AuthTypes: []productv1.AuthType{productv1.AuthType_AUTH_TYPE_DEVICE_SECRET},
			},
		}})
		require.NoError(t, err, "只比较提供的叶子")
		assert.Equal(t, `"7"`, got.GetEtag(), "无变化时 etag 不变")
	})

	t.Run("已发布产品修改接入配置被拒", func(t *testing.T) {
		t.Parallel()
		e := newProductSvcEnv(t)
		cur := e.stored()
		e.expectGet(cur, biz.LockUpdate)
		_, err := e.svc.UpdateProduct(e.ctx, &productv1.UpdateProductRequest{Product: &productv1.Product{
			Name: ProductName(cur.ID), Access: &productv1.AccessConfig{JitpEnabled: true},
		}})
		require.ErrorIs(t, err, biz.ErrProductPublishedImmutable)
		assert.Equal(t, biz.FieldJITPEnabled, errorx.From(err).Metadata()["field"])
	})

	t.Run("请求错误", func(t *testing.T) {
		t.Parallel()
		e := newProductSvcEnv(t)
		for _, req := range []*productv1.UpdateProductRequest{
			{Product: &productv1.Product{Name: "products/x"}},
			{Product: &productv1.Product{Name: ProductName(testProductID)}, UpdateMask: &fieldmaskpb.FieldMask{
				Paths: []string{"category"},
			}},
			{Product: &productv1.Product{Name: ProductName(testProductID), Etag: "bad", DisplayName: "n"}},
		} {
			_, err := e.svc.UpdateProduct(e.ctx, req)
			assert.Error(t, err)
		}
	})
}

func TestProductServiceLifecycle(t *testing.T) {
	t.Parallel()
	e := newProductSvcEnv(t)
	cur := e.stored()
	cur.State = biz.ProductDeveloping

	// 透传产品须先发布脚本，即使物模型已经发布。
	e.expectGet(cur, biz.LockUpdate)
	_, err := e.svc.PublishProduct(e.ctx, &productv1.PublishProductRequest{Name: ProductName(cur.ID)})
	require.ErrorIs(t, err, biz.ErrProductNotPublishable)
	assert.Equal(t, "script_not_published", errorx.From(err).Metadata()["rule"])
	cur.ScriptVersion = 1
	// 发布与撤销发布
	e.expectGet(cur, biz.LockUpdate)
	e.expectUpdate(func(p *biz.Product) { assert.Equal(t, biz.ProductPublished, p.State) })
	got, err := e.svc.PublishProduct(e.ctx, &productv1.PublishProductRequest{Name: ProductName(cur.ID), Etag: `"7"`})
	require.NoError(t, err)
	assert.Equal(t, productv1.Product_STATE_PUBLISHED, got.GetState())

	published := *cur
	published.State = biz.ProductPublished
	e.expectGet(&published, biz.LockUpdate)
	e.expectUpdate(func(p *biz.Product) { assert.Equal(t, biz.ProductDeveloping, p.State) })
	got, err = e.svc.UnpublishProduct(e.ctx, &productv1.UnpublishProductRequest{Name: ProductName(cur.ID)})
	require.NoError(t, err)
	assert.Equal(t, productv1.Product_STATE_DEVELOPING, got.GetState())

	_, err = e.svc.PublishProduct(e.ctx, &productv1.PublishProductRequest{Name: ProductName(cur.ID), Etag: "x"})
	require.ErrorIs(t, err, biz.ErrConflict)

	// 删除
	e.expectGet(cur, biz.LockNone)
	e.expectGet(cur, biz.LockUpdate)
	deleted := *cur
	deleted.Revision = 8
	e.products.EXPECT().SoftDeleteProduct(gomock.Any(), svcTenant, cur.ID).Return(&deleted, nil)
	e.routes.EXPECT().TombstoneRoute(gomock.Any(), svcTenant, cur.ID).Return(nil)
	e.usage.EXPECT().RemoveProduct(gomock.Any(), svcTenant).Return(nil)
	_, err = e.svc.DeleteProduct(e.ctx, &productv1.DeleteProductRequest{Name: ProductName(cur.ID), Etag: `"7"`})
	require.NoError(t, err)
	_, err = e.svc.DeleteProduct(e.ctx, &productv1.DeleteProductRequest{Name: ProductName(cur.ID), Etag: "x"})
	require.ErrorIs(t, err, biz.ErrConflict)
	_, err = e.svc.DeleteProduct(e.ctx, &productv1.DeleteProductRequest{Name: "bad"})
	require.ErrorIs(t, err, biz.ErrProductNotFound)
}

func TestProductServiceCopyAndSecrets(t *testing.T) {
	t.Parallel()
	e := newProductSvcEnv(t)
	src := e.stored()
	src.ID = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000aa")
	e.secrets.EXPECT().Generate().Return("S")
	e.secrets.EXPECT().Seal(gomock.Any(), svcTenant, testProductID, "S").Return(biz.SealedSecret{KeyVersion: 1}, nil)
	e.expectGet(src, biz.LockShare)
	e.routes.EXPECT().AllocateKey(gomock.Any(), svcTenant, testProductID).Return("k2", nil)
	e.products.EXPECT().InsertProduct(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, p *biz.Product, _ biz.SealedSecret) (*biz.Product, error) { return p, nil })
	e.init.EXPECT().CopyFromProduct(gomock.Any(), svcTenant, src.ID, testProductID).Return(int64(10), nil)
	e.usage.EXPECT().AddProduct(gomock.Any(), svcTenant, gomock.Any(), gomock.Any()).Return(nil)
	got, err := e.svc.CopyProduct(e.ctx, &productv1.CopyProductRequest{Name: ProductName(src.ID), DisplayName: "副本"})
	require.NoError(t, err)
	assert.Equal(t, "副本", got.GetDisplayName())
	assert.Equal(t, productv1.Product_STATE_DEVELOPING, got.GetState())
	_, err = e.svc.CopyProduct(e.ctx, &productv1.CopyProductRequest{Name: "bad", DisplayName: "x"})
	require.ErrorIs(t, err, biz.ErrProductNotFound)

	// 重置与查看密钥：只有专用响应含明文
	p := e.stored()
	e.secrets.EXPECT().Generate().Return("NEWSECRET")
	e.secrets.EXPECT().Seal(gomock.Any(), svcTenant, p.ID, "NEWSECRET").Return(biz.SealedSecret{KeyVersion: 2}, nil)
	e.expectGet(p, biz.LockUpdate)
	e.products.EXPECT().UpdateSecret(gomock.Any(), svcTenant, p.ID, biz.SealedSecret{KeyVersion: 2}).Return(p, nil)
	reset, err := e.svc.ResetProductSecret(e.ctx, &productv1.ResetProductSecretRequest{Name: ProductName(p.ID)})
	require.NoError(t, err)
	assert.Equal(t, "NEWSECRET", reset.GetProductSecret())
	_, err = e.svc.ResetProductSecret(e.ctx, &productv1.ResetProductSecretRequest{Name: ProductName(p.ID), Etag: "x"})
	require.ErrorIs(t, err, biz.ErrConflict)

	e.products.EXPECT().GetSecret(gomock.Any(), svcTenant, p.ID).Return(biz.SealedSecret{KeyVersion: 2}, nil)
	e.secrets.EXPECT().Open(gomock.Any(), svcTenant, p.ID, biz.SealedSecret{KeyVersion: 2}).Return("NEWSECRET", nil)
	reveal, err := e.svc.RevealProductSecret(e.ctx, &productv1.RevealProductSecretRequest{Name: ProductName(p.ID)})
	require.NoError(t, err)
	assert.Equal(t, "NEWSECRET", reveal.GetProductSecret())
	_, err = e.svc.RevealProductSecret(e.ctx, &productv1.RevealProductSecretRequest{Name: "bad"})
	require.ErrorIs(t, err, biz.ErrProductNotFound)
}
