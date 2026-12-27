package data

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// fakeProductSource 按键返回固定结果，同时充当缓存与回源客户端，并记录调用。
type fakeProductSource struct {
	cfg  *productv1.ProductConfig
	err  error
	keys []productclient.Key
}

func (f *fakeProductSource) Config(_ context.Context, key productclient.Key) (*productv1.ProductConfig, error) {
	f.keys = append(f.keys, key)
	return f.cfg, f.err
}

func (f *fakeProductSource) Recheck(ctx context.Context, key productclient.Key) (*productv1.ProductConfig, bool, error) {
	cfg, err := f.Config(ctx, key)
	return cfg, cfg != nil && err == nil, err
}

func (f *fakeProductSource) ResolveProductConfig(_ context.Context, key productclient.Key,
) (*productv1.ProductConfig, error) {
	f.keys = append(f.keys, key)
	return f.cfg, f.err
}

func TestProductCatalog(t *testing.T) {
	t.Parallel()
	productID := uuid.Must(uuid.NewV7())
	cfg := &productv1.ProductConfig{
		TenantId: testTenant.String(), ProductId: productID.String(), ProductKey: "a1B2c3D4e5F",
		NodeType: productv1.NodeType_NODE_TYPE_GATEWAY, Revision: 7,
	}
	want := biz.Product{
		TenantID: testTenant, ID: productID, ProductKey: "a1B2c3D4e5F", NodeType: biz.NodeTypeGateway, Revision: 7,
	}
	cache, client := &fakeProductSource{cfg: cfg}, &fakeProductSource{cfg: cfg}
	c := NewProductCatalog(cache, client)
	ctx := context.Background()

	got, err := c.Product(ctx, testTenant, productID)
	require.NoError(t, err)
	assert.Equal(t, want, got)
	got, err = c.ProductByKey(ctx, "a1B2c3D4e5F")
	require.NoError(t, err)
	assert.Equal(t, want, got)
	assert.Equal(t, []productclient.Key{
		productclient.ByID(testTenant, productID), productclient.ByProductKey("a1B2c3D4e5F"),
	}, cache.keys, "读取经缓存")
	got, err = c.VerifyProduct(ctx, testTenant, productID)
	require.NoError(t, err)
	assert.Equal(t, want, got)
	assert.Equal(t, []productclient.Key{productclient.ByID(testTenant, productID)}, client.keys, "核实绕过缓存")
}

func TestProductCatalogErrors(t *testing.T) {
	t.Parallel()
	productID := uuid.Must(uuid.NewV7())
	notFound := errorx.NotFound(productv1.ProductErrorReason_PRODUCT_ERROR_REASON_PRODUCT_NOT_FOUND.Reason(), "产品不存在")
	unavailable := errorx.Unavailable(errorx.ReasonUnavailable, "product 不可用")
	otherTenant := &productv1.ProductConfig{
		TenantId: uuid.Must(uuid.NewV7()).String(), ProductId: productID.String(), ProductKey: "a1B2c3D4e5F",
	}
	tests := []struct {
		name     string
		cfg      *productv1.ProductConfig
		err      error
		wantIs   error
		wantCode errorx.Code
	}{
		{name: "not_found", err: notFound, wantIs: biz.ErrProductNotInCatalog},
		{name: "unavailable", err: unavailable, wantIs: unavailable, wantCode: errorx.CodeUnavailable},
		{name: "invalid_tenant", cfg: &productv1.ProductConfig{
			TenantId: "x", ProductId: productID.String(),
			ProductKey: "k",
		}, wantCode: errorx.CodeInternal},
		{name: "missing_product_key", cfg: &productv1.ProductConfig{
			TenantId:  testTenant.String(),
			ProductId: productID.String(),
		}, wantCode: errorx.CodeInternal},
		{name: "tenant_mismatch", cfg: otherTenant, wantCode: errorx.CodeInternal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			src := &fakeProductSource{cfg: tt.cfg, err: tt.err}
			c := NewProductCatalog(src, src)
			for _, call := range []func() error{
				func() error { _, err := c.Product(context.Background(), testTenant, productID); return err },
				func() error { _, err := c.VerifyProduct(context.Background(), testTenant, productID); return err },
			} {
				err := call()
				require.Error(t, err)
				if tt.wantIs != nil {
					require.ErrorIs(t, err, tt.wantIs)
				}
				if tt.wantCode != errorx.CodeOK {
					assert.Equal(t, tt.wantCode, errorx.CodeOf(err))
				}
			}
		})
	}
	// 按 productKey 读取时租户未知，不比较租户
	src := &fakeProductSource{cfg: otherTenant}
	got, err := NewProductCatalog(src, src).ProductByKey(context.Background(), "a1B2c3D4e5F")
	require.NoError(t, err)
	assert.Equal(t, uuid.MustParse(otherTenant.GetTenantId()), got.TenantID)
}

func TestTopicClasses(t *testing.T) {
	d := &biz.Device{TenantID: testTenant, ProductID: uuid.Must(uuid.NewV7()), ProductKey: "a1B2c3D4e5F"}
	cfg := &productv1.ProductConfig{
		TenantId: testTenant.String(), ProductId: d.ProductID.String(), ProductKey: d.ProductKey,
		TopicClasses: []*productv1.TopicClass{
			{Path: "data/real", Access: productv1.TopicClass_ACCESS_PUB},
			{Path: "config/#", Access: productv1.TopicClass_ACCESS_SUB},
			{Path: "message", Access: productv1.TopicClass_ACCESS_ALL},
		},
	}
	want := []topic.Class{
		{Path: "data/real", Access: topic.AccessPub},
		{Path: "config/#", Access: topic.AccessSub},
		{Path: "message", Access: topic.AccessAll},
	}
	source := &fakeProductSource{cfg: cfg}
	c := NewProductCatalog(source, source)
	got, err := c.Classes(t.Context(), d)
	require.NoError(t, err)
	assert.Equal(t, want, got)
	got, changed, err := c.RecheckClasses(t.Context(), d)
	require.NoError(t, err)
	assert.True(t, changed)
	assert.Equal(t, want, got)
	key := productclient.ByID(testTenant, d.ProductID)
	assert.Equal(t, []productclient.Key{key, key}, source.keys)

	cfg.ProductKey = "anotherKey"
	_, err = c.Classes(t.Context(), d)
	require.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
	source.cfg = nil
	_, changed, err = c.RecheckClasses(t.Context(), d)
	require.NoError(t, err)
	assert.False(t, changed, "限速且缓存失效时不产生新判定")
	source.err = errorx.NotFound(reasonProductNotFound, "产品不存在")
	_, changed, err = c.RecheckClasses(t.Context(), d)
	require.ErrorIs(t, err, biz.ErrProductNotInCatalog)
	assert.False(t, changed)
}
