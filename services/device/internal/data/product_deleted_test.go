package data

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

func TestProductDeletedMetrics(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m, err := NewProductDeletedMetrics(reg)
	require.NoError(t, err)
	_, err = NewProductDeletedMetrics(reg)
	require.Error(t, err, "重复注册")
	assert.Equal(t, len(biz.ProductDeletionResults), testutil.CollectAndCount(m.deletions), "预置全部结果")
	assert.Equal(t, 1, testutil.CollectAndCount(m.retained), "无标签计数器启动即输出")

	m.ProductDeletion(biz.ProductDeletionUnverified)
	m.RetainedDevices(0)
	m.RetainedDevices(3)
	assert.InDelta(t, 1, testutil.ToFloat64(m.deletions.WithLabelValues(biz.ProductDeletionUnverified)), 0)
	assert.InDelta(t, 3, testutil.ToFloat64(m.retained), 0)

	mfs, err := reg.Gather()
	require.NoError(t, err)
	names := make([]string, 0, len(mfs))
	for _, mf := range mfs {
		names = append(names, mf.GetName())
	}
	assert.ElementsMatch(t, []string{
		"iot_device_product_deletions_total", "iot_device_product_tombstone_retained_devices_total",
	}, names)

	var none *ProductDeletedMetrics
	none.ProductDeletion(biz.ProductDeletionCleaned) // nil 接收者安全
	none.RetainedDevices(1)
}

// TestProductDeletedReposOutsideTx 校验仓储方法只能在事务内调用。
func TestProductDeletedReposOutsideTx(t *testing.T) {
	t.Parallel()
	d := New(nil, clock.Real(), idgen.V7{})
	ctx, id := context.Background(), idgen.New()
	_, err := NewProductStateRepo(d).Tombstone(ctx, id, id, "a1B2c3D4e5F", time.Now())
	require.ErrorIs(t, err, errNotInTx)
	devices := NewDeviceRepo(d)
	_, err = devices.LockWindowDevices(ctx, id, id, time.Now(), 1)
	require.ErrorIs(t, err, errNotInTx)
	_, err = devices.HasWindowDevices(ctx, id, id, time.Now())
	require.ErrorIs(t, err, errNotInTx)
	_, err = devices.CountRetainedDevices(ctx, id, id, time.Now())
	require.ErrorIs(t, err, errNotInTx)
	require.ErrorIs(t, devices.LockDeviceGroups(ctx, id, []uuid.UUID{id}), errNotInTx)
}

// TestVerifyProductKey 校验按 productKey 的核实绕过缓存，PRODUCT_NOT_FOUND 映射为 biz.ErrProductNotInCatalog。
func TestVerifyProductKey(t *testing.T) {
	t.Parallel()
	productID := idgen.New()
	cfg := &productv1.ProductConfig{
		TenantId: testTenant.String(), ProductId: productID.String(), ProductKey: "a1B2c3D4e5F", Revision: 1,
	}
	cache, client := &fakeProductSource{cfg: cfg}, &fakeProductSource{cfg: cfg}
	got, err := NewProductCatalog(cache, client).VerifyProductKey(context.Background(), "a1B2c3D4e5F")
	require.NoError(t, err)
	assert.Equal(t, productID, got.ID)
	assert.Empty(t, cache.keys, "核实不经缓存")
	assert.Equal(t, []productclient.Key{productclient.ByProductKey("a1B2c3D4e5F")}, client.keys)

	notFound := errorx.NotFound(reasonProductNotFound, "产品不存在")
	_, err = NewProductCatalog(cache, &fakeProductSource{err: notFound}).VerifyProductKey(context.Background(), "x1Y2z3W4v5U")
	require.ErrorIs(t, err, biz.ErrProductNotInCatalog)
	unavailable := errorx.Unavailable(errorx.ReasonUnavailable, "product 不可用")
	_, err = NewProductCatalog(cache, &fakeProductSource{err: unavailable}).VerifyProductKey(context.Background(), "x1Y2z3W4v5U")
	require.ErrorIs(t, err, unavailable)
}
