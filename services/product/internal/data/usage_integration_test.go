//go:build integration

package data_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// usageOf 返回租户的产品数与物模型存储字节（没有用量行时为 -1, -1）。
func usageOf(t *testing.T, e *repoEnv, tenant uuid.UUID) (count, bytes int64) {
	t.Helper()
	err := e.adminRow(t, "SELECT product_count, tsl_bytes FROM product_tenant_usage WHERE tenant_id = $1", tenant).
		Scan(&count, &bytes)
	if errors.Is(err, pgx.ErrNoRows) {
		return -1, -1
	}
	require.NoError(t, err)
	return count, bytes
}

func TestUsageQuota(t *testing.T) {
	e := newRepoEnv(t)
	ctx := t.Context()
	tenant := idgen.New()
	quota := biz.Quota{ProductsPerTenant: 2, TSLBytesPerTenant: 10000}
	add := func(bytes int64) error {
		return e.tx.InTx(ctx, tenant, func(ctx context.Context) error {
			return e.usage.AddProduct(ctx, tenant, bytes, quota)
		})
	}
	require.NoError(t, add(4096))
	require.NoError(t, add(4096))
	err := add(1)
	require.ErrorIs(t, err, biz.ErrQuotaExceeded)
	assert.Equal(t, biz.QuotaProductsPerTenant, errorx.From(err).Metadata()["quota"])
	count, bytes := usageOf(t, e, tenant)
	assert.Equal(t, int64(2), count)
	assert.Equal(t, int64(8192), bytes)

	// 物模型存储超额：两条条件更新中第二条没有返回行，整个事务回滚（产品数不增加）
	quota.ProductsPerTenant = 10
	err = add(1809)
	require.ErrorIs(t, err, biz.ErrQuotaExceeded)
	assert.Equal(t, biz.QuotaTSLBytesPerTenant, errorx.From(err).Metadata()["quota"])
	count, bytes = usageOf(t, e, tenant)
	assert.Equal(t, int64(2), count, "事务回滚")
	assert.Equal(t, int64(8192), bytes)
	require.NoError(t, add(1808), "恰好等于上限")
	assert.InDelta(t, 1, e.metricValue(t, "iot_product_quota_rejections_total", "quota", "products_per_tenant"), 0)
	assert.InDelta(t, 1, e.metricValue(t, "iot_product_quota_rejections_total", "quota", "tsl_bytes_per_tenant"), 0)
	assert.InDelta(t, 3, e.metricValue(t, "iot_product_tenant_tsl_usage_ratio"), 0, "每次增加后记录用量比例")

	// 调整字节数：增加受上限约束；减少到低于 0 说明计费口径不一致，返回 INTERNAL 且不修改
	adjust := func(delta, limit int64) error {
		return e.tx.InTx(ctx, tenant, func(ctx context.Context) error {
			return e.usage.AdjustTSLBytes(ctx, tenant, delta, limit)
		})
	}
	require.ErrorIs(t, adjust(1, 10000), biz.ErrQuotaExceeded)
	require.NoError(t, adjust(-5000, 10000))
	require.NoError(t, adjust(0, 10000))
	require.NoError(t, adjust(100, 10000))
	_, bytes = usageOf(t, e, tenant)
	assert.Equal(t, int64(5100), bytes)
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(adjust(-5101, 10000)))
	_, bytes = usageOf(t, e, tenant)
	assert.Equal(t, int64(5100), bytes, "减少后低于 0 时不修改")
	require.NoError(t, adjust(-5100, 10000), "恰好减到 0")
	_, bytes = usageOf(t, e, tenant)
	assert.Zero(t, bytes)

	// 产品数 − 1；为 0 时说明用量与产品表不一致
	remove := func(tenant uuid.UUID) error {
		return e.tx.InTx(ctx, tenant, func(ctx context.Context) error { return e.usage.RemoveProduct(ctx, tenant) })
	}
	for range 3 {
		require.NoError(t, remove(tenant))
	}
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(remove(tenant)))

	// 没有用量行的租户
	fresh := idgen.New()
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(remove(fresh)))
	err = e.tx.InTx(ctx, fresh, func(ctx context.Context) error { return e.usage.AdjustTSLBytes(ctx, fresh, -1, 10) })
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
	require.NoError(t, e.tx.InTx(ctx, fresh, func(ctx context.Context) error {
		return e.usage.AdjustTSLBytes(ctx, fresh, 10, 10)
	}), "增加时自动建行")
	count, bytes = usageOf(t, e, fresh)
	assert.Equal(t, [2]int64{0, 10}, [2]int64{count, bytes})
}

// TestUsageQuotaConcurrent 覆盖产品数与物模型存储配额边界的并发写入不超额。
func TestUsageQuotaConcurrent(t *testing.T) {
	e := newRepoEnv(t)
	tenant := idgen.New()
	tests := []struct {
		name  string
		quota biz.Quota
		bytes int64
	}{
		{"产品数", biz.Quota{ProductsPerTenant: 5, TSLBytesPerTenant: 1 << 30}, 4096},
		{"物模型存储", biz.Quota{ProductsPerTenant: 1000, TSLBytesPerTenant: 9*4096 + 4095}, 4096},
	}
	var total int64
	for _, tt := range tests {
		var ok atomic.Int64
		var g errgroup.Group
		for range 20 {
			g.Go(func() error {
				err := e.tx.InTx(context.Background(), tenant, func(ctx context.Context) error {
					return e.usage.AddProduct(ctx, tenant, tt.bytes, tt.quota)
				})
				if err == nil {
					ok.Add(1)
					return nil
				}
				if errorx.IsReason(err, errorx.ReasonQuotaExceeded) {
					return nil
				}
				return err
			})
		}
		require.NoError(t, g.Wait(), tt.name)
		total += ok.Load()
		count, bytes := usageOf(t, e, tenant)
		assert.Equal(t, total, count, tt.name)
		assert.Equal(t, total*tt.bytes, bytes, tt.name)
		assert.LessOrEqual(t, bytes, tt.quota.TSLBytesPerTenant, tt.name)
	}
	assert.Equal(t, int64(5+4), total, "20 个并发请求中产品数配额只放行 5 个；存储配额再放行 4 个")
}
