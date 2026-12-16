package data

import (
	"context"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// UsageRepo 实现 biz.UsageRepo：租户用量表的原子计数（PG-46，设计第 8.2 节）。首次使用时 INSERT … ON CONFLICT DO NOTHING
// 建行；产品数与字节数各用一条条件 UPDATE，哪一条没有返回行就以哪一项返回 QUOTA_EXCEEDED，并计入
// iot_product_quota_rejections_total{quota}。
type UsageRepo struct {
	d       *Data
	metrics *Metrics
}

var _ biz.UsageRepo = (*UsageRepo)(nil)

// NewUsageRepo 创建租户用量仓储；m 为业务指标（可为 nil）。
func NewUsageRepo(d *Data, m *Metrics) *UsageRepo { return &UsageRepo{d: d, metrics: m} }

// ensure 确保租户的用量行存在。
func (r *UsageRepo) ensure(ctx context.Context, tx *gorm.DB, tenantID uuid.UUID) error {
	now, by := r.d.now(), biz.CreatedBy(ctx)
	err := tx.Exec(`INSERT INTO product_tenant_usage (`+columnList(usageColumns)+`)
VALUES (?, ?, 0, 0, 0, ?, ?, ?, ?) ON CONFLICT (tenant_id) DO NOTHING`,
		r.d.ids.New(), tenantID, now, now, by, by).Error
	return wrap("创建租户用量", err)
}

// AddProduct 实现 biz.UsageRepo。扩展期间旧实例只写 product_count，
// 数量增减与配额条件都以更新前的原列为准，避免叠加旧实例留下的差异。
func (r *UsageRepo) AddProduct(ctx context.Context, tenantID uuid.UUID, tslBytes int64, quota biz.Quota) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	if err := r.ensure(ctx, tx, tenantID); err != nil {
		return err
	}
	var ids []uuid.UUID
	err = tx.Raw(`UPDATE product_tenant_usage
SET product_count = product_count + 1, product_count_v2 = product_count + 1, updated_at = ?, updated_by = ?
WHERE tenant_id = ? AND product_count < ? RETURNING id`,
		r.d.now(), biz.CreatedBy(ctx), tenantID, quota.ProductsPerTenant).Scan(&ids).Error
	if err != nil {
		return wrap("增加租户产品数", err)
	}
	if len(ids) == 0 {
		return r.rejected(biz.QuotaProductsPerTenant)
	}
	return r.addBytes(ctx, tx, tenantID, tslBytes, quota.TSLBytesPerTenant)
}

// addBytes 在不超过 limit 的条件下增加 tsl_bytes，并记录增加后的用量比例。
func (r *UsageRepo) addBytes(ctx context.Context, tx *gorm.DB, tenantID uuid.UUID, delta, limit int64) error {
	var total []int64
	err := tx.Raw(`UPDATE product_tenant_usage
SET tsl_bytes = tsl_bytes + ?, product_count_v2 = product_count, updated_at = ?, updated_by = ?
WHERE tenant_id = ? AND tsl_bytes + ? <= ? RETURNING tsl_bytes`,
		delta, r.d.now(), biz.CreatedBy(ctx), tenantID, delta, limit).Scan(&total).Error
	if err != nil {
		return wrap("增加租户物模型存储用量", err)
	}
	if len(total) == 0 {
		return r.rejected(biz.QuotaTSLBytesPerTenant)
	}
	r.metrics.TenantTSLUsage(float64(total[0]) / float64(limit))
	return nil
}

func (r *UsageRepo) rejected(quota string) error {
	r.metrics.QuotaRejected(quota)
	return biz.QuotaExceeded(quota)
}

// RemoveProduct 实现 biz.UsageRepo。
func (r *UsageRepo) RemoveProduct(ctx context.Context, tenantID uuid.UUID) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	var ids []uuid.UUID
	err = tx.Raw(`UPDATE product_tenant_usage
SET product_count = product_count - 1, product_count_v2 = product_count - 1, updated_at = ?, updated_by = ?
WHERE tenant_id = ? AND product_count > 0 RETURNING id`, r.d.now(), biz.CreatedBy(ctx), tenantID).Scan(&ids).Error
	if err != nil {
		return wrap("减少租户产品数", err)
	}
	if len(ids) == 0 {
		return errorx.Internal(errorx.ReasonInternal, "租户用量缺失或产品数已为 0，与产品表不一致").
			WithMetadata("tenant_id", tenantID.String())
	}
	return nil
}

// AdjustTSLBytes 实现 biz.UsageRepo。
func (r *UsageRepo) AdjustTSLBytes(ctx context.Context, tenantID uuid.UUID, delta, limit int64) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	switch {
	case delta > 0:
		if err := r.ensure(ctx, tx, tenantID); err != nil {
			return err
		}
		return r.addBytes(ctx, tx, tenantID, delta, limit)
	case delta < 0:
		var ids []uuid.UUID
		err = tx.Raw(`UPDATE product_tenant_usage
SET tsl_bytes = tsl_bytes + ?, product_count_v2 = product_count, updated_at = ?, updated_by = ?
WHERE tenant_id = ? AND tsl_bytes + ? >= 0 RETURNING id`, delta, r.d.now(), biz.CreatedBy(ctx), tenantID, delta).
			Scan(&ids).Error
		if err != nil {
			return wrap("减少租户物模型存储用量", err)
		}
		if len(ids) == 0 {
			return errorx.Internal(errorx.ReasonInternal, "租户用量缺失或减少后低于 0，与物模型存储不一致").
				WithMetadata("tenant_id", tenantID.String())
		}
		return nil
	default:
		return nil
	}
}
