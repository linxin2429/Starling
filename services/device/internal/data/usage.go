package data

import (
	"context"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// UsageRepo 实现 biz.UsageRepo：租户用量表的原子计数（PG-46，设计第 8.2 节）。首次使用时 INSERT … ON CONFLICT DO NOTHING
// 建行；增加用条件 UPDATE，没有返回行即 QUOTA_EXCEEDED，并计入 iot_device_quota_rejections_total{quota}。分组数、活动任务数
// 与当日签发数的方法由 T4、T5 在本类型上追加。
type UsageRepo struct {
	d       *Data
	metrics *Metrics
}

var _ biz.UsageRepo = (*UsageRepo)(nil)

// NewUsageRepo 创建租户用量仓储；m 为 T1 的共享指标（可为 nil）。
func NewUsageRepo(d *Data, m *Metrics) *UsageRepo { return &UsageRepo{d: d, metrics: m} }

// ensure 确保租户的用量行存在（计数列取表默认值 0）。
func (r *UsageRepo) ensure(ctx context.Context, tx *gorm.DB, tenantID uuid.UUID) error {
	now, by := r.d.now(), biz.CreatedBy(ctx)
	err := tx.Exec(`INSERT INTO device_tenant_usage (id, tenant_id, created_at, updated_at, created_by, updated_by)
VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (tenant_id) DO NOTHING`, r.d.ids.New(), tenantID, now, now, by, by).Error
	return wrap("创建租户用量", err)
}

// AddDevices 实现 biz.UsageRepo。
func (r *UsageRepo) AddDevices(ctx context.Context, tenantID uuid.UUID, n, limit int) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	if err := r.ensure(ctx, tx, tenantID); err != nil {
		return err
	}
	var ids []uuid.UUID
	err = tx.Raw(`UPDATE device_tenant_usage SET device_count = device_count + ?, updated_at = ?, updated_by = ?
WHERE tenant_id = ? AND device_count + ? <= ? RETURNING id`, n, r.d.now(), biz.CreatedBy(ctx), tenantID, n, limit).
		Scan(&ids).Error
	if err != nil {
		return wrap("增加租户设备数", err)
	}
	if len(ids) == 0 {
		r.metrics.QuotaRejected(biz.QuotaDevicesPerTenant)
		return biz.QuotaExceeded(biz.QuotaDevicesPerTenant)
	}
	return nil
}

// RemoveDevices 实现 biz.UsageRepo。
func (r *UsageRepo) RemoveDevices(ctx context.Context, tenantID uuid.UUID, n int) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	var ids []uuid.UUID
	err = tx.Raw(`UPDATE device_tenant_usage SET device_count = device_count - ?, updated_at = ?, updated_by = ?
WHERE tenant_id = ? AND device_count >= ? RETURNING id`, n, r.d.now(), biz.CreatedBy(ctx), tenantID, n).
		Scan(&ids).Error
	if err != nil {
		return wrap("减少租户设备数", err)
	}
	if len(ids) == 0 {
		return errorx.Internal(errorx.ReasonInternal, "租户用量缺失或设备数不足，与设备表不一致").
			WithMetadata("tenant_id", tenantID.String())
	}
	return nil
}
