package data

import (
	"context"
	"strings"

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

// ensure 确保租户的用量行存在。原计数列取默认值 0，扩展列显式写 0，旧实例插入时仍允许为空。
func (r *UsageRepo) ensure(ctx context.Context, tx *gorm.DB, tenantID uuid.UUID) error {
	now, by := r.d.now(), biz.CreatedBy(ctx)
	err := tx.Exec(`INSERT INTO device_tenant_usage (id, tenant_id, created_at, updated_at, created_by, updated_by,
device_count_v2, group_count_v2, active_task_count_v2, upload_count_v2, export_count_v2)
VALUES (?, ?, ?, ?, ?, ?, 0, 0, 0, 0, 0) ON CONFLICT (tenant_id) DO NOTHING`,
		r.d.ids.New(), tenantID, now, now, by, by).Error
	return wrap("创建租户用量", err)
}

// usageUpdateSQL 在同一条 UPDATE 内从原列计算新值。旧实例可能刚单写过任一计数，因此同时同步其余四列。
// 列名和表达式仅由仓储内部提供，表达式中的占位符要为原列和扩展列各绑定一次。
func usageUpdateSQL(column, expr string) string {
	set := make([]string, 1, 6)
	set[0] = column + " = " + expr
	for _, name := range []string{"device_count", "group_count", "active_task_count", "upload_count", "export_count"} {
		value := name
		if name == column {
			value = expr
		}
		set = append(set, name+"_v2 = "+value)
	}
	return "UPDATE device_tenant_usage SET " + strings.Join(set, ", ")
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
	err = tx.Raw(usageUpdateSQL("device_count", "device_count + ?")+`, updated_at = ?, updated_by = ?
WHERE tenant_id = ? AND device_count + ? <= ? RETURNING id`, n, n, r.d.now(), biz.CreatedBy(ctx), tenantID, n, limit).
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
	err = tx.Raw(usageUpdateSQL("device_count", "device_count - ?")+`, updated_at = ?, updated_by = ?
WHERE tenant_id = ? AND device_count >= ? RETURNING id`, n, n, r.d.now(), biz.CreatedBy(ctx), tenantID, n).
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
