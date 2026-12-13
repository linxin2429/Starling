package data

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 本文件在 UsageRepo 上追加导入导出任务的用量计数（设计第 8.2 节，PG-46）：活动任务数、当日签发的导入上传地址数与当日创建的
// 导出任务数。增加用条件 UPDATE（没有返回行即 QUOTA_EXCEEDED 并计数），当日计数在跨 UTC 日时重置为 1。

var _ biz.TaskUsageRepo = (*UsageRepo)(nil)

// AddActiveTask 实现 biz.TaskUsageRepo。
func (r *UsageRepo) AddActiveTask(ctx context.Context, tenantID uuid.UUID, limit int) error {
	return r.increase(ctx, tenantID, biz.QuotaActiveTasksPerTenant, `UPDATE device_tenant_usage
SET active_task_count = active_task_count + 1, updated_at = ?, updated_by = ?
WHERE tenant_id = ? AND active_task_count + 1 <= ? RETURNING id`, limit)
}

// AddImportUpload 实现 biz.TaskUsageRepo。
func (r *UsageRepo) AddImportUpload(ctx context.Context, tenantID uuid.UUID, day time.Time, limit int) error {
	return r.increaseDaily(ctx, tenantID, biz.QuotaImportUploadsPerTenantPerDay, "upload", day, limit)
}

// AddExportTask 实现 biz.TaskUsageRepo。
func (r *UsageRepo) AddExportTask(ctx context.Context, tenantID uuid.UUID, day time.Time, limit int) error {
	return r.increaseDaily(ctx, tenantID, biz.QuotaExportTasksPerTenantPerDay, "export", day, limit)
}

// increaseDaily 当日计数 + 1：prefix 为 upload 或 export（列 <prefix>_day / <prefix>_count，只来自本文件的常量）。
func (r *UsageRepo) increaseDaily(ctx context.Context, tenantID uuid.UUID, quota, prefix string, day time.Time,
	limit int,
) error {
	d := day.UTC().Format(time.DateOnly)
	dayCol, countCol := prefix+"_day", prefix+"_count"
	sql := `UPDATE device_tenant_usage SET ` + countCol + ` = CASE WHEN ` + dayCol + ` = ?::date THEN ` + countCol +
		` + 1 ELSE 1 END, ` + dayCol + ` = ?::date, updated_at = ?, updated_by = ?
WHERE tenant_id = ? AND (` + dayCol + ` IS DISTINCT FROM ?::date OR ` + countCol + ` < ?) RETURNING id`
	return r.increaseWith(ctx, tenantID, quota, sql, d, d, r.d.now(), biz.CreatedBy(ctx), tenantID, d, limit)
}

// increase 执行「updated_at, updated_by, tenant_id, limit」顺序参数的条件增加。
func (r *UsageRepo) increase(ctx context.Context, tenantID uuid.UUID, quota, sql string, limit int) error {
	return r.increaseWith(ctx, tenantID, quota, sql, r.d.now(), biz.CreatedBy(ctx), tenantID, limit)
}

// increaseWith 确保用量行存在后执行条件 UPDATE；没有返回行时计数并返回 QUOTA_EXCEEDED（quota）。
func (r *UsageRepo) increaseWith(ctx context.Context, tenantID uuid.UUID, quota, sql string, args ...any) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	if err := r.ensure(ctx, tx, tenantID); err != nil {
		return err
	}
	var ids []uuid.UUID
	if err := tx.Raw(sql, args...).Scan(&ids).Error; err != nil {
		return wrap("增加租户用量 "+quota, err)
	}
	if len(ids) == 0 {
		r.metrics.QuotaRejected(quota)
		return biz.QuotaExceeded(quota)
	}
	return nil
}

// removeActiveTask 在终态事务 tx 内把活动任务数 − 1（终态钩子）；用量行缺失或已为 0 时返回 INTERNAL（与任务表不一致）。
func (r *UsageRepo) removeActiveTask(ctx context.Context, tx *gorm.DB, tenantID uuid.UUID) error {
	var ids []uuid.UUID
	err := tx.WithContext(ctx).Raw(`UPDATE device_tenant_usage SET active_task_count = active_task_count - 1,
updated_at = ?, updated_by = ? WHERE tenant_id = ? AND active_task_count >= 1 RETURNING id`,
		r.d.now(), "system:"+biz.ServiceName, tenantID).Scan(&ids).Error
	if err != nil {
		return wrap("减少租户活动任务数", err)
	}
	if len(ids) == 0 {
		return errorx.Internal(errorx.ReasonInternal, "租户用量缺失或活动任务数为 0，与任务表不一致").
			WithMetadata("tenant_id", tenantID.String())
	}
	return nil
}
