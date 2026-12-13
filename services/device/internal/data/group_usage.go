package data

import (
	"context"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 租户用量中的分组数（T4 在 T2 的 UsageRepo 上追加的方法，独立文件以免与其他任务的追加冲突；PG-46，设计第 8.2 节）。

var _ biz.GroupUsageRepo = (*UsageRepo)(nil)

// AddGroups 实现 biz.GroupUsageRepo。
func (r *UsageRepo) AddGroups(ctx context.Context, tenantID uuid.UUID, n, limit int) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	if err := r.ensure(ctx, tx, tenantID); err != nil {
		return err
	}
	var ids []uuid.UUID
	err = tx.Raw(`UPDATE device_tenant_usage SET group_count = group_count + ?, updated_at = ?, updated_by = ?
WHERE tenant_id = ? AND group_count + ? <= ? RETURNING id`, n, r.d.now(), biz.CreatedBy(ctx), tenantID, n, limit).
		Scan(&ids).Error
	if err != nil {
		return wrap("增加租户分组数", err)
	}
	if len(ids) == 0 {
		r.metrics.QuotaRejected(biz.QuotaDeviceGroupsPerTenant)
		return biz.QuotaExceeded(biz.QuotaDeviceGroupsPerTenant)
	}
	return nil
}

// RemoveGroups 实现 biz.GroupUsageRepo。
func (r *UsageRepo) RemoveGroups(ctx context.Context, tenantID uuid.UUID, n int) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	var ids []uuid.UUID
	err = tx.Raw(`UPDATE device_tenant_usage SET group_count = group_count - ?, updated_at = ?, updated_by = ?
WHERE tenant_id = ? AND group_count >= ? RETURNING id`, n, r.d.now(), biz.CreatedBy(ctx), tenantID, n).
		Scan(&ids).Error
	if err != nil {
		return wrap("减少租户分组数", err)
	}
	if len(ids) == 0 {
		return errorx.Internal(errorx.ReasonInternal, "租户用量缺失或分组数不足，与分组表不一致").
			WithMetadata("tenant_id", tenantID.String())
	}
	return nil
}
