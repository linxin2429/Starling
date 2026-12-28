package pg

import (
	"context"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

// CheckAggregate 仅以冻结记录和历史切点防止交互聚合混算。
// 普通路径首次登记、兼容扩列及来源换代不构成单位切换，不把 P2 查询升级为严格覆盖查询。
func (e Evidence) CheckAggregate(ctx context.Context, tenant, product uuid.UUID, paths []string,
	window query.Range,
) error {
	if product == uuid.Nil || len(paths) == 0 || !window.Start.Before(window.End) {
		return biz.ErrCoverageIncomplete
	}
	return e.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		const stmt = `SELECT EXISTS(SELECT 1 FROM data_model_boundary WHERE tenant_id=? AND product_id=?
 AND property_path IN ? AND effective_at>? AND effective_at<?)
 OR EXISTS(SELECT 1 FROM data_coverage WHERE tenant_id=? AND product_id=?
 AND source='raw' AND property_path IN ? AND frozen)`
		var blocked bool
		result := tx.Raw(stmt, tenant, product, paths, window.Start, window.End, tenant, product, paths)
		if err := result.Scan(&blocked).Error; err != nil {
			return err
		}
		if blocked {
			return biz.ErrCoverageIncomplete
		}
		return nil
	})
}
