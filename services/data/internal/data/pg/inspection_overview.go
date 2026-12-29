package pg

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
)

// Overview 保存一次成功全量扫描的逾期存量。逐租户累加期间不会局部发布。
type Overview struct {
	Hour, Day, AtRisk int64
	Tenants           int64
	CompletedAt       time.Time
}

func (c *Control) inspectionRoute(tx *gorm.DB, tenant uuid.UUID) (route.Storage, error) {
	var r tenantRow
	if err := one(tx.Raw(listRoutes+" WHERE id=? FOR SHARE", tenant).Scan(&r)); err != nil {
		return route.Storage{}, err
	}
	storage, err := r.storage()
	if err != nil {
		return storage, err
	}
	return storage, storage.Validate(c.Catalog)
}

func (c *Control) scanTenant(ctx context.Context, tenant uuid.UUID, now time.Time) (Overview, error) {
	const overdue = `SELECT
 count(*) FILTER(WHERE granularity='hour' AND target_fire_at<?) AS hour,
 count(*) FILTER(WHERE granularity='day' AND target_fire_at<?) AS day
 FROM rollup_window WHERE tenant_id=? AND state IN ('pending','reading','sealed')
 AND (published_fire_at,published_repair_seq) IS DISTINCT FROM (target_fire_at,repair_seq)`
	const risk = `SELECT count(*) FROM status_prefix WHERE tenant_id=? AND cut_at IS NOT NULL AND cut_at<?`
	var result Overview
	err := c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		storage, err := c.inspectionRoute(tx, tenant)
		if err != nil {
			return err
		}
		if err := tx.Raw(overdue, now.Add(-15*time.Minute), now.Add(-time.Hour),
			tenant).Scan(&result).Error; err != nil {
			return err
		}
		limit, _ := storage.Bounds(c.Catalog, now.Add(time.Hour), route.Status)
		return tx.Raw(risk, tenant, limit).Scan(&result.AtRisk).Error
	})
	return result, err
}

// ScanOverview 从平台清单只取租户 ID。任一轮失败时丢弃计数，不能把缺失统计报告为零。
func (c *Control) ScanOverview(ctx context.Context) (Overview, error) {
	now := c.Clock.Now().UTC()
	total, err := c.readOverview(ctx, now)
	total.CompletedAt = c.Clock.Now().UTC()
	if total.CompletedAt.Before(now) {
		err = errors.Join(err, biz.ErrUnavailable)
	}
	err = errors.Join(err, ctx.Err())
	if err := errors.Join(err, c.overviewAudit(ctx, now, total, err)); err != nil {
		return Overview{}, err
	}
	return total, nil
}

func (c *Control) readOverview(ctx context.Context, now time.Time) (Overview, error) {
	var total Overview
	var cursor uuid.UUID
	for {
		ids, err := c.InspectionTenants(ctx, cursor, 100)
		if err != nil {
			return total, err
		}
		for _, id := range ids {
			row, err := c.scanTenant(ctx, id, now)
			if err != nil {
				return total, err
			}
			total.Hour += row.Hour
			total.Day += row.Day
			total.AtRisk += row.AtRisk
			total.Tenants++
			cursor = id
		}
		if len(ids) < 100 {
			break
		}
	}
	return total, nil
}
