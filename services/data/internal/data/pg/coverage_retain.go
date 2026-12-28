package pg

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
)

// RepairTenants 按固定主键遍历路由，避免一次为全部租户开事务。租约到期后从首批重新核对。
func (j *Journal) RepairTenants(ctx context.Context, lease int64, after uuid.UUID) ([]uuid.UUID, error) {
	var tenants []uuid.UUID
	err := j.leased(ctx, lease, func(tx *gorm.DB) error {
		return tx.Raw("SELECT id FROM tenant_storage WHERE id>? ORDER BY id LIMIT 64", after).Scan(&tenants).Error
	})
	return tenants, err
}

func (e Evidence) refreshBounds(tx *gorm.DB, tenant uuid.UUID, h *health) error {
	now := e.Clock.Now().UTC().Truncate(time.Millisecond)
	var row tenantRow
	if err := one(tx.Raw(listRoutes+" WHERE id=? FOR SHARE", tenant).Scan(&row)); err != nil {
		return err
	}
	storage, err := row.storage()
	if err != nil {
		return err
	}
	if err := storage.Validate(e.Catalog); err != nil {
		return err
	}
	var last time.Time
	const query = `SELECT checked_at FROM data_coverage WHERE tenant_id=? AND source_epoch=? AND product_id IS NULL
        AND property_path IS NULL AND checked_at IS NOT NULL ORDER BY checked_at DESC NULLS LAST LIMIT 1`
	if err := tx.Raw(query, tenant, h.SourceEpoch).Scan(&last).Error; err != nil {
		return err
	}
	if last.After(now.Add(2 * time.Second)) {
		return biz.ErrCoverageIncomplete
	}
	if now.Sub(last) < time.Minute {
		return nil
	}
	if err := lockSources(tx, tenant, 7, h); err != nil {
		return err
	}
	return retainBounds(tx, &storage, e.Catalog, now)
}

// 滚动下界不改变语义版本。涉及档位、语义、事故的改变各自推进其版本，读取时还须重算实时下界。
func retainBounds(tx *gorm.DB, storage *route.Storage, catalog route.Catalog, now time.Time) error {
	raw, _ := storage.Bounds(catalog, now, false)
	mirror, _ := storage.Bounds(catalog, now, true)
	const update = `UPDATE data_coverage SET complete_from=GREATEST(complete_from,source_from,model_from,
        loss_through,CASE source WHEN 'mirror' THEN ?::timestamptz ELSE ?::timestamptz END),
        checked_at=GREATEST(checked_at,?),updated_at=now()
        WHERE tenant_id=? AND product_id IS NULL AND property_path IS NULL`
	return tx.Exec(update, mirror, raw, now.UTC().Truncate(time.Millisecond), storage.TenantID).Error
}
