package pg

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/services/data/internal/biz/inspection"
)

// 上一代可能仍在查询中。只使用发布时已冻结的名册大小及路径，不能套用重算中的 expected_rows。
const publicationFields = `SELECT id,tenant_id,product_id,granularity,window_start,
 published_revision AS revision,published_generation_id AS generation_id,
 coalesce(published_roster_size*jsonb_array_length(published_paths),-1)::bigint AS rows
 FROM rollup_window WHERE tenant_id=? AND published_generation_id IS NOT NULL `

func recentPublications(tx *gorm.DB, day time.Time, p *inspection.Page) error {
	const q = publicationFields + `AND compute_time>=? AND compute_time<? AND id>? ORDER BY id LIMIT ?`
	rows := tx.Raw(q, p.Cursor.Tenant, day.Add(-24*time.Hour), day, p.Cursor.After, inspection.HistorySize)
	if err := rows.Scan(&p.Windows).Error; err != nil {
		return err
	}
	if len(p.Windows) < inspection.HistorySize {
		p.Cursor.Table++
		p.Cursor.After = uuid.Nil
	} else {
		p.Cursor.After = p.Windows[len(p.Windows)-1].ID
	}
	return nil
}

func rotatedPublications(tx *gorm.DB, day time.Time, p *inspection.Page) error {
	var row struct{ HistoryAfter uuid.UUID }
	tenant := p.Cursor.Tenant
	const latest = "SELECT history_after FROM data_prefix_checkpoint WHERE tenant_id=?"
	if err := tx.Raw(latest, tenant).Scan(&row).Error; err != nil {
		return err
	}
	const history = publicationFields + `AND compute_time<? AND window_start>=? `
	const forward = history + `AND id>? ORDER BY id LIMIT ?`
	const wrap = history + `AND id<=? ORDER BY id LIMIT ?`
	query := func(q string) error {
		var rows []inspection.Published
		check := tx.Raw(q, tenant, day.Add(-24*time.Hour), day.AddDate(0, 0, -3649), row.HistoryAfter,
			inspection.HistorySize-len(p.Windows))
		if err := check.Scan(&rows).Error; err != nil {
			return err
		}
		p.Windows = append(p.Windows, rows...)
		return nil
	}
	if err := query(forward); err != nil {
		return err
	}
	if row.HistoryAfter != uuid.Nil && len(p.Windows) < inspection.HistorySize {
		if err := query(wrap); err != nil {
			return err
		}
	}
	p.After, p.Cursor = tenant, inspection.Cursor{}
	return nil
}

// PublicationCurrent 在计数后复核同一已发布修订，已被替换的结果不计为异常。
func (c *Control) PublicationCurrent(ctx context.Context, w inspection.Published) (bool, error) {
	const q = `SELECT EXISTS(SELECT 1 FROM rollup_window WHERE tenant_id=? AND id=? AND product_id=?
 AND published_generation_id=? AND published_revision=? AND granularity=? AND window_start=?)`
	var current bool
	err := c.withTenant(ctx, w.TenantID, func(tx *gorm.DB) error {
		res := tx.Raw(q, w.TenantID, w.ID, w.ProductID, w.GenerationID, w.Revision, w.Granularity, w.WindowStart)
		return res.Scan(&current).Error
	})
	return current, err
}
