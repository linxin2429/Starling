package data

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// Stats 使用独立的重建租约读统计，避免终结任务故障同时掩盖积压。
func (r *Repository) Stats(ctx context.Context, now time.Time) (biz.Stats, error) {
	var out biz.Stats
	err := r.platform(ctx, func(_ context.Context, tx *gorm.DB) error {
		err := tx.Raw(`SELECT count(*) FILTER (WHERE state='queued'),count(*) FILTER (WHERE deadline_at<?)
            FROM command WHERE state IN ('created','queued','sent','delivered')`, now.Add(-90*time.Second)).
			Row().Scan(&out.Queued, &out.Overdue)
		if err != nil {
			return err
		}
		if err := intentStats(tx, &out, now); err != nil {
			return err
		}
		query := tx.Raw(`SELECT tenant_id,count(*),min(created_at) FROM command_timer_intent
            WHERE kind='retry' AND quarantined_at IS NULL AND created_at<?
            GROUP BY tenant_id ORDER BY count(*) DESC LIMIT 5`, now.Add(-time.Minute))
		out.Backlog, err = collect(query, func(row scanner, b *biz.Backlog) error {
			return row.Scan(&b.TenantID, &b.Count, &b.Oldest)
		})
		return err
	}, db.ReadOnly())
	return out, err
}

func intentStats(tx *gorm.DB, out *biz.Stats, now time.Time) error {
	var rows []struct {
		Kind                 string
		Pending, Quarantined int64
		Oldest               *time.Time
	}
	err := tx.Raw(`SELECT kind,count(*) FILTER (WHERE quarantined_at IS NULL) AS pending,
        count(*) FILTER (WHERE quarantined_at IS NOT NULL) AS quarantined,
        min(created_at) FILTER (WHERE quarantined_at IS NULL) AS oldest
        FROM command_timer_intent GROUP BY kind LIMIT 4`).Scan(&rows).Error
	if err != nil {
		return err
	}
	out.Lag = make(map[string]time.Duration, 4)
	for _, row := range rows {
		out.Pending += row.Pending
		out.Quarantined += row.Quarantined
		if row.Oldest != nil {
			out.Lag[row.Kind] = max(0, now.Sub(*row.Oldest))
		}
	}
	return nil
}
