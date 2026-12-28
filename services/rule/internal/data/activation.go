package data

import (
	"context"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
)

// Stage 逐页登记首次缺报检查，重复步骤由租户、发布、绑定、对象及成员段唯一键裁决。
func (s *Store) Stage(ctx context.Context, r catalog.Release, seeds []catalog.Seed) error {
	if len(seeds) > 500 {
		return catalog.ErrBudget
	}
	for _, seed := range seeds {
		if seed.ReleaseID != r.ID {
			return catalog.ErrConflict
		}
	}
	if len(seeds) == 0 {
		return nil
	}
	w := scopeWriter{tx: s.DB.Conn(ctx), tenant: r.TenantID, now: s.now()}
	return w.stage(seeds)
}

// PendingSeeds 只处理已提交且到达切换时间的计划，早于切换的预备记录不会抢跑。
func (s *Store) PendingSeeds(ctx context.Context, tenant string, limit int) ([]catalog.Seed, error) {
	var rows []catalog.Seed
	err := s.InTx(ctx, tenant, func(ctx context.Context) error {
		q := s.DB.Conn(ctx).
			Raw(`SELECT a.id,a.release_id,a.binding_id,a.object_id,a.membership_segment_id AS segment_id,
     a.cancel_wait AS cancel,
   COALESCE(a.activate_at,r.effective_at) AS at FROM rule_stage a JOIN rule_release r
   ON r.tenant_id=a.tenant_id AND r.id=a.release_id
   WHERE a.tenant_id=? AND a.completed_at IS NULL AND r.state='COMMITTED'
    AND COALESCE(a.activate_at,r.effective_at)<=? ORDER BY a.id LIMIT ?`, tenant, s.now(), limit).
			Scan(&rows)
		return db.MapError(q.Error)
	})
	return rows, err
}

// CloseSeed 与创建等待同事务，崩溃后只有已真正接管的登记才会消失。
func (s *Store) CloseSeed(ctx context.Context, tenant string, seed catalog.Seed) (bool, error) {
	now := s.now()
	q := s.DB.Conn(ctx).Exec(`UPDATE rule_stage SET completed_at=?,updated_at=?,updated_by=?
  WHERE tenant_id=? AND id=? AND completed_at IS NULL`, now, now, system, tenant, seed.ID)
	return q.RowsAffected == 1, db.MapError(q.Error)
}

// Activate 只封闭本次受影响的绑定；版本区间、目录代和任务终态在同一事务生效。
func (s *Store) Activate(ctx context.Context, r catalog.Release, related []catalog.Release) error {
	batch := append([]catalog.Release{r}, related...)
	for i := range batch {
		if err := s.activatePart(ctx, batch[i]); err != nil {
			return err
		}
	}
	tx, now := s.DB.Conn(ctx), s.now()
	return changed(tx.Exec(`UPDATE rule_catalog SET generation=?,last_cutover=?,updated_at=?,updated_by=?
    WHERE tenant_id=? AND generation=? AND last_cutover<? AND covered_before<=?`,
		r.Generation, r.EffectiveAt, now, system, r.TenantID, r.Generation-1, r.EffectiveAt, r.EffectiveAt))
}

func (s *Store) activatePart(ctx context.Context, r catalog.Release) error {
	tx := s.DB.Conn(ctx)
	now := s.now()
	for itemIndex := range r.Items {
		item := &r.Items[itemIndex]
		b := item.Binding
		raw, err := encode(item.Bands)
		if err != nil {
			return err
		}
		if err := db.MapError(tx.Exec(`UPDATE rule_release_item SET to_at=?,updated_at=?,updated_by=?
    WHERE tenant_id=? AND binding_id=? AND from_at IS NOT NULL AND to_at IS NULL`,
			r.EffectiveAt, now, system, r.TenantID, b.ID).Error); err != nil {
			return err
		}
		if err := changed(tx.Exec(`UPDATE rule_release_item SET from_at=?,bands=?,updated_at=?,updated_by=?
    WHERE tenant_id=? AND binding_id=? AND release_id=? AND from_at IS NULL`,
			r.EffectiveAt, raw, now, system, r.TenantID, b.ID, r.ID)); err != nil {
			return err
		}
	}
	if err := changed(
		tx.Exec(`UPDATE rule_release SET state='COMMITTED',effective_at=?,generation=?,updated_at=?,updated_by=?
    WHERE tenant_id=? AND id=? AND state='PREPARING'`, r.EffectiveAt, r.Generation, now, system, r.TenantID, r.ID),
	); err != nil {
		return err
	}
	return nil
}

// PublishTerminal 在 LRO 行锁内收束失败或取消的候选，已激活版本不受影响。
func (s *Store) PublishTerminal(ctx context.Context, tx *gorm.DB, t *lro.Task, to lro.State) error {
	if to == lro.StateSucceeded {
		return nil
	}
	state, reason := "FAILED", "RULE_PUBLISH_FAILED"
	if to == lro.StateCanceled {
		state, reason = "CANCELED", "CANCELED"
	}
	now := s.now()
	tenant := t.TenantID.String()
	if _, err := s.Mark(ctx, tenant, true); err != nil {
		return err
	}
	q := tx.Exec(`UPDATE rule_release SET state=?,failure_reason=?,updated_at=?,updated_by=?
   WHERE tenant_id=? AND task_id=? AND state='PREPARING'`, state, reason, now, system, tenant, t.ID)
	if q.Error != nil {
		return db.MapError(q.Error)
	}
	if q.RowsAffected < 1 {
		return catalog.ErrConflict
	}
	return changed(
		tx.Exec(`UPDATE rule_catalog SET generation=generation+1,updated_at=?,updated_by=? WHERE tenant_id=?`,
			now, system, tenant),
	)
}
