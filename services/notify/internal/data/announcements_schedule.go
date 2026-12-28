package data

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

// PendingAnnouncement 仅读取工作固定的仍待生效修订，撤回和重新领取都不会改用其他修订。
func (s *Store) PendingAnnouncement(ctx context.Context, t, revision uuid.UUID) (*biz.Resource, error) {
	return read(ctx, s, t, func(ctx context.Context, tx *gorm.DB) (*biz.Resource, error) {
		var row configRow
		err := one(configQuery(tx, t, biz.Announcement, 0).Select(configFields).
			Joins("JOIN announcement AS m ON m.tenant_id=h.tenant_id AND m.id=h.id AND m.revision_id=v.id").
			Where("v.id=? AND v.state='published' AND m.activated_at IS NULL AND m.withdrawn_at IS NULL",
				revision), &row)
		if err != nil {
			return nil, err
		}
		return s.config(ctx, tx, t, row, false)
	})
}

// SettleAnnouncement 与领取代次的核验、工作完成共用事务。激活仅写投影，不修改已批准的内容。
func (s *Store) SettleAnnouncement(ctx context.Context, t uuid.UUID, r *biz.Resource,
	at time.Time, result biz.Activation,
) error {
	tx, err := s.tx(ctx, t)
	if err != nil {
		return err
	}
	switch result {
	case biz.Activated:
		if err := s.activateAudience(tx, t, r, at); err != nil {
			return err
		}
	case biz.ActivationDenied, biz.ActivationInvalid, biz.ActivationExpired:
		next := *r
		next.State, next.UpdatedAt = biz.Disabled, at
		next.Sequence++
		next.Approval.Targets = nil
		if err := s.Save(ctx, t, r, &next, false); err != nil {
			return err
		}
	default:
		return biz.ErrIntegrity
	}
	who := audit.SystemActor("notify")
	return s.auditor.Record(ctx, tx, audit.Entry{
		TenantID: t.String(), Entity: "announcement", Action: "activate", Actor: &who,
		ResourceType: "notify.iot/Announcement", ResourceName: "announcements/" + r.ID.String(),
		Old: auditState("scheduled"), New: auditState(string(result)),
	})
}

func (s *Store) activateAudience(tx *gorm.DB, t uuid.UUID, r *biz.Resource, at time.Time) error {
	if err := changed(tx.Exec(`UPDATE announcement SET activated_at=?,updated_at=?,updated_by=?
 WHERE tenant_id=? AND id=? AND revision_id=? AND all_users=? AND activated_at IS NULL
 AND withdrawn_at IS NULL AND start_at<=? AND end_at>?`,
		at, at, system, t, r.ID, r.RevisionID, r.Definition.AllUsers, at, at)); err != nil {
		return err
	}
	// 清除旧版预约在审批时提前写入的名单，不能把两次名单合并。
	err := tx.Exec("DELETE FROM announcement_target WHERE tenant_id=? AND announcement_id=?", t, r.ID).Error
	if err != nil {
		return err
	}
	return s.writeAudience(tx, t, r, at, system)
}

// 逐租户恢复旧版本中未生成工作的定时公告。按页提交，保持原有租户策略和新工作的退避时间。
func (s *Store) restoreAnnouncements(ctx context.Context, t uuid.UUID) error {
	const batch = 32
	for {
		n, err := read(ctx, s, t, func(ctx context.Context, tx *gorm.DB) (int, error) {
			var rows []struct {
				ID, RevisionID uuid.UUID
				StartAt        time.Time
			}
			err := tx.Raw(`SELECT m.id,m.revision_id,m.start_at FROM announcement m
 JOIN notify_revision v ON v.tenant_id=m.tenant_id AND v.id=m.revision_id AND v.resource_id=m.id
 WHERE m.tenant_id=? AND m.withdrawn_at IS NULL AND m.activated_at IS NULL
 AND v.state='published' AND m.start_at>v.approved_at
 AND NOT EXISTS (SELECT 1 FROM notify_work w WHERE w.tenant_id=m.tenant_id
 AND w.kind='activate' AND w.object_id=m.revision_id)
 ORDER BY m.start_at,m.id LIMIT ? FOR UPDATE OF m SKIP LOCKED`, t, batch).Scan(&rows).Error
			if err != nil {
				return 0, err
			}
			for _, row := range rows {
				if err := s.schedule(tx, t, "activate", row.RevisionID, row.StartAt); err != nil {
					return 0, err
				}
				who := audit.SystemActor("notify-reconcile")
				if err := s.auditor.Record(ctx, tx, audit.Entry{
					TenantID: t.String(), Entity: "announcement", Action: "schedule_restored", Actor: &who,
					ResourceType: "notify.iot/Announcement", ResourceName: "announcements/" + row.ID.String(),
				}); err != nil {
					return 0, err
				}
			}
			return len(rows), nil
		})
		if err != nil || n < batch {
			return err
		}
	}
}
