package data

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

func (s *Store) writeAnnouncement(tx *gorm.DB, t uuid.UUID, r *biz.Resource, who string) error {
	now := r.UpdatedAt
	if r.State == biz.Disabled {
		return s.withdrawAnnouncement(tx, t, r, who)
	}
	if r.State != biz.Published {
		return nil
	}
	start, end := r.StartTime(), r.Definition.EndAt
	var active int64
	err := one(tx.Raw(`SELECT count(*) FROM announcement
 WHERE tenant_id=? AND withdrawn_at IS NULL AND end_at>? AND start_at<?`, t, start, end), &active)
	if err != nil {
		return err
	}
	if active >= 100 {
		return biz.ErrRate
	}
	var activated *time.Time
	if !start.After(r.ApprovedAt) {
		activated = &r.ApprovedAt
	}
	err = tx.Exec(`INSERT INTO announcement
 (id,tenant_id,revision_id,all_users,start_at,end_at,activated_at,created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,?,?,?,?,?,?,?)`, r.ID, t, r.RevisionID, r.Definition.AllUsers, start,
		end, activated, r.CreatedAt, now, who, who).Error
	if err != nil {
		return err
	}
	if activated == nil {
		return s.schedule(tx, t, "activate", r.RevisionID, start)
	}
	return s.writeAudience(tx, t, r, r.ApprovedAt, who)
}

func (s *Store) withdrawAnnouncement(tx *gorm.DB, t uuid.UUID, r *biz.Resource, who string) error {
	now := r.UpdatedAt
	err := changed(tx.Exec(`UPDATE announcement SET withdrawn_at=?,updated_at=?,updated_by=?
 WHERE tenant_id=? AND id=? AND revision_id=? AND withdrawn_at IS NULL`, now, now, who, t, r.ID, r.RevisionID))
	if err != nil || !r.StartTime().After(r.ApprovedAt) {
		return err
	}
	// 预约可能在数月以后。立即关闭尚未领取的工作，已领取的工作须按原代次核对撤回状态。
	q := tx.Exec(`UPDATE notify_work SET finished_at=?,updated_at=?,updated_by=?
 WHERE tenant_id=? AND kind='activate' AND object_id=? AND finished_at IS NULL AND lease_until IS NULL`,
		now, now, who, t, r.RevisionID)
	if q.Error != nil || q.RowsAffected == 0 {
		return q.Error
	}
	return s.refresh(tx, t, false)
}

func (s *Store) writeAudience(tx *gorm.DB, t uuid.UUID, r *biz.Resource, at time.Time, who string) error {
	if r.Definition.AllUsers {
		return nil
	}
	users := r.Approval.Targets
	if len(users) == 0 || len(users) > 500 {
		return biz.ErrSelector
	}
	ids := make([]uuid.UUID, len(users))
	for i := range ids {
		ids[i] = s.ids.New()
	}
	return tx.Exec(`INSERT INTO announcement_target
 (id,tenant_id,announcement_id,user_id,created_at,updated_at,created_by,updated_by)
 SELECT u.id,?,?,u.user_id,?,?,?,? FROM unnest(?::uuid[],?::uuid[]) AS u(id,user_id)`,
		t, r.ID, at, at, who, who, db.Array(ids), db.Array(users)).Error
}

// 旧版即时公告已在审批事务冻结名单。旧版预约的名单未经到点强核，不能作为生效依据。
func visibleAnnouncements(tx *gorm.DB, a biz.Actor, now time.Time) *gorm.DB {
	return configQuery(tx, a.TenantID, biz.Announcement, 0).
		Joins("JOIN announcement AS m ON m.tenant_id=h.tenant_id AND m.id=h.id AND m.revision_id=v.id").
		Where("v.state='published' AND m.withdrawn_at IS NULL AND m.start_at<=? AND m.end_at>?", now, now).
		Where("(m.activated_at<=? OR (m.activated_at IS NULL AND m.start_at<=v.approved_at))", now).
		Where(`(m.all_users OR EXISTS(SELECT 1 FROM announcement_target a
 WHERE a.tenant_id=m.tenant_id AND a.announcement_id=m.id AND a.user_id=?))`, a.UserID)
}

// Announcements 按生效记录、冻结受众与时间窗初筛，biz 再交叉核验最新成员。
func (s *Store) Announcements(ctx context.Context, a biz.Actor, now time.Time) ([]*biz.Resource, error) {
	return read(ctx, s, a.TenantID, func(ctx context.Context, tx *gorm.DB) ([]*biz.Resource, error) {
		var rows []configRow
		err := visibleAnnouncements(tx, a, now).Select(configFields).
			Order("h.created_at DESC,h.id DESC").Limit(100).Scan(&rows).Error
		if err != nil {
			return nil, err
		}
		return s.decodeConfigs(ctx, tx, a.TenantID, rows)
	})
}

// ReadAt 只读取本人可见的修订。未读返回零值，未生效、未入选和已撤回均返回未找到。
func (s *Store) ReadAt(ctx context.Context, a biz.Actor, r *biz.Resource) (time.Time, error) {
	return read(ctx, s, a.TenantID, func(_ context.Context, tx *gorm.DB) (time.Time, error) {
		var row struct{ ReadAt time.Time }
		q := visibleAnnouncements(tx, a, s.now()).Select("rr.read_at").
			Joins(`LEFT JOIN announcement_read rr ON rr.tenant_id=m.tenant_id
 AND rr.announcement_id=m.id AND rr.user_id=?`, a.UserID).
			Where("m.id=? AND m.revision_id=? AND m.all_users=?", r.ID, r.RevisionID, r.Definition.AllUsers)
		if r.StartTime().After(r.ApprovedAt) {
			q = q.Where("m.activated_at IS NOT NULL")
		}
		err := one(q, &row)
		return row.ReadAt.UTC(), err
	})
}

// MarkAnnouncement 插入一次阅读标记。重复标读保持首次时刻。
func (s *Store) MarkAnnouncement(ctx context.Context, a biz.Actor, id uuid.UUID, now time.Time) (time.Time, error) {
	tx, err := s.tx(ctx, a.TenantID)
	if err != nil {
		return time.Time{}, err
	}
	who := a.UserID.String()
	err = tx.Exec(`INSERT INTO announcement_read
 (id,tenant_id,announcement_id,user_id,read_at,created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT (tenant_id,announcement_id,user_id) DO NOTHING`,
		s.ids.New(), a.TenantID, id, a.UserID, now, now, now, who, who).Error
	if err != nil {
		return time.Time{}, err
	}
	var row struct{ ReadAt time.Time }
	err = one(tx.Raw("SELECT read_at FROM announcement_read WHERE tenant_id=? AND announcement_id=? AND user_id=?",
		a.TenantID, id, a.UserID), &row)
	return row.ReadAt.UTC(), err
}
