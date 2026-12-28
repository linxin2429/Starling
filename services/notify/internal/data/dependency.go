package data

import (
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
)

// 复核已成功时，只唤醒同租户、同依赖、尚未被领取的工作。原期限在加密意图或目标上独立保存。
// 免打扰、合并等待、额度和外部厂商退避都不会写 blocked_by。
func (s *Store) resume(tx *gorm.DB, t uuid.UUID, healthy []string) (bool, error) {
	if len(healthy) == 0 {
		return false, nil
	}
	now := s.now()
	q := tx.Exec(`WITH resumed AS (
 SELECT id FROM notify_work WHERE tenant_id=? AND blocked_by IN ? AND finished_at IS NULL AND lease_until IS NULL
 ORDER BY due_at,id LIMIT 500 FOR UPDATE SKIP LOCKED)
 UPDATE notify_work w SET due_at=least(due_at,?),updated_at=?,blocked_by=NULL,probe_at=NULL
 FROM resumed WHERE w.tenant_id=? AND w.id=resumed.id`, t, healthy, now, now, t)
	return q.RowsAffected > 0, q.Error
}

// 在 notify_due 的租户行锁内为每种依赖选出至多一个短期探测者。没有新请求时仍能检测恢复。
// 探测者仍须核对原意图、租约、权限、收件人和全部本地条件，不授予额外的发送许可。
func (s *Store) ensureProbe(tx *gorm.DB, t uuid.UUID) error {
	now := s.now()
	return tx.Exec(`WITH candidates AS (
 SELECT p.id FROM (VALUES ('IAM'),('ALARM'),('RULE'),('KMS')) AS d(dep)
 CROSS JOIN LATERAL (
  SELECT w.id FROM notify_work w
  WHERE w.tenant_id=? AND w.blocked_by=d.dep AND w.finished_at IS NULL AND w.lease_until IS NULL
  AND NOT EXISTS (SELECT 1 FROM notify_work a WHERE a.tenant_id=w.tenant_id AND a.blocked_by=d.dep
                  AND a.finished_at IS NULL AND a.probe_at IS NOT NULL)
  ORDER BY w.due_at,w.id LIMIT 1 FOR UPDATE SKIP LOCKED
 ) p
)
 UPDATE notify_work w SET probe_at=?,updated_at=? FROM candidates c
 WHERE w.tenant_id=? AND w.id=c.id`, t, now.Add(time.Second), now, t).Error
}
