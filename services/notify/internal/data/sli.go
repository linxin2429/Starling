package data

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

// 封口后成功交给派发账本的外发按真实首发时间另行结算。这里仅处理即时单人站内信、
// 在封口前已失败的外发。结果由调用方在事务提交后计量，重试不会重复累加。
func (s *Store) settleLocal(tx *gorm.DB, t uuid.UUID, v *biz.Target) error {
	v.SLIResult = ""
	due := v.SLIDueAt
	if v.Protocol != biz.Inbox && v.DispatchID == uuid.Nil && v.State == biz.Failed && !v.EligibleAt.IsZero() {
		due = v.EligibleAt.Add(5 * time.Second)
	}
	if due.IsZero() {
		return nil
	}
	result := "bad"
	now := s.now()
	if v.State == biz.Delivered && !now.After(due) {
		result = "good"
	}
	if v.State == biz.Suppressed {
		result = "excluded"
	}
	q := tx.Exec(`UPDATE notification_delivery SET sli_due_at=?,sli_settled_at=?,sli_result=?
 WHERE tenant_id=? AND id=? AND created_at=? AND sli_settled_at IS NULL`, due, now, result, t, v.ID, v.CreatedAt)
	if q.Error != nil {
		return q.Error
	}
	if q.RowsAffected == 1 {
		v.SLIResult = result
	}
	return nil
}

func (s *Store) overdue(ctx context.Context, t uuid.UUID) error {
	for {
		n, err := read(ctx, s, t, func(_ context.Context, tx *gorm.DB) (int64, error) {
			now := s.now()
			q := tx.Exec(`WITH overdue AS (
 SELECT id,created_at FROM notification_delivery WHERE tenant_id=? AND sli_due_at<?
 AND sli_settled_at IS NULL ORDER BY sli_due_at,id LIMIT ? FOR UPDATE SKIP LOCKED)
 UPDATE notification_delivery d SET sli_settled_at=?,sli_result='bad',updated_at=?,updated_by=?
 FROM overdue x WHERE d.tenant_id=? AND d.id=x.id AND d.created_at=x.created_at AND d.sli_settled_at IS NULL`,
				t, now, inspectPage, now, now, system, t)
			return q.RowsAffected, q.Error
		})
		if err != nil {
			return err
		}
		for range n {
			s.metrics.SLI(ctx, "inbox", false)
		}
		if n < inspectPage {
			return nil
		}
	}
}
