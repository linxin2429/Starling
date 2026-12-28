package dispatch

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
)

// Purge 在巡检租户事务中按顺序小批清理。分区仍存在时保留精确定位键；永久故障锁不得靠清理恢复。
func (s *Store) Purge(ctx context.Context, tenant string, before time.Time, limit int) (int, error) {
	if limit < 1 || limit > 500 || before.IsZero() || before.After(s.now().Add(-90*24*time.Hour)) {
		return 0, errorx.InvalidArgument(errorx.ReasonInvalidArgument, "派发清理时间或批量不正确")
	}
	var n int
	err := s.tx(ctx, tenant, func(ctx context.Context) error {
		n = 0
		for _, step := range cleanup(before, s.now()) {
			q := s.db.Conn(ctx).Exec(step.query, tenant, tenant, step.before, limit-n)
			if q.Error != nil {
				return db.MapError(q.Error)
			}
			n += int(q.RowsAffected)
			if n >= limit {
				break
			}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

type cleanupStep struct {
	before time.Time
	query  string
}

func cleanup(before, now time.Time) []cleanupStep {
	release := now.Add(-48 * time.Hour)
	return []cleanupStep{
		{release, `DELETE FROM notify_slot WHERE tenant_id=? AND id IN (
			SELECT id FROM notify_slot WHERE tenant_id=? AND expires_at<? ORDER BY expires_at,id
			LIMIT ? FOR UPDATE SKIP LOCKED)`},
		{release, `DELETE FROM notify_budget WHERE tenant_id=? AND id IN (
			SELECT id FROM notify_budget WHERE tenant_id=? AND window_end<? ORDER BY window_end,id
			LIMIT ? FOR UPDATE SKIP LOCKED)`},
		{before, `DELETE FROM notify_circuit WHERE tenant_id=? AND id IN (
			SELECT id FROM notify_circuit WHERE tenant_id=? AND updated_at<? AND NOT blocked
			ORDER BY updated_at,id LIMIT ? FOR UPDATE SKIP LOCKED)`},
		{before, `DELETE FROM notify_receipt_key WHERE tenant_id=? AND id IN (
			SELECT k.id FROM notify_receipt_key k WHERE k.tenant_id=? AND k.receipt_at<?
			AND NOT EXISTS (SELECT 1 FROM notify_receipt r
				WHERE r.tenant_id=k.tenant_id AND r.id=k.id AND r.created_at=k.receipt_at)
			ORDER BY k.receipt_at,k.id LIMIT ? FOR UPDATE SKIP LOCKED)`},
		{before, `DELETE FROM notify_attempt_key WHERE tenant_id=? AND id IN (
			SELECT k.id FROM notify_attempt_key k WHERE k.tenant_id=? AND k.attempt_at<?
			AND NOT EXISTS (SELECT 1 FROM notify_attempt a
				WHERE a.tenant_id=k.tenant_id AND a.id=k.id AND a.created_at=k.attempt_at)
			AND NOT EXISTS (SELECT 1 FROM notify_receipt_key r
				WHERE r.tenant_id=k.tenant_id AND r.attempt_id=k.id)
			AND NOT EXISTS (SELECT 1 FROM notify_receipt r
				WHERE r.tenant_id=k.tenant_id AND r.source_attempt_id=k.id AND r.created_at>=k.attempt_at)
			AND NOT EXISTS (SELECT 1 FROM notify_attempt q
				WHERE q.tenant_id=k.tenant_id AND q.send_attempt_id=k.id AND q.created_at>=k.attempt_at)
			ORDER BY k.attempt_at,k.id LIMIT ? FOR UPDATE SKIP LOCKED)`},
		{before, `DELETE FROM notify_dispatch_work WHERE tenant_id=? AND id IN (
			SELECT w.id FROM notify_dispatch_work w WHERE w.tenant_id=? AND w.created_at<?
			AND w.state='CLOSED' AND NOT EXISTS (SELECT 1 FROM notify_attempt_key k
				WHERE k.tenant_id=w.tenant_id AND k.dispatch_id=w.dispatch_id)
			ORDER BY w.created_at,w.id LIMIT ? FOR UPDATE SKIP LOCKED)`},
		{before, `DELETE FROM notify_dispatch WHERE tenant_id=? AND id IN (
			SELECT d.id FROM notify_dispatch d WHERE d.tenant_id=? AND d.created_at<?
			AND d.state<>'' AND NOT d.receipt_pending AND NOT d.retryable AND d.body_cipher IS NULL
			AND NOT EXISTS (SELECT 1 FROM notify_dispatch_work w
				WHERE w.tenant_id=d.tenant_id AND w.dispatch_id=d.id)
			AND NOT EXISTS (SELECT 1 FROM notify_target_key k
				WHERE k.tenant_id=d.tenant_id AND k.dispatch_id=d.id)
			ORDER BY d.created_at,d.id LIMIT ? FOR UPDATE SKIP LOCKED)`},
	}
}
