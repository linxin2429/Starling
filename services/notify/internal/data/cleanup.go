package data

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
)

type cleanup struct {
	statement string
	before    time.Time
}

func expirations(now time.Time) []cleanup {
	day := now.Add(-24 * time.Hour)
	month := now.Add(-30 * 24 * time.Hour)
	stale := now.Add(-retention)
	return []cleanup{
		{`DELETE FROM notify_request WHERE tenant_id=? AND id IN
 (SELECT id FROM notify_request WHERE tenant_id=? AND expires_at<=? ORDER BY expires_at LIMIT ?)`, now},
		{`DELETE FROM notify_work WHERE tenant_id=? AND id IN
 (SELECT id FROM notify_work WHERE tenant_id=? AND finished_at<? ORDER BY finished_at LIMIT ?)`, day},
		{
			`DELETE FROM notify_inbox_budget WHERE tenant_id=? AND id IN
 (SELECT id FROM notify_inbox_budget WHERE tenant_id=? AND window_start<? ORDER BY window_start LIMIT ?)`,
			now.Add(-48 * time.Hour),
		},
		{`DELETE FROM notify_verification WHERE tenant_id=? AND id IN
 (SELECT id FROM notify_verification WHERE tenant_id=? AND invalidated_at<? ORDER BY invalidated_at LIMIT ?)`, day},
		{`DELETE FROM notify_denial_source WHERE tenant_id=? AND id IN
 (SELECT id FROM notify_denial_source WHERE tenant_id=? AND revoked_at<? ORDER BY revoked_at LIMIT ?)`, stale},
		{`DELETE FROM notify_denial WHERE tenant_id=? AND id IN
 (SELECT id FROM notify_denial WHERE tenant_id=? AND revoked_at<? ORDER BY revoked_at LIMIT ?)`, stale},
		{`DELETE FROM notification_intake WHERE tenant_id=? AND id IN
 (SELECT id FROM notification_intake WHERE tenant_id=? AND state='bound' AND updated_at<?
 ORDER BY updated_at LIMIT ?)`, month},
		{`DELETE FROM channel_test WHERE tenant_id=? AND id IN
 (SELECT id FROM channel_test WHERE tenant_id=? AND created_at<? ORDER BY created_at LIMIT ?)`, month},
		{`DELETE FROM inbox_identity WHERE tenant_id=? AND id IN
 (SELECT k.id FROM inbox_identity k WHERE k.tenant_id=? AND k.inbox_at<? AND NOT EXISTS
 (SELECT 1 FROM inbox_message m WHERE m.tenant_id=k.tenant_id AND m.id=k.inbox_id AND m.created_at=k.inbox_at)
 ORDER BY k.inbox_at LIMIT ?)`, stale},
		{`DELETE FROM notify_target_key WHERE tenant_id=? AND id IN
 (SELECT k.id FROM notify_target_key k WHERE k.tenant_id=? AND k.delivery_at<? AND NOT EXISTS
 (SELECT 1 FROM notification_delivery v WHERE v.tenant_id=k.tenant_id AND v.id=k.delivery_id
 AND v.created_at=k.delivery_at) ORDER BY k.delivery_at LIMIT ?)`, stale},
		{`DELETE FROM notification_identity WHERE tenant_id=? AND id IN
 (SELECT k.id FROM notification_identity k WHERE k.tenant_id=? AND k.notification_at<? AND NOT EXISTS
 (SELECT 1 FROM notification n WHERE n.tenant_id=k.tenant_id AND n.id=k.notification_id
 AND n.created_at=k.notification_at) ORDER BY k.notification_at LIMIT ?)`, stale},
		{`DELETE FROM notify_batch WHERE tenant_id=? AND id IN
 (SELECT b.id FROM notify_batch b WHERE b.tenant_id=? AND b.sealed AND b.updated_at<? AND NOT EXISTS
 (SELECT 1 FROM notify_target_key k WHERE k.tenant_id=b.tenant_id AND k.dispatch_id=b.id)
 ORDER BY b.updated_at LIMIT ?)`, stale},
		{`DELETE FROM channel_secret WHERE tenant_id=? AND id IN
 (SELECT c.id FROM channel_secret c WHERE c.tenant_id=? AND c.retired_at<? AND NOT EXISTS
 (SELECT 1 FROM notify_revision r WHERE r.tenant_id=c.tenant_id AND r.id=c.channel_revision_id
 AND r.state<>'retired') ORDER BY c.retired_at LIMIT ?)`, stale},
	}
}

// 小批量执行清理，仍可查到流水时不得先移除定位键。未核实的隔离项不自动删除。
func (s *Store) purgeExpired(ctx context.Context, t uuid.UUID) error {
	now := s.now()
	for _, entry := range expirations(now) {
		for {
			n, err := read(ctx, s, t, func(_ context.Context, tx *gorm.DB) (int64, error) {
				q := tx.Exec(entry.statement, t, t, entry.before, inspectPage)
				return q.RowsAffected, q.Error
			})
			if err != nil {
				return err
			}
			if n < inspectPage {
				break
			}
		}
	}
	if s.purge == nil {
		return nil
	}
	for {
		n, err := read(ctx, s, t, func(ctx context.Context, _ *gorm.DB) (int, error) {
			return s.purge(ctx, t.String(), now.Add(-retention), inspectPage)
		})
		if err != nil || n < inspectPage {
			return err
		}
	}
}
