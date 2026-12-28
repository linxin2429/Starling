package sink

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

// 舍弃仍在等待使用的旧代许可，并通知已经开始写出的会话终止，结果保留未决标记。
func interrupt(tx *gorm.DB, a biz.Actor, c biz.Change, now time.Time) error {
	err := tx.Exec(`UPDATE rule_sink_test SET state='FAILED',reason='CREDENTIAL_REVOKED',updated_at=?,updated_by=?
        WHERE tenant_id=? AND target_id=? AND credential_version=? AND state IN ('QUEUED','RUNNING')`,
		now, actor(a), a.Tenant, c.TargetID, c.CredentialVersion).Error
	if err != nil {
		return db.MapError(err)
	}
	return db.MapError(tx.Exec(`UPDATE rule_delivery_attempt a SET revoked_at=?,updated_at=?,updated_by=?
        FROM rule_sink_dispatch f WHERE a.tenant_id=? AND a.target_id=? AND a.tenant_id=f.tenant_id
        AND f.action_id=a.action_id AND a.created_at BETWEEN ? AND ?
        AND (a.credential_version=? OR f.signature_version=?) AND a.finished_at IS NULL`,
		now, now, actor(a), a.Tenant, c.TargetID, now.Add(-biz.LeasePeriod), now,
		c.CredentialVersion, c.CredentialVersion).Error)
}

// CheckLease 在受控长连接的使用期内只读取本次工作是否仍有效，不能借此获取任何凭据。
func (w *Work) CheckLease(ctx context.Context, l biz.Lease) error {
	return w.tx(ctx, l.TenantID, func(_ context.Context, tx *gorm.DB) error {
		var ok bool
		now := w.now()
		query := `SELECT EXISTS(
            SELECT 1 FROM rule_delivery d JOIN rule_delivery_attempt a ON a.id=d.attempt_id
             AND a.tenant_id=d.tenant_id AND a.created_at=d.attempt_at
            JOIN rule_sink_runtime r ON r.tenant_id=d.tenant_id AND r.target_id=d.target_id
            WHERE d.tenant_id=? AND d.group_name=? AND d.id=? AND d.attempt_id=? AND d.lease_generation=?
             AND d.lease_until>? AND d.state IN ('CLAIMED','SENDING')
             AND r.is_enabled AND r.send_epoch=d.send_epoch AND a.revoked_at IS NULL)`
		if l.Purpose == biz.ProbeOnly {
			query = `SELECT EXISTS(SELECT 1 FROM rule_sink_test WHERE tenant_id=? AND group_name=?
                AND id=? AND attempt_id=? AND lease_generation=? AND lease_until>? AND state='RUNNING')`
		}
		err := found(tx.Raw(query, l.TenantID, l.Group, l.WorkID, l.AttemptID, l.Generation, now).Scan(&ok))
		if err != nil {
			return err
		}
		if !ok {
			return biz.ErrDenied
		}
		return nil
	})
}
