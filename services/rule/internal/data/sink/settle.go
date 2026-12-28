package sink

import (
	"context"
	"errors"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/inbox"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

func lockRuntime(tx *gorm.DB, tenant, group, target string) (*runtimeRow, error) {
	var rt runtimeRow
	err := found(tx.Raw("SELECT "+runtimeColumns+` FROM rule_sink_runtime r
        WHERE r.tenant_id=? AND r.group_name=? AND r.target_id=? FOR UPDATE`,
		tenant, group, target).Scan(&rt))
	return &rt, err
}

func lockWork(tx *gorm.DB, l biz.Lease, now time.Time) (*deliveryRow, error) {
	var r deliveryRow
	err := found(tx.Raw("SELECT "+deliveryColumns+` FROM rule_delivery d
        WHERE d.tenant_id=? AND d.group_name=? AND d.target_id=? AND d.id=? AND d.lease_generation=?
        AND d.attempt_id=? AND d.attempt_at=? AND d.request_id=? AND d.purpose=? AND d.lease_until>?
        AND d.state IN ('CLAIMED','SENDING') FOR UPDATE`,
		l.TenantID, l.Group, l.TargetID, l.WorkID, l.Generation, l.AttemptID, l.Created,
		l.RequestID, l.Purpose, now).Scan(&r))
	if errors.Is(err, biz.ErrNotFound) {
		return nil, biz.ErrConflict
	}
	if err != nil {
		return nil, err
	}
	if !l.Until.Equal(r.LeaseUntil) || !l.Deadline.Equal(r.WorkDeadline) {
		return nil, biz.ErrConflict
	}
	return &r, nil
}

// Start 必须先消耗本次许可，再向协议层放行业务字节。
func (w *Work) Start(ctx context.Context, l biz.Lease, permit time.Time) error {
	return w.tx(ctx, l.TenantID, func(_ context.Context, tx *gorm.DB) error {
		now := w.now()
		if !biz.Allowed(w.External, l.TenantID, l.Purpose) || w.Registry[l.TenantID].Group != l.Group ||
			!now.Before(permit) || !now.Before(l.Deadline) {
			return biz.ErrDenied
		}
		if l.Purpose == biz.ProbeOnly {
			return startProbe(tx, l, permit, now)
		}
		rt, err := lockRuntime(tx, l.TenantID, l.Group, l.TargetID)
		if err != nil {
			return err
		}
		r, err := lockWork(tx, l, now)
		if err != nil {
			return err
		}
		if !rt.permits(r, l) {
			return biz.ErrDenied
		}
		d := r.domain()
		now = w.now()
		if err := d.Start(l, now, permit); err != nil {
			return err
		}
		err = updated(tx.Exec(`UPDATE rule_delivery_attempt SET started_at=?,updated_at=?,updated_by=?
            WHERE tenant_id=? AND group_name=? AND id=? AND created_at=? AND delivery_id=? AND lease_generation=?
            AND revoked_at IS NULL AND authorized_at IS NOT NULL AND permit_until>=? AND
            started_at IS NULL AND finished_at IS NULL`,
			now, now, owner(l.Group), l.TenantID, l.Group, l.AttemptID, l.Created, l.WorkID, l.Generation, permit))
		if err != nil {
			return err
		}
		return saveDelivery(tx, r, &d, nil)
	})
}

// Settle 成功时先登记独立确认 inbox，再同事务写尝试与投递状态。
// 失租只登记迟到证据，绝不修改当前租约、断路状态或结果。
func (w *Work) Settle(ctx context.Context, l biz.Lease, o biz.Outcome) error {
	if w.Registry[l.TenantID].Group != l.Group {
		return biz.ErrDenied
	}
	var stale bool
	err := w.tx(ctx, l.TenantID, func(ctx context.Context, tx *gorm.DB) error {
		stale = false
		if l.Purpose == biz.ProbeOnly {
			return settleProbe(tx, l, o, w.now())
		}
		rt, err := lockRuntime(tx, l.TenantID, l.Group, l.TargetID)
		if err != nil {
			return err
		}
		now := w.now()
		row, err := lockWork(tx, l, now)
		if errors.Is(err, biz.ErrConflict) {
			stale = true
			return recordLate(tx, l, o, now)
		}
		if err != nil {
			return err
		}
		return settleDelivery(ctx, tx, rt, row, l, o, now)
	})
	if err == nil && stale {
		if w.Metrics != nil {
			w.Metrics.Late(ctx, "delivery", max(0, w.Clock.Since(l.Until)))
		}
		return biz.ErrConflict
	}
	return err
}

func settleDelivery(ctx context.Context, tx *gorm.DB, rt *runtimeRow, row *deliveryRow,
	l biz.Lease, o biz.Outcome, now time.Time,
) error {
	d := row.domain()
	if err := d.Complete(l, o, now); err != nil {
		return err
	}
	if d.State == biz.Succeeded {
		if err := confirm(ctx, tx, d.ActionID); err != nil {
			return err
		}
	}
	if err := finishAttempt(tx, l, o, now); err != nil {
		return err
	}
	if err := saveDelivery(tx, row, &d, nil); err != nil {
		return err
	}
	if rt.SendEpoch != row.SendEpoch || rt.TargetRevision != row.TargetRevision {
		return nil
	}
	health := rt.health()
	health.Record(l.AttemptID, o, now)
	return rt.update(tx, health, now)
}

func confirm(ctx context.Context, tx *gorm.DB, action string) error {
	mid, err := idgen.Parse(action)
	if err != nil {
		return biz.ErrCorrupt
	}
	fresh, err := inbox.MarkTx(ctx, tx, "rule-sink-confirmed", mid)
	if err != nil {
		return db.MapError(err)
	}
	if !fresh {
		return biz.ErrConflict
	}
	return nil
}

func proof(o biz.Outcome) []byte {
	if o.Evidence == [32]byte{} {
		return nil
	}
	return o.Evidence[:]
}

func finishAttempt(tx *gorm.DB, l biz.Lease, o biz.Outcome, now time.Time) error {
	return updated(tx.Exec(`UPDATE rule_delivery_attempt SET finished_at=?,outcome=?,reason=?,evidence_digest=?,
        updated_at=?,updated_by=? WHERE tenant_id=? AND group_name=? AND id=? AND created_at=?
        AND delivery_id=? AND lease_generation=? AND request_id=? AND finished_at IS NULL`,
		now, o.Kind, o.Reason, proof(o), now, owner(l.Group), l.TenantID, l.Group, l.AttemptID, l.Created,
		l.WorkID, l.Generation, l.RequestID))
}

func recordLate(tx *gorm.DB, l biz.Lease, o biz.Outcome, now time.Time) error {
	return db.MapError(tx.Exec(`UPDATE rule_delivery_attempt SET late_at=?,late_outcome=?,late_digest=?,
        updated_at=?,updated_by=? WHERE tenant_id=? AND group_name=? AND id=? AND created_at=?
        AND delivery_id=? AND lease_generation=? AND request_id=? AND late_at IS NULL
        AND started_at IS NOT NULL AND (finished_at IS NULL OR reason='LEASE_LOST')`,
		now, o.Kind, proof(o), now, owner(l.Group), l.TenantID, l.Group, l.AttemptID,
		l.Created, l.WorkID, l.Generation, l.RequestID).Error)
}

func (r *runtimeRow) permits(d *deliveryRow, l biz.Lease) bool {
	return r.IsEnabled && r.TargetRevision == d.TargetRevision && r.SendEpoch == d.SendEpoch &&
		(r.Circuit == biz.Closed || r.Circuit == biz.HalfOpen && r.ProbeID == l.AttemptID)
}
