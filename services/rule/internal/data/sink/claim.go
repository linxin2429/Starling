package sink

import (
	"context"
	"errors"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

var _ biz.WorkStore = (*Work)(nil)

type runtimeRow struct {
	TargetID, GroupName, TenantID, Circuit, ProbeID string
	TargetRevision, SendEpoch                       int64
	IsEnabled, IsSerial                             bool
	MaxInflight, RateLimit                          int
	Failures, Trips                                 int32
	ProbeAt, ProbeUntil, RecoveredAt                time.Time
}

const runtimeColumns = `r.target_id,r.tenant_id,r.group_name,r.circuit,r.probe_id,r.target_revision,r.send_epoch,
    r.is_enabled,r.is_serial,r.max_inflight,r.rate_limit,r.failures,r.trips,r.probe_at,r.probe_until,r.recovered_at`

func (r *runtimeRow) health() biz.Circuit {
	return biz.Circuit{
		State: r.Circuit, ProbeID: r.ProbeID, ProbeAt: r.ProbeAt, LeaseUntil: r.ProbeUntil,
		RecoveredAt: r.RecoveredAt, Failures: r.Failures, Trips: r.Trips,
	}
}

func (r *runtimeRow) update(tx *gorm.DB, c biz.Circuit, now time.Time) error {
	return updated(tx.Exec(`UPDATE rule_sink_runtime SET circuit=?,probe_id=?,probe_at=?,probe_until=?,
        recovered_at=?,failures=?,trips=?,updated_at=?,updated_by=? WHERE tenant_id=? AND group_name=? AND target_id=?`,
		c.State, optional(c.ProbeID), optional(c.ProbeAt), optional(c.LeaseUntil),
		optional(c.RecoveredAt), c.Failures, c.Trips,
		now, owner(r.GroupName), r.TenantID, r.GroupName, r.TargetID))
}

func owner(group string) string { return "rule-sink-" + group }

// Claim 在事务内先锁租户限速行，再按目标轮转。过期尝试先回收，不把失租当作未发送。
func (w *Work) Claim(ctx context.Context, tenant string, probe bool) (biz.Lease, bool, error) {
	r := w.Registry[tenant]
	if r.Group == "" {
		return biz.Lease{}, false, biz.ErrDenied
	}
	if probe && !biz.Allowed(w.External, tenant, biz.ProbeOnly) {
		return biz.Lease{}, false, nil
	}
	var l biz.Lease
	err := w.tx(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		now := w.now()
		l = biz.Lease{}
		if !probe {
			recovered, err := recoverOne(tx, tenant, r.Group, now)
			if err != nil || recovered {
				return err
			}
		}
		if ok, err := available(tx, tenant, r.Group, now); err != nil || !ok {
			return err
		}
		var err error
		if probe {
			l, err = w.probe(tx, tenant, r, now)
		} else {
			l, err = w.delivery(tx, tenant, r, now)
		}
		return err
	})
	if err != nil {
		return biz.Lease{}, false, err
	}
	return l, l.WorkID != "", nil
}

func available(tx *gorm.DB, tenant, group string, now time.Time) (bool, error) {
	var id string
	res := tx.Raw(`SELECT id FROM rule_sink_budget WHERE tenant_id=? AND group_name=?
        AND scope_kind='TENANT' AND scope_id=? FOR UPDATE SKIP LOCKED`, tenant, group, tenant).Scan(&id)
	if res.Error != nil || res.RowsAffected == 0 {
		return false, db.MapError(res.Error)
	}
	var n int
	err := found(tx.Raw(`SELECT
        (SELECT count(*) FROM rule_delivery WHERE tenant_id=? AND group_name=? AND state IN ('CLAIMED','SENDING')
         AND lease_until>?)+(SELECT count(*) FROM rule_sink_test WHERE tenant_id=? AND group_name=?
         AND state='RUNNING' AND lease_until>?)`, tenant, group, now, tenant, group, now).Scan(&n))
	return n < 16, err
}

func consume(tx *gorm.DB, r *runtimeRow, rate int, now time.Time) (bool, error) {
	rows, err := lockBudgets(tx, r.TenantID, r.GroupName, r.TargetID)
	if err != nil {
		return false, err
	}
	rates := [2]int{100, max(1, rate)}
	for i := range rows {
		at := rows[i].AvailableAt
		if at.Before(now.Add(-time.Second)) {
			at = now.Add(-time.Second)
		}
		rows[i].AvailableAt = at.Add(time.Second / time.Duration(rates[i]))
		if rows[i].AvailableAt.After(now) {
			return false, nil
		}
	}
	for i := range rows {
		b := &rows[i]
		if err := updated(tx.Exec(`UPDATE rule_sink_budget SET available_at=?,updated_at=?,updated_by=?
            WHERE tenant_id=? AND id=?`, b.AvailableAt, now, owner(r.GroupName), r.TenantID, b.ID)); err != nil {
			return false, err
		}
	}
	return true, nil
}

func chooseRuntime(tx *gorm.DB, tenant, group string, now time.Time, allowed bool) (*runtimeRow, error) {
	var r runtimeRow
	err := found(tx.Raw("SELECT "+runtimeColumns+` FROM rule_sink_runtime r
        WHERE r.tenant_id=? AND r.group_name=? AND EXISTS(
        SELECT 1 FROM rule_delivery d JOIN rule_sink_dispatch f ON f.tenant_id=d.tenant_id AND f.action_id=d.action_id
        WHERE d.tenant_id=r.tenant_id AND d.group_name=r.group_name AND d.target_id=r.target_id
        AND d.state IN ('READY','RETRY_WAIT','VERIFYING') AND d.next_attempt_at<=?
        AND f.handoff_at IS NOT NULL AND f.publish_seq>0 AND f.state='ACCEPTED' AND f.released_at IS NULL
        AND (? OR d.state='VERIFYING' OR d.deadline<=? OR NOT r.is_enabled OR r.send_epoch<>d.send_epoch)
        AND (r.circuit='CLOSED' OR (r.circuit='OPEN' AND r.probe_at<=?)
          OR (r.circuit='HALF_OPEN' AND r.probe_until<=?) OR NOT r.is_enabled OR r.send_epoch<>d.send_epoch
          OR (d.state<>'VERIFYING' AND d.deadline<=?) OR (d.state='VERIFYING' AND d.next_attempt_at<=?)))
        ORDER BY r.polled_at,r.target_id LIMIT 1 FOR UPDATE OF r SKIP LOCKED`,
		tenant, group, now, allowed, now, now, now, now, now.Add(-30*time.Second)).Scan(&r))
	if err != nil {
		return nil, err
	}
	err = updated(tx.Exec(`UPDATE rule_sink_runtime SET polled_at=?,updated_at=?,updated_by=?
        WHERE tenant_id=? AND target_id=?`, now, now, owner(group), tenant, r.TargetID))
	return &r, err
}

func ready(tx *gorm.DB, r *runtimeRow, now time.Time, allowed bool) (*deliveryRow, error) {
	var row deliveryRow
	err := found(tx.Raw("SELECT "+deliveryColumns+` FROM rule_delivery d
        JOIN rule_sink_dispatch f ON f.tenant_id=d.tenant_id AND f.action_id=d.action_id
        WHERE d.tenant_id=? AND d.group_name=? AND d.target_id=? AND d.state IN ('READY','RETRY_WAIT','VERIFYING')
        AND d.next_attempt_at<=? AND f.handoff_at IS NOT NULL AND f.publish_seq>0 AND f.state='ACCEPTED'
        AND (? OR d.state='VERIFYING' OR d.deadline<=? OR NOT ? OR d.send_epoch<>?)
        AND f.released_at IS NULL AND (NOT ? OR NOT ? OR d.send_epoch<>?
            OR (d.state<>'VERIFYING' AND d.deadline<=?) OR NOT EXISTS(
            SELECT 1 FROM rule_sink_dispatch prev WHERE prev.tenant_id=d.tenant_id AND prev.target_id=d.target_id
            AND prev.sequence_no<d.sequence_no AND prev.released_at IS NULL))
        ORDER BY d.next_attempt_at,d.sequence_no LIMIT 1 FOR UPDATE OF d SKIP LOCKED`,
		r.TenantID, r.GroupName, r.TargetID, now, allowed, now, r.IsEnabled, r.SendEpoch,
		r.IsSerial, r.IsEnabled, r.SendEpoch, now).Scan(&row))
	return &row, err
}

func (w *Work) delivery(tx *gorm.DB, tenant string, route biz.Route, now time.Time) (biz.Lease, error) {
	var zero biz.Lease
	allowed := biz.Allowed(w.External, tenant, biz.Send)
	r, err := chooseRuntime(tx, tenant, route.Group, now, allowed)
	if errors.Is(err, biz.ErrNotFound) {
		return zero, nil
	}
	if err != nil {
		return zero, err
	}
	row, err := ready(tx, r, now, allowed)
	if errors.Is(err, biz.ErrNotFound) {
		return zero, nil
	}
	if err != nil {
		return zero, err
	}
	return grantDelivery(tx, route, r, row, now)
}

func grantDelivery(tx *gorm.DB, route biz.Route, r *runtimeRow, row *deliveryRow, now time.Time) (biz.Lease, error) {
	var zero biz.Lease
	d := row.domain()
	if !r.IsEnabled || r.SendEpoch != row.SendEpoch || r.TargetRevision != row.TargetRevision ||
		route.Revision != row.RouteRevision {
		if err := d.Abort("TARGET_DISABLED", now); err != nil {
			return zero, err
		}
		return zero, saveDelivery(tx, row, &d, nil)
	}
	l, ok := d.Claim(r.TenantID, r.GroupName, now)
	if !ok {
		return zero, saveDelivery(tx, row, &d, nil)
	}
	if ok, err := capacity(tx, r, now); err != nil || !ok {
		return zero, err
	}
	health := r.health()
	if !health.Allow(l.AttemptID, now) {
		return zero, r.update(tx, health, now)
	}
	if ok, err := consume(tx, r, health.Rate(r.RateLimit, now), now); err != nil || !ok {
		return zero, err
	}
	if err := r.update(tx, health, now); err != nil {
		return zero, err
	}
	if err := saveDelivery(tx, row, &d, &l); err != nil {
		return zero, err
	}
	err := insertAttempt(tx, &l, d.ActionID)
	return l, err
}

func capacity(tx *gorm.DB, r *runtimeRow, now time.Time) (bool, error) {
	var n int
	err := found(tx.Raw(`SELECT
        (SELECT count(*) FROM rule_delivery WHERE tenant_id=? AND target_id=? AND state IN ('CLAIMED','SENDING')
         AND lease_until>?)+(SELECT count(*) FROM rule_sink_test WHERE tenant_id=? AND target_id=?
         AND state='RUNNING' AND lease_until>?)`,
		r.TenantID, r.TargetID, now, r.TenantID, r.TargetID, now).Scan(&n))
	return n < r.MaxInflight, err
}

func saveDelivery(tx *gorm.DB, r *deliveryRow, d *biz.Delivery, l *biz.Lease) error {
	patch := map[string]any{
		"state": d.State, "reason": d.Reason, "result_revision": d.Revision, "write_count": d.Writes,
		"query_count": d.Queries, "delay_count": d.Delays, "has_unresolved": d.Unresolved,
		"first_write_at": optional(d.FirstWrite), "last_write_at": optional(d.LastWrite),
		"retry_not_before": optional(d.RetryNotBefore),
		"next_attempt_at":  optional(d.NextAttempt), "lease_generation": d.Generation,
		"updated_at": d.Updated, "updated_by": owner(r.GroupName),
	}
	if l != nil {
		patch["attempt_id"], patch["request_id"], patch["attempt_at"] = l.AttemptID, l.RequestID, l.Created
		patch["lease_until"], patch["purpose"], patch["work_deadline"] = l.Until, l.Purpose, l.Deadline
	} else if d.State != biz.Sending {
		patch["lease_until"], patch["work_deadline"] = nil, nil
	}
	return updated(tx.Table("rule_delivery").Where(`tenant_id=? AND group_name=? AND target_id=?
        AND id=? AND action_id=? AND result_revision=? AND lease_generation=? AND state=?`,
		r.TenantID, r.GroupName, r.TargetID, r.ID, r.ActionID, r.Revision, r.Generation, r.State).Updates(patch))
}

func insertAttempt(tx *gorm.DB, l *biz.Lease, action string) error {
	user := owner(l.Group)
	return updated(tx.Exec(`INSERT INTO rule_delivery_attempt
        (id,tenant_id,group_name,target_id,action_id,delivery_id,lease_generation,purpose,request_id,
        outcome,reason,created_at,updated_at,created_by,updated_by)
        VALUES (?,?,?,?,?,?,?,?,?,'','',?,?,?,?)`,
		l.AttemptID, l.TenantID, l.Group, l.TargetID, action, l.WorkID, l.Generation, l.Purpose, l.RequestID,
		l.Created, l.Created, user, user))
}

func recoverOne(tx *gorm.DB, tenant, group string, now time.Time) (bool, error) {
	var r deliveryRow
	res := tx.Raw("SELECT "+deliveryColumns+` FROM rule_delivery d WHERE d.tenant_id=? AND d.group_name=?
        AND d.state IN ('CLAIMED','SENDING') AND d.lease_until<=? ORDER BY d.lease_until,d.id
        LIMIT 1 FOR UPDATE SKIP LOCKED`, tenant, group, now).Scan(&r)
	if res.Error != nil || res.RowsAffected == 0 {
		return false, db.MapError(res.Error)
	}
	d, l := r.domain(), r.lease()
	if err := d.Recover(l, now); err != nil {
		return false, err
	}
	o := biz.Outcome{Kind: biz.Deferred, Reason: "LEASE_LOST"}
	if r.State == biz.Sending {
		o.Kind = biz.Ambiguous
	}
	if err := finishAttempt(tx, l, o, now); err != nil {
		return false, err
	}
	return true, saveDelivery(tx, &r, &d, nil)
}
