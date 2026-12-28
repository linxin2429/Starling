package sink

import (
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

type probeWork struct {
	ID, TargetID                    string
	LeaseGeneration, TargetRevision int64
	Deadline                        time.Time
}

// probe 将管理动作与真实网络隔开，清理超时不得延长从原登记起的 30 秒。
func (w *Work) probe(tx *gorm.DB, tenant string, r biz.Route, now time.Time) (biz.Lease, error) {
	var zero biz.Lease
	if err := tx.Exec(`UPDATE rule_sink_test SET state='EXPIRED',reason='PROBE_TIMEOUT',
        updated_at=?,updated_by=? WHERE tenant_id=? AND group_name=? AND state IN ('QUEUED','RUNNING')
        AND (deadline<=? OR lease_until<=?)`, now, owner(r.Group), tenant, r.Group, now, now).Error; err != nil {
		return zero, db.MapError(err)
	}
	var test probeWork
	res := tx.Raw(`SELECT id,target_id,target_revision,lease_generation,deadline FROM rule_sink_test WHERE tenant_id=?
        AND group_name=? AND route_revision=? AND policy_revision=? AND state='QUEUED' AND deadline>?
        ORDER BY created_at,id LIMIT 1 FOR UPDATE SKIP LOCKED`,
		tenant, r.Group, r.Revision, r.PolicyRevision, now).Scan(&test)
	if res.Error != nil || res.RowsAffected == 0 {
		return zero, db.MapError(res.Error)
	}
	rt, err := lockRuntime(tx, tenant, r.Group, test.TargetID)
	if err != nil {
		return zero, err
	}
	if ok, err := capacity(tx, rt, now); err != nil || !ok {
		return zero, err
	}
	if ok, err := consume(tx, rt, rt.RateLimit, now); err != nil || !ok {
		return zero, err
	}
	l := biz.NewLease(tenant, r.Group, test.TargetID, test.ID, biz.ProbeOnly,
		test.LeaseGeneration+1, now, test.Deadline)
	l.ActionID, l.TargetRevision = test.ID, test.TargetRevision
	err = updated(tx.Exec(`UPDATE rule_sink_test SET state='RUNNING',lease_generation=?,lease_until=?,
        attempt_id=?,request_id=?,updated_at=?,updated_by=? WHERE tenant_id=? AND id=?
        AND state='QUEUED' AND lease_generation=?`,
		l.Generation, l.Until, l.AttemptID, l.RequestID, now, owner(r.Group), tenant, test.ID, test.LeaseGeneration))
	return l, err
}

func startProbe(tx *gorm.DB, l biz.Lease, permit, now time.Time) error {
	return updated(tx.Exec(`UPDATE rule_sink_test SET started_at=?,updated_at=?,updated_by=?
        WHERE tenant_id=? AND group_name=? AND id=? AND target_id=? AND target_revision=? AND lease_generation=?
        AND attempt_id=? AND request_id=? AND state='RUNNING' AND started_at IS NULL AND authorized_at IS NOT NULL
        AND lease_until>? AND deadline>? AND permit_until>=?`,
		now, now, owner(l.Group), l.TenantID, l.Group, l.WorkID,
		l.TargetID, l.TargetRevision, l.Generation, l.AttemptID, l.RequestID,
		now, now, permit))
}

func settleProbe(tx *gorm.DB, l biz.Lease, o biz.Outcome, now time.Time) error {
	phases, err := biz.Encode(o.Phases)
	if err != nil {
		return biz.ErrCorrupt.WithCause(err)
	}
	state := "FAILED"
	switch {
	case !now.Before(l.Deadline):
		state = "EXPIRED"
	case o.Kind == biz.Confirmed:
		state = "PASSED"
	}
	return updated(tx.Exec(`UPDATE rule_sink_test SET state=?,reason=?,phases=?::jsonb,updated_at=?,updated_by=?
        WHERE tenant_id=? AND group_name=? AND id=? AND target_id=? AND target_revision=? AND lease_generation=?
        AND attempt_id=? AND request_id=? AND state='RUNNING' AND lease_until>?
        AND (? OR (started_at IS NOT NULL AND authorized_at IS NOT NULL AND deadline>?))`,
		state, o.Reason, string(phases), now, owner(l.Group), l.TenantID, l.Group, l.WorkID,
		l.TargetID, l.TargetRevision, l.Generation,
		l.AttemptID, l.RequestID, now, state != "PASSED", now))
}
