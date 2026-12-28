package sink

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

type deliveryRow struct {
	ID, ActionID, TargetID, State, Reason                                    string
	TargetRevision, Revision, Generation                                     int64
	Writes, Queries, Delays                                                  int32
	Unresolved, Queryable, Deduplicated, ManualQuery                         bool
	Created, Updated, Deadline, FirstWrite, LastWrite, NextAttempt, ClosedAt time.Time
	RetryNotBefore                                                           time.Time
	TenantID, GroupName, AttemptID, RequestID, Purpose                       string
	RouteRevision, SendEpoch, SequenceNo                                     int64
	LeaseUntil, WorkDeadline, AttemptAt                                      time.Time
}

const deliveryColumns = `d.id,d.tenant_id,d.group_name,d.route_revision,d.target_id,d.target_revision,
    d.send_epoch,d.action_id,d.sequence_no,d.state,d.reason,d.result_revision AS revision,d.write_count AS writes,
    d.query_count AS queries,d.delay_count AS delays,d.has_unresolved AS unresolved,d.is_queryable AS queryable,
    d.is_deduplicated AS deduplicated,d.is_manual_query AS manual_query,d.deadline,d.first_write_at AS first_write,
    d.last_write_at AS last_write,d.next_attempt_at AS next_attempt,d.retry_not_before,
    d.lease_generation AS generation,
    d.lease_until,d.attempt_id,d.request_id,d.attempt_at,d.purpose,d.work_deadline,d.closed_at,
    d.created_at AS created,d.updated_at AS updated`

func (r *deliveryRow) domain() biz.Delivery {
	return biz.Delivery{
		ID: r.ID, ActionID: r.ActionID, TargetID: r.TargetID, State: r.State, Reason: r.Reason,
		TargetRevision: r.TargetRevision, Revision: r.Revision, Generation: r.Generation,
		Writes: r.Writes, Queries: r.Queries, Delays: r.Delays, Unresolved: r.Unresolved, Queryable: r.Queryable,
		Deduplicated: r.Deduplicated, ManualQuery: r.ManualQuery,
		Created: r.Created, Updated: r.Updated, Deadline: r.Deadline, FirstWrite: r.FirstWrite, LastWrite: r.LastWrite,
		NextAttempt: r.NextAttempt, ClosedAt: r.ClosedAt, RetryNotBefore: r.RetryNotBefore,
	}
}

func (r *deliveryRow) lease() biz.Lease {
	return biz.Lease{
		TenantID: r.TenantID, Group: r.GroupName, TargetID: r.TargetID, WorkID: r.ID,
		AttemptID: r.AttemptID, RequestID: r.RequestID, Purpose: r.Purpose,
		ActionID: r.ActionID, TargetRevision: r.TargetRevision,
		Generation: r.Generation, Created: r.AttemptAt, Until: r.LeaseUntil, Deadline: r.WorkDeadline,
	}
}

func (s *Store) view(ctx context.Context, a biz.Actor, id string, fn func(*gorm.DB) error) error {
	return s.tx(ctx, a.Tenant, func(_ context.Context, tx *gorm.DB) error {
		var visible string
		q := tx.Table("rule_sink").Select("id").Where("tenant_id=? AND id=? AND deleted_at IS NULL", a.Tenant, id)
		if !a.All {
			q = q.Where("created_by=?", actor(a))
		}
		if err := found(q.Scan(&visible)); err != nil {
			return err
		}
		return fn(tx)
	})
}

// Stats 读取目标事务预算和待办状态分布，避免误将孤立接管当作外发确认。
func (s *Store) Stats(ctx context.Context, a biz.Actor, id string) (biz.Stats, error) {
	var row struct {
		Count, Bytes      int64
		Oldest, ProbeTime time.Time
		Circuit           string
	}
	var states []struct {
		State string
		N     int64
	}
	err := s.view(ctx, a, id, func(tx *gorm.DB) error {
		err := found(tx.Raw(`
            SELECT b.pending_count AS count,b.pending_bytes AS bytes,r.circuit,r.probe_at AS probe_time,
            (SELECT min(created_at) FROM rule_sink_dispatch WHERE tenant_id=? AND target_id=? AND released_at IS NULL)
            AS oldest FROM rule_sink_budget b JOIN rule_sink_runtime r ON r.tenant_id=b.tenant_id AND
            r.target_id=b.scope_id
            WHERE b.tenant_id=? AND b.scope_kind='TARGET' AND b.scope_id=?`, a.Tenant, id, a.Tenant, id).Scan(&row))
		if err != nil {
			return err
		}
		return db.MapError(tx.Raw(`SELECT state,count(*) AS n FROM rule_delivery
            WHERE tenant_id=? AND target_id=? GROUP BY state`, a.Tenant, id).Scan(&states).Error)
	})
	stats := biz.Stats{
		Count: row.Count, Bytes: row.Bytes, Oldest: row.Oldest, ProbeTime: row.ProbeTime,
		Circuit: row.Circuit, Outcomes: make(map[string]int64),
	}
	for _, item := range states {
		stats.Outcomes[item.State] = item.N
	}
	return stats, err
}

func page(q *gorm.DB, p biz.Page) *gorm.DB {
	q = q.Where("d.created_at>=? AND d.created_at<?", p.From, p.Until)
	if p.State != "" {
		q = q.Where("d.state=?", p.State)
	}
	if p.BeforeID != "" {
		q = q.Where("(d.created_at,d.id)<(?,?)", p.Before, p.BeforeID)
	}
	return q.Order("d.created_at DESC,d.id DESC").Limit(min(101, max(int(p.Limit), 1)))
}

// GetDelivery 按父目标和投递双重校验，详情只带脱敏证据。
func (s *Store) GetDelivery(ctx context.Context, a biz.Actor, target, id string) (*biz.Delivery, error) {
	var d biz.Delivery
	err := s.view(ctx, a, target, func(tx *gorm.DB) error {
		var r deliveryRow
		if err := found(tx.Table("rule_delivery AS d").Select(deliveryColumns).
			Where("d.tenant_id=? AND d.target_id=? AND d.id=?", a.Tenant, target, id).Scan(&r)); err != nil {
			return err
		}
		d = r.domain()
		return db.MapError(tx.Raw(`SELECT id,lease_generation AS generation,purpose,credential_version AS credential,
            created_at AS created,authorized_at AS authorized,started_at AS started,finished_at AS finished,outcome,
            reason,evidence_digest AS evidence FROM rule_delivery_attempt
            WHERE tenant_id=? AND delivery_id=? AND created_at>=? ORDER BY created_at DESC,id DESC LIMIT 100`,
			a.Tenant, id, r.Created).Scan(&d.Attempts).Error)
	})
	return &d, err
}

// ListDeliveries 以创建时间和不可变 ID 做有界查询。
func (s *Store) ListDeliveries(ctx context.Context, a biz.Actor, target string, p biz.Page) ([]biz.Delivery, error) {
	var rows []deliveryRow
	err := s.view(ctx, a, target, func(tx *gorm.DB) error {
		return db.MapError(page(tx.Table("rule_delivery AS d").Select(deliveryColumns).
			Where("d.tenant_id=? AND d.target_id=?", a.Tenant, target), p).Scan(&rows).Error)
	})
	out := make([]biz.Delivery, len(rows))
	for i := range rows {
		out[i] = rows[i].domain()
	}
	return out, err
}

type probeRow struct {
	ID, TargetID, State          string
	Revision, Credential, Policy int64
	Created, Updated             time.Time
	Phases                       []byte
}

func (r *probeRow) domain() (biz.Probe, error) {
	v := biz.Probe{
		ID: r.ID, TargetID: r.TargetID, State: r.State, Revision: r.Revision, Credential: r.Credential,
		Policy: r.Policy, Created: r.Created, Updated: r.Updated,
	}
	if err := biz.Decode(r.Phases, &v.Phases); err != nil {
		return biz.Probe{}, biz.ErrCorrupt.WithCause(err)
	}
	return v, nil
}

func probes(tx *gorm.DB, a biz.Actor, target string) *gorm.DB {
	return tx.Table("rule_sink_test AS d").Where("d.tenant_id=? AND d.target_id=?", a.Tenant, target).
		Select(`
            id,target_id,state,target_revision AS revision,credential_version AS credential,policy_revision AS policy,
            created_at AS created,updated_at AS updated,phases`)
}

// GetTest 返回一个已登记测试的阶段证据。
func (s *Store) GetTest(ctx context.Context, a biz.Actor, target, id string) (*biz.Probe, error) {
	var row probeRow
	err := s.view(ctx, a, target, func(tx *gorm.DB) error {
		return found(probes(tx, a, target).Where("d.id=?", id).Scan(&row))
	})
	if err != nil {
		return nil, err
	}
	test, err := row.domain()
	return &test, err
}

// ListTests 返回指定窗口中本目标的试连历史。
func (s *Store) ListTests(ctx context.Context, a biz.Actor, target string, p biz.Page) ([]biz.Probe, error) {
	var rows []probeRow
	err := s.view(ctx, a, target, func(tx *gorm.DB) error {
		return db.MapError(page(probes(tx, a, target), p).Scan(&rows).Error)
	})
	if err != nil {
		return nil, err
	}
	out := make([]biz.Probe, len(rows))
	for i := range rows {
		out[i], err = rows[i].domain()
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (s *Store) reconcile(tx *gorm.DB, a biz.Actor, c biz.Change) (*biz.Delivery, error) {
	var row deliveryRow
	if err := found(tx.Raw("SELECT "+deliveryColumns+` FROM rule_delivery d
        WHERE d.tenant_id=? AND d.target_id=? AND d.id=? FOR UPDATE`, a.Tenant, c.TargetID, c.DeliveryID).
		Scan(&row)); err != nil {
		return nil, err
	}
	d := row.domain()
	if err := d.RequestQuery(c.Expected, s.now()); err != nil {
		return nil, err
	}
	err := updated(tx.Exec(`UPDATE rule_delivery SET state=?,reason=?,result_revision=?,next_attempt_at=?,
        is_manual_query=true,updated_at=?,updated_by=? WHERE tenant_id=? AND id=? AND result_revision=?`,
		d.State, d.Reason, d.Revision, d.NextAttempt, d.Updated, actor(a), a.Tenant, d.ID, c.Expected))
	return &d, err
}
