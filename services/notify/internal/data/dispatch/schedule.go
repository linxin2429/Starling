package dispatch

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/db"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

type work struct {
	ID, TenantID, DispatchID, State, AttemptID string
	Operation                                  biz.Operation
	DueAt, Deadline, LeaseUntil                time.Time
	LocalOnly                                  bool
	Generation                                 int64
	Failures                                   int
}

func (w work) matches(c biz.Claim, now time.Time) bool {
	return w.State == "LEASED" && w.Generation == c.Generation && w.LeaseUntil.Equal(c.ExpireTime) &&
		w.LeaseUntil.After(now) && w.Deadline.After(now) && !w.LocalOnly
}

func (w work) ref(d *record) biz.Ref {
	r := d.Ref
	r.Operation = w.Operation
	r.ExpiresAt = w.Deadline
	return r
}

func (s *Store) work(ctx context.Context, t, id string) (*work, error) {
	var w work
	q := s.db.Conn(ctx).Raw(`SELECT id,tenant_id,dispatch_id,state,attempt_id,operation,due_at,deadline,
		lease_until,local_only,generation,failures FROM notify_dispatch_work WHERE tenant_id=? AND id=?`, t, id)
	return &w, one(q, &w)
}

func nullable[T comparable](v T) any {
	var zero T
	if v == zero {
		return nil
	}
	return v
}

func (s *Store) persist(ctx context.Context, d *record) error {
	keep := d.State == "" || d.Retryable
	return once(s.db.Conn(ctx).Exec(`UPDATE notify_dispatch SET state=?,reason=?,evidence_kind=?,
		accepted_at=?,delivered_at=?,retryable=?,receipt_pending=?,can_query=?,observe_from=?,reconcile_until=?,
		send_attempt_id=?,send_attempt_at=?,attempt_count=?,manual_count=?,query_count=?,disputed=?,
		sli_due_at=CASE WHEN sli_settled_at IS NULL THEN ? ELSE sli_due_at END,
		body_cipher=CASE WHEN ? THEN body_cipher END,key_version=CASE WHEN ? THEN key_version END,
		eligible_at=?,updated_at=?,updated_by='notify' WHERE tenant_id=? AND id=?`,
		d.State, d.Reason, d.EvidenceKind, nullable(d.AcceptedAt), nullable(d.DeliveredAt),
		d.Retryable, d.ReceiptPending, d.CanQuery, nullable(d.ObserveFrom), nullable(d.ReconcileUntil),
		nullable(d.SendAttemptID), nullable(d.SendAttemptAt), d.SendCount, d.ManualCount, d.QueryCount,
		d.Disputed, d.sliDue(), keep, keep, d.EligibleAt, s.now(), d.TenantID, d.DispatchID))
}

func (s *Store) schedule(ctx context.Context, d *record, next biz.Step) error {
	now := s.now()
	conn := s.db.Conn(ctx)
	// 新的 QUERY 始终另建工作项，原 SEND 只能封口，不能升代重发。
	q := conn.Exec(`UPDATE notify_dispatch_work SET state='CLOSED',due_at=NULL,lease_until=NULL,wait_hmac=NULL,
		updated_at=?,updated_by='notify'
		WHERE tenant_id=? AND dispatch_id=? AND operation<>? AND state<>'CLOSED'`,
		now, d.TenantID, d.DispatchID, next.Operation)
	if q.Error != nil {
		return db.MapError(q.Error)
	}
	if next.Operation != "" {
		q = conn.Exec(`INSERT INTO notify_dispatch_work
			(id,tenant_id,dispatch_id,operation,state,due_at,deadline,local_only,generation,failures,
			created_at,updated_at,created_by,updated_by)
			VALUES (?,?,?,?,'PENDING',?,?,?,0,0,?,?,'notify','notify')
			ON CONFLICT (tenant_id,dispatch_id,operation) DO UPDATE SET
			state='PENDING',due_at=EXCLUDED.due_at,deadline=EXCLUDED.deadline,local_only=EXCLUDED.local_only,
			lease_until=NULL,attempt_id=NULL,failures=0,wait_hmac=NULL,
			updated_at=EXCLUDED.updated_at,updated_by='notify'`,
			s.id(), d.TenantID, d.DispatchID, next.Operation, next.Due, next.Deadline, next.LocalOnly, now, now)
		if err := once(q); err != nil {
			return err
		}
	}
	return s.refresh(ctx, d.TenantID, false)
}

func (s *Store) save(ctx context.Context, d *record, next biz.Step, publish bool) error {
	if err := s.measureSLI(ctx, d, time.Time{}); err != nil {
		return err
	}
	if err := s.persist(ctx, d); err != nil {
		return err
	}
	if !d.ReceiptPending && d.SendAttemptID != "" {
		if err := s.eraseLookup(ctx, d); err != nil {
			return err
		}
	}
	if err := s.schedule(ctx, d, next); err != nil {
		return err
	}
	if publish {
		u := d.Update
		if u.State == "" {
			u.State = "PROCESSING"
		}
		return s.hooks.Settle(ctx, u)
	}
	return nil
}

func (s *Store) eraseLookup(ctx context.Context, d *record) error {
	return once(s.db.Conn(ctx).Exec(`UPDATE notify_attempt SET provider_ref_cipher=NULL,
		provider_ref_key_version=NULL,material_cipher=NULL,key_version=NULL,updated_at=?,updated_by='notify'
		WHERE tenant_id=? AND id=? AND created_at=?`, s.now(), d.TenantID, d.SendAttemptID, d.SendAttemptAt))
}

func earlier(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

type waitPlan struct {
	due   time.Time
	quiet bool
	key   []byte
}

// delay 无许可只能延后，不消耗尝试和计费预算。明确的免打扰时段才更新首次合格时间。
func (s *Store) delay(ctx context.Context, d *record, w *work, plan waitPlan) error {
	due, quiet := plan.due, plan.quiet
	failures := 0
	now := s.now()
	if due.IsZero() {
		due = now.Add(biz.Backoff(w.Failures))
		failures = min(w.Failures+1, 6)
		plan.key = s.dependencyKey(d, w.Operation)
	}
	if !due.Before(w.Deadline) {
		next := d.Stop(w.Operation, now, "EXPIRED", quiet)
		return s.save(ctx, d, next, true)
	}
	if quiet && due.After(d.EligibleAt) {
		d.EligibleAt = due
		if err := s.persist(ctx, d); err != nil {
			return err
		}
	}
	if w.Operation == biz.Query && d.State == "ACCEPTED" && now.Before(d.ObserveFrom.Add(24*time.Hour)) {
		due = earlier(due, d.ObserveFrom.Add(24*time.Hour))
	}
	q := s.db.Conn(ctx).Exec(`UPDATE notify_dispatch_work SET state='PENDING',due_at=?,lease_until=NULL,
		failures=?,wait_hmac=?,updated_at=?,updated_by='notify'
		WHERE tenant_id=? AND id=? AND state='LEASED' AND generation=?`,
		due, failures, plan.key, now, w.TenantID, w.ID, w.Generation)
	if err := once(q); err != nil {
		return err
	}
	return s.refresh(ctx, w.TenantID, false)
}

func (s *Store) pause(ctx context.Context, w *work, now time.Time) error {
	due := earlier(now.Add(biz.WorkLease), w.Deadline)
	return once(s.db.Conn(ctx).Exec(`UPDATE notify_dispatch_work SET state='PENDING',due_at=?,lease_until=NULL,
		wait_hmac=NULL,updated_at=?,updated_by='notify'
		WHERE tenant_id=? AND id=? AND generation=? AND state IN ('PENDING','LEASED')`,
		due, now, w.TenantID, w.ID, w.Generation))
}

func (s *Store) dependencyKey(d *record, op biz.Operation) []byte {
	return s.index(d.TenantID, "permit", string(op), d.Purpose)
}

// wake 成功复核或半开探测恢复时，提前唤醒同类等待。免打扰、正常重试、计费和供应商退避均无此键。
// 调用方持有租户调度锁并在事务结束前重算下次到期。唤醒只让执行槽重新申请，所有许可仍需重新复核。
func (s *Store) wake(ctx context.Context, t string, key []byte) error {
	now := s.now()
	q := s.db.Conn(ctx).Exec(`WITH candidates AS (
		SELECT id FROM notify_dispatch_work WHERE tenant_id=? AND wait_hmac=? AND state='PENDING'
		AND due_at>? AND deadline>? AND NOT local_only ORDER BY due_at,id LIMIT 64 FOR UPDATE SKIP LOCKED
		) UPDATE notify_dispatch_work w SET due_at=?,wait_hmac=NULL,failures=0,updated_at=?,updated_by='notify'
		FROM candidates c WHERE w.tenant_id=? AND w.id=c.id`, t, key, now, now, now, now, t)
	return db.MapError(q.Error)
}
