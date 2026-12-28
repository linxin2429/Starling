package dispatch

import (
	"context"
	"crypto/hmac"
	"time"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

type application struct {
	claim      biz.Claim
	sum        []byte
	permit     biz.Permit
	attempt    *attempt
	temporary  bool
	dependency error
	grant      biz.Grant
}

// Arm 先从 RLS 读取固定用途，再于事务外强复核。持锁复验、CAS、预算和尝试同一事务提交。
func (s *Store) Arm(ctx context.Context, c biz.Claim) (biz.Grant, error) {
	ctx, span := s.tracer.Start(ctx, "notify.Arm")
	defer span.End()
	if err := c.Check(); err != nil {
		return biz.Grant{}, err
	}
	c.ExpireTime = c.ExpireTime.UTC()
	sum, err := s.digest(c.TenantID, "arm", c)
	if err != nil {
		return biz.Grant{}, err
	}
	x := &application{claim: c, sum: sum}
	defer s.hints.remove(c.Lease)
	if err := s.inspect(ctx, x); err != nil && !x.temporary || x.grant.AttemptID != "" {
		return x.grant, err
	}
	err = s.tx(ctx, c.TenantID, func(ctx context.Context) error {
		x.grant = biz.Grant{}
		if err := s.lock(ctx, c.TenantID); err != nil {
			return err
		}
		if err := s.replayArm(ctx, x); err != nil || x.grant.AttemptID != "" {
			return err
		}
		return s.issue(ctx, x)
	})
	switch {
	case err != nil:
		return biz.Grant{}, err
	case x.dependency != nil && x.grant.AttemptID == "":
		return biz.Grant{}, errorx.Unavailable(errorx.ReasonUnavailable, "授权源暂时不可用").WithCause(x.dependency)
	case x.grant.AttemptID == "":
		return biz.Grant{}, conflict()
	default:
		return x.grant, nil
	}
}

func (s *Store) replayArm(ctx context.Context, x *application) error {
	var old struct {
		ID          string
		StartBefore time.Time
		ArmDigest   []byte
	}
	q := s.db.Conn(ctx).Raw(`SELECT id,start_before,arm_digest FROM notify_attempt_key
		WHERE tenant_id=? AND arm_request_id=?`, x.claim.TenantID, x.claim.RequestID).Scan(&old)
	if q.Error != nil || q.RowsAffected == 0 {
		return db.MapError(q.Error)
	}
	if !hmac.Equal(old.ArmDigest, x.sum) {
		return errorx.InvalidArgument(errorx.ReasonInvalidArgument, "许可请求标识已绑定其他输入")
	}
	x.grant = biz.Grant{AttemptID: old.ID, StartBefore: old.StartBefore.UTC()}
	return nil
}

func (s *Store) inspect(ctx context.Context, x *application) error {
	t := x.claim.TenantID
	var d *record
	var w *work
	err := s.tx(ctx, t, func(ctx context.Context) error {
		if err := s.replayArm(ctx, x); err != nil || x.grant.AttemptID != "" {
			return err
		}
		var err error
		w, d, err = s.eligible(ctx, x.claim)
		return err
	})
	if err != nil || x.grant.AttemptID != "" {
		return err
	}

	// 此时未持有事务和工作锁。签发时限从首次强复核开始，不能从解密完成时重新计算。
	start := s.now()
	authCtx, span := s.tracer.Start(ctx, "notify.Authorize")
	var p biz.Permit
	p, x.dependency = s.hooks.Authorize(db.WithTenant(authCtx, t), w.ref(d))
	span.End()
	if x.dependency != nil {
		x.temporary = true
		return x.dependency
	}
	x.permit = p
	if !p.Allowed || len(p.Rejections) > 0 {
		return nil
	}
	return s.prepareGrant(ctx, x, w, d, start)
}

func (s *Store) prepareGrant(ctx context.Context, x *application, w *work, d *record, start time.Time) error {
	p := x.permit
	until := earlier(earlier(w.LeaseUntil, w.Deadline), earlier(start.Add(time.Second), p.ValidUntil))
	until = until.UTC().Truncate(time.Microsecond)
	if !s.now().Before(until) {
		x.temporary = true
		return nil
	}
	key := s.index(d.TenantID, "identity", p.Endpoint.Identity(d.Channel))
	valid := p.Endpoint.Validate(d.Channel) == nil
	if p.CredentialRevision < 1 || !valid || !hmac.Equal(key, d.IdentityKey) {
		s.metrics.Integrity(ctx, "credential")
		x.permit = biz.Permit{}
		return nil
	}
	var err error
	x.attempt, err = s.prepare(ctx, d, w, p, until)
	if err != nil && errorx.From(err).Reason() == errorx.ReasonPermissionDenied {
		s.metrics.Integrity(ctx, "credential")
		x.permit = biz.Permit{}
		return nil
	}
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		x.temporary = true
		x.dependency = err
	}
	return err
}

func (s *Store) eligible(ctx context.Context, c biz.Claim) (*work, *record, error) {
	w, err := s.work(ctx, c.TenantID, c.JobID)
	if err != nil {
		return nil, nil, err
	}
	if !w.Operation.AllowedBy(s.gate, c.TenantID) {
		return nil, nil, deny()
	}
	if !w.matches(c, s.now()) {
		return nil, nil, conflict()
	}
	d, err := s.record(ctx, c.TenantID, w.DispatchID)
	if err != nil {
		return nil, nil, err
	}
	if d.Disputed || w.Operation == biz.Query && !d.CanQuery || w.Operation != biz.Query && d.State != "" {
		return nil, nil, conflict()
	}
	return w, d, nil
}

func (s *Store) issue(ctx context.Context, x *application) error {
	w, d, err := s.eligible(ctx, x.claim)
	if err != nil {
		return err
	}
	now := s.now()
	switch {
	case w.Operation == biz.Send && (d.ManualCount > d.ManualLimit || d.SendCount >= d.AutoLimit+d.ManualCount):
		return s.save(ctx, d, d.Stop(w.Operation, now, "RETRY_LIMIT", false), true)
	case x.temporary:
		return s.delay(ctx, d, w, waitPlan{})
	case len(x.permit.Rejections) > 0:
		if err := d.RejectMembers(w.Operation, now, x.permit); err != nil {
			return err
		}
		return s.save(ctx, d, biz.Step{}, true)
	case !x.permit.DeferUntil.IsZero():
		return s.delay(ctx, d, w, waitPlan{due: x.permit.DeferUntil, quiet: true})
	case !x.permit.Allowed:
		return s.save(ctx, d, d.Stop(w.Operation, now, "DENIED", true), true)
	case !now.Before(x.attempt.StartBefore):
		return s.delay(ctx, d, w, waitPlan{})
	}
	if err := s.hooks.CheckCurrent(ctx, w.ref(d), x.permit); err != nil {
		return err
	}
	if err := s.wake(ctx, d.TenantID, s.dependencyKey(d, w.Operation)); err != nil {
		return err
	}
	return s.admit(ctx, x, w, d)
}

func (s *Store) admit(ctx context.Context, x *application, w *work, d *record) error {
	a := x.attempt
	now := s.now()
	if !now.Before(a.StartBefore) {
		return s.delay(ctx, d, w, waitPlan{})
	}
	c, err := s.circuit(ctx, d.TenantID, a.CircuitKey)
	if err != nil {
		return err
	}
	if c.Blocked {
		return s.save(ctx, d, d.Stop(w.Operation, now, "BLOCKED", true), true)
	}
	if due := c.Admit(now, a.ID); !due.IsZero() {
		return s.delay(ctx, d, w, waitPlan{due: due, key: a.CircuitKey})
	}
	until, err := s.allow(ctx, x, w, d, now)
	if err != nil {
		if errorx.From(err).Reason() == errorx.ReasonRateLimited {
			return s.save(ctx, d, d.Stop(w.Operation, now, "BUDGET", false), true)
		}
		return err
	}
	if !until.IsZero() {
		return s.delay(ctx, d, w, waitPlan{due: until})
	}
	if c.Holder == a.ID {
		if err := s.saveCircuit(ctx, d.TenantID, a.CircuitKey, c); err != nil {
			return err
		}
	}
	a.ArmedAt = s.now()
	if err := s.commitGrant(ctx, x, w, d); err != nil {
		return err
	}
	x.grant = biz.Grant{AttemptID: a.ID, StartBefore: a.StartBefore}
	return nil
}

func (s *Store) allow(ctx context.Context, x *application, w *work, d *record, now time.Time) (time.Time, error) {
	hold, err := s.circuit(ctx, d.TenantID, s.throttleKey(d, w.Operation))
	if err != nil {
		return time.Time{}, err
	}
	if hold.OpenUntil.After(now) {
		return hold.OpenUntil, nil
	}
	if until, err := s.slot(ctx, d, w.Operation, now); err != nil || !until.IsZero() {
		return until, err
	}
	dims := s.subjects(d).Limits(w.Operation, d.Channel, x.attempt.units, x.permit.RateLimit)
	return s.reserve(ctx, d.TenantID, dims, now)
}

// commitGrant 以工作代次作为唯一获胜条件，不因出口失联而允许相同 SEND 再次执行。
func (s *Store) commitGrant(ctx context.Context, x *application, w *work, d *record) error {
	a := x.attempt
	if !a.ArmedAt.Before(a.StartBefore) {
		return conflict()
	}
	until := a.ArmedAt.Add(biz.WorkLease)
	switch w.Operation {
	case biz.Send:
		d.SendCount++
		d.SendAttemptID, d.SendAttemptAt = a.ID, a.ArmedAt
		a.Sequence = d.SendCount
		a.ObserveUntil = a.ArmedAt.Add(biz.ObservationAge)
	case biz.Query:
		d.QueryCount++
		a.Sequence = d.QueryCount
		a.SendAttemptID, a.SendAttemptAt = d.SendAttemptID, d.SendAttemptAt
		a.ObserveUntil = d.ReconcileUntil
		until = earlier(until, a.ObserveUntil)
	case biz.Probe:
		a.Sequence = 1
		a.ObserveUntil = w.Deadline
		until = earlier(until, w.Deadline)
	}
	q := s.db.Conn(ctx).Exec(`UPDATE notify_dispatch_work SET state='SENDING',lease_until=?,due_at=?,
		attempt_id=?,updated_at=?,updated_by='notify' WHERE tenant_id=? AND id=?
		AND state='LEASED' AND generation=? AND lease_until>? AND deadline>?`,
		until, until, a.ID, a.ArmedAt, w.TenantID, w.ID, w.Generation, a.ArmedAt, a.ArmedAt)
	if err := once(q); err != nil {
		return err
	}
	if err := s.appendAttempt(ctx, d, w, x); err != nil {
		return err
	}
	if err := s.saveSlot(ctx, d, w, a); err != nil {
		return err
	}
	if err := s.persist(ctx, d); err != nil {
		return err
	}
	return s.refresh(ctx, d.TenantID, false)
}
