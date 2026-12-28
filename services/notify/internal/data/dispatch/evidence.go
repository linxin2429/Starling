package dispatch

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/db"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

// addReceipt 只为原尝试追加有限结论。重新拉取时的观察时间、响应签名及服务端请求号不参与去重。
func (s *Store) addReceipt(ctx context.Context, d *record, a *attempt, x *report, disputed bool) (bool, error) {
	id, at := a.ID, a.ArmedAt
	if a.Operation == biz.Query {
		id, at = a.SendAttemptID, a.SendAttemptAt
	}
	e := x.Evidence
	digest := s.index(d.TenantID, "evidence", string(d.AccountKey), string(d.TargetKey), id,
		e.ProviderRef, e.Kind, e.Reason, string(x.Result), x.signedID, e.ProviderTime.UTC().Format(time.RFC3339Nano))
	key, now := s.id(), s.now()
	conn := s.db.Conn(ctx)
	q := conn.Exec(`INSERT INTO notify_receipt_key
		(id,tenant_id,attempt_id,evidence_digest,receipt_at,created_at,updated_at,created_by,updated_by)
		VALUES (?,?,?,?,?,?,?,'notify','notify')
		ON CONFLICT (tenant_id,attempt_id,evidence_digest) DO NOTHING`,
		key, d.TenantID, id, digest, now, now, now)
	if q.Error != nil || q.RowsAffected == 0 {
		return false, db.MapError(q.Error)
	}
	q = conn.Exec(`INSERT INTO notify_receipt
		(id,tenant_id,attempt_id,attempt_at,source_attempt_id,evidence_kind,evidence_digest,reported_at,
		observed_at,provider_status,is_disputed,created_at,updated_at,created_by,updated_by)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,'notify','notify')`, key, d.TenantID, id, at, a.ID, e.Kind, digest,
		nullable(e.ProviderTime), x.ObservedAt, x.Result, disputed, now, now)
	return true, once(q)
}

func (s *Store) dispute(ctx context.Context, d *record, a *attempt, x *report, fresh bool) error {
	x.outcome.Result = biz.Result(a.State)
	if a.State == "SENDING" {
		x.outcome.Result = biz.Unknown
	}
	if !fresh && d.Disputed && a.IsDisputed {
		s.measureReceipt(ctx, d, "duplicate")
		return nil
	}
	s.measureReceipt(ctx, d, "conflict")
	onCommit(ctx, func(ctx context.Context) { s.metrics.Integrity(ctx, "evidence") })
	now := s.now()
	first := !d.Disputed
	d.Disputed = true
	d.Reason = "DISPUTED"
	d.Retryable, d.ReceiptPending, d.CanQuery = false, false, false
	if d.State == "" {
		d.State = "UNKNOWN"
	}
	if err := s.freezeActive(ctx, d, now); err != nil {
		return err
	}
	if a.State == "SENDING" {
		if err := s.reportKey(ctx, d, x); err != nil {
			return err
		}
	}
	q := s.db.Conn(ctx).Exec(`UPDATE notify_attempt SET is_disputed=true,updated_at=?,updated_by='notify'
		WHERE tenant_id=? AND id=? AND created_at=?`, now, d.TenantID, a.ID, a.ArmedAt)
	if err := once(q); err != nil {
		return err
	}
	// 后续冲突仍标注对应的尝试并留证，已发布的争议不再增加业务修订。
	return s.save(ctx, d, biz.Step{}, first)
}

func (s *Store) freezeActive(ctx context.Context, d *record, now time.Time) error {
	var active []struct {
		AttemptID string
		Operation biz.Operation
	}
	q := s.db.Conn(ctx).Raw(`SELECT attempt_id,operation FROM notify_dispatch_work
		WHERE tenant_id=? AND dispatch_id=? AND state='SENDING'`, d.TenantID, d.DispatchID).Scan(&active)
	if q.Error != nil {
		return db.MapError(q.Error)
	}
	state, reason := "PENDING", "SUPERSEDED"
	if d.Disputed {
		state, reason = "UNKNOWN", "DISPUTED"
	}
	for _, item := range active {
		id := item.AttemptID
		q := s.db.Conn(ctx).Exec(`UPDATE notify_attempt a SET state=?,reason=?,is_disputed=?,
			finished_at=?,updated_at=?,updated_by='notify',material_cipher=NULL,key_version=NULL,
			provider_ref_cipher=NULL,provider_ref_key_version=NULL
			FROM notify_attempt_key k WHERE k.tenant_id=? AND k.id=?
			AND a.tenant_id=k.tenant_id AND a.id=k.id AND a.created_at=k.attempt_at AND a.state='SENDING'`,
			state, reason, d.Disputed, now, now, d.TenantID, id)
		if err := once(q); err != nil {
			return err
		}
		if err := s.release(ctx, d.TenantID, id); err != nil {
			return err
		}
		s.measureAttempt(ctx, d, item.Operation, biz.Result(state))
	}
	return nil
}

func (s *Store) reportKey(ctx context.Context, d *record, x *report) error {
	var ref []byte
	if x.Evidence.ProviderRef != "" {
		ref = s.index(d.TenantID, "provider", string(d.AccountKey), x.Evidence.ProviderRef)
	}
	return once(s.db.Conn(ctx).Exec(`UPDATE notify_attempt_key SET report_request_id=?,report_digest=?,
		provider_ref_hmac=?,updated_at=?,updated_by='notify' WHERE tenant_id=? AND id=? AND report_digest IS NULL`,
		x.RequestID, x.hash, ref, s.now(), d.TenantID, x.AttemptID))
}

func (s *Store) apply(ctx context.Context, d *record, a *attempt, x *report) error {
	if err := s.reportKey(ctx, d, x); err != nil {
		return err
	}
	now := s.now()
	late := a.State != "SENDING"
	if err := s.finishAttempt(ctx, d, a, x.Observation, now, false); err != nil {
		return err
	}
	if late && !x.advance(d, a) {
		return nil
	}
	if x.Operation == biz.Send {
		if err := s.track(ctx, d, a, x.binding, x.Observation); err != nil {
			return err
		}
		if err := s.measureStart(ctx, d, x.StartedAt); err != nil {
			return err
		}
		if err := s.measureSLI(ctx, d, x.StartedAt); err != nil {
			return err
		}
	}
	before := d.Update
	step := d.Settle(x.Operation, x.Observation, now, int(x.hash[0])%21, late)
	if late {
		if err := s.freezeActive(ctx, d, now); err != nil {
			return err
		}
	}
	return s.save(ctx, d, step, !d.Equal(before))
}

func (x *report) advance(d *record, a *attempt) bool {
	switch x.Operation {
	case biz.Send:
		return d.SendAttemptID == a.ID && d.State == "UNKNOWN" && d.ReceiptPending
	case biz.Query:
		return d.ReceiptPending && (x.Result == biz.Delivered || x.Result == biz.Failed)
	case biz.Probe:
		return false
	}
	return false
}

func (s *Store) finishAttempt(ctx context.Context, d *record, a *attempt, o biz.Observation,
	now time.Time, lost bool,
) error {
	began, observed := o.StartedAt, o.ObservedAt
	if lost {
		began, observed = time.Time{}, time.Time{}
	} else if a.Operation == biz.Send {
		a.ObserveUntil = time.Time{}
		if !began.IsZero() {
			a.ObserveUntil = began.Add(biz.ObservationAge)
		}
	}
	q := s.db.Conn(ctx).Exec(`UPDATE notify_attempt SET state=?,reason=?,evidence_kind=?,started_at=?,
		finished_at=?,observed_at=?,observe_until=?,material_cipher=NULL,key_version=NULL,
		updated_at=?,updated_by='notify' WHERE tenant_id=? AND id=? AND created_at=?`,
		o.Result, o.Evidence.Reason, o.Evidence.Kind, nullable(began), now, nullable(observed),
		nullable(a.ObserveUntil),
		now, d.TenantID, a.ID, a.ArmedAt)
	if err := once(q); err != nil {
		return err
	}
	if a.State != "SENDING" {
		return nil
	}
	if err := s.release(ctx, d.TenantID, a.ID); err != nil {
		return err
	}
	s.measureAttempt(ctx, d, a.Operation, o.Result)
	return s.finishCircuit(ctx, d, a, o.Evidence)
}

// track 冻结被厂商确认的精确流水或签收请求摘要，后续 QUERY 不能据近似地址查找。
func (s *Store) track(ctx context.Context, d *record, a *attempt, b binding, o biz.Observation) error {
	d.CanQuery = false
	if o.Result != biz.Accepted && o.Result != biz.Unknown {
		return nil
	}
	if b.Key.AttemptID == "" || b.Key.RequestDigest == "" && o.Evidence.ProviderRef == "" {
		return nil
	}
	if b.Key.AttemptID != a.ID || o.StartedAt.IsZero() {
		return deny()
	}
	b.Key.ProviderRef, b.Key.StartedAt = o.Evidence.ProviderRef, o.StartedAt
	cipher, version, err := s.protect(ctx, lookupAAD(d.TenantID, a.ID), b)
	if err != nil {
		return err
	}
	d.CanQuery = true
	return once(s.db.Conn(ctx).Exec(`UPDATE notify_attempt SET provider_ref_cipher=?,provider_ref_key_version=?,
		updated_at=?,updated_by='notify' WHERE tenant_id=? AND id=? AND created_at=?`,
		cipher, version, s.now(), d.TenantID, a.ID, a.ArmedAt))
}

// recover 一旦 SENDING 便不能换代重发。QUERY 失联仅消耗本档，不改变原物理发送的起点。
func (s *Store) recover(ctx context.Context, d *record, w *work, now time.Time) error {
	a, err := s.attempt(ctx, d.TenantID, w.AttemptID)
	if err != nil {
		return err
	}
	if a.Generation != w.Generation || a.State != "SENDING" {
		return conflict()
	}
	o := biz.Observation{Result: biz.Unknown, Evidence: biz.Evidence{Reason: "LOST"}}
	if w.Operation == biz.Query {
		o.Result = biz.Pending
	}
	if err := s.finishAttempt(ctx, d, a, o, now, true); err != nil {
		return err
	}
	if w.Operation == biz.Send {
		o.StartedAt = a.ArmedAt
		// 签收 Webhook 的原请求摘要在发券前已固定。短信及语音缺厂商流水时仅接受原证明迟报。
		d.CanQuery = d.Channel == biz.Webhook && a.HasBinding
	}
	before := d.Update
	step := d.Settle(w.Operation, o, now, 0, true)
	return s.save(ctx, d, step, !before.Equal(d.Update))
}
