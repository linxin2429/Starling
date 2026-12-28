package workflow

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// Apply 锁住原执行修订后再锁动作。CAS 失败时重新加载原游标，不复用已失效的后继。
func (s *Store) Apply(ctx context.Context, tr wf.Transition, dest wf.Destinations) error {
	x := &tr.Execution
	var m prepared
	if err := s.prepareExecution(ctx, x, &m, dest); err != nil {
		return err
	}
	transform, err := s.sealTransform(ctx, &tr)
	if err != nil {
		return err
	}
	tenant := x.View.TenantID
	return s.transaction(ctx, tenant, func(ctx context.Context, tx *gorm.DB) error {
		err := one(tx.Raw(`SELECT id FROM rule_execution WHERE tenant_id=? AND id=? AND revision=? FOR UPDATE`,
			tenant, x.View.ID, x.View.Revision).Scan(&struct{ ID string }{}))
		if err != nil {
			return err
		}
		if err := s.accept(tx, &tr); err != nil {
			return err
		}
		if transform.cipher != nil {
			a := &tr.Original
			if err := one(tx.Exec(`UPDATE rule_action SET material=?,material_digest=?,key_version=?
 WHERE tenant_id=? AND id=? AND revision=?`, transform.cipher, transform.digest[:], transform.version,
				tenant, a.View.ID, a.View.Revision+1)); err != nil {
				return err
			}
		}
		if err := commitDestination(ctx, tr, dest); err != nil {
			return err
		}
		if err := s.createActions(ctx, tx, x, &m, dest, ""); err != nil {
			return err
		}
		return s.revise(ctx, tx, &tr, &m)
	})
}

func (s *Store) accept(tx *gorm.DB, tr *wf.Transition) error {
	a := tr.Original
	v := a.View
	tenant := a.Dispatch.TenantID
	r := tr.Observation
	at := tr.At
	if r.Status == "" || r.Revision < 0 || r.Revision > 0 && r.Revision <= v.DownstreamRevision ||
		v.DownstreamID != "" && r.DownstreamID != "" && r.DownstreamID != v.DownstreamID {
		return corrupt()
	}
	var gate any
	if tr.Advance && v.GateSatisfiedAt.IsZero() {
		gate = at
	}
	completed, next, until := completion(a, r, at)
	err := one(tx.Exec(`UPDATE rule_action SET status=?,reason=?,revision=revision+1,
 review_key=NULL,review_cursor_id=NULL,downstream_id=?,
        downstream_revision=GREATEST(downstream_revision,?),accepted_at=COALESCE(accepted_at,?),completed_at=?,
        gate_satisfied_at=COALESCE(gate_satisfied_at,?),retryable=?,reconcile_until=?,next_attempt_at=?,
        lease_until=NULL,retry_id=NULL,updated_at=?
        WHERE tenant_id=? AND id=? AND execution_id=? AND revision=? AND lease=? AND attempt_id=? AND lease_until>?
        AND downstream_revision=?`, r.Status, r.Reason, cmp.Or(r.DownstreamID, v.DownstreamID), r.Revision,
		nullTime(r.AcceptedAt), completed, gate, r.Retryable, until, next, at, tenant, v.ID, v.ExecutionID,
		v.Revision, a.Lease,
		a.AttemptID, s.now(), v.DownstreamRevision))
	if err != nil {
		return err
	}
	if err := checkConcurrentReceipt(tx, tenant, a, r); err != nil {
		return err
	}
	if gate != nil {
		err = one(tx.Exec(`UPDATE rule_branch SET gate_status=?,gate_satisfied_at=?,updated_at=?
            WHERE tenant_id=? AND action_id=? AND gate_satisfied_at IS NULL`, r.Status, at, at, tenant, v.ID))
		if err != nil {
			return err
		}
	}
	if err := updateReceipt(tx, a, r, at); err != nil {
		return err
	}
	a.View.Revision++
	return s.logAction(tx, a, "RESULT", r.Status, r.Reason, at)
}

// 回执可能在查证 RPC 与动作提交之间到达。持有动作行锁后独立读取最新已提交的回执，
// 防止旧结论覆盖唤醒或先放行错误分支。后到的回执会在取得同一行锁时自行唤醒。
func checkConcurrentReceipt(tx *gorm.DB, tenant string, a wf.Action, r wf.Result) error {
	if a.Intent.Kind != ruleengine.Notify && !wf.IsCommand(a.Intent.Kind) {
		return nil
	}
	var saved struct {
		Revision int64
		Result   []byte
	}
	q := tx.Raw(`SELECT revision,result FROM rule_feedback WHERE tenant_id=? AND action_id=? AND revision>?`,
		tenant, a.View.ID, a.View.DownstreamRevision).Scan(&saved)
	if q.Error != nil || q.RowsAffected == 0 {
		return q.Error
	}
	if saved.Revision > r.Revision {
		return wf.Conflict()
	}
	if saved.Revision == r.Revision {
		var prior wf.Result
		if json.Unmarshal(saved.Result, &prior) != nil || !sameResult(prior, r) {
			return corrupt()
		}
	}
	return nil
}

func sameResult(a, b wf.Result) bool {
	return a.DownstreamID == b.DownstreamID && a.Revision == b.Revision && a.Status == b.Status &&
		a.Reason == b.Reason &&
		a.AcceptedAt.Equal(b.AcceptedAt) && a.CompletedAt.Equal(b.CompletedAt) &&
		a.ReconcileUntil.Equal(b.ReconcileUntil) &&
		a.Retryable == b.Retryable
}

func completion(a wf.Action, r wf.Result, at time.Time) (completed, next, until any) {
	end := r.ReconcileUntil
	if end.Before(a.ReconcileUntil) {
		end = a.ReconcileUntil
	}
	var retry time.Time
	done := r.CompletedAt
	switch r.Status {
	case wf.Accepted, wf.Waiting:
		retry = at.Add(2 * time.Second)
		if at.Before(a.Dispatch.Deadline) && retry.After(a.Dispatch.Deadline) {
			retry = a.Dispatch.Deadline
		}
	case wf.Unknown:
		if end.IsZero() {
			end = at.Add(24 * time.Hour)
		}
		if end.After(at) {
			retry = at.Add(time.Minute)
		}
		if done.IsZero() {
			done = at
		}
	default:
		if done.IsZero() {
			done = at
		}
		if end.After(at) {
			retry = at.Add(time.Minute)
		}
	}
	return nullTime(done), nullTime(retry), nullTime(end)
}

func updateReceipt(tx *gorm.DB, a wf.Action, r wf.Result, at time.Time) error {
	if a.PreparationFailure != "" {
		return nil
	}
	d := a.Dispatch
	switch a.Intent.Kind {
	case ruleengine.Notify:
		return one(tx.Exec(`UPDATE rule_notification SET status=?,revision=GREATEST(revision,?),
            reconcile_until=GREATEST(reconcile_until,?),updated_at=? WHERE tenant_id=? AND action_id=?`,
			r.Status, r.Revision, nullTime(r.ReconcileUntil), at, d.TenantID, d.ActionID))
	case ruleengine.Signal, ruleengine.ManagedSignal:
		if (r.Status == wf.Skipped || r.Status == wf.Canceled || r.Status == wf.Expired) && !a.Armed {
			return tx.Exec(`UPDATE rule_alarm_signal SET skipped=true,reason=?,updated_at=?
                WHERE tenant_id=? AND action_id=?`, r.Reason, at, d.TenantID, d.ActionID).Error
		}
	default:
	}
	return nil
}

type summary struct {
	Total, Failed, Unknown, Running, Skipped, Success, Canceled, Partial int
}

func (m summary) status() string {
	switch {
	case m.Running > 0:
		return wf.Waiting
	case m.Unknown > 0:
		return wf.Unknown
	case m.Canceled == m.Total:
		return wf.Canceled
	case m.Skipped == m.Total:
		return wf.Skipped
	case m.Partial > 0 || m.Failed > 0 && m.Success > 0:
		return wf.Partial
	case m.Failed > 0:
		return wf.Failed
	default:
		return wf.Succeeded
	}
}

func (s *Store) revise(ctx context.Context, tx *gorm.DB, tr *wf.Transition, m *prepared) error {
	v := &tr.Execution.View
	var counts summary
	err := tx.Raw(`SELECT count(*) AS total,
            count(*) FILTER (WHERE status IN ('FAILED','CANCELED','EXPIRED')) AS failed,
            count(*) FILTER (WHERE status='UNKNOWN') AS unknown,
            count(*) FILTER (WHERE status IN ('READY','WAITING','ACCEPTED')) AS running,
            count(*) FILTER (WHERE status='SKIPPED') AS skipped,
            count(*) FILTER (WHERE status='SUCCEEDED') AS success,
            count(*) FILTER (WHERE status='CANCELED') AS canceled,
            count(*) FILTER (WHERE status='PARTIAL') AS partial
        FROM rule_action WHERE tenant_id=? AND execution_id=?`, v.TenantID, v.ID).Scan(&counts).Error
	if err != nil {
		return err
	}
	prior := v.Reason
	v.Status = counts.status()
	v.ActionCount, v.FailedCount = counts.Total, counts.Failed
	v.Revision++
	v.UpdatedAt = tr.At
	v.Reason = tr.Observation.Reason
	v.CompletedAt = time.Time{}
	if v.Status != wf.Waiting {
		v.CompletedAt = tr.At
		if v.Status == wf.Succeeded {
			v.Reason = ""
		}
	}
	resolveContinuation(v, prior, tr)
	trace, err := encode(v.Trace)
	if err != nil {
		return err
	}
	err = one(tx.Exec(`UPDATE rule_execution SET status=?,reason=?,revision=?,updated_at=?,completed_at=?,
        action_count=?,
        failed_count=?,trace=?,cursor_cipher=?,key_version=? WHERE tenant_id=? AND id=? AND revision=?`,
		v.Status, v.Reason, v.Revision, v.UpdatedAt, nullTime(v.CompletedAt), v.ActionCount, v.FailedCount, trace,
		m.cursor.cipher, m.cursor.key(), v.TenantID, v.ID, v.Revision-1))
	if err != nil || v.CompletedAt.IsZero() {
		return err
	}
	return s.archive(ctx, tx, *v)
}

type resultCommitter interface {
	CommitResult(ctx context.Context, tenantID, actionID string, revision int64) error
}

func commitDestination(ctx context.Context, tr wf.Transition, dest wf.Destinations) error {
	var port wf.Destination
	switch tr.Original.Intent.Kind {
	case ruleengine.Sink:
		port = dest.Sink
	case ruleengine.Subscription:
		port = dest.Subscription
	default:
		return nil
	}
	if sink, ok := port.(resultCommitter); ok && tr.Observation.Revision > 0 {
		return sink.CommitResult(ctx, tr.Execution.View.TenantID, tr.Original.View.ID, tr.Observation.Revision)
	}
	return nil
}

// 动作回执可以在分支封闭后继续补记，不能把已拒绝的后继改写成全程成功。
func resolveContinuation(v *wf.ExecutionView, prior string, tr *wf.Transition) {
	reason := tr.BlockReason
	switch prior {
	case "ROLLOUT_DISABLED", "GRANT_REVOKED", "EXECUTION_EXPIRED":
		reason = prior
	}
	if reason != "" {
		v.Reason = reason
		if v.Status == wf.Succeeded {
			v.Status = wf.Partial
		}
		return
	}
	if v.Status != wf.Succeeded && v.Status != wf.Waiting {
		return
	}
	// 已受理的边可能先走完计算，物理结果随后才到。等待时先保留分支结论。
	outcome := tr.Outcome
	switch prior {
	case "CONTINUATION_FAILED":
		outcome = wf.Failed
	case "CONTINUATION_UNKNOWN":
		outcome = wf.Unknown
	}
	if outcome == wf.Failed || outcome == wf.Unknown {
		v.Reason = "CONTINUATION_" + outcome
		if v.Status == wf.Succeeded {
			v.Status = outcome
		}
	}
}
