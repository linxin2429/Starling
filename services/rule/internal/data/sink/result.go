package sink

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type receipt struct {
	ID, TargetID, State, Reason, RetryID                                                     string
	TransportRevision, AppliedRevision, PublishSeq, ReservedBytes, TargetRevision, SendEpoch int64
	Deadline, UpdatedAt, PublishedAt, HandoffAt, ReleasedAt                                  time.Time
	HasPayload                                                                               bool
	delivery                                                                                 *deliveryRow
}

func readReceipt(tx *gorm.DB, tenant, action string, lock bool) (*receipt, error) {
	q := `SELECT id,target_id,state,reason,transport_revision,applied_revision,publish_seq,reserved_bytes,
        target_revision,send_epoch,deadline,updated_at,published_at,handoff_at,released_at,retry_id,
        payload_cipher IS NOT NULL AS has_payload FROM rule_sink_dispatch WHERE tenant_id=? AND action_id=?`
	d := "SELECT " + deliveryColumns + " FROM rule_delivery d WHERE d.tenant_id=? AND d.action_id=?"
	if lock {
		q += " FOR UPDATE"
		d += " FOR UPDATE"
	}
	var r receipt
	if err := found(tx.Raw(q, tenant, action).Scan(&r)); err != nil {
		return nil, err
	}
	var row deliveryRow
	res := tx.Raw(d, tenant, action).Scan(&row)
	if res.Error != nil {
		return nil, db.MapError(res.Error)
	}
	if res.RowsAffected > 0 {
		r.delivery = &row
	}
	return &r, nil
}

func (r *receipt) accepted() bool {
	return r.PublishSeq > 0 && r.delivery != nil && r.State != "REJECTED"
}

func (r *receipt) result(now time.Time) wf.Result {
	if !r.accepted() {
		if !terminal(r.State) {
			return wf.Result{}
		}
		return wf.Result{
			Status: r.State, Revision: r.TransportRevision, Reason: r.Reason, CompletedAt: r.UpdatedAt,
			Retryable: r.State == biz.Failed && now.Before(r.Deadline) && r.HasPayload,
		}
	}
	d := r.delivery
	result := wf.Result{Status: biz.Succeeded, Revision: d.Revision, DownstreamID: d.ID, AcceptedAt: r.PublishedAt}
	if d.Created.After(result.AcceptedAt) {
		result.AcceptedAt = d.Created
	}
	switch d.State {
	case biz.Succeeded, biz.Failed, biz.Canceled, biz.Expired:
		result.Status, result.Reason, result.CompletedAt = d.State, d.Reason, d.Updated
		result.Retryable = d.State == biz.Failed && r.HasPayload && !d.Unresolved &&
			d.Writes < biz.MaxWrites && now.Before(r.Deadline)
	case biz.Unknown:
		result.Status, result.Reason = biz.Unknown, d.Reason
		result.ReconcileUntil = d.LastWrite.Add(biz.EvidenceWindow)
	default:
		result.Status = wf.Accepted
		if d.ManualQuery {
			result.Status = biz.Unknown
			result.ReconcileUntil = d.LastWrite.Add(biz.EvidenceWindow)
		}
	}
	return result
}

// Result 合并发布和接管事实。只有交接证据齐全时才报告接管或后续进度。
func (s *Store) Result(ctx context.Context, tenant, action string) (wf.Result, error) {
	var result wf.Result
	err := s.tx(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		r, err := readReceipt(tx, tenant, action, false)
		if err != nil {
			return err
		}
		result = r.result(s.now())
		return nil
	})
	return result, err
}

// CommitResult 只由动作收尾事务调用。修订推进、归还预算、推进后继和擦除密文共同提交。
func (s *Store) CommitResult(ctx context.Context, tenant, action string, revision int64) error {
	tx, ok := s.DB.Tx(ctx)
	if id, _ := db.TenantFrom(ctx); !ok || id != tenant || db.IsPlatform(ctx) {
		return biz.ErrDenied
	}
	r, err := readReceipt(tx, tenant, action, true)
	if err != nil {
		return err
	}
	if r.AppliedRevision >= revision {
		return nil
	}
	now := s.now()
	result := r.result(now)
	if result.Revision != revision {
		return biz.ErrConflict
	}
	return s.applyResult(tx, tenant, r, result, now)
}

func (s *Store) applyResult(tx *gorm.DB, tenant string, r *receipt, result wf.Result, now time.Time) error {
	revision := result.Revision
	patch := map[string]any{"updated_at": now, "updated_by": system, "applied_revision": revision}
	var n, m int64
	if r.HandoffAt.IsZero() {
		m = -1
		patch["handoff_at"] = now
	}
	if terminal(result.Status) && r.ReleasedAt.IsZero() {
		n = -1
		patch["released_at"] = now
		if !result.Retryable {
			patch["payload_cipher"] = nil
		}
	} else if !now.Before(r.Deadline) {
		patch["payload_cipher"] = nil
	}
	if r.accepted() {
		patch["state"] = wf.Accepted
	}
	if n != 0 || m != 0 {
		if err := s.adjust(tx, tenant, r.TargetID, r.ReservedBytes, n, m); err != nil {
			return err
		}
	}
	return updated(tx.Table("rule_sink_dispatch").
		Where("tenant_id=? AND id=? AND applied_revision<?", tenant, r.ID, revision).Updates(patch))
}

// Retry 由规则动作完成复核后调用。只复用原动作、原内容和原截止时间。
func (s *Store) Retry(ctx context.Context, tenant, action, request string) error {
	if request == "" {
		return biz.ErrState
	}
	return s.tx(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		if err := serialize(tx, tenant, action); err != nil {
			return err
		}
		r, err := readReceipt(tx, tenant, action, true)
		if err != nil {
			return err
		}
		return s.retry(tx, tenant, r, request)
	})
}

func (s *Store) retry(tx *gorm.DB, tenant string, r *receipt, request string) error {
	if r.RetryID == request {
		return nil
	}
	now := s.now()
	if !r.result(now).Retryable || r.ReleasedAt.IsZero() {
		return biz.ErrState
	}
	t, err := s.active(tx, tenant, r.TargetID, r.TargetRevision)
	if err != nil {
		return err
	}
	if t.SendEpoch != r.SendEpoch {
		return biz.ErrState
	}
	if t.Published.Serial {
		if err := checkSequence(tx, tenant, r); err != nil {
			return err
		}
	}
	patch := map[string]any{"released_at": nil, "retry_id": request, "updated_at": now, "updated_by": system}
	delta := int64(0)
	if r.delivery != nil {
		if err := retryDelivery(tx, r.delivery, now); err != nil {
			return err
		}
	} else {
		delta = 1
		patch["handoff_at"], patch["state"], patch["reason"], patch["next_attempt_at"] = nil, "PENDING", "", now
		patch["transport_revision"] = r.TransportRevision + 1
	}
	if err := s.adjust(tx, tenant, r.TargetID, r.ReservedBytes, 1, delta); err != nil {
		return err
	}
	return updated(tx.Table("rule_sink_dispatch").Where("tenant_id=? AND id=? AND released_at IS NOT NULL",
		tenant, r.ID).Updates(patch))
}

func checkSequence(tx *gorm.DB, tenant string, r *receipt) error {
	var valid bool
	err := found(tx.Raw(`SELECT d.sequence_no=r.sequence_no FROM rule_sink_dispatch d JOIN rule_sink_runtime r
        ON r.tenant_id=d.tenant_id AND r.target_id=d.target_id WHERE d.tenant_id=? AND d.id=?`,
		tenant, r.ID).Scan(&valid))
	if err != nil {
		return err
	}
	if !valid {
		return biz.ErrState
	}
	return nil
}

func retryDelivery(tx *gorm.DB, row *deliveryRow, now time.Time) error {
	d := row.domain()
	if err := d.Retry(now); err != nil {
		return err
	}
	return updated(tx.Exec(`UPDATE rule_delivery SET state=?,reason=?,result_revision=?,next_attempt_at=?,
        updated_at=?,updated_by=? WHERE tenant_id=? AND id=? AND result_revision=? AND state='FAILED'`,
		d.State, d.Reason, d.Revision, d.NextAttempt, now, system, row.TenantID, d.ID, row.Revision))
}
