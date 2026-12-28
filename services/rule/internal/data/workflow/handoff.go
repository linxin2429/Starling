package workflow

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/idgen"
)

type pendingSignal struct {
	ID, CursorID, ObjectType, ObjectID, StateEpoch, MembershipSegmentID string
	TupleDigest, DedupValues                                            []byte
	Compatible                                                          bool
}

// TransferReviews 在封存事务持有策略头排他锁时转移尚未编号的动作。
// 沿用原动作身份并使旧租约立即失效。实际分配序号仍要复核活动状态和有效授权。
func TransferReviews(
	ctx context.Context, tx *gorm.DB, tenant, policy string, prev, next int64, grant string, at time.Time,
) error {
	tx = tx.WithContext(ctx)
	for {
		var rows []pendingSignal
		err := tx.Raw(`SELECT a.id,c.id AS cursor_id,c.object_type,c.object_id,c.state_epoch,
   c.membership_segment_id,c.tuple_digest,c.dedup_values,COALESCE(f.compatible,false) AS compatible
   FROM rule_action a JOIN rule_signal_cursor c ON c.tenant_id=a.tenant_id AND c.id=a.review_cursor_id
   LEFT JOIN rule_signal_fence f ON f.tenant_id=c.tenant_id AND f.policy_id=c.policy_id AND f.revision=?
     AND f.object_type=c.object_type AND f.object_id=c.object_id AND f.tuple_digest=c.tuple_digest
     AND f.dedup_values=c.dedup_values AND f.state_epoch=c.state_epoch
   WHERE c.tenant_id=? AND c.policy_id=? AND c.policy_revision=?
   ORDER BY a.id LIMIT 500 FOR UPDATE OF a`, next, tenant, policy, prev).Scan(&rows).Error
		if err != nil {
			return err
		}
		for i := range rows {
			if err := rows[i].transfer(tx, tenant, policy, next, grant, at); err != nil {
				return err
			}
		}
		if len(rows) < 500 {
			return nil
		}
	}
}

func (r pendingSignal) transfer(tx *gorm.DB, tenant, policy string, revision int64, grant string, at time.Time) error {
	var cursor string
	cause := "EVIDENCE_EXPIRED"
	if r.Compatible {
		err := one(tx.Raw(`INSERT INTO rule_signal_cursor(id,tenant_id,policy_id,policy_revision,object_type,object_id,
    tuple_digest,dedup_values,state_epoch,signal_seq,grant_id,membership_segment_id,created_at,updated_at)
    VALUES (?,?,?,?,?,?,?,?,?,0,?,?,?,?)
 ON CONFLICT (tenant_id,policy_id,policy_revision,object_type,object_id,tuple_digest)
    DO UPDATE SET updated_at=excluded.updated_at
    WHERE rule_signal_cursor.dedup_values=excluded.dedup_values AND rule_signal_cursor.state_epoch=excluded.state_epoch
    RETURNING id`, idgen.New(), tenant, policy, revision, r.ObjectType, r.ObjectID, r.TupleDigest, r.DedupValues,
			r.StateEpoch, grant, nullID(r.MembershipSegmentID), at, at).Scan(&cursor))
		if err != nil {
			return err
		}
		cause = ""
	}
	return one(tx.Exec(`UPDATE rule_action SET review_cursor_id=?,prepare_failure=?,updated_at=?,
    lease=lease+1,lease_until=NULL,next_attempt_at=? WHERE tenant_id=? AND id=? AND review_cursor_id=? AND NOT armed`,
		nullID(cursor), cause, at, at, tenant, r.ID, r.CursorID))
}
