package sink

import (
	"bytes"
	"context"
	"encoding/hex"
	"time"

	"github.com/linxin2429/Starling/pkg/mq"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/inbox"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

// 发布确认与首次接管均持有该动作短锁，组登录不需要取得工作意图的写权限。
func serialize(tx *gorm.DB, tenant, action string) error {
	return db.MapError(tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended(?,0))", tenant+"/sink/"+action).Error)
}

type pointerRow struct {
	ID, GroupName, TargetID, State                                                                       string
	TargetRevision, RouteRevision, SequenceNo, SendEpoch, ReplayCount, TransportRevision, PolicyRevision int64
	WireDigest                                                                                           []byte
	Deadline, ReleasedAt                                                                                 time.Time
	IsQueryable, IsDeduplicated                                                                          bool
}

func (r *pointerRow) valid(p biz.Pointer, route biz.Route) bool {
	return p.Sequence > 0 && p.Dispatch == r.ID && p.Target == r.TargetID && p.Revision == r.TargetRevision &&
		p.Group == r.GroupName && p.Group == route.Group && p.Route == r.RouteRevision && p.Route == route.Revision &&
		r.PolicyRevision == route.PolicyRevision && p.Replay <= r.ReplayCount &&
		p.Replay >= 0 && bytes.Equal(p.Digest[:], r.WireDigest)
}

// Accept 在同一个事务内核对原始字节、受权补偿代次和归属，再登记唯一接管证据。
func (w *Work) Accept(ctx context.Context, p biz.Pointer) error {
	return w.tx(ctx, p.Tenant, func(ctx context.Context, tx *gorm.DB) error {
		if err := serialize(tx, p.Tenant, p.Action); err != nil {
			return err
		}
		var r pointerRow
		err := found(tx.Raw(`SELECT id,group_name,target_id,target_revision,state,route_revision,policy_revision,
            wire_digest,send_epoch,sequence_no,replay_count,deadline,released_at,is_queryable,is_deduplicated,
            transport_revision FROM rule_sink_dispatch WHERE tenant_id=? AND action_id=?`,
			p.Tenant, p.Action).Scan(&r))
		if err != nil {
			return err
		}
		if !r.valid(p, w.Registry[p.Tenant]) {
			return biz.ErrDenied
		}
		if p.Replay > 0 {
			if err := r.checkReplay(tx, p); err != nil {
				return err
			}
		}
		now := w.now()
		if !r.ReleasedAt.IsZero() || !now.Before(r.Deadline) || terminal(r.State) {
			return nil
		}
		mid, err := idgen.Parse(p.Action)
		if err != nil {
			return biz.ErrDenied
		}
		owner := "rule-sink-" + p.Group
		fresh, err := inbox.MarkTx(ctx, tx, owner, mid)
		if err != nil {
			return db.MapError(err)
		}
		if !fresh {
			var id string
			return found(tx.Raw("SELECT id FROM rule_delivery WHERE tenant_id=? AND action_id=?",
				p.Tenant, p.Action).Scan(&id))
		}
		return updated(tx.Table("rule_delivery").Create(map[string]any{
			"id": idgen.NewString(), "tenant_id": p.Tenant, "group_name": p.Group, "route_revision": p.Route,
			"target_id": p.Target, "target_revision": p.Revision, "action_id": p.Action, "send_epoch": r.SendEpoch,
			"sequence_no": r.SequenceNo, "stream_seq": p.Sequence, "state": biz.Ready, "reason": "",
			"result_revision": max(int64(2), r.TransportRevision+1), "write_count": 0,
			"query_count": 0, "delay_count": 0,
			"has_unresolved": false, "is_manual_query": false, "is_queryable": r.IsQueryable,
			"is_deduplicated": r.IsDeduplicated, "deadline": r.Deadline, "next_attempt_at": now, "lease_generation": 0,
			"purpose": "", "created_at": now, "updated_at": now, "created_by": owner, "updated_by": owner,
		}))
	})
}

func terminal(state string) bool {
	switch state {
	case biz.Failed, biz.Canceled, biz.Expired, biz.Succeeded:
		return true
	default:
		return false
	}
}

func (r *pointerRow) checkReplay(tx *gorm.DB, p biz.Pointer) error {
	tenant, err := idgen.Parse(p.Tenant)
	if err != nil {
		return biz.ErrDenied
	}
	target, err := idgen.Parse(p.Target)
	if err != nil {
		return biz.ErrDenied
	}
	var approved bool
	err = found(tx.Raw(`SELECT EXISTS(SELECT 1 FROM rule_replay
        WHERE tenant_id=? AND original_mid=? AND replay_no=? AND subject=? AND wire_digest=?
        AND policy_revision=? AND status IN ('PENDING','CONFIRMED','EXPIRED'))`,
		p.Tenant, p.Action, p.Replay, mq.SinkSubject(tenant, target),
		hex.EncodeToString(p.Digest[:]), r.PolicyRevision).Scan(&approved))
	if err != nil {
		return err
	}
	if !approved {
		return biz.ErrDenied
	}
	return nil
}
