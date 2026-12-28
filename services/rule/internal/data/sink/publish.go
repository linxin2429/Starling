package sink

import (
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"time"

	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

type publishing struct {
	TenantID, GroupName, ID, ActionID, TargetID, TraceParent    string
	LeaseGeneration, ReplayCount, RouteRevision, PolicyRevision int64
	StreamCreatedNS, TargetRevision, SendEpoch                  int64
	Wire, WireDigest                                            []byte
	EventTime, Deadline                                         time.Time
	HasUncertain                                                bool
}

// PublishOne 在一个租户内轮转目标，首发和失应答重投复用相同内容及标识。
// 返回本次轮转位置及白名单结果，空结果表示当前没有工作。
func (s *Store) PublishOne(ctx context.Context, tenant, after string) (string, string, error) {
	if !biz.Allowed(s.External, tenant, biz.Send) {
		return after, "", nil
	}
	p, ok, err := s.nextPublication(ctx, tenant, after)
	if err != nil || !ok {
		return after, "", err
	}
	var ack mq.PubAck
	var result string
	if !s.now().Before(p.Deadline) {
		result = "expired"
	} else {
		ack, result = s.publish(ctx, p)
	}
	err = s.finishPublication(ctx, p, ack, result)
	if s.Metrics != nil {
		label := result
		if err != nil || result == "expired" || result == "busy" {
			label = "error"
		}
		s.Metrics.SinkDispatch(ctx, "publish", label)
	}
	return p.TargetID, result, err
}

func (s *Store) nextPublication(ctx context.Context, tenant, after string) (*publishing, bool, error) {
	var p publishing
	var ok bool
	r := s.Registry[tenant]
	err := s.tx(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		now := s.now()
		var pos any
		if after != "" {
			pos = after
		}
		res := tx.Raw(`SELECT id,tenant_id,group_name,action_id,target_id,trace_parent,wire,wire_digest,event_time,
            deadline,has_uncertain,lease_generation,replay_count,route_revision,policy_revision,stream_created_ns
            FROM rule_sink_dispatch WHERE tenant_id=? AND group_name=? AND handoff_at IS NULL AND publish_seq=0
            AND state='PENDING' AND (next_attempt_at<=? OR deadline<=?) AND (lease_until IS NULL OR lease_until<=?)
            ORDER BY (target_id<=?::uuid),target_id,next_attempt_at,id LIMIT 1 FOR UPDATE SKIP LOCKED`,
			tenant, r.Group, now, now, now, pos).Scan(&p)
		if res.Error != nil {
			return db.MapError(res.Error)
		}
		if res.RowsAffected == 0 {
			return nil
		}
		if p.ReplayCount > 0 {
			if err := p.checkReplay(tx); err != nil {
				return err
			}
		}
		if p.RouteRevision != r.Revision || p.PolicyRevision != r.PolicyRevision ||
			p.StreamCreatedNS != r.StreamCreatedNS {
			return biz.ErrUnverified
		}
		ok = true
		p.LeaseGeneration++
		return updated(tx.Exec(`UPDATE rule_sink_dispatch SET has_uncertain=true,lease_generation=?,lease_until=?,
            updated_at=?,updated_by=? WHERE tenant_id=? AND id=?`,
			p.LeaseGeneration, now.Add(biz.LeasePeriod), now, system, tenant, p.ID))
	})
	return &p, ok, err
}

func (s *Store) publish(ctx context.Context, p *publishing) (mq.PubAck, string) {
	ctx, cancel := context.WithTimeout(ctx, min(2*time.Second, s.Clock.Until(p.Deadline)))
	defer cancel()
	if p.ReplayCount > 0 {
		if err := s.checkStream(ctx, mq.StreamSink+"_"+p.GroupName, p.StreamCreatedNS); err != nil {
			return mq.PubAck{}, "error"
		}
	}
	msg, err := s.message(ctx, p)
	if err != nil {
		return mq.PubAck{}, "error"
	}
	if !biz.Allowed(s.External, p.TenantID, biz.Send) {
		return mq.PubAck{}, "busy"
	}
	ack, err := s.Publisher.PublishMsg(ctx, msg)
	switch {
	case mq.IsSubjectFull(err):
		return mq.PubAck{}, "target_full"
	case mq.IsStreamFull(err):
		return mq.PubAck{}, "stream_full"
	case errors.Is(err, mq.ErrPendingLimit):
		return mq.PubAck{}, "busy"
	case mq.IsNoPubAck(err):
		return mq.PubAck{}, "timeout"
	case err != nil || ack.Stream != mq.StreamSink+"_"+p.GroupName || ack.Sequence == 0 || ack.Sequence > math.MaxInt64:
		return mq.PubAck{}, "error"
	default:
		return ack, "ok"
	}
}

func (s *Store) message(ctx context.Context, p *publishing) (*nats.Msg, error) {
	// 补偿与首次发布只带原意图冻结的父追踪，不把后台任务自己的请求头或 baggage 混入旧消息。
	ctx = baggage.ContextWithoutBaggage(trace.ContextWithSpanContext(ctx, trace.SpanContext{}))
	if p.TraceParent != "" {
		ctx = propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": p.TraceParent})
		if !trace.SpanContextFromContext(ctx).IsValid() {
			return nil, biz.ErrCorrupt
		}
	}
	if p.EventTime.IsZero() || len(p.WireDigest) != 32 || sha256.Sum256(p.Wire) != [32]byte(p.WireDigest) {
		return nil, biz.ErrCorrupt
	}
	tenant, err := idgen.Parse(p.TenantID)
	if err != nil {
		return nil, biz.ErrCorrupt
	}
	target, err := idgen.Parse(p.TargetID)
	if err != nil {
		return nil, biz.ErrCorrupt
	}
	mid, err := idgen.Parse(p.ActionID)
	if err != nil {
		return nil, biz.ErrCorrupt
	}
	msg, err := mq.NewBuilder("rule", s.Clock, nil).Build(ctx, &mq.Event{
		Subject: mq.SinkSubject(tenant, target), Type: mq.CETypeSinkRequested, Tenant: tenant,
		ID: mid, Time: p.EventTime, Data: p.Wire,
	})
	if err != nil {
		return nil, err
	}
	if p.ReplayCount > 0 {
		msg, err = mq.ReplayMessage(msg, p.ReplayCount)
		if err != nil {
			return nil, err
		}
	}
	if msg.Size()-len(msg.Subject) > 4096 {
		return nil, biz.ErrCorrupt
	}
	return msg, nil
}

func (s *Store) finishPublication(ctx context.Context, p *publishing, ack mq.PubAck, result string) error {
	return s.tx(ctx, p.TenantID, func(_ context.Context, tx *gorm.DB) error {
		if err := serialize(tx, p.TenantID, p.ActionID); err != nil {
			return err
		}
		var registered bool
		if err := found(tx.Raw("SELECT EXISTS(SELECT 1 FROM rule_delivery WHERE tenant_id=? AND action_id=?)",
			p.TenantID, p.ActionID).Scan(&registered)); err != nil {
			return err
		}
		now := s.now()
		patch := p.patch(ack, result, registered, now)
		if err := p.updateReplay(tx, result, now, patch["next_attempt_at"]); err != nil {
			return err
		}
		return updated(tx.Table("rule_sink_dispatch").Where(`tenant_id=? AND id=? AND state='PENDING'
            AND lease_generation=? AND lease_until>? AND publish_seq=0 AND handoff_at IS NULL`,
			p.TenantID, p.ID, p.LeaseGeneration, now).Updates(patch))
	})
}

func (p *publishing) patch(ack mq.PubAck, result string, registered bool, now time.Time) map[string]any {
	patch := map[string]any{"lease_until": nil, "updated_at": now, "updated_by": system}
	switch {
	case result == "ok":
		patch["publish_seq"], patch["published_at"], patch["state"] = ack.Sequence, now, "PUBLISHED"
	case result == "expired":
		reason := "PUBLISH_EXPIRED"
		if registered || p.HasUncertain {
			reason = "PUBLISH_UNCONFIRMED"
		}
		patch["state"], patch["reason"] = biz.Expired, reason
		patch["transport_revision"] = gorm.Expr("transport_revision+1")
	case result == "target_full" && !p.HasUncertain && !registered:
		patch["state"], patch["reason"], patch["has_uncertain"] = biz.Failed, "TARGET_QUEUE_FULL", false
		patch["transport_revision"] = gorm.Expr("transport_revision+1")
	default:
		uncertain := p.HasUncertain || registered || result == "timeout" || result == "error"
		patch["has_uncertain"] = uncertain
		patch["next_attempt_at"] = now.Add(biz.Backoff(int32(min(max(1, p.LeaseGeneration), 9))))
	}
	return patch
}

// Backpressure 将分组共享异常写入每个租户自己的预算行，跨副本可见。
// 只有依赖恢复且共享待办回落至低水位后才恢复暂停的租户。
func (s *Store) Backpressure(ctx context.Context, tenant string, degraded bool) error {
	return s.tx(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		var rows []budgetRow
		err := tx.Raw(`SELECT id,scope_kind,pending_count,pending_bytes,publish_count,publish_bytes,
            degraded_at,is_paused FROM rule_sink_budget WHERE tenant_id=? AND group_name=? ORDER BY scope_kind DESC,
            scope_id FOR UPDATE`, tenant, s.Registry[tenant].Group).Scan(&rows).Error
		if err != nil {
			return db.MapError(err)
		}
		share := s.groupShare(tenant)
		for i := range rows {
			b := &rows[i]
			paused := b.IsPaused
			var since *time.Time
			now := s.now()
			switch {
			case degraded:
				since = optional(b.DegradedAt)
				if since == nil {
					since = &now
				}
				paused = paused || b.high(0, 0, share)
			case b.low(share):
				paused = false
			}
			if b.IsPaused == paused && b.DegradedAt.IsZero() == (since == nil) {
				continue
			}
			if err := updated(tx.Exec(`UPDATE rule_sink_budget SET degraded_at=?,is_paused=?,updated_at=?,updated_by=?
                WHERE tenant_id=? AND id=?`, since, paused, now, system, tenant, b.ID)); err != nil {
				return err
			}
		}
		return nil
	})
}

func (b budgetRow) low(share limit) bool {
	l := b.pendingLimit()
	if b.PendingCount*2 >= l.count || b.PendingBytes*2 >= l.size {
		return false
	}
	return b.ScopeKind != "TENANT" || b.PublishCount*2 < share.count && b.PublishBytes*2 < share.size
}

func (s *Store) pressureStatus(ctx context.Context, tenant string) (bool, bool, error) {
	var r struct{ Pending, Paused bool }
	err := s.tx(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		return found(tx.Raw(`SELECT coalesce(bool_or(publish_count>0),false) AS pending,
            coalesce(bool_or(is_paused OR degraded_at IS NOT NULL),false) AS paused
            FROM rule_sink_budget WHERE tenant_id=? AND group_name=?`, tenant, s.Registry[tenant].Group).Scan(&r))
	})
	return r.Pending, r.Paused, err
}
