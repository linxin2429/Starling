package sink

import (
	"context"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"strconv"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/types/known/structpb"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/mq"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

// BindStreams 在启动时只读取本组流元数据，固化流创建身份防止重建后误认同一序号。
func (s *Store) BindStreams(ctx context.Context, conn *mq.Conn) error {
	lookup := func(ctx context.Context, name string) (*jetstream.StreamInfo, error) {
		stream, err := conn.JetStream().Stream(ctx, name)
		if err != nil {
			return nil, err
		}
		info := stream.CachedInfo()
		if info == nil || info.Config.Name != name || info.Created.IsZero() {
			return nil, biz.ErrUnverified
		}
		return info, nil
	}
	s.StreamBirth = func(ctx context.Context, name string) (int64, error) {
		info, err := lookup(ctx, name)
		if err != nil {
			return 0, err
		}
		return info.Created.UnixNano(), nil
	}
	s.streamAvailable = func(ctx context.Context, r biz.Route) (bool, error) {
		info, err := lookup(ctx, mq.StreamSink+"_"+r.Group)
		if err != nil {
			return false, err
		}
		if r.StreamCreatedNS != info.Created.UnixNano() {
			return false, biz.ErrUnverified
		}
		return streamAvailable(info), nil
	}
	seen := map[string]int64{}
	for tenant, route := range s.Registry {
		if seen[route.Group] == 0 {
			created, err := s.StreamBirth(ctx, mq.StreamSink+"_"+route.Group)
			if err != nil {
				return err
			}
			seen[route.Group] = created
		}
		route.StreamCreatedNS = seen[route.Group]
		s.Registry[tenant] = route
	}
	return nil
}

// 仅在同代工作队列有剩余容量且入站未封存时允许探测恢复。
// 按消息数和字节数分别取半容量，负值表示服务端未限制该项。
func streamAvailable(info *jetstream.StreamInfo) bool {
	low := func(used uint64, maxSize int64) bool {
		if maxSize <= 0 {
			return true
		}
		return used <= uint64((maxSize-1)/2)
	}
	c := &info.Config
	return !c.Sealed && c.Retention == jetstream.WorkQueuePolicy && c.Discard == jetstream.DiscardNew &&
		c.DiscardNewPerSubject && low(info.State.Msgs, c.MaxMsgs) && low(info.State.Bytes, c.MaxBytes)
}

// Repair 仅在获准的丢失证明与原意图完全一致时分配一个补偿编号。
// 网络重试沿用该编号。已经执行的审批不会因进程重启再次分配。
func (s *Store) Repair(ctx context.Context, a biz.Repair) error {
	r := s.Registry[a.Tenant]
	if !a.Valid(r) || a.StreamCreatedNS != r.StreamCreatedNS || s.StreamBirth == nil || !a.Current(s.now()) ||
		!biz.Allowed(s.External, a.Tenant, biz.Send) {
		return biz.ErrDenied
	}
	done, err := s.repaired(ctx, a)
	if err != nil || done {
		return err
	}
	if err := s.checkStream(ctx, a.Stream, a.StreamCreatedNS); err != nil {
		return err
	}
	if err := s.Prepare(ctx, a.Tenant); err != nil {
		return err
	}
	start := s.now()
	until, err := s.Authority.AuthorizeAction(ctx, a.Tenant, a.ActionID)
	if err != nil {
		return err
	}
	return s.admit(ctx, a, minTime(until, start.Add(time.Second)))
}

func (s *Store) checkStream(ctx context.Context, name string, expected int64) error {
	if s.StreamBirth == nil || expected <= 0 {
		return biz.ErrDenied
	}
	birth, err := s.StreamBirth(ctx, name)
	if err != nil {
		return err
	}
	if birth != expected {
		return biz.ErrUnverified
	}
	return nil
}

func (s *Store) repaired(ctx context.Context, a biz.Repair) (bool, error) {
	var done bool
	err := s.tx(ctx, a.Tenant, func(_ context.Context, tx *gorm.DB) error {
		return found(tx.Raw(`SELECT EXISTS(SELECT 1 FROM rule_replay WHERE tenant_id=?
            AND id=? AND original_mid=? AND wire_digest=? AND policy_revision=? AND reason='SINK_MISSING')`,
			a.Tenant, a.ApprovalID, a.ActionID, a.WireDigest, a.PolicyRevision).Scan(&done))
	})
	return done, err
}

func minTime(x, y time.Time) time.Time {
	if x.Before(y) {
		return x
	}
	return y
}

func (s *Store) admit(ctx context.Context, a biz.Repair, until time.Time) error {
	return s.tx(ctx, a.Tenant, func(ctx context.Context, tx *gorm.DB) error {
		now := s.now()
		var id string
		err := found(tx.Raw(`SELECT id FROM rule_action WHERE tenant_id=? AND id=? AND kind='SINK'
            AND status='WAITING' AND deadline_at>? AND (lease_until IS NULL OR lease_until<=?)
            AND retry_id IS NULL AND downstream_revision=0 AND accepted_at IS NULL FOR UPDATE SKIP LOCKED`,
			a.Tenant, a.ActionID, now, now).Scan(&id))
		if err != nil {
			return err
		}
		if err := serialize(tx, a.Tenant, a.ActionID); err != nil {
			return err
		}
		p, err := s.repairIntent(tx, a, now)
		if err != nil {
			return err
		}
		if !a.Current(s.now()) || !s.now().Before(until) {
			return biz.ErrDenied
		}
		if err := s.recordReplay(ctx, tx, a, p, now); err != nil {
			return err
		}
		if !a.Current(s.now()) || !s.now().Before(until) || !biz.Allowed(s.External, a.Tenant, biz.Send) {
			return biz.ErrDenied
		}
		return updated(tx.Exec(`UPDATE rule_sink_dispatch SET state='PENDING',publish_seq=0,published_at=NULL,
            replay_count=replay_count+1,has_uncertain=true,next_attempt_at=?,updated_at=?,updated_by=?
            WHERE tenant_id=? AND id=? AND replay_count=? AND publish_seq=? AND state='PUBLISHED'`,
			now, now, system, a.Tenant, p.ID, p.ReplayCount, a.PublishSeq))
	})
}

func (s *Store) repairIntent(tx *gorm.DB, a biz.Repair, now time.Time) (*publishing, error) {
	var p publishing
	checked := time.UnixMilli(a.CheckedAtMS)
	err := found(tx.Raw(`SELECT id,tenant_id,group_name,action_id,target_id,target_revision,send_epoch,
        trace_parent,wire,wire_digest,event_time,deadline,replay_count,policy_revision,route_revision,stream_created_ns
        FROM rule_sink_dispatch f WHERE f.tenant_id=? AND f.action_id=? AND f.state='PUBLISHED'
        AND f.group_name=? AND f.route_revision=? AND f.policy_revision=? AND f.publish_seq=?
        AND f.stream_created_ns=? AND encode(f.wire_digest,'hex')=? AND f.published_at<=?
        AND f.retry_id IS NULL AND f.handoff_at IS NULL AND f.payload_cipher IS NOT NULL
        AND f.released_at IS NULL AND f.deadline>? AND (f.lease_until IS NULL OR f.lease_until<=?)
        AND NOT EXISTS (SELECT 1 FROM rule_delivery d WHERE d.tenant_id=f.tenant_id AND d.action_id=f.action_id)
        FOR UPDATE OF f SKIP LOCKED`, a.Tenant, a.ActionID, s.Registry[a.Tenant].Group,
		a.RouteRevision, a.PolicyRevision, a.PublishSeq, a.StreamCreatedNS, a.WireDigest, checked.Add(-time.Minute),
		now, now).Scan(&p))
	if err != nil {
		return nil, err
	}
	t, err := s.active(tx, a.Tenant, p.TargetID, p.TargetRevision)
	if err != nil {
		return nil, err
	}
	if t.SendEpoch != p.SendEpoch {
		return nil, biz.ErrState
	}
	return &p, nil
}

func (s *Store) recordReplay(ctx context.Context, tx *gorm.DB, a biz.Repair, p *publishing, now time.Time) error {
	original := *p
	original.ReplayCount = 0
	msg, err := s.message(ctx, &original)
	if err != nil {
		return err
	}
	headers, err := json.Marshal(msg.Header, json.Deterministic(true))
	if err != nil {
		return biz.ErrCorrupt.WithCause(err)
	}
	proof, err := repairProof(a, p.ReplayCount+1)
	if err != nil {
		return err
	}
	id, err := s.Audit.RecordID(ctx, tx, audit.Entry{
		TenantID: a.Tenant, Entity: "sink", Action: "repair", ResourceType: "rule.iot/RuleSink",
		ResourceName: "ruleSinks/" + p.TargetID, Actor: new(audit.SystemActor("rule")), New: proof,
	})
	if err != nil {
		return err
	}
	return updated(tx.Table("rule_replay").Create(map[string]any{
		"id": a.ApprovalID, "tenant_id": a.Tenant, "original_mid": a.ActionID, "replay_no": p.ReplayCount + 1,
		"subject": msg.Subject, "headers": headers, "payload": msg.Data, "wire_digest": a.WireDigest,
		"policy_revision": p.PolicyRevision, "reason": "SINK_MISSING", "audit_id": id, "deadline_at": p.Deadline,
		"status": "PENDING", "next_attempt_at": now, "created_at": now, "updated_at": now,
	}))
}

func repairProof(a biz.Repair, n int64) (*structpb.Struct, error) {
	return structpb.NewStruct(map[string]any{
		"approval_id": a.ApprovalID, "inspector": a.Inspector, "approver": a.Approver, "action_id": a.ActionID,
		"stream": a.Stream, "stream_created_ns": strconv.FormatInt(a.StreamCreatedNS, 10),
		"publish_seq": strconv.FormatInt(a.PublishSeq, 10), "replay_no": n, "route_revision": a.RouteRevision,
		"policy_revision": a.PolicyRevision, "wire_digest": a.WireDigest, "missing_digest": a.MissingDigest,
		"dlq_digest": a.DLQDigest, "pg_digest": a.PGDigest, "checked_at_ms": a.CheckedAtMS,
		"approved_at_ms": a.ApprovedAtMS, "expires_at_ms": a.ExpiresAtMS,
	})
}

func (p *publishing) checkReplay(tx *gorm.DB) error {
	var exists bool
	err := found(tx.Raw(`SELECT EXISTS(SELECT 1 FROM rule_replay WHERE tenant_id=? AND original_mid=?
        AND replay_no=? AND wire_digest=? AND payload=? AND status='PENDING' AND policy_revision=?
        AND deadline_at=? AND reason='SINK_MISSING')`, p.TenantID, p.ActionID, p.ReplayCount,
		hex.EncodeToString(p.WireDigest), p.Wire, p.PolicyRevision, p.Deadline).Scan(&exists))
	if err != nil {
		return err
	}
	if !exists {
		return biz.ErrCorrupt
	}
	return nil
}

func (p *publishing) updateReplay(tx *gorm.DB, result string, now time.Time, next any) error {
	if p.ReplayCount == 0 {
		return nil
	}
	var confirmed *time.Time
	status := "PENDING"
	switch result {
	case "ok":
		status, confirmed = "CONFIRMED", &now
	case "expired":
		status = "EXPIRED"
	}
	return updated(tx.Exec(`UPDATE rule_replay SET status=?,next_attempt_at=?,confirmed_at=?,updated_at=?
        WHERE tenant_id=? AND original_mid=? AND replay_no=? AND status='PENDING'`,
		status, next, confirmed, now, p.TenantID, p.ActionID, p.ReplayCount))
}

func (p *Pool) repair(ctx context.Context) {
	for i := range p.publisher.Repairs {
		a := &p.publisher.Repairs[i]
		if !a.Current(p.clock.Now()) || ctx.Err() != nil {
			continue
		}
		job, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := p.publisher.Repair(job, *a)
		cancel()
		if !errors.Is(err, biz.ErrNotFound) {
			p.warn(ctx, "repair", err)
		}
	}
}
