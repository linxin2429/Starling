package data

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/contract"
	"github.com/linxin2429/Starling/services/alarm/internal/observe"
)

func (r *Repository) nextSequence(ctx context.Context) (int64, error) {
	tid, now := tenantID(ctx), r.now()
	var seq int64
	err := r.tx(ctx).Raw(`INSERT INTO alarm_change_counter AS c
	(id,tenant_id,last_seq,earliest_seq,created_at,updated_at,created_by,updated_by)
	VALUES(?,?,1,1,?,?,?,?) ON CONFLICT(tenant_id)
	DO UPDATE SET last_seq=c.last_seq+1,updated_at=excluded.updated_at RETURNING last_seq`,
		r.id(), tid, now, now, system, system).Row().Scan(&seq)
	r.Metrics.CounterLock(ctx, "wait", r.now().Sub(now))
	return seq, err
}

func actor(ctx context.Context) *eventv1.Actor {
	p, ok := principal.From(ctx)
	if !ok {
		return &eventv1.Actor{Type: commonv1.PrincipalType(principal.TypeService), Id: "alarm"}
	}
	return &eventv1.Actor{Type: commonv1.PrincipalType(p.Type), Id: p.ID}
}

func instanceBody(ctx context.Context, id uuid.UUID, seq int64, c biz.Change) ([]byte, error) {
	i, rec := &c.Incident, &c.Record
	change := &alarmv1.InstanceChanged{
		AlarmId: i.ID, Revision: i.Revision, AlarmChangeSeq: seq, PolicyId: i.PolicyID,
		PolicyRevision: i.LastSignalRevision,
		Object:         contract.Object(i.Object), State: alarmv1.AlarmState(i.State),
		Level: i.Level, Change: rec.Change,
		Disposition: i.Disposition, ActionId: rec.ActionID, Mid: rec.Cause.Mid, RootMid: rec.Cause.RootMid,
		CausationMid: rec.Cause.CausationMid, Hop: rec.Cause.Hop,
	}
	inner, err := anypb.New(change)
	if err != nil {
		return nil, fmt.Errorf("alarm: 变更载荷: %w", err)
	}
	outer := &eventv1.DomainEvent{
		Id: id.String(), Type: "alarm.instance.changed", Source: "alarm", TenantId: tenantID(ctx),
		AggregateType: "instance", AggregateId: i.ID, AggregateVersion: i.Revision,
		OccurTime: contract.Stamp(rec.CreatedAt), Actor: actor(ctx), Payload: inner,
	}
	body, err := proto.MarshalOptions{Deterministic: true}.Marshal(outer)
	if err != nil {
		return nil, fmt.Errorf("alarm: 实例事件编码: %w", err)
	}
	return body, nil
}

// PublishChange 在业务校验全部完成后分配连续号，并复用完全相同的事件字节写入变更表和发件箱。
func (r *Repository) PublishChange(ctx context.Context, c biz.Change) error {
	seq, err := r.nextSequence(ctx)
	if err != nil {
		return err
	}
	at := r.now()
	afterCommit(ctx, func(ctx context.Context) { r.Metrics.CounterLock(ctx, "hold", r.now().Sub(at)) })
	id := idgen.NewV7At(c.Record.CreatedAt)
	body, err := instanceBody(ctx, id, seq, c)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(body)
	row := r.fields(ctx, system)
	row["event_id"], row["alarm_id"], row["revision"] = id, c.Incident.ID, c.Incident.Revision
	row["alarm_change_seq"], row["body"], row["digest"] = seq, body, digest[:]
	if err := r.tx(ctx).Table("alarm_instance_change").Create(row).Error; err != nil {
		return err
	}
	return r.Writer.Add(ctx, r.tx(ctx), mq.Event{
		Subject: mq.DomainSubject("alarm", "instance", "changed"), Type: "iot.alarm.instance.changed.v1",
		ID: id, Tenant: uuid.MustParse(tenantID(ctx)), Time: c.Record.CreatedAt, Data: body,
	})
}

// ChangeBounds 共享锁保护分页期间所需的可读前缀，空租户返回 [1,0]。
func (r *Repository) ChangeBounds(ctx context.Context) (biz.Changes, error) {
	var v biz.Changes
	err := r.tx(ctx).Raw("SELECT earliest_seq,last_seq FROM alarm_change_counter WHERE tenant_id=? FOR SHARE",
		tenantID(ctx)).Row().Scan(&v.Earliest, &v.Last)
	if errors.Is(err, sql.ErrNoRows) {
		return biz.Changes{Earliest: 1}, nil
	}
	return v, err
}

// ChangeBodies 读取固定上界内的原始事件，每条复核连续性与摘要。
func (r *Repository) ChangeBodies(ctx context.Context, after, through int64) ([][]byte, error) {
	q := r.tx(ctx).Raw(`SELECT alarm_change_seq,body,digest FROM alarm_instance_change
	WHERE tenant_id=? AND alarm_change_seq>? AND alarm_change_seq<=? ORDER BY alarm_change_seq LIMIT 256`,
		tenantID(ctx), after, through)
	next := after + 1
	return collect(q, func(s scanner) ([]byte, error) {
		var seq int64
		var body, digest []byte
		if err := s.Scan(&seq, &body, &digest); err != nil {
			return nil, err
		}
		if seq != next || len(digest) != sha256.Size || sha256.Sum256(body) != [sha256.Size]byte(digest) {
			r.Metrics.Integrity(ctx, "seq")
			return nil, biz.ErrHistory
		}
		next++
		return body, nil
	})
}

// Realtime 在事务提交后只尝试一次实时提示，不能以提示投递成功替代领域事实。
type Realtime struct {
	Publisher *mq.Publisher
	Metrics   *observe.Metrics
}

// Committed 仅发送标识、显示修订和变化类型，不含测点、备注、联系人。
func (p *Realtime) Committed(ctx context.Context, tenant string, c biz.Change) {
	i := &c.Incident
	change := eventv1.AlarmUpdate_Change(eventv1.AlarmUpdate_Change_value["CHANGE_"+c.Record.Change])
	v := &eventv1.AlarmUpdate{
		TenantId: tenant, AlarmId: i.ID, Revision: i.DisplayRevision, DeviceId: i.Object.DeviceID,
		Platform: i.Object.Platform != nil, Change: change, UpdateTime: contract.Stamp(i.UpdatedAt),
	}
	id := uuid.MustParse(tenant)
	ev := mq.Event{
		Subject: mq.RealtimeSubject(id, "alarm"), Type: mq.CETypeAlarmUpdated, ID: idgen.NewV7At(i.UpdatedAt),
		Source: "/iot/alarm", Tenant: id, Time: i.UpdatedAt, Payload: v,
	}
	if err := p.Publisher.PublishCore(ctx, ev); err != nil {
		p.Metrics.RealtimeError(ctx, "alarm")
	}
}
