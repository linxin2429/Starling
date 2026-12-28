package workflow

import (
	"context"
	"crypto/sha256"
	"slices"
	"time"

	"buf.build/go/protovalidate"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gorm.io/gorm"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func (s *Store) sequence(tx *gorm.DB, a *wf.Action, at time.Time, increment int64) error {
	d := a.Dispatch
	tuple, err := encode(a.Evidence.DedupValues)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(tuple)
	var row struct {
		ID        string
		SignalSeq int64
	}
	err = one(tx.Raw(`INSERT INTO rule_signal_cursor(id,tenant_id,policy_id,policy_revision,object_type,object_id,
            tuple_digest,dedup_values,state_epoch,signal_seq,grant_id,membership_segment_id,created_at,updated_at)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT (tenant_id,policy_id,policy_revision,object_type,object_id,
        tuple_digest)
        DO UPDATE SET signal_seq=rule_signal_cursor.signal_seq+excluded.signal_seq,state_epoch=excluded.state_epoch,
        grant_id=excluded.grant_id,
            membership_segment_id=excluded.membership_segment_id,updated_at=excluded.updated_at
            WHERE rule_signal_cursor.dedup_values=excluded.dedup_values
        RETURNING id,signal_seq`, s.id(), d.TenantID, d.DestinationID, d.TargetRevision, d.ObjectType, d.ObjectID,
		sum[:], tuple, nullID(a.Evidence.StateEpoch), increment, nullID(d.Grant.ID), nullID(d.MembershipSegmentID), at,
		at).Scan(&row))
	if err != nil {
		return err
	}
	if increment == 0 {
		return one(tx.Exec("UPDATE rule_action SET review_cursor_id=? WHERE tenant_id=? AND id=?",
			row.ID, d.TenantID, d.ActionID))
	}
	a.Evidence.Sequence = row.SignalSeq
	a.Wire, err = marshalSignal(a)
	if err != nil {
		return err
	}
	return one(tx.Exec(`INSERT INTO rule_alarm_signal(id,tenant_id,cursor_id,signal_seq,action_id,
        request_id,signal,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?)`,
		s.id(), d.TenantID, row.ID, row.SignalSeq, d.ActionID, d.RequestID, a.Wire, at, at))
}

func (s *Store) signal(tx *gorm.DB, a *wf.Action, at time.Time) error {
	return s.sequence(tx, a, at, 1)
}

func optionalTime(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

func marshalSignal(a *wf.Action) ([]byte, error) {
	d, ev := a.Dispatch, a.Evidence
	g := d.Grant
	perms := slices.Clone(g.Permissions)
	slices.Sort(perms)
	msg := &alarmv1.AlarmSignal{
		TenantId: d.TenantID, ActionId: d.ActionID, PolicyId: d.DestinationID, PolicyRevision: d.TargetRevision,
		BindingId: d.BindingID, VersionId: d.VersionID, SignalSeq: ev.Sequence, DedupValues: ev.DedupValues,
		Signal: alarmv1.SignalKind(alarmv1.SignalKind_value["SIGNAL_KIND_"+a.Intent.Signal]),
		Mid:    d.InputMID, RootMid: d.RootMID, CausationMid: d.CausationMID, Hop: d.Hop,
		EventTime:   optionalTime(d.EventTime),
		ReceiveTime: optionalTime(ev.Received),
		GrantRef: &alarmv1.AlarmGrantRef{
			AuthorizerId: g.AuthorizerID, GrantId: g.ID, TenantEpoch: g.TenantEpoch, PrincipalEpoch: g.PrincipalEpoch,
			GrantEpoch: g.GrantEpoch, RequiredPermissions: slices.Compact(perms),
		},
		Evidence: &alarmv1.AlarmEvidence{
			Kind: alarmv1.AlarmKind(alarmv1.AlarmKind_value["ALARM_KIND_"+ev.Kind]), Identifier: ev.Identifier,
			Unit:      ev.Unit,
			FirstTime: optionalTime(ev.First), LastTime: optionalTime(ev.Last), SampleCount: ev.Count,
			MaxGap: durationpb.New(time.Duration(ev.MaxGapMillis) * time.Millisecond), Deadline: optionalTime(ev.Due),
			Watermark: optionalTime(ev.Watermark), Reason: a.Intent.Signal, Reference: d.ExecutionID,
		},
	}
	if d.ObjectType == "PLATFORM" {
		msg.Object = &alarmv1.AlarmObject{Target: &alarmv1.AlarmObject_Platform{Platform: &alarmv1.AlarmPlatform{
			SubjectId: d.ObjectID, Kind: ev.SecurityKind, Scope: ev.Scope, Source: ev.Source,
		}}}
	} else {
		msg.ScopeRevision = d.ScopeRevision
		msg.MembershipSegmentId = d.MembershipSegmentID
		msg.Object = &alarmv1.AlarmObject{Target: &alarmv1.AlarmObject_Device{Device: &alarmv1.AlarmDevice{
			DeviceId: d.DeviceID, ProductId: d.ProductID,
		}}}
	}
	if a.Intent.Kind == ruleengine.Signal {
		msg.SceneVersionId = d.VersionID
		msg.ActionNode = d.NodeID
	}
	if proto.Size(msg) > 16<<10 || proto.Size(msg.Evidence) > 4<<10 {
		return nil, corrupt()
	}
	if err := protovalidate.Validate(msg); err != nil {
		return nil, err
	}
	return proto.MarshalOptions{Deterministic: true}.Marshal(msg)
}

// Signal 在原序号游标上校验完整类型化元组，绝不以摘要冲突生成跳过占位。
func (s *Store) Signal(ctx context.Context, k wf.SignalKey) (wf.SignalRecord, error) {
	tuple, err := encode(k.DedupValues)
	if err != nil {
		return wf.SignalRecord{}, err
	}
	sum := sha256.Sum256(tuple)
	var r wf.SignalRecord
	err = s.transaction(ctx, k.TenantID, func(_ context.Context, tx *gorm.DB) error {
		q := tx.Raw(`SELECT a.request_id,a.action_id,a.signal,a.skipped,a.reason FROM rule_signal_cursor c
            JOIN rule_alarm_signal a ON a.tenant_id=c.tenant_id AND a.cursor_id=c.id
            WHERE c.tenant_id=? AND c.policy_id=? AND c.policy_revision=? AND c.object_type=? AND c.object_id=?
              AND c.tuple_digest=? AND c.dedup_values=? AND a.signal_seq=?`, k.TenantID, k.PolicyID, k.PolicyRevision,
			k.ObjectType, k.ObjectID, sum[:], tuple, k.Sequence).Scan(&r)
		if q.Error != nil {
			return q.Error
		}
		if q.RowsAffected == 0 {
			return missing()
		}
		return nil
	})
	return r, err
}
