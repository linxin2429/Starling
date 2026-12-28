// Package workflowwire 共用规则入站和权威查询的协议校验，避免两条恢复路径采信不同事实。
package workflowwire

import (
	"crypto/sha256"
	"time"
	"uuid"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func invalid() error {
	return errorx.InvalidArgument(errorx.ReasonInvalidArgument, "规则输入信封或字段不一致")
}

// ID 核实标准小写 UUID 的非空业务身份。
func ID(raw string) bool {
	v, err := uuid.Parse(raw)
	return err == nil && v != uuid.Nil() && v.String() == raw
}

// Optional 明确区分没有时间证据和 Unix 纪元。
func Optional(v *timestamppb.Timestamp) time.Time {
	if !v.IsValid() {
		return time.Time{}
	}
	return v.AsTime()
}

// Domain 只接受已声明的来源、聚合类型和精确载荷。
func Domain(d *eventv1.DomainEvent, source, kind, event string) bool {
	return ID(d.GetId()) && ID(d.GetTenantId()) && ID(d.GetAggregateId()) && d.GetSource() == source &&
		d.GetType() == source+"."+kind+"."+event && d.GetAggregateType() == kind &&
		d.GetOccurTime().IsValid() && d.GetActor() != nil && d.GetPayload() != nil
}

// Alarm 校验实例身份、聚合修订、连续序号和原因果。补查和消息路径共用同一原始事件编号。
func Alarm(d *eventv1.DomainEvent, raw []byte) (wf.Input, error) {
	var c alarmv1.InstanceChanged
	if !Domain(d, "alarm", "instance", "changed") || d.GetPayload().UnmarshalTo(&c) != nil ||
		c.GetAlarmId() != d.GetAggregateId() || c.GetRevision() != d.GetAggregateVersion() || c.GetRevision() < 1 ||
		c.GetAlarmChangeSeq() < 1 || c.GetPolicyRevision() < 1 || !ID(c.GetPolicyId()) || !ID(c.GetMid()) {
		return wf.Input{}, invalid()
	}
	if len(raw) == 0 {
		var err error
		raw, err = proto.MarshalOptions{Deterministic: true}.Marshal(d)
		if err != nil {
			return wf.Input{}, err
		}
	}
	in := wf.Input{
		Consumer: "rule-alarm-apply", AlarmSeq: c.GetAlarmChangeSeq(), AlarmID: c.GetAlarmId(),
		AlarmActionID: c.GetActionId(),
		Digest:        sha256.Sum256(raw), Raw: raw, Suppressed: suppressed(&c),
		Envelope: ruleengine.Envelope{
			TenantID: d.GetTenantId(), MID: d.GetId(), RootMID: c.GetRootMid(), CausationMID: c.GetCausationMid(),
			Hop: int(c.GetHop()), Source: ruleengine.Alarm, State: c.GetChange(), Revision: c.GetRevision(),
			PolicyID: c.GetPolicyId(), EventTime: d.GetOccurTime().AsTime(), ReceiveTime: d.GetOccurTime().AsTime(),
			Fields: map[string]ruleengine.Reading{
				"level": {Value: ruleengine.Value{Type: ruleengine.Int, Int: int64(c.GetLevel())}, Complete: true},
			},
		},
	}
	if err := alarmObject(&in, c.GetObject()); err != nil {
		return wf.Input{}, err
	}
	return in, nil
}

func suppressed(c *alarmv1.InstanceChanged) bool {
	if c.GetDisposition() == "SILENCED" || c.GetDisposition() == "INHIBITED" {
		return true
	}
	switch c.GetChange() {
	case "RAISED", "ACKNOWLEDGED", "HANDLING", "CLEARED", "CLOSED", "RESUMED":
		return false
	default:
		return true
	}
}

func alarmObject(in *wf.Input, o *alarmv1.AlarmObject) error {
	if d := o.GetDevice(); d != nil && ID(d.GetDeviceId()) && ID(d.GetProductId()) {
		in.ObjectType = "DEVICE"
		in.Envelope.DeviceID = d.GetDeviceId()
		in.Envelope.ProductID = d.GetProductId()
		in.Envelope.ObjectID = d.GetDeviceId()
		return nil
	}
	if p := o.GetPlatform(); p != nil && ID(p.GetSubjectId()) {
		in.ObjectType = "PLATFORM"
		in.Envelope.ObjectID = p.GetSubjectId()
		return nil
	}
	return invalid()
}
