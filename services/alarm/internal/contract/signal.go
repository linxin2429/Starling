package contract

import (
	"google.golang.org/protobuf/types/known/durationpb"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

// Evidence 将判定证据限制在明确的字段集合。
func Evidence(e biz.Evidence) *v1.AlarmEvidence {
	if e.Kind == 0 {
		return nil
	}
	out := &v1.AlarmEvidence{
		Kind: v1.AlarmKind(e.Kind), Identifier: e.Identifier, FirstTime: Stamp(e.First), LastTime: Stamp(e.Last),
		SampleCount: e.Count, Deadline: Stamp(e.Deadline), Watermark: Stamp(e.Watermark), Reason: e.Reason,
		Unit: e.Unit, WindowRevision: e.WindowRevision, Reference: e.Reference,
	}
	if e.MaxGap != 0 {
		out.MaxGap = durationpb.New(e.MaxGap)
	}
	return out
}

func parseEvidence(p *v1.AlarmEvidence) biz.Evidence {
	return biz.Evidence{
		Kind: biz.Kind(p.GetKind()), Identifier: p.GetIdentifier(), First: Time(p.GetFirstTime()),
		Last:  Time(p.GetLastTime()),
		Count: p.GetSampleCount(), MaxGap: p.GetMaxGap().AsDuration(), Deadline: Time(p.GetDeadline()),
		Watermark: Time(p.GetWatermark()), Reason: p.GetReason(), Unit: p.GetUnit(),
		WindowRevision: p.GetWindowRevision(),
		Reference:      p.GetReference(),
	}
}

// Signal 用于测试的拟信号和规则侧原始动作核验。
func Signal(s biz.Signal) *v1.AlarmSignal {
	return &v1.AlarmSignal{
		TenantId: s.TenantID, ActionId: s.ActionID, PolicyId: s.PolicyID, PolicyRevision: s.PolicyRevision,
		BindingId: s.BindingID, VersionId: s.VersionID, ScopeRevision: s.ScopeRevision,
		MembershipSegmentId: s.SegmentID,
		GrantRef:            Grant(s.Grant), Object: Object(s.Object), DedupValues: s.Values, SignalSeq: s.Sequence,
		Signal: v1.SignalKind(s.Kind), Mid: s.Cause.Mid, RootMid: s.Cause.RootMid, CausationMid: s.Cause.CausationMid,
		Hop: s.Cause.Hop, EventTime: Stamp(s.EventTime), ReceiveTime: Stamp(s.ReceiveTime),
		Evidence:  Evidence(s.Evidence),
		Simulated: s.Simulated, Backfill: s.Backfill, SceneVersionId: s.SceneVersionID, ActionNode: s.ActionNode,
	}
}

// ParseSignal 保留判定时刻、授权代、成员段和原始动作因果。
func ParseSignal(s *v1.AlarmSignal) biz.Signal {
	return biz.Signal{
		TenantID: s.GetTenantId(), ActionID: s.GetActionId(), PolicyID: s.GetPolicyId(),
		PolicyRevision: s.GetPolicyRevision(),
		BindingID:      s.GetBindingId(), VersionID: s.GetVersionId(), ScopeRevision: s.GetScopeRevision(),
		SegmentID: s.GetMembershipSegmentId(), Grant: parseGrant(s.GetGrantRef()), Object: ParseObject(s.GetObject()),
		Values: s.GetDedupValues(), Sequence: s.GetSignalSeq(), Kind: biz.SignalKind(s.GetSignal()),
		Cause: biz.Cause{
			Mid: s.GetMid(), RootMid: s.GetRootMid(),
			CausationMid: s.GetCausationMid(), Hop: s.GetHop(),
		},
		EventTime: Time(s.GetEventTime()), ReceiveTime: Time(s.GetReceiveTime()),
		Evidence:  parseEvidence(s.GetEvidence()),
		Simulated: s.GetSimulated(), Backfill: s.GetBackfill(), SceneVersionID: s.GetSceneVersionId(),
		ActionNode: s.GetActionNode(),
	}
}

// Sample 转换一份明确的试跑输入，保留回填和模拟标记。
func Sample(s biz.Sample) *v1.AlarmSample {
	out := &v1.AlarmSample{
		DeviceId: s.DeviceID, EventTime: Stamp(s.EventTime), ReceiveTime: Stamp(s.ReceiveTime),
		Identifier: s.Identifier,
		Value:      s.Value, Event: s.Event, Status: s.Status, Epoch: s.Epoch,
		Simulated: s.Simulated, Backfill: s.Backfill,
		EventParameters: s.EventParameters, Platform: platform(s.Platform),
	}
	if s.Limit != 0 {
		out.Limit = new(s.Limit)
	}
	return out
}

// ParseSample 将试跑样本转换为领域输入。
func ParseSample(s *v1.AlarmSample) biz.Sample {
	return biz.Sample{
		DeviceID: s.GetDeviceId(), EventTime: Time(s.GetEventTime()), ReceiveTime: Time(s.GetReceiveTime()),
		Identifier: s.GetIdentifier(), Value: s.GetValue(), Event: s.GetEvent(),
		Status: s.GetStatus(), Epoch: s.GetEpoch(),
		Simulated: s.GetSimulated(), Backfill: s.GetBackfill(), EventParameters: s.GetEventParameters(),
		Platform: security(s.GetPlatform()), Limit: s.GetLimit(),
	}
}
