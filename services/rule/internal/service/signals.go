package service

import (
	"context"
	"slices"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/service/engine"
)

func alarmObject(id, product string, p catalog.Platform) *alarmv1.AlarmObject {
	if p.Kind != "" {
		return &alarmv1.AlarmObject{Target: &alarmv1.AlarmObject_Platform{Platform: &alarmv1.AlarmPlatform{
			Source: p.Source, Kind: p.Kind, Scope: p.Scope, SubjectId: id,
		}}}
	}
	return &alarmv1.AlarmObject{Target: &alarmv1.AlarmObject_Device{Device: &alarmv1.AlarmDevice{
		ProductId: product, DeviceId: id,
	}}}
}

// ListManagedSignalFences 只返回已封存的前代对象，不以空查证充当零序号。
func (s *Service) ListManagedSignalFences(
	ctx context.Context,
	in *rulev1.ListManagedSignalFencesRequest,
) (*rulev1.ListManagedSignalFencesResponse, error) {
	a, err := serviceActor(ctx, in.GetTenantId(), "alarm")
	if err != nil {
		return nil, err
	}
	pg, err := s.cursorWith(s.Pages.Codec(), a, in, in.GetPolicyId(), strconv.FormatInt(in.GetRevision(), 10))
	if err != nil {
		return nil, err
	}
	q := catalog.Query{Actor: a, RuleID: in.GetPolicyId(), AfterID: pg.last, Limit: int(pg.position.FetchSize())}
	rows, old, err := s.Catalog.Fences(ctx, q, in.GetRevision())
	if err != nil {
		return nil, err
	}
	rows, token, err := finish(pg, rows, func(f catalog.Fence) string { return f.ID })
	if err != nil {
		return nil, err
	}
	items := convert(rows, func(f catalog.Fence) *rulev1.ManagedSignalFence {
		return &rulev1.ManagedSignalFence{
			Object: alarmObject(f.ObjectID, f.ProductID, f.Platform), DedupValues: f.Values,
			Compatible: f.Compatible, StateEpoch: f.Epoch, FinalSignalSeq: f.Sequence,
		}
	})
	return &rulev1.ListManagedSignalFencesResponse{Items: items, PreviousRevision: old, NextPageToken: token}, nil
}

// CheckManagedObjects 按请求顺序复核对象的连续成员段和动作授权。
func (s *Service) CheckManagedObjects(
	ctx context.Context,
	in *rulev1.CheckManagedObjectsRequest,
) (*rulev1.CheckManagedObjectsResponse, error) {
	release, err := s.callback(ctx, in.GetTenantId(), "alarm")
	if err != nil {
		return nil, err
	}
	defer release()
	rows, err := s.Catalog.CheckMembers(
		ctx,
		in.GetTenantId(),
		in.GetPolicyId(),
		in.GetRevision(),
		in.GetDeviceIds(),
		in.GetActionIds(),
	)
	if err != nil {
		return nil, err
	}
	items := convert(rows, func(m catalog.MemberProof) *rulev1.ManagedObjectCheck {
		return &rulev1.ManagedObjectCheck{
			DeviceId:            m.DeviceID,
			InScope:             m.Active,
			ScopeRevision:       m.Revision,
			MembershipSegmentId: m.SegmentID,
			Authorized:          m.Allowed,
		}
	})
	return &rulev1.CheckManagedObjectsResponse{Items: items}, nil
}

// GetAlarmSignal 按完整元组和原序号读取未改写的原始信号，即使原动作已被跳过也要保留证据。
func (s *Service) GetAlarmSignal(
	ctx context.Context,
	in *rulev1.GetAlarmSignalRequest,
) (*rulev1.GetAlarmSignalResponse, error) {
	if _, err := serviceActor(ctx, in.GetTenantId(), "alarm"); err != nil {
		return nil, err
	}
	k := workflow.SignalKey{
		TenantID: in.GetTenantId(), PolicyID: in.GetPolicyId(), PolicyRevision: in.GetPolicyRevision(),
		ObjectType: "DEVICE", ObjectID: in.GetObject().GetDevice().GetDeviceId(),
		DedupValues: in.GetDedupValues(), Sequence: in.GetSignalSeq(),
	}
	if p := in.GetObject().GetPlatform(); p != nil {
		k.ObjectType, k.ObjectID = "PLATFORM", p.GetSubjectId()
	}
	rec, err := s.Runtime.GetAlarmSignal(ctx, k)
	if err != nil {
		return nil, err
	}
	var v alarmv1.AlarmSignal
	if err := proto.Unmarshal(rec.Signal, &v); err != nil {
		return nil, catalog.ErrIncomplete
	}
	if k.TenantID != v.GetTenantId() || k.PolicyID != v.GetPolicyId() || k.PolicyRevision != v.GetPolicyRevision() ||
		k.Sequence != v.GetSignalSeq() || !slices.Equal(k.DedupValues, v.GetDedupValues()) ||
		rec.ActionID != v.GetActionId() || !proto.Equal(in.GetObject(), v.GetObject()) {
		return nil, catalog.ErrMissing
	}
	return &rulev1.GetAlarmSignalResponse{Signal: &v, RequestId: rec.RequestID, Skipped: rec.Skipped}, nil
}

func sample(i int, x *alarmv1.AlarmSample) catalog.ManagedSample {
	return catalog.ManagedSample{
		ID: strconv.Itoa(i + 1), DeviceID: x.GetDeviceId(), Identifier: x.GetIdentifier(), Value: x.GetValue(),
		EventTime: x.GetEventTime().AsTime(), ReceiveTime: x.GetReceiveTime().AsTime(), Event: x.GetEvent(),
		Status: x.GetStatus(), Epoch: x.GetEpoch(), Simulated: x.GetSimulated(), Backfill: x.GetBackfill(),
		Parameters: x.GetEventParameters(), Platform: platform(x.GetPlatform()), Limit: x.GetLimit(),
	}
}

// PreviewManagedRule 只在虚拟时间中生成信号，不能提交执行、写入正式窗口或投递动作。
func (s *Service) PreviewManagedRule(
	ctx context.Context,
	in *rulev1.PreviewManagedRuleRequest,
) (*alarmv1.AlarmSimulation, error) {
	p, err := policy(ctx, in, 1, in.GetSpec())
	if err != nil {
		return nil, err
	}
	if err := s.admit(ctx, p.Actor, "trial"); err != nil {
		return nil, err
	}
	samples := make([]catalog.ManagedSample, len(in.GetSamples()))
	for i, x := range in.GetSamples() {
		if x.GetEventTime().CheckValid() != nil || x.GetReceiveTime().CheckValid() != nil {
			return nil, errorx.InvalidField("samples", "请提供样例事件和接收时间")
		}
		samples[i] = sample(i, x)
	}
	sim, err := engine.Simulation(nil, in.GetSimulationInputs())
	if err != nil {
		return nil, errorx.InvalidField("simulation_inputs", "试跑资料无效")
	}
	sim.InputBytes = proto.Size(in)
	out, err := s.Catalog.ManagedTest(ctx, p, samples, sim)
	if err != nil {
		return nil, err
	}
	ret := &alarmv1.AlarmSimulation{Truncated: out.Status == "TRUNCATED"}
	if out.Reason != "" {
		ret.Diagnostics = []string{out.Reason}
	}
	for rIndex := range out.Trace {
		r := &out.Trace[rIndex]
		if r.Kind != "ACTION" || r.Action != string(ruleengine.ManagedSignal) {
			continue
		}
		v := &alarmv1.AlarmSignal{
			TenantId: p.TenantID, PolicyId: p.PolicyID, GrantRef: in.GetGrantRef(),
			Object:    alarmObject(r.Object, p.Selector.ProductID, p.Draft.Managed.Platform),
			Signal:    alarmv1.SignalKind(alarmv1.SignalKind_value["SIGNAL_KIND_"+r.State]),
			EventTime: stamp(r.EventTime), ReceiveTime: stamp(r.EventTime),
			Evidence: &alarmv1.AlarmEvidence{
				Kind:        in.GetSpec().GetKind(),
				Identifier:  p.Template.Identifier,
				Unit:        p.Template.Unit,
				FirstTime:   stamp(r.Evidence.First),
				LastTime:    stamp(r.Evidence.Last),
				SampleCount: r.Evidence.Count,
				Deadline: stamp(
					r.Evidence.Due,
				),
				Watermark:      stamp(r.Evidence.Watermark),
				WindowRevision: r.Evidence.Epoch,
				MaxGap:         durationpb.New(time.Duration(r.Evidence.MaxGapMillis) * time.Millisecond),
			},
		}
		if !r.Evidence.Received.IsZero() {
			v.ReceiveTime = stamp(r.Evidence.Received)
		}
		ret.Signals = append(ret.Signals, v)
	}
	return ret, nil
}
