package service

import (
	"context"

	"google.golang.org/protobuf/proto"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/contract"
)

func policyCmd(ctx context.Context, msg proto.Message, name, method, action string) (biz.Command, error) {
	return namedRequest(ctx, msg, method, "policy", action, "alarmPolicies", name)
}

// BatchUpdateAlarmOverrides 以单次草稿版本更新整个批次。空参数表示恢复继承。
func (s *Server) BatchUpdateAlarmOverrides(ctx context.Context, in *v1.BatchUpdateAlarmOverridesRequest) (
	*v1.BatchUpdateAlarmOverridesResponse, error,
) {
	method := v1.AlarmPolicyService_BatchUpdateAlarmOverrides_FullMethodName
	c, err := policyCmd(ctx, in, in.GetName(), method, "overrides_updated")
	if err != nil {
		return nil, err
	}
	rev, err := revision(ctx, in.GetEtag())
	if err != nil {
		return nil, err
	}
	changes := contract.Map(in.GetOverrides(), contract.ParseOverride)
	p, err := s.Engine.EditConfig(ctx, c, biz.Edit{
		Kind: biz.Policy, Expected: rev,
		Update: func(d *biz.Definition) error {
			values, err := biz.MergeOverrides(d.Spec.Overrides, changes, s.Engine.Config.OverrideLimit)
			if err != nil {
				return err
			}
			d.Spec.Overrides = values
			return nil
		},
	})
	if err != nil {
		return nil, err
	}
	return &v1.BatchUpdateAlarmOverridesResponse{AlarmPolicy: alarmPolicy(p)}, nil
}

// ListAlarmOverrides 返回指定不可变修订或当前草稿的覆盖差异。
func (s *Server) ListAlarmOverrides(ctx context.Context, in *v1.ListAlarmOverridesRequest,
) (*v1.ListAlarmOverridesResponse, error) {
	method := v1.AlarmPolicyService_ListAlarmOverrides_FullMethodName
	c, err := policyCmd(ctx, in, in.GetParent(), method, "read")
	if err != nil {
		return nil, err
	}
	values, err := s.Engine.Overrides(ctx, c, in.GetRevision())
	if err != nil {
		return nil, err
	}
	hash, err := pages(ctx, method, []any{c.ID, in.GetRevision(), values})
	if err != nil {
		return nil, err
	}
	pg, err := s.Pager.Resolve(pagination.Request{PageSize: in.GetPageSize(), PageToken: in.GetPageToken()}, hash)
	if err != nil {
		return nil, err
	}
	start := min(pg.Listing().Offset, int64(len(values)))
	rows, token, err := pagination.Finish(s.Pager, pg, values[start:])
	if err != nil {
		return nil, err
	}
	return &v1.ListAlarmOverridesResponse{
		AlarmOverrides: contract.Map(rows, contract.Override), NextPageToken: token,
		TotalSize: count(int64(len(values))),
	}, nil
}

// PreviewAlarmPolicy 以冻结的模板与产品模型校验草稿并估算等待状态的影响。
func (s *Server) PreviewAlarmPolicy(ctx context.Context, in *v1.PreviewAlarmPolicyRequest,
) (*v1.PreviewAlarmPolicyResponse, error) {
	method := v1.AlarmPolicyService_PreviewAlarmPolicy_FullMethodName
	c, err := policyCmd(ctx, in, in.GetName(), method, "previewed")
	if err != nil {
		return nil, err
	}
	p, err := s.Engine.Preview(ctx, c)
	if err != nil {
		return nil, err
	}
	return &v1.PreviewAlarmPolicyResponse{
		ObjectCount: p.Objects, ActiveCount: p.Active, ResetCount: p.Reset, Diagnostics: p.Diagnostics,
		Truncated: p.Truncated, SnapshotTime: contract.Stamp(p.Snapshot),
	}, nil
}

// TestAlarmPolicy 由 rule 统一隔离试跑。总输入上限在进入业务依赖前检查。
func (s *Server) TestAlarmPolicy(ctx context.Context, in *v1.TestAlarmPolicyRequest,
) (*v1.TestAlarmPolicyResponse, error) {
	if proto.Size(in) > 256<<10 {
		return nil, biz.ErrQuota
	}
	c, err := policyCmd(ctx, in, in.GetName(), v1.AlarmPolicyService_TestAlarmPolicy_FullMethodName, "tested")
	if err != nil {
		return nil, err
	}
	result, err := s.Engine.Simulate(ctx, c, contract.Map(in.GetSamples(),
		contract.ParseSample), contract.Time(in.GetEndTime()))
	if err != nil {
		return nil, err
	}
	return &v1.TestAlarmPolicyResponse{Simulation: &v1.AlarmSimulation{
		Signals: contract.Map(result.Signals, contract.Signal), Diagnostics: result.Diagnostics,
		FirstDifference: result.FirstDifference, Truncated: result.Truncated,
	}}, nil
}

// ReconcileAlarmSignal 唤醒受信原始事实的核对，不能由调用者补造判定。
func (s *Server) ReconcileAlarmSignal(ctx context.Context, in *v1.ReconcileAlarmSignalRequest) (
	*v1.ReconcileAlarmSignalResponse, error,
) {
	method := v1.AlarmPolicyService_ReconcileAlarmSignal_FullMethodName
	c, err := policyCmd(ctx, in, in.GetName(), method, "reconciled")
	if err != nil {
		return nil, err
	}
	ok, err := s.Engine.Reconcile(ctx, c, in.GetRecordId())
	if err != nil {
		return nil, err
	}
	return &v1.ReconcileAlarmSignalResponse{Scheduled: ok}, nil
}

// PreviewOnCallGroup 以草稿中的固定时区版本生成实际 UTC 换班区间。
func (s *Server) PreviewOnCallGroup(ctx context.Context, in *v1.PreviewOnCallGroupRequest,
) (*v1.PreviewOnCallGroupResponse, error) {
	method := v1.OnCallGroupService_PreviewOnCallGroup_FullMethodName
	c, err := namedRequest(ctx, in, method, "on_call_group", "previewed", "onCallGroups", in.GetName())
	if err != nil {
		return nil, err
	}
	periods, err := s.Engine.PreviewSchedule(ctx, c, contract.Time(in.GetStartTime()), contract.Time(in.GetEndTime()))
	if err != nil {
		return nil, err
	}
	return &v1.PreviewOnCallGroupResponse{Intervals: contract.Map(periods, interval)}, nil
}
