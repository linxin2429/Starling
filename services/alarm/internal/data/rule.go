package data

import (
	"context"
	"time"
	"uuid"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/contract"
)

// Manage 写入使用发布事务中冻结的同一请求 ID。未知结果只按原修订查询。
func (c *Clients) Manage(ctx context.Context, v biz.Release, lookup bool) (biz.Binding, error) {
	ctx, cancel := service(ctx, 5*time.Second)
	defer cancel()
	var out *rulev1.ManagedRule
	var err error
	switch {
	case lookup:
		out, err = c.Rule.GetManagedRule(ctx, &rulev1.GetManagedRuleRequest{
			TenantId: v.TenantID, PolicyId: v.ResourceID, Revision: v.Revision,
		})
	case v.Disable:
		out, err = c.Rule.DisableManagedRule(ctx, &rulev1.DisableManagedRuleRequest{
			TenantId: v.TenantID, PolicyId: v.ResourceID, Revision: v.Revision,
			GrantRef: contract.Grant(v.Grant), RequestId: v.RequestID,
		})
	default:
		out, err = c.Rule.UpsertManagedRule(ctx, &rulev1.UpsertManagedRuleRequest{
			TenantId: v.TenantID, PolicyId: v.ResourceID, Revision: v.Revision, Spec: contract.Spec(v.Definition.Spec),
			GrantRef: contract.Grant(v.Grant), RequestId: v.RequestID,
		})
	}
	if err != nil {
		return biz.Binding{}, err
	}
	return biz.Binding{
		PolicyID: out.GetPolicyId(), BindingID: out.GetBindingId(), VersionID: out.GetVersionId(),
		ReleaseID: out.GetReleaseId(),
		Revision:  out.GetRevision(), Active: out.GetActiveRevision(),
		Expected: out.GetExpectedRevision(), State: out.GetState(),
		EffectiveAt: contract.Time(out.GetEffectiveTime()),
	}, nil
}

// Fences 获取 rule 切换事务封存的前代序列，不猜测未到达的动作。
func (c *Clients) Fences(ctx context.Context, v biz.Release) (biz.FencePage, error) {
	ctx, cancel := service(ctx, 3*time.Second)
	defer cancel()
	out, err := c.Rule.ListManagedSignalFences(ctx, &rulev1.ListManagedSignalFencesRequest{
		TenantId: v.TenantID, PolicyId: v.ResourceID, Revision: v.Revision, PageSize: 500, PageToken: v.PageToken,
	})
	if err != nil {
		return biz.FencePage{}, err
	}
	items := contract.Map(out.GetItems(), func(row *rulev1.ManagedSignalFence) biz.Fence {
		return biz.Fence{
			Object: contract.ParseObject(row.GetObject()), Values: row.GetDedupValues(),
			Compatible: row.GetCompatible(),
			StateEpoch: row.GetStateEpoch(), Final: row.GetFinalSignalSeq(),
		}
	})
	return biz.FencePage{Previous: out.GetPreviousRevision(), Fences: items, Token: out.GetNextPageToken()}, nil
}

// Members 每次按原始动作和成员段核实，不能以再次入组替代原成员连续性。
func (c *Clients) Members(ctx context.Context, tenant, policy string, revision int64, refs []biz.Member,
) ([]bool, error) {
	ctx, cancel := service(ctx, time.Second)
	defer cancel()
	q := &rulev1.CheckManagedObjectsRequest{
		TenantId: tenant, PolicyId: policy, Revision: revision, RequestId: uuid.NewV4().String(),
		DeviceIds: make([]string, len(refs)), ActionIds: make([]string, len(refs)),
	}
	for i, m := range refs {
		q.DeviceIds[i], q.ActionIds[i] = m.DeviceID, m.ActionID
	}
	resp, err := c.Rule.CheckManagedObjects(ctx, q)
	if err != nil {
		return nil, err
	}
	items := resp.GetItems()
	if len(items) != len(refs) {
		return nil, biz.ErrUnavailable
	}
	allowed := make([]bool, len(refs))
	for i, m := range refs {
		v := items[i]
		if v.GetDeviceId() != m.DeviceID || v.GetScopeRevision() < m.Revision {
			return nil, biz.ErrUnavailable
		}
		allowed[i] = v.GetInScope() && v.GetAuthorized() && v.GetMembershipSegmentId() == m.SegmentID
	}
	return allowed, nil
}

// Recover 以完整去重元组和预期序列号读取原动作，交由接收路径再次核对。
func (c *Clients) Recover(ctx context.Context, tenant string, s biz.Signal) (biz.Recovery, error) {
	ctx, cancel := service(ctx, 3*time.Second)
	defer cancel()
	out, err := c.Rule.GetAlarmSignal(ctx, &rulev1.GetAlarmSignalRequest{
		TenantId: tenant, PolicyId: s.PolicyID, PolicyRevision: s.PolicyRevision,
		Object: contract.Object(s.Object), DedupValues: s.Values, SignalSeq: s.Sequence,
	})
	if err != nil {
		return biz.Recovery{}, err
	}
	return biz.Recovery{
		Signal: contract.ParseSignal(out.GetSignal()), Skipped: out.GetSkipped(), RequestID: out.GetRequestId(),
	}, nil
}

// Simulate 使用与托管判定一致的内核和虚拟结束时刻，无写出端口。
func (c *Clients) Simulate(ctx context.Context, v biz.Release, samples []biz.Sample, end time.Time,
) (biz.Simulation, error) {
	ctx, cancel := service(ctx, 5*time.Second)
	defer cancel()
	out, err := c.Rule.PreviewManagedRule(ctx, &rulev1.PreviewManagedRuleRequest{
		TenantId: v.TenantID, PolicyId: v.ResourceID, Spec: contract.Spec(v.Definition.Spec),
		GrantRef: contract.Grant(v.Grant),
		Samples:  contract.Map(samples, contract.Sample),
		SimulationInputs: &rulev1.RuleSimulationInputs{
			StartTime: contract.Stamp(samples[0].ReceiveTime),
			EndTime:   contract.Stamp(end),
		},
	})
	if err != nil {
		return biz.Simulation{}, err
	}
	return biz.Simulation{
		Signals: contract.Map(out.GetSignals(), contract.ParseSignal), Diagnostics: out.GetDiagnostics(),
		FirstDifference: out.GetFirstDifference(), Truncated: out.GetTruncated(),
	}, nil
}
