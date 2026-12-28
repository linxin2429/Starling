package sink

import (
	"context"

	"google.golang.org/protobuf/types/known/durationpb"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
	wire "github.com/linxin2429/Starling/services/rule/internal/sinkwire"
)

func circuit(state string) v1.SinkCircuit {
	return v1.SinkCircuit(v1.SinkCircuit_value["SINK_CIRCUIT_"+state])
}

func target(t *biz.Target) *v1.RuleSink {
	return &v1.RuleSink{
		Name: collection + "/" + t.ID, DisplayName: t.DisplayName, Destination: wire.ToDestination(t.Visible()),
		State: v1.RuleSink_State(v1.RuleSink_State_value["STATE_"+t.State]), Revision: t.Revision,
		ActiveRevision: t.ActiveRevision, DraftRevision: t.DraftRevision, ActiveCredentialVersion: t.ActiveCredential,
		LatestCredentialVersion: t.LatestCredential, CredentialRotationTime: wire.Timestamp(t.Rotated),
		Circuit: circuit(t.Circuit), CreateTime: wire.Timestamp(t.Created), UpdateTime: wire.Timestamp(t.Updated),
		Etag: aip.Etag(t.Revision),
	}
}

func probe(t *biz.Probe) *v1.RuleSinkTest {
	v := &v1.RuleSinkTest{
		Name: collection + "/" + t.TargetID + "/tests/" + t.ID, TargetRevision: t.Revision,
		CredentialVersion: t.Credential,
		PolicyRevision:    t.Policy, State: v1.RuleSinkTest_State(v1.RuleSinkTest_State_value["STATE_"+t.State]),
		CreateTime: wire.Timestamp(t.Created), UpdateTime: wire.Timestamp(t.Updated),
	}
	for _, p := range t.Phases {
		v.Phases = append(v.Phases, &v1.SinkTestPhase{
			Phase: p.Name, Reason: p.Reason, Duration: durationpb.New(p.Duration),
			State: v1.SinkTestPhase_State(v1.SinkTestPhase_State_value["STATE_"+p.State]),
		})
	}
	return v
}

func delivery(d *biz.Delivery) *v1.RuleSinkDelivery {
	v := &v1.RuleSinkDelivery{
		Name: collection + "/" + d.TargetID + "/deliveries/" + d.ID, ActionId: d.ActionID,
		TargetRevision: d.TargetRevision,
		State:          v1.RuleSinkDelivery_State(v1.RuleSinkDelivery_State_value["STATE_"+d.State]),
		ResultRevision: d.Revision,
		WriteCount:     d.Writes, Unresolved: d.Unresolved, Reason: d.Reason,
		FirstWriteTime:  wire.Timestamp(d.FirstWrite),
		NextAttemptTime: wire.Timestamp(d.NextAttempt), DeadlineTime: wire.Timestamp(d.Deadline),
		CreateTime: wire.Timestamp(d.Created), UpdateTime: wire.Timestamp(d.Updated), Etag: aip.Etag(d.Revision),
		CloseTime: wire.Timestamp(d.ClosedAt),
	}
	for i := range d.Attempts {
		a := &d.Attempts[i]
		v.Attempts = append(v.Attempts, &v1.SinkAttempt{
			AttemptId: a.ID, LeaseGeneration: a.Generation, Purpose: a.Purpose, CredentialVersion: a.Credential,
			CreateTime: wire.Timestamp(a.Created), AuthorizeTime: wire.Timestamp(a.Authorized),
			WriteTime: wire.Timestamp(a.Started), FinishTime: wire.Timestamp(a.Finished),
			Outcome: a.Outcome, Reason: a.Reason, EvidenceDigest: a.Evidence,
		})
	}
	return v
}

// GetRuleSink 返回调用者可见的管理对象。
func (s *Service) GetRuleSink(ctx context.Context, r *v1.GetRuleSinkRequest) (*v1.RuleSink, error) {
	a, err := biz.User(ctx, false)
	if err != nil {
		return nil, err
	}
	id, err := parent(r.GetName())
	if err != nil {
		return nil, err
	}
	t, err := s.Management.Get(ctx, a, id)
	if err != nil {
		return nil, err
	}
	return target(t), nil
}

// PreviewRuleSink 核对发布影响与最新差异。
func (s *Service) PreviewRuleSink(ctx context.Context,
	r *v1.PreviewRuleSinkRequest,
) (*v1.PreviewRuleSinkResponse, error) {
	a, err := biz.User(ctx, false)
	if err != nil {
		return nil, err
	}
	id, err := parent(r.GetName())
	if err != nil {
		return nil, err
	}
	x, err := s.Management.Preview(ctx, a, id, r.GetDraftRevision())
	if err != nil {
		return nil, err
	}
	return &v1.PreviewRuleSinkResponse{
		ActiveRevision: x.Active, DraftRevision: x.Draft, ChangedFields: x.Fields, BindingCount: x.Bindings,
		PendingCount: x.Pending, DiffDigest: x.Digest[:],
	}, nil
}

// GetRuleSinkStats 查询目标预算、断路与投递结果计数。
func (s *Service) GetRuleSinkStats(ctx context.Context, r *v1.GetRuleSinkStatsRequest) (*v1.RuleSinkStats, error) {
	a, err := biz.User(ctx, false)
	if err != nil {
		return nil, err
	}
	id, err := parent(r.GetName())
	if err != nil {
		return nil, err
	}
	x, err := s.Management.Stats(ctx, a, id)
	if err != nil {
		return nil, err
	}
	return &v1.RuleSinkStats{
		PendingCount: x.Count, PendingBytes: x.Bytes, OldestTime: wire.Timestamp(x.Oldest),
		Circuit: circuit(x.Circuit), ProbeTime: wire.Timestamp(x.ProbeTime), ResultCounts: x.Outcomes,
	}, nil
}

// GetRuleSinkTest 查询试连进度，不触发新试连。
func (s *Service) GetRuleSinkTest(ctx context.Context, r *v1.GetRuleSinkTestRequest) (*v1.RuleSinkTest, error) {
	a, err := biz.User(ctx, false)
	if err != nil {
		return nil, err
	}
	t, id, err := child(r.GetName(), "tests")
	if err != nil {
		return nil, err
	}
	x, err := s.Management.GetTest(ctx, a, t, id)
	if err != nil {
		return nil, err
	}
	return probe(x), nil
}

// GetRuleSinkDelivery 查询投递、代次与脱敏证据。
func (s *Service) GetRuleSinkDelivery(ctx context.Context, r *v1.GetRuleSinkDeliveryRequest) (
	*v1.RuleSinkDelivery, error,
) {
	a, err := biz.User(ctx, false)
	if err != nil {
		return nil, err
	}
	t, id, err := child(r.GetName(), "deliveries")
	if err != nil {
		return nil, err
	}
	x, err := s.Management.GetDelivery(ctx, a, t, id)
	if err != nil {
		return nil, err
	}
	return delivery(x), nil
}
