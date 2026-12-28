//go:build integration

package server

import (
	"context"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
)

func (s *stack) alarmContext(t *testing.T) context.Context {
	t.Helper()
	return signed(t, s.alarm, &principal.Principal{Type: principal.TypeService, ID: "alarm"})
}

func (s *stack) managedPolicy() *rulev1.UpsertManagedRuleRequest {
	return &rulev1.UpsertManagedRuleRequest{
		TenantId: s.tenant, PolicyId: idgen.NewString(), Revision: 1, RequestId: uuid.NewV4().String(),
		GrantRef: &alarmv1.AlarmGrantRef{
			AuthorizerId: s.user, GrantId: idgen.NewString(),
			TenantEpoch: 1, GrantEpoch: 1, PrincipalEpoch: 1,
			RequiredPermissions: []string{"alarm:alarmPolicy:publish", "data:property:read", "device:device:read", "product:thingModel:read"},
		},
		Spec: &alarmv1.AlarmPolicySpec{
			Kind: alarmv1.AlarmKind_ALARM_KIND_THRESHOLD, ProductId: s.product, ModelVersion: 1,
			DeviceIds: []string{s.device}, Identifier: "temperature", Unit: "℃",
			Parameters: &alarmv1.AlarmParameters{
				Threshold: new(8.0), ClearThreshold: new(4.0), RaiseAfter: durationpb.New(300 * time.Second),
				ClearAfter: durationpb.New(60 * time.Second), MaxGap: durationpb.New(90 * time.Second), Lateness: durationpb.New(0),
			},
		},
	}
}

func (s *stack) managedTrial(t *testing.T, request *rulev1.UpsertManagedRuleRequest) {
	t.Helper()
	start := time.Unix(1750000000, 0).UTC()
	input := &rulev1.PreviewManagedRuleRequest{
		TenantId: request.GetTenantId(), PolicyId: request.GetPolicyId(), GrantRef: request.GetGrantRef(), Spec: request.GetSpec(),
		SimulationInputs: &rulev1.RuleSimulationInputs{
			StartTime: timestamppb.New(start), EndTime: timestamppb.New(start.Add(7 * time.Minute)),
		},
	}
	for i := range 8 {
		at := timestamppb.New(start.Add(time.Duration(i) * time.Minute))
		value := 9.
		if i >= 6 {
			value = 4
		}
		input.Samples = append(input.Samples, &alarmv1.AlarmSample{
			DeviceId: s.device, Identifier: "temperature", EventTime: at, ReceiveTime: at, Value: value,
		})
	}
	simulation, err := s.internal.PreviewManagedRule(s.alarmContext(t), input)
	require.NoError(t, err)
	require.Empty(t, simulation.GetDiagnostics())
	signals := simulation.GetSignals()
	require.Len(t, signals, 2)
	require.Equal(t, alarmv1.SignalKind_SIGNAL_KIND_RAISE, signals[0].GetSignal())
	require.Equal(t, start.Add(300*time.Second), signals[0].GetEventTime().AsTime())
	require.Equal(t, alarmv1.SignalKind_SIGNAL_KIND_CLEAR, signals[1].GetSignal())
	require.Equal(t, start.Add(420*time.Second), signals[1].GetEventTime().AsTime())
}

func (s *stack) waitManaged(t *testing.T, r *rulev1.UpsertManagedRuleRequest, state string) *rulev1.ManagedRule {
	t.Helper()
	ctx := s.alarmContext(t)
	query := &rulev1.GetManagedRuleRequest{TenantId: s.tenant, PolicyId: r.GetPolicyId(), Revision: r.GetRevision()}
	var out *rulev1.ManagedRule
	require.EventuallyWithT(t, func(co *assert.CollectT) {
		v, err := s.internal.GetManagedRule(ctx, query)
		require.NoError(co, err)
		require.Equal(co, r.GetRevision(), v.GetExpectedRevision())
		require.Equal(co, state, v.GetState(), v)
		out = v
	}, 14*time.Second, 100*time.Millisecond)
	return out
}

func (s *stack) managed(t *testing.T) {
	r := s.managedPolicy()
	ctx := s.alarmContext(t)
	s.managedTrial(t, r)
	pending, err := s.internal.UpsertManagedRule(ctx, r)
	require.NoError(t, err)
	again, err := s.internal.UpsertManagedRule(ctx, r)
	require.NoError(t, err)
	require.Equal(t, pending.GetReleaseId(), again.GetReleaseId())
	first := s.waitManaged(t, r, "ACTIVE")
	require.Equal(t, int64(1), first.GetActiveRevision())
	check := &rulev1.CheckManagedObjectsRequest{TenantId: s.tenant, PolicyId: r.GetPolicyId(), Revision: 1, DeviceIds: []string{s.device}}
	proof, err := s.internal.CheckManagedObjects(ctx, check)
	require.NoError(t, err)
	require.Len(t, proof.GetItems(), 1)
	require.True(t, proof.GetItems()[0].GetInScope())
	require.NotEmpty(t, proof.GetItems()[0].GetMembershipSegmentId())
	require.False(t, proof.GetItems()[0].GetAuthorized())
	r.Revision++
	r.RequestId = uuid.NewV4().String()
	r.GrantRef.GrantId = idgen.NewString()
	r.Spec.Parameters.Threshold = new(9.)
	_, err = s.internal.UpsertManagedRule(ctx, r)
	require.NoError(t, err)
	next := s.waitManaged(t, r, "ACTIVE")
	require.Equal(t, first.GetBindingId(), next.GetBindingId())
	require.NotEqual(t, first.GetVersionId(), next.GetVersionId())

	fences, err := s.internal.ListManagedSignalFences(ctx, &rulev1.ListManagedSignalFencesRequest{
		TenantId: s.tenant, PolicyId: r.GetPolicyId(), Revision: r.GetRevision(), PageSize: 10,
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), fences.GetPreviousRevision())
	require.Empty(t, fences.GetItems())
	r.Revision++
	r.GrantRef.GrantId = idgen.NewString()
	r.GrantRef.RequiredPermissions = []string{"alarm:alarmPolicy:disable"}
	_, err = s.internal.DisableManagedRule(ctx, &rulev1.DisableManagedRuleRequest{
		TenantId: s.tenant, PolicyId: r.GetPolicyId(), GrantRef: r.GetGrantRef(), Revision: r.GetRevision(), RequestId: uuid.NewV4().String(),
	})
	require.NoError(t, err)
	final := s.waitManaged(t, r, "DISABLED")
	require.Zero(t, final.GetActiveRevision())
}
