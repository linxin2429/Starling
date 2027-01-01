package purge

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

func participantObject() ParticipantStep {
	return ParticipantStep{
		Name: "objects", Store: commonv1.PurgeItem_STORE_OBJECT_STORAGE, Object: "exports/command",
		Settled: func(context.Context, Job, Permit) (bool, error) { return false, nil },
		Probe:   func(context.Context, Job, []string) (Work, error) { return Work{}, nil },
		Verify: func(context.Context, Job) (*commonv1.PurgeItem, error) {
			return &commonv1.PurgeItem{
				Store: commonv1.PurgeItem_STORE_OBJECT_STORAGE, Object: "exports/command",
				Disposition: commonv1.PurgeItem_DISPOSITION_DELETED,
			}, nil
		},
	}
}

func participantDelivery(t *testing.T, id, tenant uuid.UUID) *mq.Delivery {
	t.Helper()
	body, err := anypb.New(&commonv1.PurgeRequestedPayload{
		PurgeId: id.String(),
		Scope:   commonv1.PurgeScope_PURGE_SCOPE_TENANT, Attempt: 1,
	})
	require.NoError(t, err)
	eventID := idgen.NewString()
	data, err := proto.Marshal(&eventv1.DomainEvent{
		Id: eventID, Type: "iam.tenant.purge_requested", Source: "iam", TenantId: tenant.String(),
		AggregateType: "purge", AggregateId: id.String(), Payload: body,
	})
	require.NoError(t, err)
	return &mq.Delivery{Message: mq.Message{
		Subject: "dom.iam.tenant.purge_requested", Data: data,
		Header: nats.Header{
			mq.HeaderType: {"iot.iam.tenant.purge_requested.v1"}, mq.HeaderTenant: {tenant.String()},
			mq.HeaderID: {eventID}, mq.HeaderSource: {"/iot/iam"},
		},
	}}
}

func TestParticipantTrust(t *testing.T) {
	scope := commonv1.PurgeScope_PURGE_SCOPE_TENANT
	p := &Participant{cfg: ParticipantConfig{
		Manifest: Manifest{Service: "command"},
		Owners:   map[commonv1.PurgeScope]ParticipantOwner{scope: nil},
	}}
	spec, ok := p.ConsumerSpec()
	require.True(t, ok)
	require.Equal(t, []string{"dom.iam.tenant.purge_requested"}, spec.FilterSubjects)
	for _, name := range []string{mq.HeaderType, mq.HeaderSource, mq.HeaderTenant} {
		d := participantDelivery(t, idgen.New(), idgen.New())
		d.Header.Set(name, "wrong")
		_, err := p.decodeReminder(&d.Message)
		require.Error(t, err)
	}
	d := participantDelivery(t, idgen.New(), idgen.New())
	d.Subject = "dom.device.device.deleted"
	_, err := p.decodeReminder(&d.Message)
	require.Error(t, err)
}

func TestPermitRollbackProof(t *testing.T) {
	j := &participantJob{Job: Job{Round: 2}, Progress: jobProgress{Started: new(true)}}
	j.reset(1, true)
	j.reset(2, false)
	require.True(t, *j.Progress.Started)
	j.reset(3, false)
	require.False(t, *j.Progress.Started)
}

func TestParticipantRoles(t *testing.T) {
	for _, name := range []string{"public", "pg_monitor", "invalid-name", "session_user", "current_user", "deleter"} {
		_, err := ParticipantSchema(name, "platform", "deleter")
		require.Error(t, err, name)
	}
}

func TestParticipantFrozenWait(t *testing.T) {
	j := &participantJob{Job: Job{Round: 2}, State: "cleared", Progress: jobProgress{
		Started: new(false), Verified: true,
	}}
	j.reset(2, true)
	require.Equal(t, "cleared", j.State)
	require.True(t, j.Progress.Waiting)
	j.reset(2, false)
	require.True(t, j.Progress.Verified)
	require.Equal(t, "cleared", j.State)
}

func TestParticipantValidation(t *testing.T) {
	c := DefaultParticipantConfig()
	_, err := NewParticipant(c)
	require.Error(t, err)
	c.BatchRows = 1001
	require.Error(t, c.validateLimits())
	tenant := commonv1.PurgeScope_PURGE_SCOPE_TENANT
	del := Disposition{Action: ActionDelete}
	base := []Table{{Name: "history", Tenant: del}}
	unknown := commonv1.PurgeScope_PURGE_SCOPE_UNSPECIFIED
	require.False(t, jobRoute(unknown).allows("iam"))
	for _, m := range []Manifest{
		{},
		{Tables: []Table{{Name: "state", Tenant: Disposition{Action: ActionCustom}}}},
		{Tables: []Table{{Name: "state", Tenant: Disposition{Action: "invalid"}}}},
		{Tables: []Table{{Name: "start", Tenant: del}}},
		{Tables: base, Objects: []ObjectPrefix{{Bucket: "exports", Module: "command"}}},
		{Tables: base, Valkey: []ValkeyKey{{Pattern: "key", Tenant: del}}},
		{Tables: base, TDEngine: []Stable{{Name: "series", Tenant: del}}},
	} {
		c.Manifest = m
		require.Error(t, checkSteps(c, tenant))
	}
	c.Manifest = Manifest{Tables: base, Objects: []ObjectPrefix{{Bucket: "exports", Module: "command"}}}
	step := participantObject()
	c.Steps = map[commonv1.PurgeScope][]ParticipantStep{tenant: {step}}
	require.NoError(t, checkSteps(c, tenant))
	step.Name = "other"
	c.Steps[tenant] = append(c.Steps[tenant], step)
	require.Error(t, checkSteps(c, tenant))
	c.Steps[tenant][1].Verify = nil
	require.Error(t, checkSteps(c, tenant))
	c.Manifest.Tables = []Table{{Name: "tenant_data_key", Tenant: del}, base[0]}
	steps := (&Participant{cfg: c}).steps(Job{Scope: tenant})
	require.Equal(t, "tenant_data_key", steps[len(steps)-1].Name)
}

func TestParticipantLeaseCancellation(t *testing.T) {
	c := DefaultParticipantConfig()
	c.FencingToken = func(ctx context.Context) (uint64, error) { return 0, ctx.Err() }
	p := Participant{cfg: c}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, p.Run(ctx), context.Canceled)
	require.ErrorIs(t, p.throttle(ctx), context.Canceled)
}
