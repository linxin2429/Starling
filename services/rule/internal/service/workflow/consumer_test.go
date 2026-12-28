package workflow

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/protocol/topic"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type capture struct {
	in       wf.Input
	feedback wf.Feedback
	proof    wf.TimerProof
}

func (c *capture) Process(_ context.Context, in wf.Input) (wf.CommitResult, error) {
	c.in = in
	return wf.CommitResult{}, nil
}
func (c *capture) AcceptChange(_ context.Context, in wf.Input) error     { c.in = in; return nil }
func (c *capture) Receive(_ context.Context, f wf.Feedback) error        { c.feedback = f; return nil }
func (c *capture) ObserveTimer(_ context.Context, p wf.TimerProof) error { c.proof = p; return nil }

func uid() string                   { return idgen.New().String() }
func now() time.Time                { return time.Date(2026, time.December, 13, 12, 10, 23, 0, time.UTC) }
func stamp() *timestamppb.Timestamp { return timestamppb.New(now()) }

func delivery(t *testing.T, source string, event mq.Event, replay bool) *mq.Delivery {
	t.Helper()
	b := mq.NewBuilder(source, clock.NewFake(now()), idgen.V7{})
	m, err := b.Build(t.Context(), &event)
	require.NoError(t, err)
	if replay {
		m, err = mq.ReplayMessage(m, 1)
		require.NoError(t, err)
	}
	return &mq.Delivery{Message: mq.Message{Subject: m.Subject, Header: m.Header, Data: m.Data}}
}

func propertyEvent() mq.Event {
	m, tenant, device, product := idgen.New(), idgen.New(), idgen.New(), idgen.New()
	value := &eventv1.PropertyValue{Value: &eventv1.PropertyValue_JsonValue{JsonValue: `[{"temp":3}]`}}
	p := &eventv1.PropertyReport{
		ThingModelVersion: 2, SourceEpoch: uid(), SourcePartition: new(uint32(0)), SourceSeq: 1,
		Points: []*eventv1.PropertyPoint{{
			PropertyId: "sensor", Value: value, SampleTime: stamp(),
			RuleEligible: new(true),
		}},
	}
	return mq.Event{
		ID: m, Tenant: tenant, Time: now(), Type: mq.CETypePropertyReported,
		Subject: mq.EventSubject(mq.Partition(device, 8), mq.EventTypeProp, tenant, product),
		Payload: &eventv1.DeviceEvent{
			Mid: m.String(), TenantId: tenant.String(), DeviceId: device.String(),
			ProductId: product.String(),
			EventTime: stamp(), ReceiveTime: stamp(), Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_PROPERTY,
			Payload: &eventv1.DeviceEvent_Property{Property: p},
		},
	}
}

func TestDeviceBatch(t *testing.T) {
	c := &capture{}
	s := &Ingress{Engine: c, Partitions: 8}
	specs := s.Specs()
	require.Len(t, specs, 5)
	ctx := t.Context()
	d := delivery(t, "processor", propertyEvent(), true)
	bad := delivery(t, "device", propertyEvent(), false)
	malformed := delivery(t, "processor", propertyEvent(), false)
	malformed.Data = []byte{0xff}
	empty := delivery(t, "processor", propertyEvent(), false)
	empty.Header.Set(mq.HeaderType, "iot.future.unsupported.v1")
	wrong := delivery(t, "processor", propertyEvent(), false)
	wrong.Subject = d.Subject
	errs := specs[0].BatchHandler(ctx, []*mq.Delivery{d, bad, malformed, empty, wrong})
	require.Len(t, errs, 5)
	require.NoError(t, errs[0])
	require.Error(t, errs[1])
	require.Error(t, errs[2])
	require.NoError(t, errs[3])
	require.Error(t, errs[4])
	require.True(t, c.in.Redelivered)
	require.Equal(t, d.ID(), c.in.Envelope.MID)
	field := c.in.Envelope.Fields["sensor[0].temp"]
	require.True(t, field.Eligible)
	require.Equal(t, int64(3), field.Value.Int)
	require.Equal(t, int64(2), field.ModelVersion)
}

func TestDeviceKinds(t *testing.T) {
	var in wf.Input
	base := propertyEvent()
	m, ok := base.Payload.(*eventv1.DeviceEvent)
	require.True(t, ok)
	in.Envelope.ReceiveTime = now()
	p := m.GetProperty()
	p.Points[0].SampleTime = timestamppb.New(now().Add(time.Second))
	require.NoError(t, deviceInput(&in, m))
	require.False(t, in.Envelope.Fields["sensor[0].temp"].Eligible)
	p.Points = append(p.Points, p.Points[0])
	require.Error(t, deviceInput(&in, m))
	m.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_STATUS
	m.Payload = &eventv1.DeviceEvent_Connectivity{Connectivity: &eventv1.ConnectivityChange{
		Epoch: 4, State: eventv1.ConnectivityState_CONNECTIVITY_STATE_OFFLINE,
	}}
	require.NoError(t, deviceInput(&in, m))
	require.Equal(t, "OFFLINE", in.Envelope.State)
	m.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_EVENT
	m.Payload = &eventv1.DeviceEvent_Event{Event: &eventv1.EventReport{EventId: "open", ParamsJson: `{"p":true}`}}
	require.NoError(t, deviceInput(&in, m))
	require.Equal(t, re.Event, in.Envelope.Source)
	require.True(t, in.Envelope.Fields["p"].Value.Bool)
	m.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_COMMAND
	m.Payload = &eventv1.DeviceEvent_Command{Command: &eventv1.CommandRecord{
		CommandMid: uid(),
		Type:       eventv1.CommandType(1), Revision: 2, TerminalRevision: new(int64(2)), FinishTime: stamp(),
	}}
	require.NoError(t, deviceInput(&in, m))
	require.Equal(t, re.Command, in.Envelope.Source)
	require.Equal(t, int64(2), in.Envelope.TerminalRevision)
	require.Equal(t, now(), in.Command.FinishedAt)
}

func TestTimerIdentity(t *testing.T) {
	c := &capture{}
	s := &Ingress{Engine: c}
	fire, tenant := idgen.New(), idgen.New()
	m := &eventv1.TimerFired{
		TenantId: tenant.String(), Owner: "rule", Kind: "wait", Key: uid(),
		FireId: fire.String(), Version: 3, Payload: []byte("proof"), ScheduleTime: stamp(), FireTime: stamp(),
	}
	event := mq.Event{
		ID: fire, Tenant: tenant, Subject: mq.TimerSubject("rule", "wait"), Type: mq.CETypeTimerFired,
		Time: now(), Payload: m,
	}
	ctx := t.Context()
	d := delivery(t, "scheduler", event, false)
	require.NoError(t, s.timer(ctx, d))
	require.Equal(t, m.GetKey(), c.proof.ID)
	require.Equal(t, sha256.Sum256(m.GetPayload()), c.proof.PayloadDigest)
	d.Header.Add(mq.HeaderTenant, uid())
	require.Error(t, s.timer(ctx, d))
	m.OccurrenceId = m.FireId
	require.False(t, validFire(m))
	m.Kind = "cron"
	m.CronRevision = 2
	m.OccurrenceSeq = 3
	event.Subject = mq.TimerSubject("rule", "cron")
	require.NoError(t, s.timer(ctx, delivery(t, "scheduler", event, false)))
	require.Equal(t, int64(2), c.proof.CronRevision)
	m.Version = 0
	require.False(t, validFire(m))
}

func domainEvent(
	t *testing.T, src, kind, action, aggregate, tenant string, rev int64, payload proto.Message,
) *mq.Delivery {
	t.Helper()
	tenantID, err := idgen.Parse(tenant)
	require.NoError(t, err)
	a, err := anypb.New(payload)
	require.NoError(t, err)
	mid := idgen.New()
	m := &eventv1.DomainEvent{
		Id: mid.String(), Type: src + "." + kind + "." + action, Source: src, TenantId: tenant,
		AggregateType: kind, AggregateId: aggregate, AggregateVersion: rev, OccurTime: stamp(),
		Actor: &eventv1.Actor{Id: src, Type: commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE}, Payload: a,
	}
	return delivery(t, src, mq.Event{
		ID: mid, Tenant: tenantID, Time: now(), Subject: mq.DomainSubject(src, kind,
			action),
		Type: "iot." + m.Type + ".v1", Payload: m,
	}, false)
}

func TestDomainContracts(t *testing.T) {
	c := &capture{}
	s := &Ingress{Engine: c}
	specs := s.Specs()
	ctx := t.Context()
	tenant := uid()
	m := &alarmv1.InstanceChanged{
		AlarmId: uid(), Revision: 3, AlarmChangeSeq: 8, Mid: uid(), PolicyId: uid(), PolicyRevision: 2,
		Change: "RAISED",
		Object: &alarmv1.AlarmObject{Target: &alarmv1.AlarmObject_Device{
			Device: &alarmv1.AlarmDevice{ProductId: uid(), DeviceId: uid()},
		}},
	}
	d := domainEvent(t, "alarm", "instance", "changed", m.AlarmId, tenant, 3, m)
	require.NoError(t, specs[2].Handler(ctx, d))
	require.Equal(t, m.AlarmId, c.in.AlarmID)
	require.False(t, c.in.Suppressed)
	m.Disposition = "INHIBITED"
	require.NoError(t, s.alarm(ctx, domainEvent(t, "alarm", "instance", "changed", m.AlarmId, tenant, 3, m)))
	require.True(t, c.in.Suppressed)
	p := &eventv1.SecuritySample{
		Kind: eventv1.SecuritySample_KIND_AUTH_FAILURE, Scope: eventv1.SecuritySample_SCOPE_IAM, SubjectId: tenant,
		WindowStart: timestamppb.New(now().Add(-time.Minute)), WindowEnd: stamp(), Value: new(int64(3)), Complete: true,
	}
	d = domainEvent(t, "iam", "security", "sampled", tenant, tenant, 0, p)
	require.NoError(t, specs[3].Handler(ctx, d))
	require.Equal(t, "IAM", c.in.SecurityScope)
	require.Equal(t, int64(3), c.in.Envelope.Value)
	d = domainEvent(t, "device", "security", "sampled", tenant, tenant, 0, p)
	require.Error(t, s.security(ctx, d))
	n := &notifyv1.DeliveryChanged{
		NotificationId: uid(), Source: eventv1.NotificationSource_NOTIFICATION_SOURCE_RULE,
		ActionId: uid(), RouteId: uid(), RouteRevision: 2, Revision: 3, UpdatedAt: stamp(),
		Counts: &notifyv1.DeliveryCounts{Total: 1, Delivered: 1, EverAccepted: 1},
		State:  notifyv1.NotificationState_NOTIFICATION_STATE_DELIVERED,
	}
	n.BusinessKey = n.ActionId
	d = domainEvent(t, "notify", "delivery", "changed", n.NotificationId, tenant, 3, n)
	require.NoError(t, specs[4].Handler(ctx, d))
	require.Equal(t, n.ActionId, c.feedback.ActionID)
	require.Equal(t, wf.Succeeded, c.feedback.Result.Status)
}

func TestRawTopic(t *testing.T) {
	var in wf.Input
	m := &eventv1.RawMessage{
		Topic: topic.UserTopic("a1B2c3D4e5F", "dev_01", "upload/ts"), Payload: []byte("ts"),
		ContentJson: `{"t":2}`,
	}
	require.NoError(t, rawInput(&in, m))
	require.Equal(t, "upload/ts", in.Envelope.Topic)
	require.Equal(t, []byte("ts"), in.Raw)
	require.Equal(t, int64(2), in.Envelope.Fields["t"].Value.Int)
	m.Topic = "/sys/other"
	require.Error(t, rawInput(&in, m))
}
