package service

import (
	"context"
	"crypto/rand"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
	"github.com/linxin2429/Starling/services/notify/internal/observe"
)

type received struct {
	biz.Repository
	tenant uuid.UUID
	intent *biz.Intent
	fire   uuid.UUID
	day    time.Time
}

func (r *received) Tx(ctx context.Context, t uuid.UUID, fn func(context.Context) error) error {
	if r.tenant != t {
		return biz.ErrIntegrity
	}
	return fn(ctx)
}

func (r *received) Stage(_ context.Context, t uuid.UUID, in *biz.Intent) (string, error) {
	if r.tenant != t {
		return "", biz.ErrIntegrity
	}
	r.intent = in
	return "staged", nil
}

func (r *received) OrphanCheck(_ context.Context, id uuid.UUID, at time.Time) error {
	r.fire = id
	r.day = at
	return nil
}

func newService(t *testing.T) (*API, *received) {
	t.Helper()
	r := &received{tenant: idgen.New()}
	clk := clock.NewFake(time.Date(2026, 12, 27, 3, 15, 0, 0, time.UTC))
	gate, err := (rollout.Config{Internal: r.tenant.String()}).Compile("test")
	require.NoError(t, err)
	s := biz.New(r, nil, clk, idgen.V7{}, []byte(rand.Text()+rand.Text()), nil, (*observe.Metrics)(nil), 1, gate)
	a, err := New(s, clk, rand.Text()+rand.Text(), "")
	require.NoError(t, err)
	return a, r
}

func message(t *testing.T, kind, subject, tenant, source, id string, at time.Time, p proto.Message) *mq.Delivery {
	t.Helper()
	data, err := proto.Marshal(p)
	require.NoError(t, err)
	return &mq.Delivery{Message: mq.Message{
		Subject: subject, Data: data,
		Header: map[string][]string{
			mq.HeaderMsgID: {id}, mq.HeaderID: {id}, mq.HeaderType: {kind},
			mq.HeaderTenant: {tenant}, mq.HeaderSource: {source},
			mq.HeaderSpecVersion: {mq.SpecVersion}, mq.HeaderContentType: {mq.ContentTypeProto},
			mq.HeaderTime: {at.Format(mq.TimeLayout)},
		},
	}}
}

func inspection(t *testing.T, fire *eventv1.TimerFired) *mq.Delivery {
	t.Helper()
	return message(t, mq.CETypeTimerFired, mq.TimerSubject("notify", timerKind), fire.GetTenantId(),
		"/iot/scheduler", fire.GetFireId(), fire.GetFireTime().AsTime(), fire)
}

func TestInspectionRules(t *testing.T) {
	a, r := newService(t)
	at := a.clock.Now().Add(-time.Hour)
	fire := &eventv1.TimerFired{
		FireId: idgen.NewString(), TenantId: audit.PlatformTenantID, Owner: "notify",
		Kind: timerKind, Key: timerKind,
		Version: 20261227, FireTime: timestamppb.New(at), ScheduleTime: timestamppb.New(at.
				Add(-48 * time.Hour)),
	}
	handle := a.ConsumerSpecs()[1].Handler
	for _, change := range []func(*eventv1.TimerFired){
		func(x *eventv1.TimerFired) { x.FireId = uuid.NewString() },
		func(x *eventv1.TimerFired) { x.TenantId = idgen.NewString() },
		func(x *eventv1.TimerFired) { x.Owner = "rule" },
		func(x *eventv1.TimerFired) { x.Kind = "cron" },
		func(x *eventv1.TimerFired) { x.Key = "other" },
		func(x *eventv1.TimerFired) { x.Version++ },
		func(x *eventv1.TimerFired) { x.FireTime = timestamppb.New(at.Add(time.Minute)) },
		func(x *eventv1.TimerFired) { x.FireTime = timestamppb.New(at.Add(24 * time.Hour)); x.Version++ },
		func(x *eventv1.TimerFired) { x.ScheduleTime = nil },
		func(x *eventv1.TimerFired) { x.Payload = []byte("filter") },
		func(x *eventv1.TimerFired) { x.OccurrenceSeq = 1 },
		func(x *eventv1.TimerFired) { x.CronRevision = 1 },
		func(x *eventv1.TimerFired) { x.OccurrenceId = x.FireId },
	} {
		invalid := proto.CloneOf(fire)
		change(invalid)
		require.ErrorIs(t, handle(t.Context(), inspection(t, invalid)), malformed)
	}
	replay := inspection(t, fire)
	replay.Header.Set(mq.HeaderMsgID, fire.GetFireId()+"-r1")
	replay.Header.Set(mq.HeaderReplay, "1")
	require.ErrorIs(t, handle(t.Context(), replay), malformed)
	require.Equal(t, uuid.Nil, r.fire)
	require.NoError(t, handle(t.Context(), inspection(t, fire)))
	require.Equal(t, fire.GetFireId(), r.fire.String())
	require.Equal(t, at, r.day)
}

func request(r *received, at time.Time) *eventv1.NotificationRequested {
	return &eventv1.NotificationRequested{
		Mid: idgen.NewString(), TenantId: r.tenant.String(), NotificationId: idgen.NewString(),
		Source: eventv1.NotificationSource_NOTIFICATION_SOURCE_RULE, ActionId: idgen.NewString(),
		BusinessKey: "door", RouteId: idgen.NewString(), RouteRevision: 1,
		OccurredAt: timestamppb.New(at), ExpiresAt: timestamppb.New(at.Add(time.Minute)),
		RootMid: uuid.NewString(), CausationMid: idgen.NewString(), Hop: 1,
	}
}

func notification(t *testing.T, in *eventv1.NotificationRequested) *mq.Delivery {
	t.Helper()
	return message(t, mq.CETypeNotificationRequested, mq.NotifySubject(uuid.MustParse(in.GetTenantId()), "request"),
		in.GetTenantId(), "/iot/rule", in.GetMid(), in.GetOccurredAt().AsTime(), in)
}

func TestIntentRules(t *testing.T) {
	a, r := newService(t)
	handle := a.ConsumerSpecs()[0].Handler
	in := request(r, a.clock.Now().Add(-123456*time.Nanosecond))
	for _, change := range []func(*eventv1.NotificationRequested){
		func(x *eventv1.NotificationRequested) { x.ActionId = x.NotificationId },
		func(x *eventv1.NotificationRequested) { x.NotificationId = x.Mid },
		func(x *eventv1.NotificationRequested) { x.ActionId = uuid.NewString() },
		func(x *eventv1.NotificationRequested) { x.RouteId = uuid.NewString() },
		func(x *eventv1.NotificationRequested) { x.RouteRevision = 0 },
		func(x *eventv1.NotificationRequested) { x.RootMid = "" },
		func(x *eventv1.NotificationRequested) { x.CausationMid = "" },
		func(x *eventv1.NotificationRequested) { x.ExpiresAt = nil },
		func(x *eventv1.NotificationRequested) {
			x.OccurredAt = timestamppb.New(a.clock.
				Now().Add(time.Second))
		},
		func(x *eventv1.NotificationRequested) {
			x.Source = eventv1.NotificationSource_NOTIFICATION_SOURCE_ALARM
		},
	} {
		invalid := proto.CloneOf(in)
		change(invalid)
		require.ErrorIs(t, handle(t.Context(), notification(t, invalid)), malformed)
	}
	require.Nil(t, r.intent)
	require.NoError(t, handle(t.Context(), notification(t, in)))
	require.Equal(t, in.GetNotificationId(), r.intent.ID.String())
	require.Equal(t, in.GetOccurredAt().AsTime(), r.intent.OccurredAt)
	require.Len(t, r.intent.Digest, 32)
	require.True(t, r.intent.ExternalDenied)
	require.False(t, r.intent.InternalDenied)
	in.Mid, in.BusinessKey = in.GetActionId(), in.GetActionId()
	require.NoError(t, handle(t.Context(), notification(t, in)))
	require.Equal(t, r.intent.ActionID, r.intent.MID)
	in.Source = eventv1.NotificationSource_NOTIFICATION_SOURCE_ALARM
	_, err := readIntent(in)
	require.ErrorIs(t, err, malformed)
}

func TestEnvelopeRules(t *testing.T) {
	a, r := newService(t)
	handle := a.ConsumerSpecs()[0].Handler
	in := request(r, a.clock.Now())
	for _, mutate := range []func(*mq.Delivery){
		func(d *mq.Delivery) { d.Subject = mq.NotifySubject(idgen.New(), "request") },
		func(d *mq.Delivery) { d.Data = []byte{255} },
		func(d *mq.Delivery) { d.Data = make([]byte, 8193) },
		func(d *mq.Delivery) { d.Header.Add(mq.HeaderTenant, in.GetTenantId()) },
		func(d *mq.Delivery) { d.Header.Del(mq.HeaderTenant) },
		func(d *mq.Delivery) { d.Header.Set(mq.HeaderTenant, idgen.NewString()) },
		func(d *mq.Delivery) {
			d.Header.Set(mq.HeaderTime, a.clock.Now().Add(time.Millisecond).Format(mq.TimeLayout))
		},
		func(d *mq.Delivery) { d.Header.Set(mq.HeaderTime, a.clock.Now().Format(time.RFC3339)) },
		func(d *mq.Delivery) { d.Header.Set(mq.HeaderMsgID, idgen.NewString()) },
		func(d *mq.Delivery) { d.Header.Set(mq.HeaderSource, "/iot/notify") },
		func(d *mq.Delivery) { d.Header.Set(mq.HeaderSpecVersion, "0.9") },
		func(d *mq.Delivery) { d.Header.Set(mq.HeaderContentType, "application/json") },
		func(d *mq.Delivery) {
			d.Header.Set(mq.HeaderReplay, "1")
			d.Header.Set(mq.HeaderMsgID, in.GetMid()+"-r2")
		},
		func(d *mq.Delivery) { d.Header.Set("iot-replay", "") },
	} {
		d := notification(t, in)
		mutate(d)
		require.ErrorIs(t, handle(t.Context(), d), malformed)
	}
	d := notification(t, in)
	d.Header.Set(mq.HeaderType, "unknown")
	require.ErrorIs(t, handle(t.Context(), d), mq.ErrSkip)
	require.Nil(t, r.intent)
}

func TestOriginalTransportRepair(t *testing.T) {
	a, r := newService(t)
	in := request(r, a.clock.Now())
	in.Mid, in.BusinessKey = in.GetActionId(), in.GetActionId()
	handle := a.ConsumerSpecs()[0].Handler
	for _, n := range []string{"", "0", "-1", "01", "+2", "3.0", "9223372036854775808"} {
		d := notification(t, in)
		d.Header.Set(mq.HeaderReplay, n)
		d.Header.Set(mq.HeaderMsgID, in.GetMid()+"-r"+n)
		require.ErrorIs(t, handle(t.Context(), d), malformed)
	}
	d := notification(t, in)
	d.Header.Set(mq.HeaderReplay, "1")
	d.Header.Set(mq.HeaderMsgID, in.GetMid()+"-r1")
	for _, key := range []string{mq.HeaderDLQConsumer, mq.HeaderDLQSequence, "ce-ID", "nats-msg-id", "iot-replay"} {
		d.Header.Set(key, "other")
		require.ErrorIs(t, handle(t.Context(), d), malformed)
		d.Header.Del(key)
	}
	require.Nil(t, r.intent)
	require.NoError(t, handle(t.Context(), d))
	require.Equal(t, in.GetActionId(), r.intent.MID.String())
	d.Header.Add(mq.HeaderReplay, "1")
	require.ErrorIs(t, handle(t.Context(), d), malformed)
}
