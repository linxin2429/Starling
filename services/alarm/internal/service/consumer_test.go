package service

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/anypb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/contract"
)

type inbox struct {
	day   int64
	calls int
}

func (i *inbox) Consume(ctx context.Context, _, _, _ string, fn func(context.Context) error) error {
	i.calls++
	return fn(ctx)
}

func (i *inbox) EnqueueInspection(_ context.Context, day int64) error {
	i.day = day
	return nil
}

func envelope(t *testing.T, source string, event *mq.Event) *mq.Delivery {
	t.Helper()
	m, err := mq.NewBuilder(source, clock.Real(), idgen.V7{}).Build(t.Context(), event)
	require.NoError(t, err)
	return &mq.Delivery{Message: mq.Message{Subject: m.Subject, Header: m.Header, Data: m.Data}}
}

func inspectionMessage(t *testing.T, at time.Time) *mq.Delivery {
	t.Helper()
	mid := idgen.New()
	day, err := strconv.ParseInt(at.Format("20060102"), 10, 64)
	require.NoError(t, err)
	v := &eventv1.TimerFired{
		FireId: mid.String(), TenantId: audit.PlatformTenantID, Owner: "alarm", Key: inspection, Kind: inspection, Version: day,
		ScheduleTime: contract.Stamp(at.Add(-time.Minute)), FireTime: contract.Stamp(at),
	}
	return envelope(t, "scheduler", &mq.Event{
		ID: mid, Type: mq.CETypeTimerFired, Subject: mq.TimerSubject("alarm", inspection),
		Time: at, Tenant: uuid.MustParse(audit.PlatformTenantID), Payload: v,
	})
}

func TestInspection(t *testing.T) {
	f, s := fixture(t)
	ctx := t.Context()
	i := new(inbox)
	c := &Consumers{Engine: s.Engine, Inbox: i}
	specs := c.Specs()
	require.Len(t, specs, 2)
	require.Equal(t, timerDurable, specs[0].Durable)
	at := f.Clock.Now().Truncate(24 * time.Hour).Add(125 * time.Minute)
	m := inspectionMessage(t, at)
	require.NoError(t, specs[0].Handler(ctx, m))
	require.Equal(t, int64(20261212), i.day)
	m.Header[mq.HeaderReplay] = []string{"1"}
	require.Error(t, c.timer(ctx, m))
	for _, delta := range []time.Duration{time.Minute, time.Second, 24 * time.Hour} {
		require.Error(t, c.timer(ctx, inspectionMessage(t, at.Add(delta))))
	}
	m = inspectionMessage(t, at)
	m.Header[mq.HeaderType] = []string{"unrecognized"}
	require.ErrorIs(t, c.timer(ctx, m), mq.ErrSkip)
	m = inspectionMessage(t, at)
	m.Header[mq.HeaderTenant] = []string{f.User.TenantID}
	require.Error(t, c.timer(ctx, m))
	m = inspectionMessage(t, at)
	m.Header[mq.HeaderID] = []string{m.ID(), m.ID()}
	require.Error(t, c.timer(ctx, m))
}

func TestEscalate(t *testing.T) {
	f, s := fixture(t)
	d := f.Definition()
	d.Escalations = []biz.Escalation{{Offset: time.Minute, Route: d.Route}}
	p := f.Publish(t, f.Create(t, biz.Policy, d))
	i := f.Apply(t, f.Signal(p, 1, biz.Raise))
	f.Drain(t)
	timer := f.Schedules[i.AlarmID]
	v := &eventv1.TimerFired{
		FireId: timer.FireID, TenantId: timer.TenantID, Owner: "alarm", Key: timer.Key, Kind: timer.Kind, Version: timer.Version,
		ScheduleTime: contract.Stamp(f.Clock.Now()), FireTime: contract.Stamp(timer.FireAt),
	}
	msg := envelope(t, "scheduler", &mq.Event{
		ID: uuid.MustParse(timer.FireID), Type: mq.CETypeTimerFired, Subject: mq.TimerSubject("alarm", timer.Kind),
		Time: timer.FireAt, Tenant: uuid.MustParse(timer.TenantID), Payload: v,
	})
	f.Clock.Advance(time.Minute)
	c := &Consumers{Engine: s.Engine, Inbox: new(inbox)}
	require.NoError(t, c.timer(t.Context(), msg))
	msg.Header[mq.HeaderReplay] = []string{"2"}
	require.Error(t, c.timer(t.Context(), msg))
	msg.Header[mq.HeaderMsgID] = []string{timer.FireID + "-r2"}
	require.NoError(t, c.timer(t.Context(), msg))
	require.Equal(t, int32(1), f.Memory.Instances[i.AlarmID].Stage)
}

func receiptMessage(t *testing.T, n biz.Notification, source eventv1.NotificationSource) *mq.Delivery {
	t.Helper()
	at := n.OccurredAt
	id := idgen.New()
	payload, err := anypb.New(&notifyv1.DeliveryChanged{
		Source: source, NotificationId: n.ID, ActionId: n.ActionID, BusinessKey: n.BusinessKey,
		RouteId: n.Route.ID, RouteRevision: n.Route.Revision, Revision: 1, UpdatedAt: contract.Stamp(at),
		State:  notifyv1.NotificationState_NOTIFICATION_STATE_DELIVERED,
		Counts: &notifyv1.DeliveryCounts{Total: 1, Delivered: 1, EverAccepted: 1},
	})
	require.NoError(t, err)
	evt := &eventv1.DomainEvent{
		Id: id.String(), Source: "notify", Type: "notify.delivery.changed", AggregateId: n.ID, AggregateType: "delivery",
		AggregateVersion: 1, TenantId: n.TenantID, OccurTime: contract.Stamp(at), Payload: payload,
	}
	return envelope(t, "notify", &mq.Event{
		ID: id, Type: deliveryType, Subject: mq.DomainSubject("notify", "delivery", "changed"),
		Time: at, Tenant: uuid.MustParse(n.TenantID), Payload: evt,
	})
}

func TestReceipt(t *testing.T) {
	f, s := fixture(t)
	p := f.Publish(t, f.Create(t, biz.Policy, f.Definition()))
	f.Apply(t, f.Signal(p, 1, biz.Raise))
	f.Drain(t)
	ctx := t.Context()
	c := &Consumers{Engine: s.Engine, Inbox: new(inbox)}
	require.Len(t, f.Memory.Notices, 1)
	for id := range f.Memory.Notices {
		n := f.Memory.Notices[id]
		other := receiptMessage(t, n, eventv1.NotificationSource_NOTIFICATION_SOURCE_RULE)
		require.ErrorIs(t, c.delivery(ctx, other), mq.ErrSkip)
		msg := receiptMessage(t, n, eventv1.NotificationSource_NOTIFICATION_SOURCE_ALARM)
		require.NoError(t, c.delivery(ctx, msg))
		require.NoError(t, c.delivery(ctx, msg))
		require.Equal(t, "DELIVERED", f.Memory.Notices[id].Delivery.State)
		msg.Subject = "dom.notify.bad.changed"
		require.Error(t, c.delivery(ctx, msg))
		msg.Header[mq.HeaderType] = []string{"unrecognized"}
		require.ErrorIs(t, c.delivery(ctx, msg), mq.ErrSkip)
		msg = receiptMessage(t, n, eventv1.NotificationSource_NOTIFICATION_SOURCE_ALARM)
		msg.Header[mq.HeaderTenant] = []string{idgen.NewString()}
		require.Error(t, c.delivery(ctx, msg))
		n.ID = idgen.NewString()
		msg = receiptMessage(t, n, eventv1.NotificationSource_NOTIFICATION_SOURCE_ALARM)
		require.Error(t, c.delivery(ctx, msg))
	}
}
