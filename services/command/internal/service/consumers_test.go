package service

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

type ignored struct{ cause string }

func (m *ignored) Ignored(cause string) { m.cause = cause }

func delivery(t *testing.T, subject, typ, tenant string, body proto.Message) *mq.Delivery {
	t.Helper()
	data, err := proto.Marshal(body)
	require.NoError(t, err)
	return &mq.Delivery{Message: mq.Message{Subject: subject, Data: data, Header: map[string][]string{
		mq.HeaderTenant: {tenant}, mq.HeaderType: {typ},
	}}}
}

func TestConsumers(t *testing.T) {
	m := new(ignored)
	c := NewConsumers(nil, nil, m)
	specs := c.Specs(8)
	require.Len(t, specs, 4)
	require.Len(t, specs[0].Streams, 8)
	require.Equal(t, []string{mq.StreamTimers}, specs[3].Streams)
	invalid := &mq.Delivery{Message: mq.Message{Data: []byte{0xff}}}
	require.True(t, mq.IsPermanent(c.Device(t.Context(), invalid)))
	require.True(t, mq.IsPermanent(c.Timer(t.Context(), invalid)))
	tenant := idgen.NewString()
	ev := &eventv1.DeviceEvent{
		DeviceId: idgen.NewString(), TenantId: tenant, EventTime: timestamppb.Now(),
		Type:    eventv1.DeviceEventType_DEVICE_EVENT_TYPE_STATUS,
		Payload: &eventv1.DeviceEvent_Connectivity{Connectivity: &eventv1.ConnectivityChange{}},
	}
	incoming := func(typ, header string) error { return c.Device(t.Context(), delivery(t, "s", typ, header, ev)) }
	require.True(t, mq.IsPermanent(incoming(mq.CETypeStatusChanged, idgen.NewString())))
	require.True(t, mq.IsPermanent(incoming(mq.CETypeCommandDelivered, tenant)))
	require.True(t, mq.IsPermanent(incoming(mq.CETypeServiceReplied, tenant)))
	ev.GetConnectivity().State = eventv1.ConnectivityState_CONNECTIVITY_STATE_OFFLINE
	require.NoError(t, incoming(mq.CETypeStatusChanged, tenant))
	ev.GetConnectivity().State = eventv1.ConnectivityState_CONNECTIVITY_STATE_ONLINE
	require.True(t, mq.IsPermanent(incoming(mq.CETypeStatusChanged, tenant)))
	ev.Simulated = true
	require.NoError(t, incoming(mq.CETypeStatusChanged, tenant))
	require.Equal(t, "simulated", m.cause)
	timer := &eventv1.TimerFired{
		FireId: idgen.NewString(), Owner: "command", TenantId: tenant, Kind: "future", Key: "a",
		FireTime: timestamppb.Now(), ScheduleTime: timestamppb.Now(),
	}
	fired := func(header string) error {
		return c.Timer(t.Context(), delivery(t, mq.TimerSubject("command", timer.GetKind()), mq.CETypeTimerFired, header, timer))
	}
	require.ErrorIs(t, fired(tenant), mq.ErrSkip)
	require.Equal(t, "unknown_timer", m.cause)
	require.True(t, mq.IsPermanent(fired(idgen.NewString())))
	timer.Owner = "other"
	require.True(t, mq.IsPermanent(fired(tenant)))
	timer.Owner, timer.Kind = "command", biz.TimerExpire
	require.True(t, mq.IsPermanent(fired(tenant)))
	timer.Key = ""
	require.True(t, mq.IsPermanent(fired(tenant)))
}

func TestFeedback(t *testing.T) {
	at := timestamppb.Now().AsTime()
	ev := &eventv1.DeviceEvent{Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_REPLY, Payload: &eventv1.DeviceEvent_Reply{
		Reply: &eventv1.CommandReply{DeviceMessageId: "123", Code: -1, Message: "err", DataJson: "[]"},
	}}
	got, ok := asFeedback(mq.CETypeServiceReplied, ev, biz.Key{}, at)
	require.True(t, ok)
	require.Equal(t, "123", got.MessageID)
	require.Equal(t, int32(-1), got.Reply.Code)
	require.Equal(t, []byte("[]"), got.Reply.Output)
	mid := idgen.NewString()
	ev.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_DELIVERY
	ev.Payload = &eventv1.DeviceEvent_Delivery{Delivery: &eventv1.CommandDelivery{CommandMid: mid}}
	got, ok = asFeedback(mq.CETypeCommandDelivered, ev, biz.Key{}, at)
	require.True(t, ok)
	require.Equal(t, mid, got.MessageID)
	require.Nil(t, got.Reply)
}
