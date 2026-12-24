package service

import (
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

func rawUplink() *eventv1.UplinkEnvelope {
	return &eventv1.UplinkEnvelope{
		TenantId: idgen.NewString(), ProductId: idgen.NewString(), DeviceId: idgen.NewString(), Mid: idgen.NewString(),
		Kind: eventv1.UplinkKind_UPLINK_KIND_DISCONNECT, ProductKey: "Product1", DeviceName: "Meter1",
		Protocol: eventv1.Protocol_PROTOCOL_MQTT, Node: "connector-1", Epoch: 32, Reason: "node_down",
		ReceiveTime: timestamppb.New(time.Unix(1700000000, 0)),
	}
}

func marshal(t testing.TB, in proto.Message) []byte {
	t.Helper()
	out, err := proto.Marshal(in)
	require.NoError(t, err)
	return out
}

func asMessage(t testing.TB, e *eventv1.UplinkEnvelope) *mq.Message {
	t.Helper()
	id, err := idgen.Parse(e.DeviceId)
	require.NoError(t, err)
	return &mq.Message{
		Subject: mq.UplinkSubject(mq.Partition(id, 8)), Data: marshal(t, e),
		Header: nats.Header{mq.HeaderID: {e.Mid}, mq.HeaderTenant: {e.TenantId}, mq.HeaderType: {mq.CETypeUplinkReceived}},
	}
}

func timerMessage(t testing.TB, e *eventv1.UplinkEnvelope) (*mq.Message, *eventv1.TimerFired) {
	t.Helper()
	f := &eventv1.TimerFired{
		FireId: idgen.NewString(), TenantId: e.TenantId, Version: e.Epoch, Owner: "processor", Kind: "debounce",
		Key: e.DeviceId, FireTime: timestamppb.New(e.ReceiveTime.AsTime().Add(time.Second)),
		ScheduleTime: e.ReceiveTime, Payload: marshal(t, e),
	}
	return &mq.Message{
		Subject: mq.TimerSubject("processor", "debounce"), Data: marshal(t, f),
		Header: nats.Header{mq.HeaderID: {f.FireId}, mq.HeaderTenant: {f.TenantId}, mq.HeaderType: {mq.CETypeTimerFired}},
	}, f
}

func TestUplink(t *testing.T) {
	t.Parallel()
	d, err := newDecoder(8)
	require.NoError(t, err)
	e := rawUplink()
	e.Properties = map[string]string{"mqtt.user.note": strings.Repeat("x", 5000)}
	m := asMessage(t, e)
	got, err := d.uplink(m, "")
	require.NoError(t, err)
	require.Equal(t, e.Epoch, got.Epoch)
	require.Equal(t, e.DeviceId, got.DeviceID.String())
	require.LessOrEqual(t, len(got.Bytes), 4096)
	e.Kind = eventv1.UplinkKind_UPLINK_KIND_PUBLISH
	_, err = d.uplink(asMessage(t, e), "")
	require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
	e.Topic = "/sys/Product1/Meter1/thing/property/post"
	e.Properties = map[string]string{"mqtt.will": "1"}
	e.Reason = ""
	e.GatewayId = idgen.NewString()
	m = asMessage(t, e)
	m.Subject += ".sim"
	got, err = d.uplink(m, "")
	require.NoError(t, err)
	require.True(t, got.Simulated)
	require.True(t, got.Will)
	require.Equal(t, e.GatewayId, got.GatewayID.String())
	e.Simulated = true
	m = asMessage(t, e)
	got, err = d.uplink(m, "")
	require.NoError(t, err)
	require.True(t, got.InvalidSource)
	m.Subject = mq.ScriptRetrySubject("p1", true)
	got, err = d.uplink(m, "p1")
	require.NoError(t, err)
	require.True(t, got.Simulated)
	require.True(t, got.Retry)
	require.Equal(t, m.Data, got.Bytes)
	require.Equal(t, map[string][]string(m.Header), got.Headers)
	_, err = d.uplink(m, "p0")
	require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
	for _, k := range []string{mq.HeaderID, mq.HeaderTenant, mq.HeaderType} {
		m = asMessage(t, e)
		m.Header.Set(k, "bad")
		_, err = d.uplink(m, "")
		require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
	}
	e.ProductKey = "!"
	_, err = d.uplink(asMessage(t, e), "")
	require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
}

func TestTimer(t *testing.T) {
	t.Parallel()
	d, err := newDecoder(8)
	require.NoError(t, err)
	e := rawUplink()
	m, f := timerMessage(t, e)
	got, fire, err := d.timer(m)
	require.NoError(t, err)
	require.Equal(t, e.Epoch, got.Epoch)
	require.Equal(t, f.FireTime.AsTime(), fire)
	for _, modify := range []func(*eventv1.TimerFired){
		func(t *eventv1.TimerFired) { t.Key = idgen.NewString() },
		func(t *eventv1.TimerFired) { t.Version++ },
		func(t *eventv1.TimerFired) { t.Owner = "command" },
		func(t *eventv1.TimerFired) { t.Kind = "other" },
		func(t *eventv1.TimerFired) { t.TenantId = idgen.NewString() },
		func(t *eventv1.TimerFired) { t.FireId = idgen.NewString() },
		func(t *eventv1.TimerFired) { t.FireTime = nil },
	} {
		m, f = timerMessage(t, e)
		modify(f)
		m.Data = marshal(t, f)
		_, _, err = d.timer(m)
		require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
	}
}

func FuzzTimerPayload(f *testing.F) {
	d, err := newDecoder(8)
	require.NoError(f, err)
	e := rawUplink()
	m, timer := timerMessage(f, e)
	f.Add(timer.Payload)
	f.Add([]byte{0, 1, 2})
	f.Fuzz(func(t *testing.T, body []byte) {
		timer.Payload = body
		m.Data = marshal(t, timer)
		got, _, err := d.timer(m)
		if err == nil {
			require.Equal(t, e.Epoch, got.Epoch)
			require.Equal(t, e.DeviceId, got.DeviceID.String())
			require.Equal(t, e.TenantId, got.TenantID.String())
			require.False(t, got.Simulated)
			require.Contains(t, []biz.Kind{biz.Disconnect, biz.SubLogout}, got.Kind)
		}
	})
}
