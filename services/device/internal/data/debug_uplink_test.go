package data

import (
	"context"
	"errors"
	"testing"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

type debugPublisher struct {
	events []mq.Event
	err    error
}

func (p *debugPublisher) Publish(_ context.Context, ev mq.Event) (mq.PubAck, error) {
	p.events = append(p.events, ev)
	return mq.PubAck{}, p.err
}

func TestDebugUplink(t *testing.T) {
	d := &biz.Device{
		ID: idgen.New(), TenantID: testTenant, ProductID: idgen.New(), ProductKey: "a1B2c3D4e5F", Name: "dev-0001",
	}
	mid := idgen.New()
	at, ok := idgen.Timestamp(mid)
	require.True(t, ok)
	const path = "/sys/a1B2c3D4e5F/dev-0001/thing/model/up_raw"
	payload := []byte{0x81, 0x00, 0xfe, 0x22}
	pub := &debugPublisher{}
	injector := NewDebugUplink(pub, 32)
	publish, err := injector.Prepare(d, mid, path, payload)
	require.NoError(t, err)
	require.Empty(t, pub.events)
	require.NoError(t, publish(t.Context()))
	require.Len(t, pub.events, 1)
	ev := pub.events[0]
	assert.Equal(t, mq.UplinkSimSubject(mq.Partition(d.ID, 32)), ev.Subject)
	assert.Equal(t, mq.CETypeUplinkReceived, ev.Type)
	assert.Equal(t, "/iot/device", ev.Source)
	assert.Equal(t, mid, ev.ID)
	assert.Equal(t, d.TenantID, ev.Tenant)
	assert.Equal(t, at, ev.Time)
	want := &eventv1.UplinkEnvelope{
		Mid: mid.String(), Kind: eventv1.UplinkKind_UPLINK_KIND_PUBLISH, TenantId: testTenant.String(),
		DeviceId: d.ID.String(), ProductId: d.ProductID.String(), ProductKey: d.ProductKey, DeviceName: d.Name,
		Protocol: eventv1.Protocol_PROTOCOL_MQTT, Topic: path, Payload: payload, Qos: 1, Simulated: true,
		ReceiveTime: timestamppb.New(at),
	}
	assert.True(t, proto.Equal(want, ev.Payload))
	require.NoError(t, protovalidate.Validate(ev.Payload))
}

func TestDebugUplinkErrors(t *testing.T) {
	d := &biz.Device{
		ID: idgen.New(), TenantID: testTenant, ProductID: idgen.New(), ProductKey: "a1B2c3D4e5F", Name: "dev-0001",
	}
	pub := &debugPublisher{}
	injector := NewDebugUplink(pub, 8)
	const path = "/sys/a1B2c3D4e5F/dev-0001/thing/property/post"
	payload := []byte("payload_demo")
	mid := idgen.New()
	_, err := injector.Prepare(d, uuid.Nil, path, payload)
	require.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
	bad := *d
	bad.Name = "!"
	_, err = injector.Prepare(&bad, mid, path, payload)
	require.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
	require.Empty(t, pub.events)
	for _, tt := range []struct {
		name string
		err  error
		want error
	}{
		{"no_stream", jetstream.ErrNoStreamResponse, biz.ErrTimeout},
		{"timeout", context.DeadlineExceeded, biz.ErrTimeout},
		{"closed", nats.ErrConnectionClosed, biz.ErrTimeout},
		{"too_large", nats.ErrMaxPayload, biz.ErrUnavailable},
	} {
		t.Run(tt.name, func(t *testing.T) {
			pub.err = tt.err
			publish, err := injector.Prepare(d, mid, path, payload)
			require.NoError(t, err)
			err = publish(t.Context())
			require.ErrorIs(t, err, tt.want)
			require.ErrorIs(t, err, tt.err)
			x, ok := errors.AsType[*errorx.Error](err)
			require.True(t, ok)
			if errors.Is(tt.want, biz.ErrTimeout) {
				assert.Equal(t, mid.String(), x.Metadata()["mid"])
			} else {
				assert.Empty(t, x.Metadata())
			}
			assert.NotContains(t, err.Error(), string(payload))
		})
	}
}
