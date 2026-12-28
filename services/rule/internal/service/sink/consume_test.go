package sink

import (
	"crypto/sha256"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

func samplePointer(t *testing.T) (*Consumer, *nats.Msg) {
	t.Helper()
	tenant, target, action := idgen.New(), idgen.New(), idgen.New()
	when := time.Unix(1800000000, 123456000).UTC()
	payload := &eventv1.SinkDelivery{
		TenantId: tenant.String(), TargetId: target.String(), ActionId: action.String(),
		TenantEpoch: 1, DispatchId: idgen.NewString(), ExecutionId: idgen.NewString(), BindingId: idgen.NewString(),
		BindingRevision: 1, VersionId: idgen.NewString(), InputMid: idgen.NewString(), RootMid: idgen.NewString(),
		CausationMid: idgen.NewString(), EventTime: timestamppb.New(when),
		Deadline:  timestamppb.New(when.Add(time.Hour)),
		ProductId: idgen.NewString(), DeviceId: idgen.NewString(), TargetRevision: 2, RouteRevision: 3,
		Group: "blue", PayloadDigest: make([]byte, 32),
	}
	msg, err := mq.NewBuilder("rule", nil, nil).Build(t.Context(), &mq.Event{
		ID: action, Tenant: tenant, Subject: mq.SinkSubject(tenant, target),
		Type: mq.CETypeSinkRequested, Time: when, Payload: payload,
	})
	require.NoError(t, err)
	c := &Consumer{Group: "blue", Registry: biz.Registry{tenant.String(): {Group: "blue", Revision: 3}}}
	return c, msg
}

func received(v *nats.Msg) *mq.Message {
	return &mq.Message{Subject: v.Subject, Data: v.Data, Header: v.Header}
}

func TestPointerHeaders(t *testing.T) {
	c, msg := samplePointer(t)
	spec := c.Spec()
	require.Equal(t, "rule-sink-blue", spec.Durable)
	require.Equal(t, []string{"SINK_blue"}, spec.Streams)
	require.Equal(t, 4096, spec.MaxAckPending)
	p, err := c.validate(received(msg), "SINK_blue", 1)
	require.NoError(t, err)
	require.Equal(t, sha256.Sum256(msg.Data), p.Digest)
	require.Zero(t, p.Replay)
	replayed, err := mq.ReplayMessage(msg, 4)
	require.NoError(t, err)
	p, err = c.validate(received(replayed), "SINK_blue", 2)
	require.NoError(t, err)
	require.Equal(t, int64(4), p.Replay)
	replayed.Header[mq.HeaderReplay] = []string{"04"}
	require.False(t, canonical(received(replayed)))
	_, err = c.validate(received(msg), "SINK_red", 1)
	require.ErrorIs(t, err, biz.ErrDenied)
	require.ErrorIs(t, c.consume(t.Context(), &mq.Delivery{}), mq.ErrSkip)
	require.Error(t, c.consume(t.Context(), &mq.Delivery{Message: *received(msg)}))
}

func TestRejectCorruptMetadata(t *testing.T) {
	for _, mutate := range []func(*Consumer, *nats.Msg){
		func(_ *Consumer, m *nats.Msg) { m.Data = make([]byte, 4097) },
		func(_ *Consumer, m *nats.Msg) { m.Data = []byte{1, 2} },
		func(_ *Consumer, m *nats.Msg) { m.Subject = "sink.other.other" },
		func(_ *Consumer, m *nats.Msg) { m.Header[mq.HeaderMsgID] = []string{"forged"} },
		func(_ *Consumer, m *nats.Msg) { m.Header[mq.HeaderTime] = []string{"forged"} },
		func(_ *Consumer, m *nats.Msg) { delete(m.Header, mq.HeaderSource) },
		func(_ *Consumer, m *nats.Msg) { m.Header[mq.HeaderSpecVersion] = []string{"2.0"} },
		func(_ *Consumer, m *nats.Msg) { m.Header["CE-ID"] = []string{"ambiguous"} },
		func(_ *Consumer, m *nats.Msg) { m.Header[mq.HeaderTenant] = []string{"first", "second"} },
		func(c *Consumer, _ *nats.Msg) { c.Registry = nil },
	} {
		c, m := samplePointer(t)
		mutate(c, m)
		_, err := c.validate(received(m), "SINK_blue", 1)
		require.Error(t, err)
	}
}
