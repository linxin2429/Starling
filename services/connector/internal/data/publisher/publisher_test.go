package publisher

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

type capture struct{ msg *nats.Msg }

func (c *capture) PublishMsgAsync(_ context.Context, m *nats.Msg, _ ...mq.PubOption) (*mq.PubFuture, error) {
	c.msg = m
	return nil, mq.ErrPendingLimit
}

func sample(t *testing.T) (*Publisher, *capture, biz.Session, time.Time) {
	t.Helper()
	now := time.Unix(1730000000, 0).UTC()
	clk := clock.NewFake(now)
	remote := &capture{}
	p := New(remote, 8, clk, telemetry.NewLogger(slog.New(slog.DiscardHandler), clk))
	k, err := biz.ParseKey("a1B2c3D4e5F.dev-0001")
	require.NoError(t, err)
	return p, remote, biz.Session{
		Device: biz.Device{Key: k, DeviceID: idgen.New(), ProductID: idgen.New(), TenantID: idgen.New()},
		Node:   "node-1", Epoch: 1201, KeepAlive: 30, MQTTVersion: "5", RemoteAddr: "127.0.0.1:10001",
	}, now
}

func TestSubmissionHeadersAndValidation(t *testing.T) {
	p, c, s, now := sample(t)
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID(idgen.New()), SpanID: trace.SpanID{1}, TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(t.Context(), sc)
	e := biz.NewEnvelope(s, biz.ConnectEvent, now)
	require.ErrorIs(t, <-p.Publish(ctx, e), biz.ErrPending)
	require.Equal(t, mq.UplinkSubject(mq.Partition(s.DeviceID, 8)), c.msg.Subject)
	require.Equal(t, e.ID.String(), c.msg.Header.Get(mq.HeaderID))
	require.Equal(t, e.ID.String(), c.msg.Header.Get(nats.MsgIdHdr))
	require.Equal(t, s.TenantID.String(), c.msg.Header.Get(mq.HeaderTenant))
	require.Contains(t, c.msg.Header.Get(mq.HeaderTraceparent), sc.TraceID().String())

	var decoded eventv1.UplinkEnvelope
	require.NoError(t, proto.Unmarshal(c.msg.Data, &decoded))
	require.Equal(t, "a1B2c3D4e5F.dev-0001#1201", decoded.GetConnectionId())
	require.Equal(t, "secret", decoded.GetProperties()["auth.method"])
	require.Equal(t, "30", decoded.GetProperties()["mqtt.keepalive"])
	require.Equal(t, e.ID.String(), decoded.GetMid())
	require.True(t, now.Equal(decoded.GetReceiveTime().AsTime()))
	c.msg = nil
	delivered := biz.NewEnvelope(s, biz.DeliveredEvent, now)
	require.ErrorIs(t, <-p.Publish(ctx, delivered), biz.ErrInvalidEnvelope)
	require.Nil(t, c.msg)
	delivered.DownlinkID = idgen.New()
	delivered.Message.Topic = "/sys/a1B2c3D4e5F/dev-0001/thing/service/property/set"
	delivered.Message.QoS = 1
	require.ErrorIs(t, <-p.Publish(ctx, delivered), biz.ErrPending)
	require.NoError(t, proto.Unmarshal(c.msg.Data, &decoded))
	require.Equal(t, delivered.DownlinkID.String(), decoded.GetDownlinkMid())
	require.Equal(t, delivered.Message.Topic, decoded.GetTopic())
	require.Equal(t, int32(1), decoded.GetQos())
	require.Empty(t, decoded.GetPayload())
	require.ErrorIs(t, <-p.PublishReaped(ctx, s, now), biz.ErrPending)
	require.NoError(t, proto.Unmarshal(c.msg.Data, &decoded))
	require.Equal(t, string(biz.NodeDown), decoded.GetReason())
}

func TestEnvelopeIsIndependentOfProperties(t *testing.T) {
	_, _, s, now := sample(t)
	s.Fingerprint = "certificate"
	require.Equal(t, "x509", envelope(biz.NewEnvelope(s, biz.ConnectEvent, now)).GetProperties()["auth.method"])
	e := biz.NewEnvelope(s, biz.PublishEvent, now)
	e.Message.Payload = []byte{0, 1, 2}
	e.Message.Properties = map[string]string{"mqtt.user.priority": "high"}
	body := envelope(e)
	require.NoError(t, validate(body))
	require.Equal(t, eventv1.UplinkKind_UPLINK_KIND_PUBLISH, body.GetKind())
	require.Equal(t, e.Message.Payload, body.GetPayload())
	require.Equal(t, "5", body.GetProperties()["mqtt.version"])
	require.NotContains(t, e.Message.Properties, "mqtt.version")
}

func TestTraceKindsAndReasonCodes(t *testing.T) {
	p, c, s, now := sample(t)
	s.MQTTVersion = "3.1.1"
	for _, tt := range []struct {
		kind     biz.TraceKind
		reason   string
		code     byte
		expected int32
	}{
		{biz.Connected, "", 0, 0},
		{biz.Disconnected, string(biz.UplinkFailed), 0, 0},
		{biz.ConnectRejected, string(biz.AuthFailed), 4, 4},
		{biz.PublishRejected, string(biz.ACLDenied), 0, 0x87},
		{biz.PublishRejected, string(biz.TopicTooLong), 0, 0x90},
		{biz.PublishRejected, string(biz.UserPropertyTooLarge), 0, 0x99},
		{biz.PublishRejected, string(biz.TooFrequent), 0, 0x97},
		{biz.SubscribeRejected, string(biz.SharedSubscription), 0, 0x9e},
		{biz.SubscribeRejected, string(biz.SubscriptionLimit), 0, 0x97},
	} {
		tr := &biz.Trace{ID: idgen.New(), Kind: tt.kind, Reason: tt.reason, Session: s, Occurred: now, Code: tt.code, Count: 1}
		require.ErrorIs(t, <-p.Trace(t.Context(), tr), biz.ErrPending)
		require.Equal(t, mq.TraceSubject(p.Partition(s.DeviceID)), c.msg.Subject)
		require.Equal(t, tr.ID.String(), c.msg.Header.Get(mq.HeaderID))
		var got eventv1.ConnectionTrace
		require.NoError(t, proto.Unmarshal(c.msg.Data, &got))
		require.Equal(t, tt.expected, got.GetReasonCode())
		require.Equal(t, tr.Reason, got.GetReason())
		require.Equal(t, tt.kind == biz.Connected, got.GetKeepalive() != nil)
	}
	require.Zero(t, rejectCode(""))
}
