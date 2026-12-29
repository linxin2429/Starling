package service

import (
	"strings"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestGatewayControlReason(t *testing.T) {
	t.Parallel()
	session := eventv1.NodeControlAction_NODE_CONTROL_ACTION_KICK_SESSION
	device := eventv1.NodeControlAction_NODE_CONTROL_ACTION_KICK_DEVICE
	for _, tc := range []struct {
		action eventv1.NodeControlAction
		reason string
		valid  bool
	}{
		{session, "session_taken_over", true},
		{session, "gateway_offline", true},
		{session, "topo_removed", false},
		{device, "topo_removed", true},
		{device, "gateway_offline", false},
		{device, "sub_logout", false},
	} {
		msg := &eventv1.NodeControl{
			Id: idgen.NewString(), TenantId: idgen.NewString(), Action: tc.action,
			FromNode: "connector-1", Reason: tc.reason,
		}
		if tc.action == session {
			msg.ClientId, msg.Epoch = "Star1234.sensor-1", 2
		} else {
			msg.DeviceId, msg.Revision = idgen.NewString(), 3
		}
		assert.Equal(t, tc.valid, protovalidate.Validate(msg) == nil, "%v/%s", tc.action, tc.reason)
	}
}

func TestCertificateFingerprintProperty(t *testing.T) {
	t.Parallel()
	msg := &eventv1.UplinkEnvelope{
		Mid: idgen.NewString(), TenantId: idgen.NewString(), DeviceId: idgen.NewString(), ProductId: idgen.NewString(),
		Kind: eventv1.UplinkKind_UPLINK_KIND_PUBLISH, Protocol: eventv1.Protocol_PROTOCOL_MQTT,
		ProductKey: "Star1234", DeviceName: "sensor-1", Topic: "/sys/Star1234/sensor-1/thing/cert/renew",
		ReceiveTime: timestamppb.New(time.Unix(1_900_000_000, 0)), Node: "connector-1", ConnectionId: "Star1234.sensor-1#1", Epoch: 1,
	}
	require.NoError(t, protovalidate.Validate(msg))
	for _, fp := range []string{"", strings.Repeat("A", 64), strings.Repeat("a", 63), strings.Repeat("z", 64)} {
		msg.Properties = map[string]string{"auth.certificate": fp}
		assert.Error(t, protovalidate.Validate(msg))
	}
	msg.Properties = map[string]string{"auth.certificate": strings.Repeat("a", 64)}
	require.NoError(t, protovalidate.Validate(msg))
	msg.Kind = eventv1.UplinkKind_UPLINK_KIND_CONNECT
	assert.Error(t, protovalidate.Validate(msg))
	msg.Kind = eventv1.UplinkKind_UPLINK_KIND_PUBLISH
	msg.Topic = "/sys/Star1234/sensor-2/thing/cert/renew"
	assert.Error(t, protovalidate.Validate(msg))
	msg.Topic = "/sys/Star1234/sensor-1/thing/property/post"
	assert.Error(t, protovalidate.Validate(msg))
}
