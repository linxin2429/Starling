package publisher

import (
	"maps"
	"strconv"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

func authMethod(s *biz.Session) string {
	if s.Fingerprint != "" {
		return "x509"
	}
	return "secret"
}

func envelope(e *biz.Envelope) *eventv1.UplinkEnvelope {
	s, m := &e.Session, &e.Message
	v := &eventv1.UplinkEnvelope{
		Mid: e.ID.String(), TenantId: s.TenantID.String(), ProductId: s.ProductID.String(),
		DeviceId:   s.DeviceID.String(),
		ProductKey: s.ProductKey, DeviceName: s.DeviceName, Protocol: eventv1.Protocol_PROTOCOL_MQTT,
		Node: s.Node, ConnectionId: s.ConnectionID(), Epoch: s.Epoch,
		Topic: m.Topic, Payload: m.Payload, Qos: int32(m.QoS),
		ReceiveTime: timestamppb.New(m.Received), RemoteAddr: s.RemoteAddr, Reason: string(e.Reason),
		Properties: make(map[string]string, len(m.Properties)+3),
	}
	maps.Copy(v.Properties, m.Properties)
	v.Properties["mqtt.version"] = s.MQTTVersion
	switch e.Kind {
	case biz.ConnectEvent:
		v.Kind = eventv1.UplinkKind_UPLINK_KIND_CONNECT
		v.Properties["mqtt.keepalive"] = strconv.Itoa(int(s.KeepAlive))
		v.Properties["auth.method"] = authMethod(s)
	case biz.DisconnectEvent:
		v.Kind = eventv1.UplinkKind_UPLINK_KIND_DISCONNECT
	case biz.PublishEvent:
		v.Kind = eventv1.UplinkKind_UPLINK_KIND_PUBLISH
	case biz.DeliveredEvent:
		v.Kind = eventv1.UplinkKind_UPLINK_KIND_DELIVERED
		if e.DownlinkID != uuid.Nil {
			v.DownlinkMid = e.DownlinkID.String()
		}
	}
	return v
}

func connectionTrace(t *biz.Trace) *eventv1.ConnectionTrace {
	s := &t.Session
	v := &eventv1.ConnectionTrace{
		Id: t.ID.String(), TenantId: s.TenantID.String(), ProductId: s.ProductID.String(),
		DeviceId:  s.DeviceID.String(),
		OccurTime: timestamppb.New(t.Occurred), Node: s.Node, Epoch: s.Epoch, RemoteAddr: s.RemoteAddr,
		Protocol: eventv1.Protocol_PROTOCOL_MQTT, MqttVersion: s.MQTTVersion, ReasonCode: int32(t.Code),
		Reason: t.Reason, Detail: t.Detail, Count: t.Count, AuthMethod: authMethod(s),
	}
	switch t.Kind {
	case biz.Connected:
		v.Kind = eventv1.ConnectionTraceKind_CONNECTION_TRACE_KIND_CONNECTED
		v.Keepalive = durationpb.New(time.Duration(s.KeepAlive) * time.Second)
	case biz.Disconnected:
		v.Kind = eventv1.ConnectionTraceKind_CONNECTION_TRACE_KIND_DISCONNECTED
	case biz.ConnectRejected:
		v.Kind = eventv1.ConnectionTraceKind_CONNECTION_TRACE_KIND_CONNECT_REJECTED
	case biz.PublishRejected:
		v.ReasonCode = rejectCode(t.Reason)
		v.Kind = eventv1.ConnectionTraceKind_CONNECTION_TRACE_KIND_PUBLISH_REJECTED
	case biz.SubscribeRejected:
		v.ReasonCode = rejectCode(t.Reason)
		v.Kind = eventv1.ConnectionTraceKind_CONNECTION_TRACE_KIND_SUBSCRIBE_REJECTED
	}
	return v
}

func rejectCode(reason string) int32 {
	switch biz.Reason(reason) {
	case biz.ACLDenied:
		return 0x87
	case biz.TopicTooLong:
		return 0x90
	case biz.UserPropertyTooLarge:
		return 0x99
	case biz.SharedSubscription:
		return 0x9e
	case biz.SubscriptionLimit, biz.TooFrequent:
		return 0x97
	default:
		return 0
	}
}
