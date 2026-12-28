package downlink

import (
	"regexp"
	"strings"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

type route int

const (
	command route = iota
	systemReply
	broadcast
)

var nodePattern = regexp.MustCompile(`^[a-z0-9_-]{1,64}$`)

// parseID 只接受线上标准形式，拒绝紧凑 ID、全零 ID 和带空格的别名。
func parseID(value string) uuid.UUID {
	id, err := idgen.Parse(value)
	if err != nil || value != id.String() {
		return uuid.Nil
	}
	return id
}

func validHeaders(msg *mq.Message, eventType, service string) bool {
	return msg.Type() == eventType && len(msg.Header[mq.HeaderSource]) == 1 && msg.Source() == mq.SourceOf(service) &&
		msg.Header.Get(mq.HeaderSpecVersion) == mq.SpecVersion &&
		msg.Header.Get(mq.HeaderContentType) == mq.ContentTypeProto &&
		msg.Header.Get(mq.HeaderMsgID) == msg.ID() && parseID(msg.ID()) != uuid.Nil &&
		msg.Tenant() != uuid.Nil && !msg.Time().IsZero()
}

// allowsService 与 P4 共享契约 §5 的来源表一致。发送、接收两端独立核对。
func allowsService(kind eventv1.DownlinkKind, service string) bool {
	switch kind {
	case eventv1.DownlinkKind_DOWNLINK_KIND_PROPERTY_SET, eventv1.DownlinkKind_DOWNLINK_KIND_PROPERTY_GET,
		eventv1.DownlinkKind_DOWNLINK_KIND_SERVICE_INVOKE, eventv1.DownlinkKind_DOWNLINK_KIND_CUSTOM,
		eventv1.DownlinkKind_DOWNLINK_KIND_RAW:
		return service == "command"
	case eventv1.DownlinkKind_DOWNLINK_KIND_NOTIFY:
		return service == "command" || service == "device"
	case eventv1.DownlinkKind_DOWNLINK_KIND_SYSTEM_REPLY:
		return service == "processor" || service == "device" || service == "command" ||
			service == "ota" || service == "pki"
	default:
		return false
	}
}

func routeOf(msg *eventv1.DownlinkMessage) route {
	if msg.Kind == eventv1.DownlinkKind_DOWNLINK_KIND_SYSTEM_REPLY {
		return systemReply
	}
	if msg.DeviceId == "" {
		return broadcast
	}
	return command
}

// validRequest 在 proto 校验之外核对第 7.3 节中与请求方式有关的字段组合。
// Topic ACL、过期时间、连接归属和协议属性由接入节点在实际写入前检查。
func validRequest(msg *eventv1.DownlinkMessage, kind route) bool {
	if msg == nil || routeOf(msg) != kind || protovalidate.Validate(msg) != nil || !msg.ExpireTime.IsValid() {
		return false
	}
	if parseID(msg.Mid) == uuid.Nil || parseID(msg.TenantId) == uuid.Nil {
		return false
	}
	if kind == broadcast {
		path, ok := strings.CutPrefix(msg.Topic, "/broadcast/"+msg.ProductKey+"/")
		return ok && path != "" && msg.DeviceName == "" && msg.GatewayId == "" && msg.ConnectionId == ""
	}
	return validDevice(msg, kind)
}

func validDevice(msg *eventv1.DownlinkMessage, kind route) bool {
	if msg.DeviceName == "" || parseID(msg.DeviceId) == uuid.Nil || strings.HasPrefix(msg.Topic, "/broadcast/") {
		return false
	}
	if msg.GatewayId != "" && parseID(msg.GatewayId) == uuid.Nil {
		return false
	}
	if kind == systemReply {
		return msg.ConnectionId != "" && msg.Qos == 0
	}
	// 保留自定义 Topic 的 QoS0 单播，其他指令与通知要求 QoS1。
	return msg.ConnectionId == "" && (msg.Qos == 1 || msg.Kind == eventv1.DownlinkKind_DOWNLINK_KIND_CUSTOM)
}

func validAck(ack *eventv1.DeliveryAck, fanout bool) bool {
	if protovalidate.Validate(ack) != nil || (ack.RecipientCount != 0 && !fanout) {
		return false
	}
	switch ack.Result {
	case eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN:
		return ack.Detail == "" || ack.Detail == "qos0_or_downgraded" || ack.Detail == "written_without_receipt"
	case eventv1.DeliveryResult_DELIVERY_RESULT_ERROR:
		switch ack.Detail {
		case "topic_not_allowed", "request_invalid", "send_quota_exhausted", "publish_failed", "node_draining":
			return ack.RecipientCount == 0
		default:
			return false
		}
	default:
		return ack.RecipientCount == 0 && ack.Detail == ""
	}
}
