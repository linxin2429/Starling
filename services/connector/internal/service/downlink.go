package service

import (
	"context"
	"encoding/base64"
	"errors"
	"maps"
	"math"
	"strings"

	"github.com/google/uuid"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	delivery "github.com/linxin2429/Starling/pkg/downlink"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/biz/downlink"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

// NewDownlink 创建节点下行处理器。pkg/downlink 校验请求头、proto 与请求方式，填充回执的 mid 和 node。
func NewDownlink(sessions downlink.Sessions, subs downlink.Subscribers, clk clock.Clock,
	metrics *telemetry.Metrics, logger *telemetry.Logger,
) delivery.Handler {
	dispatcher := downlink.Dispatcher{Sessions: sessions, Subscribers: subs, Clock: clk}
	return func(ctx context.Context, msg *eventv1.DownlinkMessage, wantAck bool) *eventv1.DeliveryAck {
		out := dispatch(ctx, dispatcher, msg, logger)
		metrics.Downlink.WithLabelValues(out.Result).Inc()
		if out.Mismatch {
			metrics.Mismatch.Inc()
		}
		if out.Skipped > 0 {
			metrics.BroadcastSkipped.Add(float64(out.Skipped))
		}
		if out.Result == biz.DeliveryError {
			logger.Failure(ctx, "downlink_"+out.Detail, errors.New("下行未写入设备连接"))
		}
		if !wantAck {
			return nil
		}
		return &eventv1.DeliveryAck{
			Result: receiptResult(out.Result), Detail: out.Detail, RecipientCount: out.Recipients,
		}
	}
}

func dispatch(ctx context.Context, d downlink.Dispatcher, raw *eventv1.DownlinkMessage,
	logger *telemetry.Logger,
) downlink.Outcome {
	m, ok := convertMessage(raw)
	if !ok {
		return downlink.Outcome{Receipt: biz.Receipt{Result: biz.DeliveryError, Detail: "request_invalid"}}
	}
	source := delivery.Source(ctx)
	notify := raw.GetKind() == eventv1.DownlinkKind_DOWNLINK_KIND_NOTIFY
	if lifecycleTopic(m.Packet.Topic) && (!notify || source != "device") {
		return downlink.Outcome{Receipt: biz.Receipt{Result: biz.DeliveryError, Detail: "topic_not_allowed"}}
	}
	// 只有 command 的 QoS1 单播跟踪 PUBACK。仍向通知派发方回送写入结果 DeliveryAck。
	if m.Packet.QoS == 0 || notify && source != "command" {
		m.Packet.MID = uuid.Nil
	}
	if len(raw.GetProperties()) != len(m.Packet.Properties) {
		logger.Failure(ctx, "unknown_downlink_property", errors.New("忽略未知下行属性"))
	}
	if m.DeviceID == uuid.Nil {
		defer m.Packet.PrepareBroadcast()()
	}
	return d.Deliver(ctx, &m)
}

func lifecycleTopic(name string) bool {
	info, err := topic.Classify(name)
	if err != nil {
		return false
	}
	switch info.Kind {
	case topic.KindDisable, topic.KindEnable, topic.KindCredentialReset, topic.KindDelete:
		return true
	default:
		return false
	}
}

func convertMessage(raw *eventv1.DownlinkMessage) (downlink.Message, bool) {
	var m downlink.Message
	qos := raw.GetQos()
	if !raw.GetExpireTime().IsValid() || qos < 0 || qos > 1 ||
		topic.ValidateFilter(raw.GetTopic()) != nil || strings.ContainsAny(raw.GetTopic(), "+#") {
		return m, false
	}
	m.Packet = biz.Outbound{
		Payload: raw.GetPayload(), QoS: byte(qos), Topic: raw.GetTopic(), Expires: raw.GetExpireTime().AsTime(),
		Properties: raw.GetProperties(),
	}
	ok := setDestination(raw, &m) && decodeProperties(&m.Packet)
	return m, ok
}

func setDestination(raw *eventv1.DownlinkMessage, m *downlink.Message) bool {
	tenant, err := idgen.Parse(raw.GetTenantId())
	if err != nil || tenant == uuid.Nil {
		return false
	}
	m.TenantID = tenant
	m.Key = biz.Key{ProductKey: raw.GetProductKey(), DeviceName: raw.GetDeviceName()}
	m.ConnectionID = raw.GetConnectionId()
	m.ViaGateway = raw.GetGatewayId() != ""
	if raw.GetDeviceId() == "" {
		return raw.GetKind() == eventv1.DownlinkKind_DOWNLINK_KIND_CUSTOM &&
			strings.HasPrefix(raw.GetTopic(), "/broadcast/"+raw.GetProductKey()+"/")
	}
	m.DeviceID, err = idgen.Parse(raw.GetDeviceId())
	if err != nil || m.DeviceID == uuid.Nil {
		return false
	}
	if raw.GetKind() == eventv1.DownlinkKind_DOWNLINK_KIND_SYSTEM_REPLY {
		return m.ConnectionID != ""
	}
	m.Packet.MID, err = idgen.Parse(raw.GetMid())
	return err == nil && m.Packet.MID != uuid.Nil && m.ConnectionID == ""
}

func mqttProperty(k string) bool {
	return k == "mqtt.response_topic" || k == "mqtt.content_type" ||
		k == "mqtt.correlation_data" || strings.HasPrefix(k, "mqtt.user.")
}

func decodeProperties(m *biz.Outbound) bool {
	// 常规报文直接复用 proto 的只读属性，遇到未知键再复制，避免修改原消息。
	copied := false
	for key, value := range m.Properties {
		switch {
		case !mqttProperty(key):
			if !copied {
				m.Properties = maps.Clone(m.Properties)
				copied = true
			}
			delete(m.Properties, key)
		case key == "mqtt.correlation_data":
			if len(value) > base64.StdEncoding.EncodedLen(math.MaxUint16) || strings.ContainsAny(value, "\r\n") {
				return false
			}
			data, err := base64.StdEncoding.Strict().DecodeString(value)
			if err != nil || len(data) > math.MaxUint16 {
				return false
			}
			m.Correlation = data
		case len(value) > math.MaxUint16 || strings.IndexByte(value, 0) >= 0:
			return false
		case key == "mqtt.response_topic" && strings.ContainsAny(value, "+#"):
			return false
		}
	}
	return true
}

func receiptResult(result string) eventv1.DeliveryResult {
	switch result {
	case biz.Written:
		return eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN
	case biz.NoSession:
		return eventv1.DeliveryResult_DELIVERY_RESULT_NO_SESSION
	case biz.NotSubscribed:
		return eventv1.DeliveryResult_DELIVERY_RESULT_NOT_SUBSCRIBED
	case biz.Limited:
		return eventv1.DeliveryResult_DELIVERY_RESULT_RATE_LIMITED
	case biz.Expired:
		return eventv1.DeliveryResult_DELIVERY_RESULT_EXPIRED
	default:
		return eventv1.DeliveryResult_DELIVERY_RESULT_ERROR
	}
}
