package mqttspike

import (
	"context"
	"errors"
	"log/slog"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iotlog "github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/mq"
)

// 投递结果的说明（DeliveryAck.detail）。
const (
	DetailTopicNotAllowed    = "topic_not_allowed"
	DetailSendQuotaExhausted = "send_quota_exhausted"
	DetailPublishFailed      = "publish_failed"
	DetailNoPacketIDAssigned = "qos0_or_downgraded"
)

// Receipt 是 QoS1 / QoS2 下行的「已送达」回执：设备回 PUBACK（QoS1）或 PUBCOMP（QoS2）。
type Receipt struct {
	// Mid 为下行消息 ID（DownlinkMessage.mid）。
	Mid string
	// ClientID 与 Epoch 为接收下行的会话。
	ClientID string
	Epoch    int64
	// Node 为节点 ID。
	Node string
	// PacketID 为 mochi 分配的报文标识符。
	PacketID uint16
}

// Deliver 把下行写给本节点上该设备 epoch 最大的会话（iot.down.{node} 的处理逻辑）。
// 返回 WRITTEN 只表示已写入连接（「已投递」）；设备确认后经 Deps.OnReceipt 产生「已送达」回执。
func (n *Node) Deliver(dl *eventv1.DownlinkMessage) *eventv1.DeliveryAck {
	ack := &eventv1.DeliveryAck{Mid: dl.GetMid(), Node: n.cfg.Node}
	s := n.sessions.latest(dl.GetProductKey() + "." + dl.GetDeviceName())
	switch {
	case s == nil:
		ack.Result = eventv1.DeliveryResult_DELIVERY_RESULT_NO_SESSION
	case !s.id.Allowed(dl.GetTopic()):
		ack.Result, ack.Detail = eventv1.DeliveryResult_DELIVERY_RESULT_ERROR, DetailTopicNotAllowed
	case dl.GetExpireTime() != nil && !n.clock.Now().Before(dl.GetExpireTime().AsTime()):
		ack.Result = eventv1.DeliveryResult_DELIVERY_RESULT_EXPIRED
	case dl.GetMid() == "" || dl.GetQos() < 0 || dl.GetQos() > 2:
		ack.Result, ack.Detail = eventv1.DeliveryResult_DELIVERY_RESULT_ERROR, DetailPublishFailed
	default:
		ack.Result, ack.Detail = n.publishTo(s, dl)
	}
	return ack
}

// publishTo 仅在同一会话内串行化额度预检与入队。钩子在写出前按 SourceID 记录回执来源。
func (n *Node) publishTo(s *localSession, dl *eventv1.DownlinkMessage) (eventv1.DeliveryResult, string) {
	s.deliveryMu.Lock()
	defer s.deliveryMu.Unlock()
	cl, _, established, superseded := s.snapshot()
	if !established || superseded || cl == nil || cl.Closed() {
		return eventv1.DeliveryResult_DELIVERY_RESULT_NO_SESSION, ""
	}
	sub, ok := n.srv.Topics.Subscribers(dl.GetTopic()).Subscriptions[s.mochiID]
	if !ok {
		return eventv1.DeliveryResult_DELIVERY_RESULT_NOT_SUBSCRIBED, ""
	}
	limit := int(cl.Properties.Props.ReceiveMaximum)
	if dl.GetQos() > 0 && sub.Qos > 0 && limit > 0 && s.outstanding() >= limit {
		n.stats.quotaRejected.Add(1)
		return eventv1.DeliveryResult_DELIVERY_RESULT_RATE_LIMITED, DetailSendQuotaExhausted
	}
	out, err := n.srv.PublishToClient(cl, sub, packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: byte(dl.GetQos())}, //nolint:gosec // 已校验 QoS
		TopicName:   dl.GetTopic(),
		Payload:     dl.GetPayload(),
		SourceID:    dl.GetMid(),
	})
	return n.directResult(s, out.PacketID, err)
}

func (n *Node) directResult(s *localSession, packetID uint16, err error) (eventv1.DeliveryResult, string) {
	switch {
	case errors.Is(err, packets.ErrQuotaExceeded):
		n.stats.quotaStalls.Add(1)
		return eventv1.DeliveryResult_DELIVERY_RESULT_ERROR, DetailSendQuotaExhausted
	case errors.Is(err, packets.CodeDisconnect), errors.Is(err, packets.ErrNotAuthorized):
		return eventv1.DeliveryResult_DELIVERY_RESULT_NO_SESSION, ""
	case err != nil:
		n.log.Warn("下行发布失败", slog.String("client", s.id.ClientID), iotlog.Err(err))
		return eventv1.DeliveryResult_DELIVERY_RESULT_ERROR, DetailPublishFailed
	case packetID == 0:
		return eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, DetailNoPacketIDAssigned
	default:
		return eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, ""
	}
}

// qosPublished 在进入连接写队列前登记报文标识符，不跟踪入站确认或无来源的引擎消息。
func (n *Node) qosPublished(cl *mqtt.Client, pk packets.Packet) {
	if pk.FixedHeader.Type != packets.Publish || pk.SourceID == "" {
		return
	}
	s := n.sessions.byMochiID(cl.ID)
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending == nil {
		s.pending = make(map[uint16]string)
	}
	s.pending[pk.PacketID] = pk.SourceID
}

// qosCompleted 只在出站 QoS1 或 QoS2 完成时产生「已送达」回执。
func (n *Node) qosCompleted(cl *mqtt.Client, pk packets.Packet) {
	if pk.InboundPublish || (pk.FixedHeader.Type != packets.Puback && pk.FixedHeader.Type != packets.Pubcomp) {
		return
	}
	s := n.sessions.byMochiID(cl.ID)
	if s == nil {
		return
	}
	s.mu.Lock()
	mid, ok := s.pending[pk.PacketID]
	delete(s.pending, pk.PacketID)
	s.mu.Unlock()
	if !ok {
		return
	}
	n.stats.receipts.Add(1)
	if n.onReceipt != nil {
		n.onReceipt(Receipt{Mid: mid, ClientID: s.id.ClientID, Epoch: s.epoch, Node: n.cfg.Node, PacketID: pk.PacketID})
	}
}

// handleDownlink 处理 iot.down.{node} 上的下行请求并以 DeliveryAck 应答。
func (n *Node) handleDownlink(ctx context.Context, m *mq.Message) {
	var dl eventv1.DownlinkMessage
	ack := &eventv1.DeliveryAck{Node: n.cfg.Node, Result: eventv1.DeliveryResult_DELIVERY_RESULT_ERROR}
	if err := m.Unmarshal(&dl); err != nil {
		n.log.WarnContext(ctx, "非法的下行消息", iotlog.Err(err))
		ack.Detail = "bad_request"
	} else {
		ack = n.Deliver(&dl)
	}
	if m.Reply == "" {
		return
	}
	if err := n.pub.Reply(ctx, m, mq.Event{Type: typeDeliveryAck, Payload: ack}); err != nil {
		n.log.WarnContext(ctx, "发送投递回执失败", iotlog.Err(err))
	}
}
