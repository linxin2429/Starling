package engine

import (
	"bytes"
	"errors"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

// Subscribers 返回广播主题树中命中的连接 ID 快照。实际投递仍需核对身份、会话状态和订阅。
func (e *Engine) Subscribers(name string) []string {
	return slices.Collect(maps.Keys(e.broker.Topics.Subscribers(name).Subscriptions))
}

// Deliver 将在途检查和定向投递串行化。合并匹配的所有订阅，只发送一次。
func (p *peer) Deliver(m *biz.Outbound, admit func(qos byte) biz.Receipt) biz.Receipt {
	p.send.Lock()
	defer p.send.Unlock()
	if p.Closed() || !p.online.Load() || !p.link.Ready() {
		return biz.Receipt{Result: biz.NoSession}
	}
	sub, ok := p.match(m.Topic)
	if !ok {
		return biz.Receipt{Result: biz.NotSubscribed}
	}
	pk := p.packet(m, sub)
	if !fits(&pk, p.client.Properties.Props.MaximumPacketSize) {
		return biz.Receipt{Result: biz.DeliveryError, Detail: "request_invalid"}
	}
	if got := admit(pk.FixedHeader.Qos); got.Result != "" {
		return got
	}
	maxInFlight := int(p.client.Properties.Props.ReceiveMaximum)
	if pk.FixedHeader.Qos > 0 && p.client.State.Inflight.Len() >= maxInFlight {
		return biz.Receipt{Result: biz.Limited}
	}
	cost := propertyBytes(&pk.Properties)
	payload, release, ok := p.engine.outbound.Retain(m, cost, p.engine.metrics.OutboundBytes.Add)
	if !ok {
		p.engine.metrics.OutboundRejected.Inc()
		return biz.Receipt{Result: biz.DeliveryError, Detail: "publish_failed"}
	}
	pk.Payload = payload
	return deliveryReceipt(p.engine.broker.PublishOwnedToClient(p.client, sub, pk, release))
}

func deliveryReceipt(qos byte, err error) biz.Receipt {
	switch {
	case err == nil && qos == 0:
		return biz.Receipt{Result: biz.Written, Detail: "qos0_or_downgraded"}
	case err == nil:
		return biz.Receipt{Result: biz.Written}
	case errors.Is(err, packets.ErrQuotaExceeded):
		return biz.Receipt{Result: biz.DeliveryError, Detail: "send_quota_exhausted"}
	case errors.Is(err, packets.CodeDisconnect):
		return biz.Receipt{Result: biz.NoSession}
	case errors.Is(err, packets.ErrNotAuthorized):
		return biz.Receipt{Result: biz.DeliveryError, Detail: "topic_not_allowed"}
	default:
		return biz.Receipt{Result: biz.DeliveryError, Detail: "publish_failed"}
	}
}

func propertyBytes(props *packets.Properties) int {
	n := len(props.ContentType) + len(props.ResponseTopic) + len(props.CorrelationData)
	// 按 64 位的标识符和两份字符串头计费，去掉前缀后的键仍引用原字符串。
	n += 8 * len(props.SubscriptionIdentifier)
	for _, p := range props.User {
		n += 32 + len(propertyPrefix) + len(p.Key) + len(p.Val)
	}
	return n
}

func (p *peer) match(name string) (packets.Subscription, bool) {
	subs := p.client.State.Subscriptions
	if filter, sub, ok := subs.GetOnly(); ok {
		if !topic.MatchFilter(filter, name) {
			return packets.Subscription{}, false
		}
		// 与从空集合 Merge 的结果一致。无订阅标识符时也无需建立标识符表。
		one := packets.Subscription{Qos: sub.Qos, NoLocal: sub.NoLocal}
		if sub.Identifier > 0 {
			one.Identifiers = map[string]int{sub.Filter: sub.Identifier}
		}
		return one, true
	}
	// 避免 Merge 把空订阅的标识符 0 带入报文。
	merged := packets.Subscription{Identifiers: make(map[string]int)}
	found := false
	for filter, sub := range subs.GetAll() {
		if topic.MatchFilter(filter, name) {
			found = true
			merged = merged.Merge(sub)
		}
	}
	return merged, found
}

func (p *peer) packet(m *biz.Outbound, sub packets.Subscription) packets.Packet {
	pk := packets.Packet{
		FixedHeader:     packets.FixedHeader{Type: packets.Publish, Qos: min(sub.Qos, m.QoS)},
		ProtocolVersion: p.client.Properties.ProtocolVersion,
		TopicName:       m.Topic, Payload: m.Payload,
	}
	if m.MID != uuid.Nil {
		pk.SourceID = m.MID.String()
	}
	if pk.ProtocolVersion == 5 {
		pk.Properties = properties(m, p.engine.clock.Now())
		pk.Properties.SubscriptionIdentifier = slices.Sorted(maps.Values(sub.Identifiers))
	}
	return pk
}

func properties(m *biz.Outbound, now time.Time) packets.Properties {
	props := packets.Properties{
		CorrelationData: m.Correlation,
		ContentType:     m.Properties["mqtt.content_type"], ResponseTopic: m.Properties["mqtt.response_topic"],
	}
	if !m.Expires.IsZero() {
		seconds := math.Ceil(m.Expires.Sub(now).Seconds())
		props.MessageExpiryInterval = uint32(max(1, min(float64(math.MaxUint32), seconds)))
	}
	for _, k := range slices.Sorted(maps.Keys(m.Properties)) {
		if name, ok := strings.CutPrefix(k, propertyPrefix); ok {
			props.User = append(props.User, packets.UserProperty{Key: name, Val: m.Properties[k]})
		}
	}
	return props
}

func fits(pk *packets.Packet, limit uint32) bool {
	if limit == 0 {
		return true
	}
	// 使用相同编码器与两字节占位标识符，不分配真实标识符和在途名额。
	copyPacket := *pk
	copyPacket.Mods.AllowResponseInfo = true
	if pk.FixedHeader.Qos > 0 {
		copyPacket.PacketID = 1
	}
	var buf bytes.Buffer
	return copyPacket.PublishHeaderEncode(&buf) == nil && buf.Len()+len(pk.Payload) <= int(limit)
}

// OnQosPublish 在投递入队之前同步记录应答关联，设备上行与广播不占用关联表。
func (*Engine) OnQosPublish(cl *mqtt.Client, pk packets.Packet, _ int64, _ int) {
	if pk.FixedHeader.Type != packets.Publish || pk.SourceID == "" {
		return
	}
	mid, err := idgen.Parse(pk.SourceID)
	if err != nil {
		return
	}
	p := state(cl)
	p.receiptsMu.Lock()
	defer p.receiptsMu.Unlock()
	if p.receipts == nil {
		p.receipts = make(map[uint16]receipt)
	}
	p.receipts[pk.PacketID] = receipt{mid: mid, topic: pk.TopicName}
}

// OnQosComplete 只消费设备确认的出站 PUBACK，避免与同一标识符的上行冲突。
func (*Engine) OnQosComplete(cl *mqtt.Client, pk packets.Packet) {
	if pk.InboundPublish || pk.FixedHeader.Type != packets.Puback {
		return
	}
	p := state(cl)
	p.receiptsMu.Lock()
	item, exists := p.receipts[pk.PacketID]
	delete(p.receipts, pk.PacketID)
	p.receiptsMu.Unlock()
	if exists && pk.ReasonCode < 0x80 {
		p.link.Delivered(item.mid, item.topic)
	}
}
