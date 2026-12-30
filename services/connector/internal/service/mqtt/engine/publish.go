package engine

import (
	"context"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

// BeforePublish 和 AfterPublish 由 mochi 的单连接读循环调用，覆盖解码失败及重复包。
func (p *peer) BeforePublish(ctx context.Context, size int, deadline time.Time) error {
	p.publishStart = p.engine.clock.Now()
	release, err := p.link.ReservePublish(ctx, size, deadline)
	if err != nil {
		return err
	}
	p.releaseInput = release
	return nil
}

func (p *peer) AfterPublish() {
	p.inbound = nil
	if p.releaseInput != nil {
		p.releaseInput()
		p.releaseInput = nil
	}
}

func (p *peer) resolveAlias(id uint16, name string) string {
	aliases := p.client.State.TopicAliases.Inbound
	if len(name) <= topic.MaxTopicBytes {
		// 别名不能让零拷贝解码的主题保留整帧。
		return aliases.Set(id, strings.Clone(name))
	}
	// 超长主题也要覆盖旧别名。保留日志前缀及越界的完整字符，复用时仍判为 0x90。
	end := topic.MaxTopicBytes + 1
	for end < len(name) && !utf8.RuneStart(name[end]) {
		end++
	}
	if strings.Contains(name[end:], "/") {
		// mochi 按 $share 组名之后是否有分隔符决定是否丢弃报文。
		aliases.Set(id, name[:end]+"/")
	} else {
		aliases.Set(id, strings.Clone(name[:end]))
	}
	// 首次出现时仍须检查完整主题，包括末尾的非法通配符。
	return name
}

func (p *peer) readPublish(pk packets.Packet) (packets.Packet, error) {
	props := &pk.Properties
	if props.TopicAliasFlag && props.TopicAlias > 0 && props.TopicAlias <= aliasMaximum {
		pk.TopicName = p.resolveAlias(props.TopicAlias, pk.TopicName)
		props.TopicAlias, props.TopicAliasFlag = 0, false
	}
	m := message(pk.TopicName, pk.FixedHeader.Qos, pk.Payload, props)
	m.Received = p.engine.clock.Now()
	if m.Problem == "" && pk.FixedHeader.Dup {
		if m.Properties == nil {
			m.Properties = make(map[string]string, 1)
		}
		m.Properties["mqtt.dup"] = "1"
	}
	p.inbound = m
	// mochi 会在 ACL 之前静默丢弃 $SYS。让它走正常拒绝路径，日志仍使用原主题。
	if len(pk.TopicName) >= 4 && strings.EqualFold(pk.TopicName[:4], "$SYS") {
		pk.TopicName = "/" + pk.TopicName
	}
	pk.FixedHeader.Retain = false
	return pk, nil
}

// OnACLCheck 对设备发布只判定主题范围。QoS1 的拒绝也交给有序确认队列，防止越过尚未完成的应答。
func (*Engine) OnACLCheck(cl *mqtt.Client, name string, write bool) bool {
	p := state(cl)
	if !write {
		return p.link.Ready() && p.link.CanSubscribe(name)
	}
	m := p.inbound
	if m.Problem != "" || !p.link.Ready() || p.link.CanPublish(name) {
		return true
	}
	m.Problem = biz.ACLDenied
	if m.QoS == 1 {
		return true
	}
	// 拒绝后由 mochi 写否定 PUBREC 或关闭旧协议连接，不再调用 OnPublish。
	p.finishPublish = p.link.Publish(m, nil).Finish
	p.inbound = nil
	return false
}

// QoS1 的回调可能在读循环内同步执行。读循环和有序队列都不再持有正文时才归还。
func releaseAfterBoth(release func()) func() {
	var first atomic.Bool
	return func() {
		if first.Swap(true) {
			release()
		}
	}
}

// OnPublish 不让设备上行进入 mochi 的本地订阅扇出路径。
// QoS2 成功由引擎继续 PUBREC/PUBREL，失败则自行写否定 PUBREC。
func (e *Engine) OnPublish(cl *mqtt.Client, pk packets.Packet) (packets.Packet, error) {
	return pk, e.OnPublishID(cl, pk.PacketID)
}

// OnPublishID 只使用已解码的入站消息和包标识符，原包交给后续钩子。
func (*Engine) OnPublishID(cl *mqtt.Client, id uint16) error {
	p := state(cl)
	m := p.inbound
	p.inbound = nil
	var done func(biz.Ack)
	var release func()
	if m.QoS == 1 {
		// 回调可能早于 Publish 返回，不能访问下一帧的计时或额度字段。
		start := p.publishStart
		release = releaseAfterBoth(p.releaseInput)
		done = func(a biz.Ack) {
			release()
			p.ack(id, 1, a, start)
		}
	}
	ack := p.link.Publish(m, done)
	if m.QoS == 1 && ack.Result == biz.Queued {
		p.releaseInput = release
	}
	p.finishPublish = ack.Finish
	if m.QoS == 2 && success(ack.Result) && p.link.CanAcknowledge() {
		return packets.CodeSuccessIgnore
	}
	if m.QoS > 0 && ack.Result != biz.Queued {
		p.ack(id, m.QoS, ack, p.publishStart)
	}
	return packets.ErrRejectPacket
}

// OnPacketProcessed 在 processPublish 返回时触发，此时同步 PUBREC 已写出或处理失败。
// 单连接的读循环串行处理报文。未进入业务层的重复报文没有对应的完成回调。
func (*Engine) OnPacketProcessed(cl *mqtt.Client, pk packets.Packet, _ error) {
	if pk.FixedHeader.Type != packets.Publish {
		return
	}
	p := state(cl)
	// mochi 可在 ACL 之前丢弃报文，QoS0 没有 AfterPublish 负责清理。
	p.inbound = nil
	if pk.FixedHeader.Qos != 2 {
		return
	}
	if finish := p.finishPublish; finish != nil {
		p.finishPublish = nil
		finish()
	}
}

func success(result biz.Result) bool { return result == biz.Committed || result == biz.Unsupported }

// OnPacketSent 覆盖由引擎和适配器分别写出的 PUBREC，两者都在本次读循环内完成。
func (e *Engine) OnPacketSent(cl *mqtt.Client, pk packets.Packet, _ []byte) {
	if pk.FixedHeader.Type == packets.Pubrec {
		e.metrics.AckDuration.Observe(e.clock.Since(state(cl).publishStart).Seconds())
	}
}

func (p *peer) ack(id uint16, qos byte, ack biz.Ack, start time.Time) {
	if ack.Result == biz.TakenOver || p.Closed() || !p.link.CanAcknowledge() {
		return
	}
	if !success(ack.Result) && p.client.Properties.ProtocolVersion < 5 {
		switch ack.Result {
		case biz.RateLimited:
			p.Disconnect(biz.TooFrequent)
		case biz.Unavailable, biz.Invalid:
			p.Disconnect(biz.UplinkFailed)
		default:
			p.Disconnect(biz.ProtocolError)
		}
		return
	}
	kind := packets.Puback
	if qos == 2 {
		kind = packets.Pubrec
	}
	err := p.client.WritePacket(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: kind},
		PacketID:    id, ReasonCode: ackCode(ack),
	})
	if err != nil {
		p.client.Stop(err)
	} else if qos == 1 {
		p.engine.metrics.AckDuration.Observe(p.engine.clock.Since(start).Seconds())
	}
}

func ackCode(ack biz.Ack) byte {
	switch ack.Result {
	case biz.Committed, biz.Unsupported:
		return 0
	case biz.Denied:
		return 0x87
	case biz.RateLimited:
		return 0x97
	case biz.Malformed:
		if ack.Reason == biz.TopicTooLong {
			return 0x90
		}
		return 0x99
	default:
		return 0x83
	}
}
