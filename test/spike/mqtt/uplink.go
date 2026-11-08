package mqttspike

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/event/v1"
	iotlog "github.com/dengxinlin/iot-platform/pkg/log"
	"github.com/dengxinlin/iot-platform/pkg/mq"
)

// codeUplinkUnavailable 是上行无法写入 JetStream 时 MQTT 5 PUBACK / PUBREC 的原因码 0x83
// （Implementation specific error，协议规范 4.8 节）。
var codeUplinkUnavailable = packets.Code{Code: 0x83, Reason: "uplink unavailable"}

// handlePublish 是 OnPublish 钩子的实现：按提交方式写入 UPLINK 并决定 mochi 如何确认。
// 返回 CodeSuccessIgnore 时 mochi 照常回 PUBACK / PUBREC 但不在 broker 内路由（协议规范 3.4 节）；
// 返回 ErrRejectPacket 时 mochi 不回确认（由钩子自行写出或有意不写）。
func (n *Node) handlePublish(cl *mqtt.Client, pk packets.Packet) (packets.Packet, error) {
	if cl.Net.Inline {
		return pk, nil // 下行经内联客户端发布，照常投递给订阅者
	}
	s := n.sessions.byMochiID(cl.ID)
	if s == nil {
		return pk, packets.ErrRejectPacket
	}
	if s.isSuperseded() {
		// 已被更新的连接取代、正在被踢的旧连接：不提交也不确认（设备在新连接上按未确认重发），
		// 避免旧 epoch 的上行在接管窗口内进入 UPLINK。
		n.stats.stalePublishes.Add(1)
		return pk, packets.ErrRejectPacket
	}
	if n.cfg.Commit == CommitNone {
		return pk, packets.CodeSuccessIgnore
	}
	msg, err := n.buildUplink(s, pk)
	if err != nil {
		n.log.Warn("构造上行信封失败", slog.String("client", s.id.ClientID), iotlog.Err(err))
		return n.fail(cl, pk)
	}
	switch {
	case pk.FixedHeader.Qos == 0 || n.cfg.Commit == CommitNoWait:
		// QoS0 不需要提交点；nowait 也不等待 PubAck，失败只计数（PUBACK 不代表已持久化）。
		if _, err := n.conn.JetStream().PublishMsgAsync(msg); err != nil {
			n.stats.asyncErrors.Add(1)
		}
		return pk, packets.CodeSuccessIgnore
	case n.cfg.Commit == CommitPipelined && pk.FixedHeader.Qos == 1:
		n.pipes.get(cl).submit(msg, pk.PacketID)
		return pk, packets.ErrRejectPacket
	default:
		if err := n.commitSync(msg); err != nil {
			n.log.Warn("上行提交失败", slog.String("client", s.id.ClientID), slog.Int("packet_id", int(pk.PacketID)),
				iotlog.Err(err))
			return n.fail(cl, pk)
		}
		return pk, packets.CodeSuccessIgnore
	}
}

// buildUplink 组装上行信封并构造带标准头的消息；mid 在此生成一次，之后的重试沿用（MQ-27）。
func (n *Node) buildUplink(s *localSession, pk packets.Packet) (*nats.Msg, error) {
	mid := n.ids.New()
	now := n.clock.Now()
	env := &eventv1.UplinkEnvelope{
		Mid:          mid.String(),
		Kind:         eventv1.UplinkKind_UPLINK_KIND_PUBLISH,
		TenantId:     s.id.TenantID.String(),
		ProductId:    s.id.ProductID.String(),
		DeviceId:     s.id.DeviceID.String(),
		ProductKey:   s.id.ProductKey,
		DeviceName:   s.id.DeviceName,
		Protocol:     eventv1.Protocol_PROTOCOL_MQTT,
		Node:         n.cfg.Node,
		ConnectionId: s.mochiID,
		Epoch:        s.epoch,
		Topic:        pk.TopicName,
		Payload:      pk.Payload,
		Qos:          int32(pk.FixedHeader.Qos),
		ReceiveTime:  timestamppb.New(now),
	}
	ev := mq.Event{
		Subject: mq.UplinkSubject(mq.Partition(s.id.DeviceID, n.cfg.Partitions)),
		Type:    typeUplink,
		ID:      mid,
		Tenant:  s.id.TenantID,
		Time:    now,
		Payload: env,
	}
	if n.cfg.MsgID == MsgIDContent {
		ev.MsgID = ContentMsgID(s.id.DeviceID.String(), pk.TopicName, pk.Payload)
	}
	return n.builder.Build(context.Background(), &ev)
}

// ContentMsgID 返回按内容派生的 Nats-Msg-Id：SHA-256(deviceId \x00 topic \x00 payload) 的十六进制。
func ContentMsgID(deviceID, topic string, payload []byte) string {
	h := sha256.New()
	h.Write([]byte(deviceID))
	h.Write([]byte{0})
	h.Write([]byte(topic))
	h.Write([]byte{0})
	h.Write(payload)
	return hex.EncodeToString(h.Sum(nil))
}

// commitSync 同步发布并等待 PubAck；失败时在 CommitTimeout 内以同一条消息（同一 Nats-Msg-Id）重试，
// 已持久化但 PubAck 丢失的消息在重试时被 JetStream 去重（PubAck.Duplicate）。
func (n *Node) commitSync(msg *nats.Msg) error {
	deadline := n.clock.Now().Add(n.cfg.CommitTimeout)
	for {
		remaining := deadline.Sub(n.clock.Now())
		ctx, cancel := n.opContext(min(n.cfg.AttemptTimeout, max(remaining, 0)))
		ack, err := n.pub.PublishMsg(ctx, msg)
		cancel()
		if err == nil {
			n.stats.committed.Add(1)
			if ack.Duplicate {
				n.stats.duplicates.Add(1)
			}
			return nil
		}
		if !n.clock.Now().Add(n.cfg.RetryBackoff).Before(deadline) {
			return err
		}
		n.stats.commitRetries.Add(1)
		select {
		case <-n.clock.After(n.cfg.RetryBackoff):
		case <-n.stop:
			return errors.Join(err, ErrNodeStopped)
		}
	}
}

// fail 按失败策略处理无法提交的 QoS1 / QoS2 上行。
func (n *Node) fail(cl *mqtt.Client, pk packets.Packet) (packets.Packet, error) {
	n.stats.commitFailures.Add(1)
	if pk.FixedHeader.Qos == 0 {
		return pk, packets.ErrRejectPacket // QoS0 尽力而为，直接丢弃
	}
	if n.cfg.Failure == FailWithhold {
		n.stats.withheld.Add(1)
		return pk, packets.ErrRejectPacket
	}
	if cl.Properties.ProtocolVersion >= 5 {
		n.stats.nacked.Add(1)
		if pk.FixedHeader.Qos == 2 {
			// mochi 在错误码路径上只会回 PUBACK，QoS2 由钩子自行写出 PUBREC 0x83（协议规范 4.8 节）。
			n.writeAck(cl, packets.Pubrec, pk.PacketID, codeUplinkUnavailable.Code)
			return pk, packets.ErrRejectPacket
		}
		return pk, codeUplinkUnavailable
	}
	// MQTT 3.1.1 无法表达否定确认：断开连接，设备重连后在应用层重发。
	n.stats.disconnected.Add(1)
	n.disconnect(cl, packets.ErrServerUnavailable)
	return pk, packets.ErrRejectPacket
}

// writeAck 写出 PUBACK / PUBREC。写失败说明连接已断开，设备会按未确认处理。
func (n *Node) writeAck(cl *mqtt.Client, typ byte, packetID uint16, code byte) {
	ack := packets.Packet{
		FixedHeader: packets.FixedHeader{Type: typ},
		PacketID:    packetID,
		ReasonCode:  code,
	}
	if err := cl.WritePacket(ack); err != nil {
		n.log.Debug("写确认失败", slog.String("client", cl.ID), iotlog.Err(err))
	}
}

// pipelines 管理 CommitPipelined 下每个连接的在途队列。
type pipelines struct {
	n  *Node
	mu sync.Mutex
	m  map[string]*pipeline
}

func newPipelines(n *Node) *pipelines { return &pipelines{n: n, m: map[string]*pipeline{}} }

func (ps *pipelines) get(cl *mqtt.Client) *pipeline {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	p := ps.m[cl.ID]
	if p == nil {
		p = &pipeline{n: ps.n, cl: cl, slots: make(chan struct{}, ps.n.cfg.MaxPending)}
		ps.m[cl.ID] = p
	}
	return p
}

func (ps *pipelines) drop(mochiID string) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	delete(ps.m, mochiID)
}

// pipeline 是一个连接的在途上行：异步发布，PubAck 到达后按接收顺序写出 PUBACK
// （与 MQTT 3.1.1 4.6 节的确认顺序一致）。在途数达到 MaxPending 时阻塞该连接的读循环，形成背压。
type pipeline struct {
	n     *Node
	cl    *mqtt.Client
	slots chan struct{}

	mu    sync.Mutex
	queue []*inflightUplink
}

type inflightUplink struct {
	packetID uint16
	done     bool
	err      error
}

func (p *pipeline) submit(msg *nats.Msg, packetID uint16) {
	select {
	case p.slots <- struct{}{}:
	case <-p.n.stop:
		return
	}
	u := &inflightUplink{packetID: packetID}
	p.mu.Lock()
	p.queue = append(p.queue, u)
	p.mu.Unlock()
	f, err := p.n.conn.JetStream().PublishMsgAsync(msg)
	if !p.n.spawn(func() { p.await(u, msg, f, err) }) {
		p.complete(u, ErrNodeStopped) // 节点正在关闭：按失败处理（连接随后被断开）
	}
}

// await 等待 PubAck；异步发布失败时退回同步重试（同一 Nats-Msg-Id），然后按顺序确认。
func (p *pipeline) await(u *inflightUplink, msg *nats.Msg, f jetstream.PubAckFuture, err error) {
	if err == nil {
		err = p.wait(f)
	}
	if err != nil {
		err = p.n.commitSync(msg)
	} else {
		p.n.stats.committed.Add(1)
	}
	p.complete(u, err)
}

func (p *pipeline) wait(f jetstream.PubAckFuture) error {
	select {
	case ack := <-f.Ok():
		if ack.Duplicate {
			p.n.stats.duplicates.Add(1)
		}
		return nil
	case err := <-f.Err():
		return fmt.Errorf("mqttspike: 异步发布: %w", err)
	case <-p.n.clock.After(p.n.cfg.AttemptTimeout):
		return errors.New("mqttspike: 等待 PubAck 超时")
	case <-p.n.stop:
		return ErrNodeStopped
	}
}

// complete 标记完成并按接收顺序写出队首已完成的确认。
func (p *pipeline) complete(u *inflightUplink, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	u.done, u.err = true, err
	for len(p.queue) > 0 && p.queue[0].done {
		head := p.queue[0]
		p.queue = p.queue[1:]
		<-p.slots
		if head.err == nil {
			p.n.writeAck(p.cl, packets.Puback, head.packetID, packets.CodeSuccess.Code)
			continue
		}
		p.n.log.Warn("上行提交失败", slog.String("client", p.cl.ID), iotlog.Err(head.err))
		_, _ = p.n.fail(p.cl, packets.Packet{ // 返回值只对 OnPublish 有意义
			FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1}, PacketID: head.packetID,
		})
		if p.cl.Properties.ProtocolVersion >= 5 && p.n.cfg.Failure == FailNack {
			p.n.writeAck(p.cl, packets.Puback, head.packetID, codeUplinkUnavailable.Code)
		}
	}
}
