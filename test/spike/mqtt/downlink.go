package mqttspike

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"

	eventv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/event/v1"
	iotlog "github.com/dengxinlin/iot-platform/pkg/log"
	"github.com/dengxinlin/iot-platform/pkg/mq"
)

// 投递结果的说明（DeliveryAck.detail）。
const (
	DetailTopicNotAllowed     = "topic_not_allowed"
	DetailSendQuotaExhausted  = "send_quota_exhausted"
	DetailPublishFailed       = "publish_failed"
	DetailNoPacketIDAssigned  = "qos0_or_downgraded"
	DetailWrittenNoReceipt    = "written_without_receipt"
	detailCollisionUnresolved = "qos2_packet_id_collision"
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

// delivery 是一次进行中的投递：OnQosPublish 在 srv.Publish 的同一个协程中回填报文标识符。
type delivery struct {
	mochiID  string
	pending  pendingDownlink
	packetID uint16
	assigned bool
}

type pendingDownlink struct {
	mid      string
	clientID string
	epoch    int64
}

// downlinks 记录「mochi 客户端 ID + 报文标识符 → 下行 mid」，供 OnQosComplete 产生回执。
type downlinks struct {
	mu      sync.Mutex // 串行化投递，使 OnQosPublish 能关联到当前投递
	current atomic.Pointer[delivery]

	pmu     sync.Mutex
	pending map[string]map[uint16]pendingDownlink
}

func newDownlinks() *downlinks {
	return &downlinks{pending: map[string]map[uint16]pendingDownlink{}}
}

func (d *downlinks) put(mochiID string, id uint16, p pendingDownlink) {
	d.pmu.Lock()
	defer d.pmu.Unlock()
	m := d.pending[mochiID]
	if m == nil {
		m = map[uint16]pendingDownlink{}
		d.pending[mochiID] = m
	}
	m[id] = p
}

func (d *downlinks) take(mochiID string, id uint16) (pendingDownlink, bool) {
	d.pmu.Lock()
	defer d.pmu.Unlock()
	p, ok := d.pending[mochiID][id]
	if ok {
		delete(d.pending[mochiID], id)
	}
	return p, ok
}

// outstanding 返回该连接已写出、尚未确认的 QoS1 / QoS2 下行数。
func (d *downlinks) outstanding(mochiID string) int {
	d.pmu.Lock()
	defer d.pmu.Unlock()
	return len(d.pending[mochiID])
}

func (d *downlinks) dropClient(mochiID string) {
	d.pmu.Lock()
	defer d.pmu.Unlock()
	delete(d.pending, mochiID)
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
	case !n.subscribed(s.mochiID, dl.GetTopic()):
		ack.Result = eventv1.DeliveryResult_DELIVERY_RESULT_NOT_SUBSCRIBED
	default:
		ack.Result, ack.Detail = n.publishTo(s, dl)
	}
	return ack
}

func (n *Node) subscribed(mochiID, topic string) bool {
	_, ok := n.srv.Topics.Subscribers(topic).Subscriptions[mochiID]
	return ok
}

// publishTo 经内联客户端发布，并处理设备 Receive Maximum（mochi 的发送配额）耗尽的情况。
//
// mochi v2.7.9 在发送配额为 0 时不写出报文，只把它以 Expiry=-1「暂存」在 inflight；之后任何入站报文
// （PUBACK、PINGREQ……）处理完、配额大于 0 时，processPacket 末尾经 NextImmediate 写出一条暂存报文，
// 随即把它从 inflight 删除并扣减配额。于是设备对这条报文的 PUBACK 被忽略：没有回执，配额永久泄漏 1。
// 因此原型不让报文进入暂存：
//  1. 预检：本连接未确认的 QoS1 / QoS2 下行数已达到设备的 Receive Maximum 时直接回 RATE_LIMITED，不调用 mochi；
//     未确认数按 OnQosComplete 维护，mochi 先归还配额再回调，故预检不会比 mochi 更乐观。
//  2. 兜底：配额已因其他缺陷泄漏（预检认为有余量而 mochi 仍暂存）时，立即从 inflight 删除暂存报文再回 ERROR。
//
// 两种情况都保证回 RATE_LIMITED / ERROR 的下行之后不会被写出（否则命令服务据此重试会让设备执行两次）。
func (n *Node) publishTo(s *localSession, dl *eventv1.DownlinkMessage) (eventv1.DeliveryResult, string) {
	if limit := int(s.cl.Properties.Props.ReceiveMaximum); dl.GetQos() > 0 && limit > 0 &&
		n.down.outstanding(s.mochiID) >= limit {
		n.stats.quotaRejected.Add(1)
		return eventv1.DeliveryResult_DELIVERY_RESULT_RATE_LIMITED, DetailSendQuotaExhausted
	}
	d := &delivery{
		mochiID: s.mochiID,
		pending: pendingDownlink{mid: dl.GetMid(), clientID: s.id.ClientID, epoch: s.epoch},
	}
	n.down.mu.Lock()
	n.down.current.Store(d)
	err := n.srv.Publish(dl.GetTopic(), dl.GetPayload(), false, byte(dl.GetQos())) //nolint:gosec // QoS 取值 0～2
	n.down.current.Store(nil)
	n.down.mu.Unlock()
	if err != nil {
		n.log.Warn("下行发布失败", slog.String("client", s.id.ClientID), iotlog.Err(err))
		return eventv1.DeliveryResult_DELIVERY_RESULT_ERROR, DetailPublishFailed
	}
	if !d.assigned {
		return eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, DetailNoPacketIDAssigned
	}
	if pk, ok := s.cl.State.Inflight.Get(d.packetID); ok && pk.Expiry < 0 {
		n.stats.quotaStalls.Add(1)
		n.down.take(s.mochiID, d.packetID)
		if s.cl.State.Inflight.Delete(d.packetID) {
			atomic.AddInt64(&n.srv.Info.Inflight, -1)
			return eventv1.DeliveryResult_DELIVERY_RESULT_ERROR, DetailSendQuotaExhausted
		}
		// 删除失败说明连接的读协程刚经 NextImmediate 写出了它：已投递，但设备的确认会被 mochi 忽略，不会有回执。
		// 删除成功与写出之间仍有极小的竞态窗口（NextImmediate 已取出、尚未删除），只能由 fork 补丁消除。
		return eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, DetailWrittenNoReceipt
	}
	return eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, ""
}

// qosPublished 是 OnQosPublish 钩子：记录当前投递分配到的报文标识符。
func (n *Node) qosPublished(cl *mqtt.Client, pk packets.Packet) {
	if pk.FixedHeader.Type != packets.Publish {
		return // 入站 QoS 流程中 mochi 也会以 PUBACK / PUBREC 调用本钩子
	}
	d := n.down.current.Load()
	if d == nil || d.mochiID != cl.ID {
		return
	}
	d.packetID, d.assigned = pk.PacketID, true
	n.down.put(cl.ID, pk.PacketID, d.pending)
}

// qosCompleted 是 OnQosComplete 钩子：设备确认下行时产生「已送达」回执。
// mochi 对入站 QoS1 的完成同样以 PUBACK 调用本钩子，需要与出站确认区分（否则报文标识符相同时产生错误回执）。
func (n *Node) qosCompleted(cl *mqtt.Client, pk packets.Packet) {
	if pk.FixedHeader.Type != packets.Puback && pk.FixedHeader.Type != packets.Pubcomp {
		return
	}
	if !n.cfg.DisableCollisionGuard && n.guard.isInbound(cl.ID, pk.PacketID) {
		return
	}
	p, ok := n.down.take(cl.ID, pk.PacketID)
	if !ok {
		return
	}
	n.stats.receipts.Add(1)
	if n.onReceipt != nil {
		n.onReceipt(Receipt{Mid: p.mid, ClientID: p.clientID, Epoch: p.epoch, Node: n.cfg.Node, PacketID: pk.PacketID})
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

// collisionGuard 规避 mochi v2.7.9 的报文标识符冲突：入站与出站报文标识符本应是两个独立空间
// （MQTT 2.2.1 节），mochi 却用同一个 inflight 表。设备发来的 QoS1 PUBLISH 与在途下行同号时，
// processPublish 会删除在途下行（之后设备的 PUBACK 被忽略，回执丢失、发送配额泄漏 1）。
// 规避方法：OnPacketRead 中把同号的在途下行暂存，OnPacketProcessed 中放回。QoS2 入站会在
// inflight 中留下 PUBREC 直到 PUBREL，无法用钩子规避，只计数并记录日志。
type collisionGuard struct {
	mu      sync.Mutex
	inbound map[string]uint16
	stash   map[string]packets.Packet
}

func newCollisionGuard() *collisionGuard {
	return &collisionGuard{inbound: map[string]uint16{}, stash: map[string]packets.Packet{}}
}

func (g *collisionGuard) isInbound(mochiID string, id uint16) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	cur, ok := g.inbound[mochiID]
	return ok && cur == id
}

// packetRead 是 OnPacketRead 钩子：入站 QoS1 / QoS2 PUBLISH 进入 mochi 处理之前执行（读循环协程）。
func (n *Node) packetRead(cl *mqtt.Client, pk packets.Packet) {
	if pk.FixedHeader.Type != packets.Publish || pk.FixedHeader.Qos == 0 {
		return
	}
	out, collided := cl.State.Inflight.Get(pk.PacketID)
	collided = collided && out.FixedHeader.Type == packets.Publish
	if collided {
		n.stats.collisions.Add(1)
	}
	if n.cfg.DisableCollisionGuard {
		return
	}
	g := n.guard
	g.mu.Lock()
	defer g.mu.Unlock()
	g.inbound[cl.ID] = pk.PacketID
	if !collided {
		return
	}
	if pk.FixedHeader.Qos == 2 {
		n.log.Warn("入站 QoS2 与在途下行报文标识符冲突，无法规避", slog.String("client", cl.ID),
			slog.Int("packet_id", int(pk.PacketID)), slog.String("detail", detailCollisionUnresolved))
		return
	}
	cl.State.Inflight.Delete(pk.PacketID)
	g.stash[cl.ID] = out
}

// packetProcessed 是 OnPacketProcessed 钩子：入站 PUBLISH 处理完成后放回暂存的在途下行。
func (n *Node) packetProcessed(cl *mqtt.Client, pk packets.Packet) {
	if n.cfg.DisableCollisionGuard || pk.FixedHeader.Type != packets.Publish || pk.FixedHeader.Qos == 0 {
		return
	}
	g := n.guard
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.inbound, cl.ID)
	if out, ok := g.stash[cl.ID]; ok {
		delete(g.stash, cl.ID)
		cl.State.Inflight.Set(out)
	}
}

func (g *collisionGuard) drop(mochiID string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.inbound, mochiID)
	delete(g.stash, mochiID)
}
