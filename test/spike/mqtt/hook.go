package mqttspike

import (
	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"
)

// hook 是 mochi 适配层：只把认证、ACL、上下行、QoS 完成、断开这几个能力接到节点上（设计文档 §5.7）。
type hook struct {
	mqtt.HookBase
	n *Node
}

// ID 返回钩子名称。
func (h *hook) ID() string { return "iot-connector-spike" }

// Provides 声明本钩子处理的事件。
func (h *hook) Provides(b byte) bool {
	switch b {
	case mqtt.OnConnect, mqtt.OnConnectAuthenticate, mqtt.OnACLCheck, mqtt.OnSessionEstablished, mqtt.OnDisconnect,
		mqtt.OnPacketRead, mqtt.OnPacketProcessed, mqtt.OnPublish, mqtt.OnQosPublish, mqtt.OnQosComplete:
		return true
	default:
		return false
	}
}

// OnConnect 校验身份并登记会话（原型的认证只校验 ClientId 与 Username 均为合法的 {pk}.{dn}）。
func (h *hook) OnConnect(cl *mqtt.Client, pk packets.Packet) error {
	id, ok := ParseIdentity(cl.ID)
	if !ok || string(pk.Connect.Username) != cl.ID {
		return h.n.refuse(cl, packets.ErrClientIdentifierNotValid)
	}
	ctx, cancel := h.n.opContext(h.n.cfg.KickTimeout + h.n.cfg.CommitTimeout)
	defer cancel()
	return h.n.register(ctx, cl, id)
}

// OnConnectAuthenticate 放行：认证已在 OnConnect 中完成（mochi 要求至少一个钩子返回 true）。
func (h *hook) OnConnectAuthenticate(*mqtt.Client, packets.Packet) bool { return true }

// OnACLCheck 只依据认证得到的身份判定发布与订阅权限。mochi 在设备订阅时、以及向每个订阅者转发报文
// （write=false）时调用本钩子：已被取代的连接不再接收下行，也不能新增订阅；它的上行由 OnPublish 拒绝
// （若在这里拒绝，MQTT 5 设备会收到 PUBACK 0x87，可能被当作永久失败而放弃重发）。
func (h *hook) OnACLCheck(cl *mqtt.Client, topic string, write bool) bool {
	s := h.n.sessions.byMochiID(cl.ID)
	if s == nil || (!write && s.isSuperseded()) {
		return false
	}
	return s.id.Allowed(topic)
}

// OnSessionEstablished 在 CONNACK 之后复核会话。
func (h *hook) OnSessionEstablished(cl *mqtt.Client, _ packets.Packet) { h.n.established(cl) }

// OnDisconnect 删除会话。
func (h *hook) OnDisconnect(cl *mqtt.Client, _ error, _ bool) { h.n.disconnected(cl) }

// OnPacketRead 在入站报文进入 mochi 处理之前执行报文标识符冲突检查。
func (h *hook) OnPacketRead(cl *mqtt.Client, pk packets.Packet) (packets.Packet, error) {
	h.n.packetRead(cl, pk)
	return pk, nil
}

// OnPacketProcessed 在入站报文处理完成后放回暂存的在途下行。
func (h *hook) OnPacketProcessed(cl *mqtt.Client, pk packets.Packet, _ error) {
	h.n.packetProcessed(cl, pk)
}

// OnPublish 提交上行。
func (h *hook) OnPublish(cl *mqtt.Client, pk packets.Packet) (packets.Packet, error) {
	return h.n.handlePublish(cl, pk)
}

// OnQosPublish 记录下行分配到的报文标识符。
func (h *hook) OnQosPublish(cl *mqtt.Client, pk packets.Packet, _ int64, _ int) {
	h.n.qosPublished(cl, pk)
}

// OnQosComplete 产生「已送达」回执。
func (h *hook) OnQosComplete(cl *mqtt.Client, pk packets.Packet) { h.n.qosCompleted(cl, pk) }
