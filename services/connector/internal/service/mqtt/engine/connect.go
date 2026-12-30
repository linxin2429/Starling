package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/linxin2429/Starling/protocol/devicesign"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

// SkipPingRead 在已有连接状态时允许省去空 PINGREQ 的读回调。
func (*Engine) SkipPingRead(cl *mqtt.Client) bool { return state(cl) != nil }

// OnPacketRead 在 mochi 的内部 CONNECT 检查之前处理协议差异；入站主题别名必须在 ACL 之前还原。
func (e *Engine) OnPacketRead(cl *mqtt.Client, pk packets.Packet) (packets.Packet, error) {
	p := state(cl)
	if p == nil {
		return pk, packets.ErrRejectPacket
	}
	switch pk.FixedHeader.Type {
	case packets.Connect:
		if p.client == nil {
			return p.first(cl, pk)
		}
	case packets.Publish:
		return p.readPublish(pk)
	case packets.Disconnect:
		pk.Properties.SessionExpiryInterval = 0
		pk.Properties.SessionExpiryIntervalFlag = false
	}
	return pk, nil
}

func (p *peer) first(cl *mqtt.Client, pk packets.Packet) (packets.Packet, error) {
	p.client = cl
	p.connectStart = p.engine.clock.Now()
	cl.Properties.ProtocolVersion = 4
	if pk.ProtocolVersion >= 5 {
		cl.Properties.ProtocolVersion = 5
	}
	if r := p.reserve(); r != biz.Accepted {
		return pk, p.reject(r, false)
	}
	if r := p.identity(&pk); r != biz.Accepted {
		return pk, p.reject(r, false)
	}
	if pk.Properties.AuthenticationMethod != "" || len(pk.Properties.AuthenticationData) > 0 {
		return pk, p.reject(biz.Unsupported, false)
	}
	if pk.Connect.WillFlag && pk.Connect.WillRetain && pk.ProtocolVersion == 5 {
		return pk, p.reject(biz.Unsupported, true)
	}
	if r := p.takeWill(&pk); r != biz.Accepted {
		return pk, p.reject(r, false)
	}
	if len(pk.Connect.Password) == 0 {
		pk.Connect.PasswordFlag = false
	}
	if pk.ConnectValidate() != packets.CodeSuccess {
		return pk, p.reject(biz.BadProtocol, false)
	}
	p.expiry = pk.Properties.SessionExpiryInterval > 0
	// mochi 会把属性保留到断连。只传递协商需要的值，避免保存指向 CONNECT 帧的字符串。
	pk.Properties = packets.Properties{
		ReceiveMaximum:         pk.Properties.ReceiveMaximum,
		MaximumPacketSize:      pk.Properties.MaximumPacketSize,
		RequestProblemInfo:     pk.Properties.RequestProblemInfo,
		RequestProblemInfoFlag: pk.Properties.RequestProblemInfoFlag,
		RequestResponseInfo:    pk.Properties.RequestResponseInfo,
	}
	if pk.Properties.ReceiveMaximum == 0 {
		pk.Properties.ReceiveMaximum = p.engine.broker.Options.Capabilities.MaximumInflight
	}
	return pk, nil
}

func (p *peer) reserve() biz.Result {
	e := p.engine
	if e.handler.Draining() {
		return biz.Draining
	}
	p.pending = true
	if e.pending.Add(1) > int64(e.cfg.MaxPendingConnects) {
		return biz.Overloaded
	}
	p.reserved = true
	if e.reserved.Add(1) > int64(e.cfg.MaxConnections) {
		return biz.Overloaded
	}
	return biz.Accepted
}

func (p *peer) identity(pk *packets.Packet) biz.Result {
	if pk.ProtocolVersion != 4 && pk.ProtocolVersion != 5 {
		return biz.BadProtocol
	}
	// ParseKey 切分出的两段字符串会随会话存活。
	id := strings.Clone(pk.Connect.ClientIdentifier)
	k, err := biz.ParseKey(id)
	if err != nil || string(pk.Connect.Username) != id {
		return biz.BadClientID
	}
	identity := biz.ClientIdentity{Key: k}
	if len(p.chain) > 0 {
		leaf := p.chain[0]
		if leaf.Subject.CommonName != id {
			return biz.BadClientID
		}
		now := p.engine.clock.Now()
		if now.Before(leaf.NotBefore) || !now.Before(leaf.NotAfter) {
			return biz.AuthFailed
		}
		fingerprint := sha256.Sum256(leaf.Raw)
		identity.Chain = p.chain
		identity.Fingerprint = hex.EncodeToString(fingerprint[:])
	} else {
		password, err := devicesign.Parse(string(pk.Connect.Password))
		if err == nil && password.Register {
			return biz.NotAuthorized
		}
		// 格式不正确时保留零值，在取得上下文后与错误签名一起判定，统一按地址计失败次数。
		identity.Password = password
	}
	p.spec.Identity = identity
	p.spec.RemoteAddr = p.RemoteAddr().String()
	p.spec.MQTTVersion = "3.1.1"
	if pk.ProtocolVersion == 5 {
		p.spec.MQTTVersion = "5"
	}
	return biz.Accepted
}

func (p *peer) takeWill(pk *packets.Packet) biz.Result {
	c := &pk.Connect
	if !c.WillFlag {
		if c.WillRetain || c.WillQos != 0 {
			return biz.BadProtocol
		}
		return biz.Accepted
	}
	if c.WillQos > 2 {
		return biz.BadProtocol
	}
	if _, err := topic.Classify(c.WillTopic); err != nil {
		return biz.NotAuthorized
	}
	will := message(c.WillTopic, c.WillQos, c.WillPayload, &c.WillProperties)
	if will.Problem != "" {
		return biz.NotAuthorized
	}
	p.spec.Will = will
	p.spec.WillRetainIgnored = c.WillRetain
	c.WillFlag, c.WillRetain, c.WillQos = false, false, 0
	c.WillPayload, c.WillTopic, c.WillProperties = nil, "", packets.Properties{}
	return biz.Accepted
}

func (p *peer) reject(result biz.Result, retain bool) error {
	p.refuse(result, retain)
	return packets.ErrRejectPacket
}

func (p *peer) refuse(result biz.Result, retain bool) (biz.Result, byte) {
	code := connack(result, p.client.Properties.ProtocolVersion, retain)
	if code != 0 {
		err := p.client.WritePacket(packets.Packet{
			FixedHeader: packets.FixedHeader{Type: packets.Connack},
			ReasonCode:  code,
		})
		if err != nil {
			result, code = biz.Aborted, 0
		}
	}
	p.record(result)
	return result, code
}

// OnConnect 在钩子内完成认证和登记。连接 ID 按登记的 epoch 唯一，禁止引擎自行接管。
func (e *Engine) OnConnect(cl *mqtt.Client, pk packets.Packet) error {
	p := state(cl)
	keepalive := pk.Connect.Keepalive
	if keepalive == 0 || keepalive > 1200 {
		keepalive = 1200
	} else if keepalive < 30 {
		keepalive = 30
	}
	cl.State.Keepalive = keepalive
	cl.State.ServerKeepalive = pk.ProtocolVersion == 5 && pk.Connect.Keepalive != keepalive
	cl.Properties.Clean = true
	p.spec.KeepAlive = keepalive
	handshake := p.connect(&p.spec)
	p.connect = nil
	p.spec = biz.SessionSpec{}
	p.chain = nil
	p.link = handshake.Link
	result := handshake.Result
	if !e.clock.Now().Before(p.deadline) || cl.Closed() {
		result = biz.Aborted
	}
	if result == biz.Accepted && !p.link.Ready() {
		result = biz.TakenOver
	}
	if result != biz.Accepted {
		final, code := p.refuse(result, false)
		if handshake.Session.DeviceID != [16]byte{} {
			e.handler.Rejected(handshake.Session, final, code)
		}
		return packets.ErrRejectPacket
	}
	cl.ID = handshake.Session.ConnectionID()
	cl.Properties.Username = nil
	return nil
}

// OnConnectAuthenticate 只有 OnConnect 完成全部检查后才允许进入引擎会话树。
func (*Engine) OnConnectAuthenticate(cl *mqtt.Client, _ packets.Packet) bool {
	return state(cl).link != nil
}

// OnPacketEncode 通告平台限制和被覆盖的会话有效期。
func (e *Engine) OnPacketEncode(cl *mqtt.Client, pk packets.Packet) packets.Packet {
	if pk.FixedHeader.Type != packets.Connack || pk.ReasonCode != 0 {
		return pk
	}
	p := state(cl)
	if !p.link.Ready() || !e.clock.Now().Before(p.deadline) {
		cl.Stop(packets.ErrRejectPacket)
	}
	if pk.ProtocolVersion == 5 {
		pk.Properties.MaximumPacketSize = e.broker.Options.Capabilities.MaximumPacketSize
		pk.Properties.TopicAliasMaximum = aliasMaximum
		pk.Properties.RetainAvailableFlag = true
		pk.Properties.SharedSubAvailableFlag = true
		pk.Properties.SessionExpiryIntervalFlag = p.expiry
	}
	return pk
}

// OnSessionEstablished 只在 CONNACK 实际写出后触发上线事件与登记复核。
func (e *Engine) OnSessionEstablished(cl *mqtt.Client, _ packets.Packet) {
	p := state(cl)
	// 在开放并发下行前解除握手写时限，避免 WebSocket 控制帧继承已过期的时间。
	err := p.Conn.SetWriteDeadline(time.Time{})
	if err == nil {
		p.online.Store(true)
	}
	p.record(biz.Accepted)
	e.metrics.Connections.Inc()
	p.link.Connected()
	if err != nil {
		// 先登记已写出的成功应答，再允许对账观察关闭。异常断开仍需触发遗嘱。
		cl.StopWriteFailure(fmt.Errorf("mqtt: 解除握手写时限: %w", err))
		p.online.Store(true)
	}
}

func connack(result biz.Result, version byte, retain bool) byte {
	if result == biz.Accepted || result == biz.Aborted {
		return 0
	}
	if version < 5 {
		switch result {
		case biz.BadProtocol:
			return 1
		case biz.BadClientID:
			return 2
		case biz.AuthFailed:
			return 4
		case biz.Banned, biz.NotAuthorized, biz.Unsupported:
			return 5
		default:
			return 3
		}
	}
	return connack5(result, retain)
}

func connack5(result biz.Result, retain bool) byte {
	switch result {
	case biz.BadProtocol:
		return 0x84
	case biz.BadClientID:
		return 0x85
	case biz.AuthFailed:
		return 0x86
	case biz.NotAuthorized:
		return 0x87
	case biz.Unsupported:
		if retain {
			return 0x9a
		}
		return 0x8c
	case biz.Banned:
		return 0x8a
	case biz.RateLimited:
		return 0x9f
	case biz.TenantSuspended:
		return 0x97
	case biz.Overloaded, biz.Draining:
		return 0x89
	default:
		return 0x88
	}
}
