package engine

import (
	"errors"
	"net"
	"time"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

// Closed 判断连接是否已终止。
func (p *peer) Closed() bool { return p.client.Closed() }

// Disconnect 以独立的关闭计时器强制限制主动断开时间。关闭底层连接无需获取写锁。
func (p *peer) Disconnect(reason biz.Reason) {
	p.stop.Do(func() {
		p.cause.CompareAndSwap(nil, &reason)
		cl := p.client
		if !p.online.Load() || cl.Properties.ProtocolVersion != 5 {
			cl.Stop(packets.CodeDisconnect)
			return
		}
		timer := p.engine.clock.NewTimer(time.Second)
		done := make(chan struct{})
		go func() {
			select {
			case <-timer.C():
				cl.Stop(packets.CodeDisconnect)
			case <-done:
			}
		}()
		err := cl.WritePacket(packets.Packet{
			FixedHeader: packets.FixedHeader{Type: packets.Disconnect},
			ReasonCode:  disconnectCode(reason),
		})
		close(done)
		timer.Stop()
		cl.Stop(err)
	})
}

func disconnectCode(reason biz.Reason) byte {
	switch reason {
	case biz.SessionTakenOver:
		return 0x8e
	case biz.NodeDrain:
		return 0x8b
	case biz.UplinkFailed:
		return 0x89
	case biz.TooFrequent:
		return 0x96
	case biz.KeepaliveTimeout:
		return 0x8d
	case biz.ProtocolError:
		return 0x87
	default:
		return 0x98
	}
}

// OnDisconnect 归并第一次导致断开的原因，并将遗嘱的触发条件交给会话层。
func (*Engine) OnDisconnect(cl *mqtt.Client, err error, _ bool) { state(cl).detach(err) }

func (p *peer) detach(err error) {
	p.disconnect.Do(func() {
		reason, will := closeReason(err)
		if forced := p.cause.Load(); forced != nil {
			reason = *forced
			will = reason == biz.ProtocolError || reason == biz.KeepaliveTimeout || reason == biz.ConnectionLost
		} else if !p.online.Load() {
			reason, will = biz.ConnectionLost, true
		}
		if p.online.Load() {
			p.engine.metrics.Connections.Dec()
		}
		p.link.Closed(reason, will, p.reasonCode(err, reason))
	})
}

func closeReason(err error) (biz.Reason, bool) {
	switch {
	case errors.Is(err, packets.CodeDisconnectWillMessage):
		return biz.Disconnect, true
	case err == nil || errors.Is(err, packets.CodeDisconnect):
		return biz.Disconnect, false
	case errors.Is(err, packets.ErrKeepAliveTimeout):
		return biz.KeepaliveTimeout, true
	}
	// 同一截止时间既限制读也限制写。响应写超时不能归为设备心跳缺失。
	if op, ok := errors.AsType[*net.OpError](err); ok && op.Op == "write" {
		return biz.ConnectionLost, true
	}
	if n, ok := errors.AsType[net.Error](err); ok && n.Timeout() {
		return biz.KeepaliveTimeout, true
	}
	if _, ok := errors.AsType[packets.Code](err); ok {
		return biz.ProtocolError, true
	}
	return biz.ConnectionLost, true
}

func (p *peer) reasonCode(err error, reason biz.Reason) byte {
	if !p.online.Load() || p.client.Properties.ProtocolVersion != 5 {
		return 0
	}
	if p.cause.Load() != nil || reason == biz.KeepaliveTimeout {
		return disconnectCode(reason)
	}
	if code, ok := errors.AsType[packets.Code](err); ok {
		return code.Code
	}
	return 0
}
