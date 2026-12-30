// SPDX-License-Identifier: MIT

package mqtt

import (
	"errors"
	"sync/atomic"

	"github.com/mochi-mqtt/server/v2/packets"
)

// PublishOwnedToClient 将只读载荷交给按需写者，返回降级后的 QoS。
// 调用方和钩子都不得改写载荷。无论入队失败、确认还是断开，最后一份引用消失时
// 恰好调用一次 done。回调只归还资源，不得阻塞或重入客户端。
func (s *Server) PublishOwnedToClient(cl *Client, sub packets.Subscription, pk packets.Packet, done func()) (byte, error) {
	if done == nil {
		return 0, errors.New("PublishOwnedToClient requires a release callback")
	}
	if cl != nil && cl.State.outbound != nil {
		done()
		return 0, errors.New("PublishOwnedToClient requires on-demand writes")
	}
	pk.OutboundLease = packets.NewOutboundLease(done)
	out, err := s.deliverToClient(cl, sub, &pk, true)
	if err != nil {
		pk.OutboundLease.Release()
	}
	return out.FixedHeader.Qos, err
}

// 只有托管载荷可按引用转交写者。其余字段仍通过原 Copy 隔离。
func deliveryCopy(pk *packets.Packet, direct bool) *packets.Packet {
	if !direct || pk.OutboundLease == nil {
		out := pk.Copy(false)
		return &out
	}
	payload := pk.Payload
	pk.Payload = nil
	out := pk.Copy(false)
	pk.Payload, out.Payload, out.OutboundLease = payload, payload, pk.OutboundLease
	return &out
}

func releaseQueued(pk *packets.Packet) {
	pk.OutboundLease.Release()
}

// 调用前已关闭入队入口。与 PUBACK、会话清理竞争时仅实际删除者归还额度。
func (cl *Client) releaseOwnedInflight() {
	table := cl.State.Inflight
	var held []*packets.OutboundLease
	table.Lock()
	for id, pk := range table.internal {
		if pk.OutboundLease != nil {
			held = append(held, pk.OutboundLease)
			delete(table.internal, id)
		}
	}
	table.Unlock()
	if len(held) > 0 {
		atomic.AddInt64(&cl.ops.info.Inflight, -int64(len(held)))
		for _, lease := range held {
			lease.Release()
		}
	}
}
