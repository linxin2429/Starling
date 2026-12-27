package downlink

import (
	"context"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

// Message 是已校验的下行。空 DeviceID 表示广播，非空 ConnectionID 表示必须投给原上行连接的系统应答。
type Message struct {
	TenantID, DeviceID uuid.UUID
	Key                biz.Key
	ConnectionID       string
	ViaGateway         bool
	Packet             biz.Outbound
}

// Outcome 在协议回执之外携带本次投递的身份冲突与广播跳过数，供传输边界计数。
type Outcome struct {
	biz.Receipt
	Mismatch bool
	Skipped  int
}

// Dispatcher 使用当前节点的会话表与订阅树投递下行，不自行排队或重试。
type Dispatcher struct {
	Sessions    Sessions
	Subscribers Subscribers
	Clock       clock.Clock
}

// Deliver 依次核对时限、会话身份、关闭状态和 Topic 权限，最后在连接内原子完成准入和写入。
func (d Dispatcher) Deliver(ctx context.Context, m *Message) Outcome {
	if !d.Clock.Now().Before(m.Packet.Expires) {
		return Outcome{Receipt: biz.Receipt{Result: biz.Expired}}
	}
	if ctx.Err() != nil {
		return Outcome{Receipt: biz.Receipt{Result: biz.DeliveryError, Detail: "publish_failed"}}
	}
	// 网关代理子设备在 P4 开放，禁止将此类消息降级写给同名直连设备。
	if m.ViaGateway {
		return Outcome{Receipt: biz.Receipt{Result: biz.NoSession}}
	}
	if m.DeviceID == uuid.Nil {
		return d.broadcast(ctx, m)
	}
	return d.unicast(m)
}

func (d Dispatcher) unicast(m *Message) Outcome {
	var target Target
	if m.ConnectionID != "" {
		target = d.Sessions.Connection(m.ConnectionID)
	} else {
		target = d.Sessions.Current(m.Key)
	}
	missing := Outcome{Receipt: biz.Receipt{Result: biz.NoSession}}
	if target == nil {
		return missing
	}
	s := target.Session()
	if s.TenantID != m.TenantID || s.DeviceID != m.DeviceID {
		missing.Mismatch = true
		return missing
	}
	if s.Key != m.Key || s.Epoch <= 0 || m.ConnectionID != "" && m.ConnectionID != s.ConnectionID() {
		return missing
	}
	switch target.Closing() {
	case biz.NodeDrain:
		return Outcome{Receipt: biz.Receipt{Result: biz.DeliveryError, Detail: "node_draining"}}
	case "":
	default:
		return missing
	}
	if !target.CanSubscribe(m.Packet.Topic) {
		return Outcome{Receipt: biz.Receipt{Result: biz.DeliveryError, Detail: "topic_not_allowed"}}
	}
	return Outcome{Receipt: target.Deliver(&m.Packet, m.ConnectionID == "")}
}

func (d Dispatcher) broadcast(ctx context.Context, m *Message) Outcome {
	out := Outcome{Receipt: biz.Receipt{Result: biz.Written}}
	ids := d.Subscribers.Subscribers(m.Packet.Topic)
	for i, id := range ids {
		// 大范围扇出期间可能已过期，不能把同一条报文交给余下连接。
		if ctx.Err() != nil || !d.Clock.Now().Before(m.Packet.Expires) {
			out.Skipped += len(ids) - i
			break
		}
		if d.deliverCopy(id, m) {
			out.Recipients++
		} else {
			out.Skipped++
		}
	}
	return out
}

func (d Dispatcher) deliverCopy(id string, m *Message) bool {
	target := d.Sessions.Connection(id)
	if target == nil || target.Closing() != "" {
		return false
	}
	s := target.Session()
	if s.TenantID != m.TenantID || s.ProductKey != m.Key.ProductKey || s.Epoch <= 0 || s.ConnectionID() != id {
		return false
	}
	// 只读共享同一份载荷。订阅可能在取得快照后被取消，实际写入由连接在锁内重新匹配。
	return target.CanSubscribe(m.Packet.Topic) && target.Deliver(&m.Packet, false).Result == biz.Written
}
