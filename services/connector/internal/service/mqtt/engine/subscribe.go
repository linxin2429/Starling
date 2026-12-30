package engine

import (
	"strings"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

// OnSubscribe 在引擎写入订阅树之前按当前条目和同包新增项逐项判定。
func (e *Engine) OnSubscribe(cl *mqtt.Client, pk packets.Packet) packets.Packet {
	p := state(cl)
	seen := cl.State.Subscriptions.GetAll()
	p.subacks = make([]byte, len(pk.Filters))
	for i := range pk.Filters {
		f := &pk.Filters[i]
		_, exists := seen[f.Filter]
		reason, code := checkFilter(p.link, f.Filter, exists || len(seen) < e.cfg.MaxSubscriptions)
		if code == 0 {
			// 客户端和订阅树只需保存过滤器，不应持有完整 SUBSCRIBE 帧。
			f.Filter = strings.Clone(f.Filter)
			seen[f.Filter] = *f
			continue
		}
		p.link.SubscriptionRejected(f.Filter, reason)
		if pk.ProtocolVersion < 5 {
			code = 0x80
		}
		p.subacks[i] = code
		f.Filter = ""
	}
	return pk
}

func checkFilter(link biz.Link, filter string, available bool) (biz.Reason, byte) {
	switch {
	case topic.IsShared(filter):
		return biz.SharedSubscription, 0x9e
	case !link.Ready() || !link.CanSubscribe(filter):
		return biz.ACLDenied, 0x87
	case !available:
		return biz.SubscriptionLimit, 0x97
	default:
		return "", 0
	}
}

// OnSubscribed 仅改写明确被接入层拒绝的 SUBACK，其余保留引擎结果。
func (*Engine) OnSubscribed(cl *mqtt.Client, _ packets.Packet, codes []byte) {
	p := state(cl)
	for i, code := range p.subacks {
		if code != 0 {
			codes[i] = code
		}
	}
	p.subacks = nil
}
