package admission

import (
	"sync"
	"time"

	"golang.org/x/time/rate"
)

// Flow 是单连接流量预算。网关与普通设备的上行条数和字节数独立配置。
type Flow struct {
	gate                  *Gate
	mu                    sync.Mutex
	messages, bytes, down *rate.Limiter
	limited, other        *window
}

// NewFlow 在连接建立时创建具有满桶额度的新预算。
func (g *Gate) NewFlow(gateway bool) *Flow {
	messages, size := g.limits.Uplink, g.limits.UplinkBytes
	if gateway {
		messages, size = g.limits.GatewayUplink, g.limits.GatewayUplinkBytes
	}
	return &Flow{gate: g, messages: messages.bucket(), bytes: size.bucket()}
}

// Uplink 同时检查条数与报文字节数，拒绝时不消耗另一项配额。
func (f *Flow) Uplink(bytes int) bool {
	if bytes < 0 {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.gate.clk.Now()
	return f.messages.TokensAt(now) >= 1 && f.bytes.AllowN(now, bytes) && f.messages.AllowN(now, 1)
}

// Downlink 每个接受的下行占用一个令牌。首次扣减前始终满桶，定向应答无需分配。
func (f *Flow) Downlink() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down == nil {
		f.down = f.gate.limits.Downlink.bucket()
	}
	return f.down.AllowN(f.gate.clk.Now(), 1)
}

// Rejected 按设备协议 §3.4、§11.6 分别判断两类拒绝。任意 60 秒内同类第 101 次触发断开。
func (f *Flow) Rejected(limited bool) bool {
	const threshold = 101
	f.mu.Lock()
	defer f.mu.Unlock()
	w := &f.other
	if limited {
		w = &f.limited
	}
	if *w == nil {
		*w = &window{}
	}
	now := f.gate.clk.Now()
	(*w).record(now, threshold)
	return (*w).full(now, threshold, time.Minute)
}
