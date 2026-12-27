// Package circuit 为 writer 的每个依赖维护独立熔断状态，并按消费组汇合暂停原因。
package circuit

import "sync"

// Consumer 是可暂停的拉取消费者。暂停时仍处理和续期在途消息。
type Consumer interface {
	Pause()
	Resume()
}

// Gate 使单个消费组受多个熔断保护，且允许 leader 交接时动态替换消费者。
type Gate struct {
	mu        sync.Mutex
	consumers map[*registration]struct{}
	reasons   map[string]bool
}
type registration struct{ consumer Consumer }

// Attach 将消费者纳入暂停门，返回可重复调用的解除函数。
func (g *Gate) Attach(c Consumer) func() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.consumers == nil {
		g.consumers = make(map[*registration]struct{})
	}
	r := &registration{consumer: c}
	g.consumers[r] = struct{}{}
	if len(g.reasons) > 0 {
		c.Pause()
	}
	return func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		delete(g.consumers, r)
	}
}

// Set 仅在暂停原因集合从空变为非空、或从非空变为空时通知消费者。
func (g *Gate) Set(reason string, paused bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.reasons == nil {
		g.reasons = make(map[string]bool)
	}
	before := len(g.reasons) > 0
	if paused {
		g.reasons[reason] = true
	} else {
		delete(g.reasons, reason)
	}
	if before == (len(g.reasons) > 0) {
		return
	}
	for r := range g.consumers {
		if paused {
			r.consumer.Pause()
		} else {
			r.consumer.Resume()
		}
	}
}

// Paused 报告当前是否至少有一个暂停原因。
func (g *Gate) Paused() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.reasons) > 0
}
