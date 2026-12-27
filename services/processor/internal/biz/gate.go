package biz

import "sync"

// PullControl 是单个消费者的拉取控制端口。
type PullControl interface {
	Pause()
	Resume()
}

// Gate 汇总各依赖的暂停原因。状态改变与暂停拉取串行执行，保证返回 Hold 前已经暂停。
type Gate struct {
	mu       sync.Mutex
	consumer PullControl
	reasons  map[string]bool
}

// Bind 在启动消费之前绑定控制端，并应用已登记的暂停原因。
func (g *Gate) Bind(c PullControl) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.consumer = c
	if len(g.reasons) > 0 {
		c.Pause()
	}
}

// Set 由熔断状态变化回调使用。同一依赖的重复通知是幂等的。
func (g *Gate) Set(reason string, paused bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.reasons[reason] == paused {
		return
	}
	if paused {
		if g.reasons == nil {
			g.reasons = make(map[string]bool)
		}
		g.reasons[reason] = true
		if g.consumer != nil && len(g.reasons) == 1 {
			g.consumer.Pause()
		}
		return
	}
	delete(g.reasons, reason)
	if g.consumer != nil && len(g.reasons) == 0 {
		g.consumer.Resume()
	}
}

// Paused 表示仍有至少一个依赖要求暂停拉取。
func (g *Gate) Paused() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.reasons) != 0
}
