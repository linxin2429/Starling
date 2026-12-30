package biz

import (
	"bytes"
	"sync"
	"sync/atomic"
)

const (
	outboundLimit = 192 << 20
	// 写队列及在途表的报文头、回执与释放回调。可变长字段另计。
	outboundOverhead = 2 << 10
)

// OutboundBudget 限制整个节点排队、写出中和未确认的下行。零值可用。
type OutboundBudget struct {
	used atomic.Int64
}

type broadcastPayload struct {
	mu      sync.Mutex
	payload []byte
	refs    int
	release func()
}

// PrepareBroadcast 在私有的下行消息上建立广播范围，返回的函数在同步分发结束时调用。
// 即使前面的设备已经确认，分发者仍持有一份引用供后面的设备复用。
func (m *Outbound) PrepareBroadcast() func() {
	shared := &broadcastPayload{refs: 1}
	m.shared = shared
	return func() {
		m.shared = nil
		shared.done()
	}
}

func (s *broadcastPayload) done() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refs--
	if s.refs == 0 && s.release != nil {
		s.payload = nil
		s.release()
	}
}

// Retain 在入队前申请额度，成功时返回只读副本，并由传输层在最后一次使用后归还。
// 广播在第一个接收者准入时才复制正文。每个接收者独立计入主题、属性和投递状态。
func (b *OutboundBudget) Retain(m *Outbound, properties int, observe func(float64)) ([]byte, func(), bool) {
	state := int64(outboundOverhead + len(m.Topic) + properties)
	body := int64(len(m.Payload))
	shared := m.shared
	if shared != nil {
		shared.mu.Lock()
		defer shared.mu.Unlock()
		if shared.release != nil {
			body = 0
		}
	}
	if !b.reserve(state + body) {
		return nil, nil, false
	}
	observe(float64(state + body))
	if shared == nil {
		return bytes.Clone(m.Payload), func() { b.release(state+body, observe) }, true
	}
	if shared.release == nil {
		shared.payload = bytes.Clone(m.Payload)
		shared.release = func() { b.release(body, observe) }
	}
	shared.refs++
	return shared.payload, func() {
		b.release(state, observe)
		shared.done()
	}, true
}

func (b *OutboundBudget) reserve(size int64) bool {
	for {
		n := b.used.Load()
		if size > outboundLimit-n {
			return false
		}
		if b.used.CompareAndSwap(n, n+size) {
			return true
		}
	}
}

func (b *OutboundBudget) release(n int64, observe func(float64)) {
	observe(-float64(n))
	b.used.Add(-n)
}
