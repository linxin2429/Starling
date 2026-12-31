package uplink

import (
	"context"
	"sync"

	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

// Stream 是一条连接的 QoS1 确认队列。队首完成者负责连续写出已完成的确认，
// 其他完成者只更新自己的结果，不等待套接字写操作。
type Stream struct {
	service          *Service
	slots            chan struct{}
	mu               sync.Mutex
	reading, writing bool
	head, tail       *entry
	idle             chan struct{}
}

type entry struct {
	next     *entry
	callback func(biz.Ack)
	ack      biz.Ack
	ready    bool
}

// NewStream 为已登记的会话分配独立名额和确认顺序。
func (s *Service) NewStream() *Stream {
	return &Stream{service: s, slots: make(chan struct{}, s.cfg.InflightPerConnection)}
}

// Submit 在读循环中按接收顺序发起发布，后台等待 PubAck 和必要的重试。
func (s *Stream) Submit(ctx context.Context, event *biz.Envelope, done func(biz.Ack)) biz.Ack {
	started := s.service.clock.Now()
	slot := s.enqueue(ctx, done)
	if slot == nil {
		return biz.Ack{Result: biz.TakenOver}
	}
	part := s.service.publisher.Partition(event.Session.DeviceID)
	if !s.service.admit(ctx, part, event, started) {
		s.complete(slot, biz.Ack{Result: biz.Unavailable})
		return biz.Ack{Result: biz.Queued}
	}
	if s.service.enframe(ctx, part, event, s.service.regular, s, slot) {
		return biz.Ack{Result: biz.Queued}
	}
	pending := s.service.submit(ctx, part, event)
	if !s.service.tasks.Go(func() { s.complete(slot, pending.await(ctx)) }) {
		pending.release()
		s.complete(slot, biz.Ack{Result: biz.TakenOver})
	}
	return biz.Ack{Result: biz.Queued}
}

// Immediate 已知结果的 QoS1 发布也必须排队，不能越过之前尚未确认的上行。
func (s *Stream) Immediate(ctx context.Context, ack biz.Ack, done func(biz.Ack)) biz.Ack {
	slot := s.enqueue(ctx, done)
	if slot == nil {
		return biz.Ack{Result: biz.TakenOver}
	}
	s.complete(slot, ack)
	return biz.Ack{Result: biz.Queued}
}

func (s *Stream) enqueue(ctx context.Context, done func(biz.Ack)) *entry {
	select {
	case s.slots <- struct{}{}:
	case <-ctx.Done():
		return nil
	case <-s.service.tasks.Done():
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	slot := &entry{callback: done}
	if s.tail == nil {
		s.head = slot
	} else {
		s.tail.next = slot
	}
	s.tail = slot
	return slot
}

func (s *Stream) complete(slot *entry, ack biz.Ack) {
	s.mu.Lock()
	defer s.mu.Unlock()
	slot.ack, slot.ready = ack, true
	if s.writing {
		return
	}
	s.writing = true
	for s.head != nil && s.head.ready {
		first := s.head
		s.head = first.next
		first.next = nil
		if s.head == nil {
			s.tail = nil
		}
		s.mu.Unlock()
		first.callback(first.ack)
		<-s.slots
		s.mu.Lock()
	}
	s.writing = false
	s.signalIdle()
}

// BeginRead 在连接状态锁内登记当前读循环。包括尚未取得提交名额的上行和同步 QoS2。
func (s *Stream) BeginRead() {
	s.mu.Lock()
	s.reading = true
	s.mu.Unlock()
}

// EndRead 在一次上行处理结束时唤醒摘流任务，异步确认仍由队列跟踪。
func (s *Stream) EndRead() {
	s.mu.Lock()
	s.reading = false
	s.signalIdle()
	s.mu.Unlock()
}

func (s *Stream) signalIdle() {
	if s.idle != nil && !s.reading && !s.writing && s.head == nil {
		close(s.idle)
		s.idle = nil
	}
}

// Drain 在停止读取新报文后等待所有已排队的确认写出。
func (s *Stream) Drain(ctx context.Context) error {
	s.mu.Lock()
	if s.idle == nil && (s.reading || s.writing || s.head != nil) {
		s.idle = make(chan struct{})
	}
	idle := s.idle
	s.mu.Unlock()
	if idle == nil {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-idle:
		return nil
	}
}
