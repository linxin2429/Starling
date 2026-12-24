package biz

import (
	"time"
	"uuid"

	"go.opentelemetry.io/otel/trace"
)

// message 是扇出时唯一被保留的事件内容，不保留原始报文与闭包。
type message struct {
	Frame
	received time.Time
	origin   trace.SpanContext
	kind     Kind
	device   uuid.UUID
	task     TaskKind
	creator  string
}

func (u *Update) encode() *message {
	if u.encoded == nil && u.encodeErr == nil {
		frame, err := u.Encode()
		if err != nil {
			u.encodeErr = err
			return nil
		}
		u.encoded = &message{
			Frame: frame, received: u.Received, origin: u.Origin, kind: u.Kind,
			device: u.Device, task: u.TaskKind, creator: u.Creator,
		}
	}
	return u.encoded
}

type item struct {
	charged bool
	cause   string
	msg     *message
	owner   *tenant
	paused  time.Duration
}

// ring 按需扩展，不为每条空闲连接预分配 256 个位置。
type ring struct {
	buf          []item
	first, count int
	bytes        int64
}

func (q *ring) push(v item) {
	if q.count == len(q.buf) {
		buf := make([]item, max(4, q.count*2))
		copy(buf, q.buf[q.first:])
		copy(buf[q.count-q.first:], q.buf[:q.first])
		q.buf = buf
		q.first = 0
	}
	q.buf[(q.first+q.count)%len(q.buf)] = v
	q.count++
	q.bytes += int64(len(v.msg.Data))
}

func (q *ring) pop() item {
	v := q.buf[q.first]
	q.buf[q.first] = item{}
	q.first = (q.first + 1) % len(q.buf)
	q.count--
	q.bytes -= int64(len(v.msg.Data))
	return v
}

func (s *Session) account(t *tenant, delta int64) {
	if t != nil {
		t.queued.Add(delta)
	}
	s.hub.queued.Add(delta)
	s.hub.deps.Metrics.Queued(delta)
}

func (s *Session) releaseItem(v item) {
	if v.charged {
		s.account(v.owner, -int64(len(v.msg.Data)))
	}
}

// 当上限已到，优先保留较新的更新。每个空队列保底一条，包括超过字节上限的大帧。
func (s *Session) full(q *ring, n int64, limit int) string {
	if q.count == 0 {
		return ""
	}
	cfg := s.hub.opts.Queue
	switch {
	case q.count >= limit || q.bytes+n > cfg.Bytes:
		return "queue_overflow"
	case s.tenant.Load() != nil && s.tenant.Load().queued.Load()+n > cfg.TenantBytes:
		return "tenant_memory"
	case s.hub.queued.Load()+n > cfg.TotalBytes:
		return "replica_memory"
	default:
		return ""
	}
}

func (s *Session) enqueue(q *ring, msg *message, paused time.Duration) {
	owner := s.tenant.Load()
	s.account(owner, int64(len(msg.Data)))
	q.push(item{charged: true, msg: msg, owner: owner, paused: paused})
	signal(s.wake)
}

func (s *Session) allowed(kind Kind, id uuid.UUID, task TaskKind, creator string) bool {
	if kind == Task {
		return s.types&Task != 0 && s.access.mayRead(task, creator)
	}
	return s.visible[id]&kind != 0
}

func (s *Session) deliver(u *Update) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ending != nil || !s.allowed(u.Kind, u.Device, u.TaskKind, u.Creator) {
		return
	}
	m := u.encode()
	if m == nil {
		return
	}
	limit := s.hub.opts.Queue.Frames
	n := int64(len(m.Data))
	for {
		reason := s.full(&s.updates, n, limit)
		if reason == "" {
			break
		}
		old := s.updates.pop()
		s.releaseItem(old)
		s.dropped++
		s.hub.deps.Metrics.Dropped(reason, 1)
		now := s.now()
		if s.overflow.Start.IsZero() {
			s.slowFrom = now.Add(-s.totalPaused(now))
		}
		s.overflow.merge("queue_overflow", old.msg.kind, now)
	}
	s.enqueue(&s.updates, m, s.totalPaused(s.now()))
}

// 只在清空权限已不允许的更新时遍历队列，保留其他消息的相对顺序，不触发 DataLoss。
func (s *Session) filterLocked() {
	for range s.updates.count {
		v := s.updates.pop()
		m := v.msg
		if s.allowed(m.kind, m.device, m.task, m.creator) {
			s.updates.push(v)
		} else {
			s.releaseItem(v)
		}
	}
}

func (s *Session) clearLocked() {
	for _, q := range []*ring{&s.updates, &s.controls} {
		for q.count > 0 {
			s.releaseItem(q.pop())
		}
	}
}

const responseLimit = 64

func (s *Session) respondLocked(c Control) {
	if s.ending != nil {
		return
	}
	c.ConnectionID = s.id
	f, err := s.conn.Encode(c)
	if err != nil {
		s.closeLocked(failure(c.RequestID, ErrInternal))
		return
	}
	if s.full(&s.controls, int64(len(f.Data)), responseLimit) != "" {
		s.closeLocked(failure(c.RequestID, quota("unread_responses", responseLimit)))
		return
	}
	s.enqueue(&s.controls, &message{Frame: f}, 0)
}
