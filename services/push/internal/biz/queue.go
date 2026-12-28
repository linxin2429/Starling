package biz

import (
	"time"
	"uuid"

	"go.opentelemetry.io/otel/trace"
)

// message 是扇出时唯一被保留的事件内容，不保留原始报文与闭包。
type message struct {
	Frame
	received  time.Time
	changed   time.Time
	origin    trace.SpanContext
	kind      Kind
	device    uuid.UUID
	recipient uuid.UUID
	task      TaskKind
	creator   string
}

func (u *Update) encode() *message {
	if u.encoded == nil && u.encodeErr == nil {
		frame, err := u.Encode()
		if err != nil {
			u.encodeErr = err
			return nil
		}
		u.encoded = &message{
			Frame: frame, received: u.Received, changed: u.Changed, origin: u.Origin, kind: u.Kind,
			device: u.Device, recipient: u.Recipient, task: u.TaskKind, creator: u.Creator,
		}
	}
	return u.encoded
}

type item struct {
	generation uint64
	charged    bool
	cause      string
	msg        *message
	owner      *tenant
	paused     time.Duration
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
	q.push(item{charged: true, msg: msg, owner: owner, paused: paused, generation: s.authGeneration})
	signal(s.wake)
}

const authorizationPause = permissionCheck | scopeRefresh | visibilityExpired | reauthentication

// BoundToGrant 判断提示是否只在原授权代次内有效。原四类更新逐项复核积压。
func (k Kind) BoundToGrant(task TaskKind) bool {
	const boundTasks = DataExport | AlarmExport | RulePublish | RuleRecompute
	return k&(Alarm|PlatformAlarm|Inbox) != 0 || k == Task && task&boundTasks != 0
}

func (s *Session) allowed(kind Kind, device, recipient uuid.UUID, task TaskKind, creator string) bool {
	if !s.active || s.types&kind == 0 {
		return false
	}
	switch kind {
	case Task:
		return s.access.mayRead(task, creator)
	case Inbox:
		return recipient != uuid.Nil() && recipient == s.idn.UserID
	case PlatformAlarm:
		return s.access.types&PlatformAlarm != 0
	default:
		return s.visible[device]&kind != 0
	}
}

func (s *Session) mayWriteLocked(v item) bool {
	m := v.msg
	if m.kind.BoundToGrant(m.task) && v.generation != s.authGeneration {
		return false
	}
	return v.owner == s.tenant.Load() && s.allowed(m.kind, m.device, m.recipient, m.task, m.creator)
}

func (s *Session) invalidateHintsLocked() {
	s.authGeneration++
	s.filterLocked()
}

func (s *Session) discard(v item, reason string) {
	if v.msg.kind.BoundToGrant(v.msg.task) {
		s.hub.deps.Metrics.UpdateDropped(v.msg.kind.String(), reason)
	}
	s.releaseItem(v)
}

func (s *Session) deliver(u *Update) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ending != nil || !s.allowed(u.Kind, u.Device, u.Recipient, u.TaskKind, u.Creator) {
		return
	}
	if u.Kind.BoundToGrant(u.TaskKind) && s.paused&authorizationPause != 0 {
		s.hub.deps.Metrics.UpdateDropped(u.Kind.String(), "authorization")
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
		s.discard(old, reason)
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
		if s.mayWriteLocked(v) {
			s.updates.push(v)
		} else {
			s.discard(v, "authorization")
		}
	}
}

func (s *Session) clearLocked() {
	for _, q := range []*ring{&s.updates, &s.controls} {
		for q.count > 0 {
			s.discard(q.pop(), "closed")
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
