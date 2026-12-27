package biz

import (
	"container/list"
	"sync"
	"time"
	"uuid"

	"github.com/linxin2429/Starling/pkg/clock"
)

type recordKind int

const (
	sessionRevoked recordKind = iota
	userRaised
	tenantDisabled
)

type recordKey struct {
	kind       recordKind
	tenant, id uuid.UUID
}

type record struct {
	key               recordKey
	version           int64
	disabled, expires time.Time
}

// 所有记录使用同一保留时长，所以写入时移到队尾即为按到期时间排序，
// 淘汰和普通写入均为常数时间。集线器释放、广播重置都不影响本表。
type revocations struct {
	mu       sync.Mutex
	clk      clock.Clock
	opts     RevocationOptions
	metrics  Metrics
	entries  map[recordKey]*list.Element
	expiries list.List
}

func newRevocations(opts RevocationOptions, clk clock.Clock, m Metrics) *revocations {
	return &revocations{opts: opts, clk: clk, metrics: m, entries: make(map[recordKey]*list.Element)}
}

func valueOf(e *list.Element) *record {
	if e == nil {
		return nil
	}
	r, _ := e.Value.(*record)
	return r
}

func (r *revocations) removeFirst() {
	e := r.expiries.Front()
	delete(r.entries, valueOf(e).key)
	r.expiries.Remove(e)
}

func (r *revocations) pruneLocked(now time.Time) {
	for r.expiries.Len() > 0 && !now.Before(valueOf(r.expiries.Front()).expires) {
		r.removeFirst()
	}
}

func (r *revocations) prune() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pruneLocked(r.clk.Now())
	r.metrics.Revocations(len(r.entries), 0)
}

func (r *revocations) put(key recordKey, version int64, disabled time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.clk.Now()
	r.pruneLocked(now)
	evicted := 0
	e := r.entries[key]
	if e == nil {
		if r.expiries.Len() >= r.opts.MaxRecords {
			r.removeFirst()
			evicted = 1
		}
		e = r.expiries.PushBack(&record{key: key})
		r.entries[key] = e
	} else {
		r.expiries.MoveToBack(e)
	}
	v := valueOf(e)
	v.expires = now.Add(r.opts.Retention)
	v.version = max(v.version, version)
	if disabled.After(v.disabled) {
		v.disabled = disabled
	}
	r.metrics.Revocations(len(r.entries), evicted)
}

func (r *revocations) check(i Identity, minimum int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pruneLocked(r.clk.Now())
	if r.entries[recordKey{sessionRevoked, i.TenantID, i.ClientID}] != nil {
		return ErrRevoked
	}
	d := valueOf(r.entries[recordKey{kind: tenantDisabled, tenant: i.TenantID}])
	if d != nil && i.Issued.Before(d.disabled.Add(5*time.Second)) {
		return ErrDisabled
	}
	if u := valueOf(r.entries[recordKey{userRaised, i.TenantID, i.UserID}]); u != nil {
		minimum = max(minimum, u.version)
	}
	if i.UserVersion < minimum {
		return ErrRefresh
	}
	return nil
}

// SessionsRevoked 先写副本级记录再遍历用户。直接匹配事件载荷，保证记录即使已被淘汰仍能影响当前会话。
func (h *Hub) SessionsRevoked(tenantID, userID uuid.UUID, ids []uuid.UUID) {
	seen := make(map[uuid.UUID]struct{}, len(ids))
	for _, id := range ids {
		h.records.put(recordKey{sessionRevoked, tenantID, id}, 0, time.Time{})
		seen[id] = struct{}{}
	}
	if t := h.tenant(tenantID); t != nil {
		t.visitUser(userID, func(s *Session) {
			if _, ok := seen[s.idn.ClientID]; ok {
				s.closeLocked(failure("", ErrRevoked))
			}
		})
	}
}

// UserVersionRaised 只会提高要求的用户授权版本。权限核对完成不能清除此下限。
func (h *Hub) UserVersionRaised(tenantID, userID uuid.UUID, minimum int64) {
	h.records.put(recordKey{userRaised, tenantID, userID}, minimum, time.Time{})
	if t := h.tenant(tenantID); t != nil {
		t.visitUser(userID, func(s *Session) {
			s.minimumUV = max(s.minimumUV, minimum)
			if s.active && s.idn.UserVersion < s.minimumUV {
				s.requireTokenLocked()
			}
		})
	}
}

// TenantDisabled 对停用时刻及其后 5 秒的令牌执行停用，允许之后重新登录。
func (h *Hub) TenantDisabled(id uuid.UUID, change time.Time) {
	h.records.put(recordKey{kind: tenantDisabled, tenant: id}, 0, change)
	if t := h.tenant(id); t != nil {
		t.mu.RLock()
		defer t.mu.RUnlock()
		t.eachLocked(func(s *Session) {
			if s.idn.Issued.Before(change.Add(5 * time.Second)) {
				s.closeLocked(failure("", ErrDisabled))
			}
		})
	}
}
