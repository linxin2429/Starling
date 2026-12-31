// Package session 编排当前节点的认证、会话接管、复核与离线确认。
package session

import (
	"hash/maphash"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/biz/downlink"
)

type (
	// 每台设备通常只有一个连接。接管时把新连接留在索引中，旧连接退出即释放额外的集合。
	set struct {
		latest *link
		others map[*link]struct{}
	}
	shard struct {
		mu        sync.RWMutex
		current   map[biz.Key]*link
		pending   map[biz.Key]set
		uncertain map[biz.Key]struct{}
	}
)

type table struct {
	seed             maphash.Seed
	shards           [256]shard
	serial           [4096]sync.Mutex
	mu               sync.RWMutex
	devices, tenants map[uuid.UUID]set
	fingerprints     map[string]set
}

func newTable() *table {
	t := &table{
		seed: maphash.MakeSeed(), devices: make(map[uuid.UUID]set), tenants: make(map[uuid.UUID]set),
		fingerprints: make(map[string]set),
	}
	for i := range t.shards {
		sh := &t.shards[i]
		sh.current = make(map[biz.Key]*link)
		sh.pending = make(map[biz.Key]set)
		sh.uncertain = make(map[biz.Key]struct{})
	}
	return t
}

func (t *table) shard(k biz.Key) *shard {
	return &t.shards[maphash.Comparable(t.seed, k)%uint64(len(t.shards))]
}

func (t *table) serialIndex(k biz.Key) int {
	return int(maphash.Comparable(t.seed, k) % uint64(len(t.serial)))
}

// lock 只串行化同一设备的跨槽操作，不在网络往返期间占用会话表的读写锁。
func (t *table) lock(k biz.Key) func() {
	mu := &t.serial[t.serialIndex(k)]
	mu.Lock()
	return mu.Unlock
}

func (s *set) add(l *link) {
	if s.latest == l {
		return
	}
	if _, ok := s.others[l]; ok {
		return
	}
	if s.latest != nil {
		if s.others == nil {
			s.others = make(map[*link]struct{})
		}
		s.others[s.latest] = struct{}{}
	}
	s.latest = l
}

func (s set) snapshot() []*link {
	if s.latest == nil && s.others == nil {
		return nil
	}
	out := make([]*link, 0, len(s.others)+1)
	if s.latest != nil {
		out = append(out, s.latest)
	}
	return slices.AppendSeq(out, maps.Keys(s.others))
}

func index[K comparable](m map[K]set, k K, l *link, add bool) {
	s := m[k]
	switch {
	case add:
		s.add(l)
	case s.latest == l:
		s.latest = nil
	default:
		delete(s.others, l)
		if len(s.others) == 0 {
			s.others = nil
		}
	}
	if s.latest == nil && s.others == nil {
		delete(m, k)
		return
	}
	m[k] = s
}

func (t *table) secondary(l *link, s *biz.Session, add bool) {
	index(t.devices, s.DeviceID, l, add)
	index(t.tenants, s.TenantID, l, add)
	if s.Fingerprint != "" {
		index(t.fingerprints, s.Fingerprint, l, add)
	}
}

// pending 在一个临界区内更新全部二级索引。持锁顺序为连接、分片、二级索引。
// 反向查找总是先取快照再逐个核实连接，不在持有索引锁时调用连接方法。
func (t *table) pending(l *link, old, next *biz.Session) {
	sh := t.shard(next.Key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	t.mu.Lock()
	defer t.mu.Unlock()
	if old.DeviceID != uuid.Nil {
		t.secondary(l, old, false)
	}
	index(sh.pending, next.Key, l, true)
	t.secondary(l, next, true)
}

func (t *table) registered(k biz.Key, l *link) *link {
	l.serialIndex = t.serialIndex(k)
	sh := t.shard(k)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	previous := sh.current[k]
	index(sh.pending, k, l, false)
	sh.current[k] = l
	delete(sh.uncertain, k)
	return previous
}

func (t *table) remove(l *link, s *biz.Session) {
	if s.DeviceID == uuid.Nil {
		return
	}
	sh := t.shard(s.Key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	t.mu.Lock()
	defer t.mu.Unlock()
	t.secondary(l, s, false)
	index(sh.pending, s.Key, l, false)
	if sh.current[s.Key] == l {
		delete(sh.current, s.Key)
	}
}

func (t *table) current(k biz.Key) *link {
	sh := t.shard(k)
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	return sh.current[k]
}

// Current 返回最新登记的连接，调用者须继续检查其状态与身份。
func (h *Hub) Current(k biz.Key) downlink.Target {
	if l := h.table.current(k); l != nil {
		return l
	}
	return nil
}

// Connection 按精确的连接 ID 查找广播或系统回复接收者。
func (h *Hub) Connection(id string) downlink.Target {
	clientID, _, found := strings.Cut(id, "#")
	if !found {
		return nil
	}
	key, err := biz.ParseKey(clientID)
	if err != nil {
		return nil
	}
	if l := h.table.current(key); l != nil && l.Session().ConnectionID() == id {
		return l
	}
	return nil
}

func (t *table) all() []*link {
	var out []*link
	for i := range t.shards {
		sh := &t.shards[i]
		sh.mu.RLock()
		out = slices.AppendSeq(out, maps.Values(sh.current))
		sh.mu.RUnlock()
	}
	return out
}

func (t *table) targets(c biz.Control) []*link {
	if c.Action == biz.KickSession {
		k, err := biz.ParseKey(c.ClientID)
		if err != nil {
			return nil
		}
		sh := t.shard(k)
		sh.mu.RLock()
		defer sh.mu.RUnlock()
		links := sh.pending[k].snapshot()
		if l := sh.current[k]; l != nil {
			links = append(links, l)
		}
		return links
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	var matches set
	switch c.Action {
	case biz.KickDevice:
		matches = t.devices[c.DeviceID]
	case biz.KickCertificate:
		matches = t.fingerprints[c.Fingerprint]
	case biz.KickTenant:
		matches = t.tenants[c.TenantID]
	case biz.KickSession, biz.Drain:
		return nil
	}
	return matches.snapshot()
}

func (t *table) markUnknown(k biz.Key, add bool) {
	sh := t.shard(k)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if add {
		sh.uncertain[k] = struct{}{}
	} else {
		delete(sh.uncertain, k)
	}
}

func (t *table) unknown() []biz.Key {
	var out []biz.Key
	for i := range t.shards {
		sh := &t.shards[i]
		sh.mu.RLock()
		out = slices.AppendSeq(out, maps.Keys(sh.uncertain))
		sh.mu.RUnlock()
	}
	return out
}
