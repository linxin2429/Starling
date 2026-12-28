package dispatch

import (
	"slices"
	"sync"

	"github.com/linxin2429/Starling/services/notify/conf"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

// slots 单副本本地硬上限。租户集群额度还需由 API 在获准时原子扣减。
type slots struct {
	mu                          sync.Mutex
	maxSend, maxQuery, maxProbe int
	channels                    map[biz.Channel]int
	tenants, targets            map[string]int
	query, probe                int
}

func newSlots(c conf.EgressConfig) *slots {
	s := &slots{
		maxSend: c.SendSlots / len(biz.Channels()), maxQuery: c.QuerySlots, maxProbe: c.ProbeSlots,
		channels: map[biz.Channel]int{}, tenants: map[string]int{}, targets: map[string]int{},
	}
	for _, name := range c.EnabledChannels {
		kind := biz.Channel(name)
		if slices.Contains(biz.Channels(), kind) {
			s.channels[kind] = 0
		}
	}
	return s
}

func (s *slots) available() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.query < s.maxQuery || s.probe < s.maxProbe {
		return true
	}
	for _, n := range s.channels {
		if n < s.maxSend {
			return true
		}
	}
	return false
}

func (s *slots) take(o biz.Offer) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	active, ok := s.channels[o.Channel]
	if !ok || len(o.TargetKey) != 32 {
		return false
	}
	switch o.Operation {
	case biz.Send:
		target := string(o.TargetKey)
		if active >= s.maxSend || s.tenants[o.TenantID] >= 8 || s.targets[target] >= 2 {
			return false
		}
		s.channels[o.Channel]++
		s.tenants[o.TenantID]++
		s.targets[target]++
	case biz.Query:
		if s.query >= s.maxQuery {
			return false
		}
		s.query++
	case biz.Probe:
		if s.probe >= s.maxProbe {
			return false
		}
		s.probe++
	default:
		return false
	}
	return true
}

func (s *slots) release(o biz.Offer) {
	s.mu.Lock()
	defer s.mu.Unlock()
	release := func(all map[string]int, key string) {
		all[key]--
		if all[key] == 0 {
			delete(all, key)
		}
	}
	switch o.Operation {
	case biz.Send:
		s.channels[o.Channel]--
		release(s.tenants, o.TenantID)
		release(s.targets, string(o.TargetKey))
	case biz.Query:
		s.query--
	case biz.Probe:
		s.probe--
	}
}
