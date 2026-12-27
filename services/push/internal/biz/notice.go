package biz

import (
	"context"
	"sync"
	"time"
	"uuid"

	"github.com/linxin2429/Starling/pkg/clock"
)

const (
	tokenNotice = iota
	lossNotice
	noticeKinds
)

// 每类通知独自轮转，每个有积压的租户只占一个轮转位置。
// 具体通知内容保存在会话内，重复信号只合并时间与类型。
type notices struct {
	mu       sync.Mutex
	wake     chan struct{}
	round    []uuid.UUID
	byTenant map[uuid.UUID]map[*Session]struct{}
}

func newNotices() *notices {
	return &notices{wake: make(chan struct{}, 1), byTenant: make(map[uuid.UUID]map[*Session]struct{})}
}

func (n *notices) add(s *Session) {
	n.mu.Lock()
	defer n.mu.Unlock()
	id := s.idn.TenantID
	if n.byTenant[id] == nil {
		n.round = append(n.round, id)
		n.byTenant[id] = make(map[*Session]struct{})
	}
	n.byTenant[id][s] = struct{}{}
	signal(n.wake)
}

func (n *notices) remove(s *Session) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.byTenant[s.idn.TenantID], s)
}

func (n *notices) next() *Session {
	n.mu.Lock()
	defer n.mu.Unlock()
	for len(n.round) > 0 {
		id := n.round[0]
		n.round = n.round[1:]
		queue := n.byTenant[id]
		for s := range queue {
			delete(queue, s)
			if len(queue) > 0 {
				n.round = append(n.round, id)
			} else {
				delete(n.byTenant, id)
			}
			return s
		}
		delete(n.byTenant, id)
	}
	return nil
}

func (n *notices) run(ctx context.Context, clk clock.Clock, kind, rate int) {
	step := max(time.Nanosecond, (time.Second+time.Duration(rate)-1)/time.Duration(rate))
	for {
		select {
		case <-ctx.Done():
			return
		case <-n.wake:
		}
		for s := n.next(); s != nil; s = n.next() {
			s.releaseNotice(kind)
			select {
			case <-ctx.Done():
				return
			case <-clk.After(step):
			}
		}
	}
}

func (s *Session) releaseNotice(kind int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ending != nil {
		return
	}
	switch kind {
	case tokenNotice:
		if !s.tokenPending {
			return
		}
		s.tokenPending = false
		if s.conn.SSE {
			s.closeLocked(failure("", ErrRefresh))
			return
		}
		s.pauseLocked(reauthentication, true)
		s.pauseLocked(permissionCheck, false)
		s.announceState = true
	case lossNotice:
		s.lossReady = !s.upstreamLoss.Start.IsZero()
	}
	signal(s.wake)
}

func (s *Session) requireTokenLocked() {
	if s.tokenPending || s.paused&reauthentication != 0 {
		return
	}
	s.pauseLocked(permissionCheck, true)
	s.tokenPending = true
	s.hub.notices[tokenNotice].add(s)
}

func (s *Session) missingLocked(start time.Time) {
	if s.types == 0 {
		return
	}
	s.upstreamLoss.merge("upstream_interrupted", s.types, start)
	if !s.lossReady {
		s.hub.notices[lossNotice].add(s)
	}
}

func (d *DataLoss) merge(cause string, types Kind, at time.Time) {
	d.Cause = cause
	d.Types |= types
	if d.Start.IsZero() || at.Before(d.Start) {
		d.Start = at
	}
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}
