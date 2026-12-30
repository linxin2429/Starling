// SPDX-License-Identifier: MIT

package packets

import "sync/atomic"

// OutboundLease 跟踪定向投递的写队列和在途记录。PUBACK 可能早于 Write 返回。
type OutboundLease struct {
	refs atomic.Int32
	done func()
}

// NewOutboundLease 预占写队列的一份，未能入队时由发起方归还。
func NewOutboundLease(done func()) *OutboundLease {
	l := &OutboundLease{done: done}
	l.refs.Store(1)
	return l
}

func (l *OutboundLease) Retain() {
	if l != nil {
		l.refs.Add(1)
	}
}

func (l *OutboundLease) Release() {
	if l != nil && l.refs.Add(-1) == 0 {
		l.done()
	}
}
