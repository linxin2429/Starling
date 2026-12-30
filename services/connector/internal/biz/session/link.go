package session

import (
	"context"
	"crypto/x509"
	"errors"
	"sync"
	"time"

	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/biz/admission"
	"github.com/linxin2429/Starling/services/connector/internal/biz/connevent"
	"github.com/linxin2429/Starling/services/connector/internal/biz/uplink"
)

type phase uint8

const (
	pending phase = iota
	registered
	online
	draining // 不再接收新上行，但在途确认仍可完成，接管与吊销可中断等待。
	closing
	finished
)

type link struct {
	hub                    *Hub
	wire                   biz.Wire
	chain                  []*x509.Certificate
	will                   *biz.Message
	willBytes              int64
	mu                     sync.RWMutex
	down                   sync.Mutex
	session                biz.Session
	serialIndex            int // 登记时写入，发布到 current 后不再变更。
	reviewPosition         int // 由复核队列锁保护，0 表示不在堆中。
	reviewOrder            uint64
	state                  phase
	ignoredRetain          bool
	kickedBelow            int64
	reason                 biz.Reason
	cancelDrain            context.CancelFunc
	closeTime, nextReview  time.Time
	authenticated          time.Time
	reviewing, reviewAgain bool
	reviewDelay            time.Duration
	releaseProbe           func()
	events                 *connevent.Pair
	stream                 *uplink.Stream
	flow                   *admission.Flow
}

// Connect 在返回成功之前完成接管。已登记的连接即使被拒绝也带回 Link，由引擎兜底触发 Closed。
func (h *Hub) Connect(ctx context.Context, spec *biz.SessionSpec, wire biz.Wire) biz.Handshake {
	h.active.Add(1)
	if h.Draining() {
		h.finished()
		return biz.Handshake{Result: biz.Draining}
	}
	l := &link{hub: h, wire: wire, will: spec.Will, ignoredRetain: spec.WillRetainIgnored, chain: spec.Identity.Chain}
	session, c, result := h.Auth.Authenticate(ctx, spec, l)
	hs := biz.Handshake{Session: session, Result: result}
	if c.Status != biz.Registered {
		current := l.Session()
		h.table.remove(l, &current)
		l.probeDone()
		l.releaseWill()
		if h.Draining() {
			hs.Result = biz.Draining
		}
		h.finished()
		return hs
	}
	hs.Link = l
	if c.PriorNode != "" && c.PriorNode != h.opts.Node {
		h.Control.Send(ctx, c.PriorNode, biz.Control{
			Action: biz.KickSession, ClientID: session.ClientID(),
			TenantID: session.TenantID, Epoch: session.Epoch, Reason: string(biz.SessionTakenOver),
		})
	}
	switch {
	case h.Draining():
		hs.Result = biz.Draining
	case !l.Ready():
		hs.Result = biz.TakenOver
	case ctx.Err() != nil || wire.Closed():
		hs.Result = biz.Aborted
	}
	return hs
}

// Update 在每次取得认证上下文之后重新关联二级索引。先到达的踢线不会因刷新上下文丢失。
func (l *link) Update(s biz.Session) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.state != pending {
		return false
	}
	l.hub.table.pending(l, &l.session, &s)
	l.session = s
	return true
}

// Reserve 在认证和遗嘱 ACL 通过后申请分区探测资格、建连令牌和遗嘱额度。
func (l *link) Reserve(ctx context.Context, d biz.Device) biz.Result {
	l.probeDone()
	release, result := l.hub.Events.Admit(ctx, d)
	l.releaseProbe = release
	if result == biz.Accepted && !l.reserveWill() {
		return biz.Overloaded
	}
	return result
}

func (l *link) probeDone() {
	if l.releaseProbe != nil {
		l.releaseProbe()
		l.releaseProbe = nil
	}
}

// Claim 串行执行跨槽索引与登记。任一步的结果未知时保留索引，由对账读取实际条目后决定清理索引或补发离线。
func (l *link) Claim(ctx context.Context, g biz.Generation) (biz.Claim, error) {
	h := l.hub
	s := l.Session()
	unlock := h.table.lock(s.Key)
	defer unlock()
	if !h.ValidLease() {
		return biz.Claim{}, errors.New("节点租约失效")
	}
	l.mu.RLock()
	active := l.state == pending
	l.mu.RUnlock()
	if !active || h.Draining() || l.wire.Closed() {
		return biz.Claim{Status: biz.Superseded}, nil
	}
	if err := h.Registry.Index(ctx, s.Node, []biz.Key{s.Key}); err != nil {
		// 请求可能已发出并生效，只是没有等到应答。
		h.table.markUnknown(s.Key, true)
		return biz.Claim{}, err
	}
	// 索引和设备条目可能在不同分片。索引写入期间租约一旦失效，不能再登记。
	if !h.ValidLease() {
		h.releasePending(ctx, s)
		return biz.Claim{}, errors.New("写入索引期间节点租约失效")
	}
	c, err := h.Registry.Claim(ctx, s, g)
	switch {
	case err != nil:
		h.table.markUnknown(s.Key, true)
		return biz.Claim{}, err
	case c.Status != biz.Registered:
		h.releasePending(ctx, s)
	default:
		l.register(ctx, s, c.Epoch)
	}
	return c, nil
}

func (h *Hub) releasePending(ctx context.Context, s biz.Session) {
	if h.reaped.Load() {
		return
	}
	if err := h.Registry.Release(ctx, s); err != nil {
		h.table.markUnknown(s.Key, true)
		h.Log.Failure(ctx, "release_pending", err)
	}
}

func (l *link) register(ctx context.Context, s biz.Session, epoch int64) {
	h := l.hub
	l.mu.Lock()
	l.session.Epoch = epoch
	if h.Security != nil {
		l.authenticated = h.Clock.Now()
		h.Security.Open(s.TenantID, l.authenticated)
	}
	l.events = h.Events.Open(s.Key)
	l.stream = h.Uplink.NewStream()
	l.flow = h.Gate.NewFlow(s.Gateway)
	if l.state == pending {
		l.state = registered
	}
	if l.state < closing && epoch < l.kickedBelow {
		l.state = closing
		l.reason = biz.SessionTakenOver
		l.closeTime = h.Clock.Now()
	}
	previous := h.table.registered(s.Key, l)
	l.mu.Unlock()
	if previous != nil && previous != l {
		previous.close(ctx, biz.SessionTakenOver)
	}
}

func (l *link) Session() biz.Session {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.session
}

func (l *link) Ready() bool {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.state == online || l.state == registered
}

// CanAcknowledge 在摘流时允许已提交上行完成回执，接管和吊销立即停止确认。
func (l *link) CanAcknowledge() bool {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.state == online || l.state == draining
}

func (l *link) Closing() biz.Reason {
	l.mu.RLock()
	defer l.mu.RUnlock()
	switch {
	case l.reason != "":
		return l.reason
	case l.state != online || l.wire.Closed():
		return biz.ConnectionLost
	default:
		return ""
	}
}
