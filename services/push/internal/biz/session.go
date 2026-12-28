package biz

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
)

const (
	pendingState   = "pending"
	activeState    = "active"
	suspendedState = "suspended"
	renewState     = "reauthentication_required"
)

type pauseReason uint8

const (
	permissionCheck pauseReason = 1 << iota
	scopeRefresh
	visibilityExpired
	upstreamDown
	reauthentication
)

// Session 表示一个 HTTP 长连接。只有写协程取队列，入队、授权变更与截止时间更新均在会话锁内串行化。
type Session struct {
	hub                 *Hub
	conn                Connection
	id                  string
	created             time.Time
	tenant              atomic.Pointer[tenant]
	mu                  sync.Mutex
	ending              *termination
	wake, closed        chan struct{}
	writing, aborted    bool
	cancelWrite         context.CancelFunc
	writeDone           chan struct{}
	frames, dropped     uint64
	lastRead, lastWrite time.Time
	controls, updates   ring

	// 认证与换令牌等待时间单独计算。
	authenticating, active, handshakeDone bool
	waitStart, authStart                  time.Time
	waitBudget                            time.Duration
	lastUnavailable                       bool
	unavailableCount                      int
	idn                                   Identity
	scope                                 ScopeSnapshot
	access                                grants
	minimumUV                             int64
	revision                              uint64
	authGeneration                        uint64
	permissionRetry                       bool

	state                                            string
	paused                                           pauseReason
	pausedAt, deadline                               time.Time
	pauseTotal                                       time.Duration
	announcedSuspension, announceState, tokenPending bool
	overflow, upstreamLoss                           DataLoss
	slowFrom                                         time.Time
	lossReady, overflowReady                         bool

	// 以下集合的变更同时持有 tenant.mu 和 Session.mu。
	subs                  map[string]Subscription
	pending               map[string]*pendingRequest
	changed               map[string]bool
	types                 Kind
	visible               map[uuid.UUID]Kind
	known                 map[uuid.UUID]visibility
	refresh               map[uuid.UUID]struct{}
	deferred              map[uuid.UUID]backoff
	refreshTrigger        string
	refreshAfter, expires time.Time
	recheckSoon           bool
	quota                 int
}

// ID 返回服务端生成的排障标识。
func (s *Session) ID() string { return s.id }

// Done 在会话决定关闭时关闭，读和心跳协程可据此停止投递。
func (s *Session) Done() <-chan struct{} { return s.closed }

func (s *Session) now() time.Time { return s.hub.deps.Clock.Now() }

// Received 报告任意客户端数据，包括迟到的 pong。
func (s *Session) Received() {
	s.mu.Lock()
	s.lastRead = s.now()
	s.mu.Unlock()
}

// Reject 在仍允许客户端修正输入时返回错误应答。
func (s *Session) Reject(id string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.respondLocked(Control{RequestID: id, Err: err})
}

// ProtocolError 按协议错误关闭，例如二进制帧或非法 UTF-8。
func (s *Session) ProtocolError(id string, code int, err error) {
	s.terminate(termination{requestID: id, cause: err, code: code, reason: "protocol"})
}

// Disconnected 在客户端断开或读协程退出时终止写出。
func (s *Session) Disconnected() { s.terminate(termination{code: 1000, reason: "client"}) }

func (s *Session) terminate(c termination) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeLocked(c)
}

func (s *Session) closeLocked(c termination) {
	if s.ending != nil {
		return
	}
	s.ending = &c
	close(s.closed)
	s.clearLocked()
	for _, n := range s.hub.notices {
		n.remove(s)
	}
	if s.cancelWrite != nil {
		cancel, done := s.cancelWrite, s.writeDone
		s.hub.writers.Go(func() {
			select {
			case <-done:
			case <-s.hub.deps.Clock.After(2 * time.Second):
				cancel()
			}
		})
	}
	signal(s.wake)
}

// Release 回收连接和全部附属资源。调用方应先等待读写、认证协程退出。
// 未进入写循环（如升级失败、SSE 准备失败）时传入握手错误，用于指标分类。
func (s *Session) Release(err error) {
	h := s.hub
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.sessions[s]; !ok {
		return
	}
	t := s.tenant.Load()
	if t != nil {
		t.mu.Lock()
		defer t.mu.Unlock()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ending == nil {
		if err == nil {
			s.closeLocked(termination{code: 1000, reason: "client"})
		} else {
			s.closeLocked(failure("", err))
		}
	}
	if !s.handshakeDone {
		if err == nil {
			err = s.ending.cause
		}
		if err == nil {
			err = ErrUnauthorized
		}
		if s.lastUnavailable && s.ending.reason == "client" {
			err = ErrUnavailable
		}
		s.handshakeLocked(err)
	} else if s.active {
		h.deps.Metrics.Closed(s.ending.reason)
	}
	h.deps.Access.Info("实时连接已关闭", "connection_id", s.id, "transport", s.conn.transport(),
		"client_ip", s.conn.IP, "tenant_id", s.idn.TenantID.String(), "user_id", s.idn.UserID.String(),
		"duration_ms", h.deps.Clock.Since(s.created).Milliseconds(), "close_code", s.ending.code,
		"close_reason", s.ending.reason, "frames_sent", s.frames, "frames_dropped", s.dropped,
		"subscriptions", len(s.subs), "devices", s.quota)
	if t != nil {
		t.removeLocked(s)
	}
	h.deps.Metrics.State(s.state, -1)
	h.deps.Metrics.Connection(s.conn.transport(), -1)
	delete(h.sessions, s)
	if h.stopping && len(h.sessions) == 0 {
		close(h.drained)
	}
}

func (s *Session) handshakeLocked(err error) {
	if s.handshakeDone {
		return
	}
	s.handshakeDone = true
	d := time.Duration(0)
	if !s.authStart.IsZero() {
		d = s.hub.deps.Clock.Since(s.authStart)
	}
	s.hub.pending.Add(-1)
	s.hub.deps.Metrics.Handshake(s.conn.transport(), HandshakeResult(err), d, s.conn.Handshake)
	if err == nil {
		s.hub.deps.Access.Info("实时连接已认证", "connection_id", s.id, "transport", s.conn.transport(),
			"client_ip", s.conn.IP, "tenant_id", s.idn.TenantID.String(), "user_id", s.idn.UserID.String())
	}
}

func (s *Session) setStateLocked(next string) {
	if s.state == next {
		return
	}
	s.hub.deps.Metrics.State(s.state, -1)
	s.state = next
	s.hub.deps.Metrics.State(s.state, 1)
}

func (s *Session) totalPaused(now time.Time) time.Duration {
	if s.paused == 0 {
		return s.pauseTotal
	}
	return s.pauseTotal + now.Sub(s.pausedAt)
}

func (s *Session) pauseLocked(reason pauseReason, enable bool) {
	before := s.paused
	if enable {
		s.paused |= reason
	} else {
		s.paused &^= reason
	}
	if s.paused == before {
		return
	}
	if enable && reason&authorizationPause != 0 {
		s.invalidateHintsLocked()
	}
	if before == 0 {
		s.pausedAt = s.now()
	}
	switch {
	case s.paused == 0:
		s.pauseTotal += s.hub.deps.Clock.Since(s.pausedAt)
		s.setStateLocked(activeState)
		s.announceState = s.announcedSuspension
		s.announcedSuspension = false
	case s.paused&reauthentication != 0:
		s.setStateLocked(renewState)
	default:
		s.setStateLocked(suspendedState)
	}
	signal(s.wake)
}

func (s *Session) statusLocked() *SessionStatus {
	if s.state == renewState && s.deadline.IsZero() {
		s.deadline = s.now().Add(s.hub.opts.Session.ReauthenticateTimeout)
	}
	s.announcedSuspension = s.state != activeState
	s.announceState = false
	return &SessionStatus{State: s.state, Expire: s.idn.Expire, Deadline: s.deadline}
}

// Heartbeats 只用于 WebSocket，迟到的 pong 会通过 Received 单独计时。接收时限在下一次 ping 之前到期时
// 另设定时器，关闭时刻不受 ping 间隔影响。
func (s *Session) Heartbeats(ctx context.Context, tr Transport) {
	opts := s.hub.opts.Session
	tick := s.hub.deps.Clock.NewTicker(opts.PingInterval)
	defer tick.Stop()
	expiry := s.hub.deps.Clock.NewTimer(opts.ReceiveTimeout)
	defer expiry.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.closed:
			return
		case <-expiry.C():
			s.checkSilence()
		case <-tick.C():
			if left := s.checkSilence(); left > 0 && left < opts.PingInterval {
				expiry.Reset(left)
			}
			t, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := tr.Ping(t)
			cancel()
			if err != nil && !errors.Is(err, context.Canceled) {
				s.hub.deps.Logger.Debug("实时连接暂未收到 pong", "connection_id", s.id)
			}
		}
	}
}

// checkSilence 返回距接收时限的剩余时间，到期时关闭会话。写出受阻或仍有积压的会话由连接级保护处理。
func (s *Session) checkSilence() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	left := s.hub.opts.Session.ReceiveTimeout - s.now().Sub(s.lastRead)
	if left <= 0 && !s.writing && (s.paused != 0 || s.updates.count == 0) {
		s.closeLocked(termination{reason: "heartbeat", code: 1006})
	}
	return left
}

func (s *Session) expiredLocked(now time.Time) {
	if !s.active {
		if !s.authenticating && now.Sub(s.waitStart) >= s.waitBudget {
			err := error(ErrUnauthorized)
			if s.lastUnavailable {
				err = ErrUnavailable
			}
			s.closeLocked(failure("", err))
		}
		return
	}
	switch {
	case !now.Before(s.idn.Expire):
		s.closeLocked(failure("", ErrExpired))
	case !s.deadline.IsZero() && !now.Before(s.deadline):
		s.closeLocked(failure("", ErrRefresh))
	case !s.expires.IsZero() && !now.Before(s.expires):
		s.pauseLocked(visibilityExpired, true)
	}
	if s.paused == 0 && s.updates.count > 0 && !s.slowFrom.IsZero() &&
		now.Sub(s.slowFrom)-s.pauseTotal >= s.hub.opts.Session.SlowCloseAfter {
		s.closeLocked(failure("", ErrSlow))
	}
}

func earlier(a, b time.Time) time.Time {
	if !b.IsZero() && (a.IsZero() || b.Before(a)) {
		return b
	}
	return a
}

func closeReason(c *termination) string {
	return errorx.ReasonOf(c.cause)
}
