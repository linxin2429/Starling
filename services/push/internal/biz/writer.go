package biz

import (
	"context"
	"errors"
	"time"

	"golang.org/x/sync/errgroup"
)

// WriteLoop 是每条连接唯一的写出循环。对端阻塞时仍允许回调更新状态、撤回权限并打断写入。
func (s *Session) WriteLoop(ctx context.Context, tr Transport) {
	timer := s.hub.deps.Clock.NewTimer(s.hub.opts.Session.WriteTimeout)
	defer timer.Stop()
	for {
		s.mu.Lock()
		now := s.now()
		s.expiredLocked(now)
		next, wait := s.nextLocked(now)
		if c := s.ending; c != nil {
			s.mu.Unlock()
			s.finish(ctx, tr, c)
			return
		}
		if next.msg != nil {
			t, cancel := context.WithTimeout(ctx, s.hub.opts.Session.WriteTimeout)
			s.writing = true
			s.cancelWrite = cancel
			s.writeDone = make(chan struct{})
			s.mu.Unlock()
			err := tr.Write(t, next.msg.Frame)
			sentAt := s.now()
			timedOut := errors.Is(t.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded)
			cancel()
			s.wrote(next, err, timedOut, sentAt)
			continue
		}
		s.mu.Unlock()
		timer.Reset(wait)
		select {
		case <-ctx.Done():
			s.Disconnected()
		case <-timer.C():
		case <-s.wake:
		}
	}
}

func (s *Session) nextLocked(now time.Time) (item, time.Duration) {
	if s.ending != nil {
		return item{}, 0
	}
	if s.controls.count > 0 {
		return s.controls.pop(), 0
	}
	if c, ok := s.notificationLocked(now); ok {
		return s.controlLocked(c), 0
	}
	// 与获取写槽共用会话锁，授权更新、撤订和队列取出不会交叉。
	for s.paused == 0 && s.updates.count > 0 {
		v := s.updates.pop()
		if s.mayWriteLocked(v) {
			return v, 0
		}
		s.discard(v, "authorization")
	}
	opts := s.hub.opts.Session
	delay := opts.WSHeartbeat
	if s.conn.SSE {
		delay = opts.SSEHeartbeat
	}
	next := s.lastWrite.Add(delay)
	if !now.Before(next) {
		return s.controlLocked(Control{}), 0
	}
	if s.active {
		next = earlier(earlier(next, s.idn.Expire), s.deadline)
		if s.paused&visibilityExpired == 0 {
			next = earlier(next, s.expires)
		}
		if s.paused != 0 && !s.announcedSuspension {
			next = earlier(next, s.pausedAt.Add(opts.SuspendNoticeAfter))
		}
	} else if !s.authenticating {
		next = earlier(next, s.waitStart.Add(s.waitBudget))
	}
	return item{}, next.Sub(now)
}

func (s *Session) notificationLocked(now time.Time) (Control, bool) {
	if s.paused != 0 && !s.announcedSuspension && now.Sub(s.pausedAt) >= s.hub.opts.Session.SuspendNoticeAfter {
		s.announceState = true
	}
	if s.announceState {
		return Control{Session: s.statusLocked()}, true
	}
	if s.paused == 0 {
		for key := range s.changed {
			delete(s.changed, key)
			return Control{Subscription: s.statusFor(s.subs[key])}, true
		}
	}
	if s.lossReady {
		loss := s.upstreamLoss
		s.lossReady = false
		s.upstreamLoss = DataLoss{}
		return Control{Loss: &loss}, true
	}
	if (s.overflowReady || s.updates.count == 0) && !s.overflow.Start.IsZero() {
		s.overflowReady = false
		loss := s.overflow
		s.overflow = DataLoss{}
		s.slowFrom = time.Time{}
		return Control{Loss: &loss}, true
	}
	return Control{}, false
}

func (s *Session) controlLocked(c Control) item {
	c.ConnectionID = s.id
	frame, err := s.conn.Encode(c)
	if err != nil {
		s.closeLocked(failure("", ErrInternal))
		return item{}
	}
	return item{msg: &message{Frame: frame}, cause: lossCause(c)}
}

func lossCause(c Control) string {
	if c.Loss != nil {
		return c.Loss.Cause
	}
	return ""
}

func (s *Session) wrote(v item, err error, timedOut bool, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writing = false
	s.cancelWrite = nil
	close(s.writeDone)
	if err != nil {
		s.discard(v, "transport")
		s.aborted = s.ending != nil
		if timedOut {
			// WebSocket 库在写超时后同时唤醒读协程。若它先返回，客户端断开
			// 只是写超时的结果。吊销、停用等其他已确定的关闭原因必须保留。
			if s.ending != nil && s.ending.reason == "client" {
				slow := failure("", ErrSlow)
				s.ending = &slow
			} else {
				s.closeLocked(failure("", ErrSlow))
			}
		} else {
			s.closeLocked(termination{reason: "client", code: 1006})
		}
		return
	}
	s.releaseItem(v)
	s.frames++
	s.lastWrite = now
	m := v.msg
	if m.kind != 0 {
		if s.updates.count == 0 && !s.overflow.Start.IsZero() {
			s.slowFrom = time.Time{}
			s.overflowReady = true
		}
		took := now.Sub(m.received) - (s.totalPaused(now) - v.paused)
		s.hub.deps.Metrics.Delivery(m.kind.String(), max(0, took), m.origin)
		if m.kind.BoundToGrant(m.task) && !m.changed.IsZero() {
			s.hub.deps.Metrics.UpdateAge(m.kind.String(), max(0, now.Sub(m.changed)), m.origin)
		}
	} else if m.Event == "dataLoss" {
		s.hub.deps.Metrics.Notice(v.cause)
	}
}

func (s *Session) finish(ctx context.Context, tr Transport, c *termination) {
	if s.aborted {
		tr.Close(1006, closeReason(c))
		return
	}
	if c.cause != nil {
		frame, err := s.conn.Encode(Control{ConnectionID: s.id, RequestID: c.requestID, Err: c.cause, Closing: true})
		if err == nil {
			end, cancel := context.WithTimeout(ctx, 2*time.Second)
			err = tr.Write(end, frame)
			cancel()
		}
		if err != nil {
			s.hub.deps.Logger.Debug("实时连接无法送达关闭原因", "connection_id", s.id)
		}
	}
	tr.Close(c.code, closeReason(c))
}

// StartWebSocket 在 HTTP 握手返回前把读写、心跳及异步认证移交给集线器。
// 连接由集线器分散关闭，独立于已结束的 HTTP 请求，不保留请求头和令牌。
func (s *Session) StartWebSocket(parent context.Context, tr Transport, read func(context.Context, *errgroup.Group)) {
	s.hub.writers.Go(func() {
		defer s.Release(nil)
		ctx, cancel := context.WithCancel(context.WithoutCancel(parent))
		defer cancel()
		var group errgroup.Group
		group.Go(func() error { read(ctx, &group); return nil })
		group.Go(func() error { s.Heartbeats(ctx, tr); return nil })
		s.WriteLoop(ctx, tr)
		cancel()
		if err := group.Wait(); err != nil {
			s.hub.deps.Logger.Error("实时连接异常退出", "connection_id", s.id, "error", err)
		}
	})
}
