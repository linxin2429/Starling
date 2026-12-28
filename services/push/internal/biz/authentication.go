package biz

import (
	"context"
	"errors"
	"time"
	"uuid"

	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// Authenticate 在读协程中登记请求，在连接所属的协程组中处理验签与回源，使读循环持续接收 pong。
func (s *Session) Authenticate(ctx context.Context, group *errgroup.Group, id, token string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ending != nil {
		return
	}
	if s.authenticating {
		s.respondLocked(Control{RequestID: id, Err: errConflict})
		return
	}
	if !s.active {
		s.expiredLocked(s.now())
		if s.ending != nil {
			return
		}
		s.waitBudget -= s.hub.deps.Clock.Since(s.waitStart)
	}
	s.authenticating = true
	s.authStart = s.now()
	group.Go(func() error {
		err := s.authenticate(ctx, id, token)
		if err != nil {
			s.rejectAuthentication(id, err)
		}
		return nil
	})
}

func (s *Session) rejectAuthentication(id string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.authenticating = false
	if s.ending != nil {
		return
	}
	s.logRejectionLocked(err)
	s.waitStart = s.now()
	s.lastUnavailable = errors.Is(err, ErrUnavailable)
	if s.lastUnavailable {
		s.unavailableCount++
		if !s.active {
			err = unavailable(min(s.waitBudget, time.Second))
		}
	}
	if s.retryAuthentication(err) {
		s.respondLocked(Control{RequestID: id, Err: err})
		return
	}
	s.closeLocked(failure(id, err))
}

func (s *Session) retryAuthentication(err error) bool {
	if s.active {
		return !errors.Is(err, ErrSessionMismatch) && !errors.Is(err, ErrRevoked) && !errors.Is(err, ErrDisabled)
	}
	return errors.Is(err, ErrExpired) || errors.Is(err, ErrRefresh) || (s.lastUnavailable && s.unavailableCount == 1)
}

func (s *Session) logRejectionLocked(err error) {
	s.hub.deps.Access.Warn("实时连接认证失败", "connection_id", s.id, "client_ip", s.conn.IP,
		"error_reason", errorx.ReasonOf(err))
}

func (s *Session) authenticate(ctx context.Context, requestID, token string) error {
	h := s.hub
	ctx, cancel := context.WithTimeout(ctx, h.opts.Session.AuthenticateProcessingTimeout)
	defer cancel()
	ctx, span := h.deps.Tracer.Start(ctx, "push.authenticate", trace.WithNewRoot(),
		trace.WithLinks(trace.Link{SpanContext: s.conn.Handshake}))
	defer span.End()
	id, err := h.deps.Tokens.Verify(ctx, token)
	if err != nil {
		if ctx.Err() != nil {
			return ErrUnavailable.WithCause(ctx.Err())
		}
		return err
	}
	t, renew, err := s.enter(id)
	if err != nil {
		return err
	}
	err = t.authorize(ctx, s, id, requestID, renew)
	if err != nil && !renew {
		t.mu.Lock()
		s.mu.Lock()
		t.removeLocked(s)
		s.minimumUV = 0
		s.mu.Unlock()
		t.mu.Unlock()
	}
	return err
}

func (s *Session) enter(id Identity) (*tenant, bool, error) {
	if !id.Expire.After(s.now()) {
		return nil, false, ErrExpired
	}
	t := s.tenant.Load()
	if t != nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		if err := s.idn.mismatch(id); err != nil {
			return nil, true, err
		}
		return t, true, s.hub.records.check(id, s.minimumUV)
	}
	if err := s.hub.records.check(id, 0); err != nil {
		return nil, false, err
	}
	t, err := s.hub.register(s, id)
	if err != nil {
		return nil, false, err
	}
	return t, false, nil
}

// 权限检查与登记后的版本比较属于同一次认证。在途收到更高版本或重置时丢掉旧判定重新核对。
func (t *tenant) authorize(ctx context.Context, s *Session, id Identity, requestID string, renew bool) error {
	for {
		t.mu.RLock()
		epoch := t.epoch
		t.mu.RUnlock()
		g, err := t.loadAuthentication(ctx, id, renew)
		if errors.Is(err, ErrRefresh) || err != nil && !renew {
			return err
		}
		t.mu.Lock()
		if err == nil && epoch != t.epoch {
			t.mu.Unlock()
			continue
		}
		if err == nil && id.checkVersion() && id.Principal.PermVersion < t.permVersion {
			t.mu.Unlock()
			if err = t.verifyBehind(ctx, id, epoch); err == nil {
				continue
			}
			if !renew || errors.Is(err, ErrRefresh) {
				return err
			}
			t.mu.Lock()
		}
		s.mu.Lock()
		result := t.adoptLocked(s, id, g, requestID, renew, err != nil)
		s.mu.Unlock()
		t.mu.Unlock()
		return result
	}
}

func (t *tenant) loadAuthentication(ctx context.Context, id Identity, renew bool) (grants, error) {
	g, err := t.allowed(ctx, id)
	if errors.Is(err, ErrRefresh) {
		t.stale(id)
		return grants{}, err
	}
	if err == nil && !renew {
		err = t.ensure(ctx)
	}
	if err == nil && ctx.Err() != nil {
		err = ErrUnavailable.WithCause(ctx.Err())
	}
	return g, err
}

func (t *tenant) allowed(ctx context.Context, id Identity) (grants, error) {
	codes, err := t.hub.deps.Permissions.Allowed(ctx, id.Principal, PermissionCodes())
	if err != nil {
		if errors.Is(err, ErrRefresh) {
			return grants{}, ErrRefresh
		}
		return grants{}, ErrUnavailable.WithCause(err)
	}
	return authorized(id, codes), nil
}

func (t *tenant) adoptLocked(s *Session, id Identity, g grants, requestID string, renew, retry bool) error {
	if renew {
		s.expiredLocked(s.now())
	}
	if s.ending != nil {
		if s.ending.cause != nil {
			return s.ending.cause
		}
		return ErrUnauthorized
	}
	if !s.now().Before(id.Expire) {
		return ErrExpired
	}
	if err := t.hub.records.check(id, s.minimumUV); err != nil {
		return err
	}
	if !renew && !t.downSince.IsZero() {
		return ErrUnavailable
	}
	// 同一 sid 的授权可能只提升用户版本。广播延迟时也不能再接受已采用版本之前的令牌。
	s.minimumUV = max(s.minimumUV, id.UserVersion)
	if !renew {
		s.initialize(id, g)
	} else {
		t.renewLocked(s, id, g, retry)
	}
	s.authenticating = false
	if !s.conn.SSE {
		s.handshakeLocked(nil)
		s.respondLocked(Control{RequestID: requestID, Session: s.statusLocked()})
	}
	return nil
}

func (s *Session) initialize(id Identity, g grants) {
	s.subs = make(map[string]Subscription)
	s.pending = make(map[string]*pendingRequest)
	s.changed = make(map[string]bool)
	s.visible = make(map[uuid.UUID]Kind)
	s.known = make(map[uuid.UUID]visibility)
	s.refresh = make(map[uuid.UUID]struct{})
	s.deferred = make(map[uuid.UUID]backoff)
	s.idn, s.scope, s.access = id, id.scope(), g
	s.active = true
	s.setStateLocked(activeState)
}

func (t *tenant) renewLocked(s *Session, id Identity, g grants, retry bool) {
	scope := id.scope()
	changed := scope != s.scope
	if changed || s.idn.UserVersion != id.UserVersion || s.idn.Principal.PermVersion != id.Principal.PermVersion {
		s.invalidateHintsLocked()
	}
	s.idn, s.scope = id, scope
	s.tokenPending = false
	s.hub.notices[tokenNotice].remove(s)
	s.deadline = time.Time{}
	s.pauseLocked(reauthentication, false)
	s.permissionRetry = retry
	if retry {
		s.pauseLocked(permissionCheck, true)
		signal(t.check)
	} else {
		s.setGrantsLocked(g)
		s.pauseLocked(permissionCheck, false)
	}
	s.requestRefreshLocked("renewal", changed)
	t.reindexLocked(s)
}

func (s *Session) setGrantsLocked(g grants) {
	if s.access != g {
		s.invalidateHintsLocked()
	}
	diff := s.access.types ^ g.types
	if diff != 0 {
		for key, sub := range s.subs {
			if sub.Types&diff != 0 {
				s.changed[key] = true
			}
		}
	}
	s.access = g
}

// PrepareSSE 在输出 HTTP 成功响应之前完成认证及全量订阅，避免留下一半打开的事件流。
func (s *Session) PrepareSSE(ctx context.Context, token string, subs []Subscription) error {
	s.mu.Lock()
	s.authStart = s.now()
	s.authenticating = true
	s.mu.Unlock()
	if err := s.authenticate(ctx, "", token); err != nil {
		s.mu.Lock()
		s.logRejectionLocked(err)
		s.mu.Unlock()
		return err
	}
	for _, sub := range subs {
		s.Subscribe("", sub)
	}
	wait, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for {
		s.mu.Lock()
		s.expiredLocked(s.now())
		if s.ending != nil {
			err := s.ending.cause
			s.mu.Unlock()
			if err == nil {
				return ErrUnavailable
			}
			return err
		}
		if len(s.pending) == 0 && s.paused == 0 {
			err := s.prepareFramesLocked(subs)
			s.mu.Unlock()
			return err
		}
		s.mu.Unlock()
		select {
		case <-wait.Done():
			return ErrUnavailable.WithCause(wait.Err())
		case <-s.wake:
		}
	}
}

func (s *Session) prepareFramesLocked(subs []Subscription) error {
	s.respondLocked(Control{Session: s.statusLocked()})
	for _, sub := range subs {
		delete(s.changed, sub.ID)
		s.respondLocked(Control{Subscription: s.statusFor(sub)})
	}
	if s.ending != nil {
		return s.ending.cause
	}
	s.handshakeLocked(nil)
	return nil
}
