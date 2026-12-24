package biz

import (
	"context"
	"errors"
	"slices"
	"uuid"

	"github.com/linxin2429/Starling/pkg/principal"
)

// PermissionChanged 在缓存处理器更新之后运行，部门树和权限版本任意一方变化均独立生效。
func (h *Hub) PermissionChanged(id uuid.UUID, pv, org int64) {
	t := h.tenant(id)
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if pv > t.permVersion {
		t.epoch++
		t.permVersion = pv
		t.eachLocked(func(s *Session) {
			if s.active && s.idn.checkVersion() && s.idn.Principal.PermVersion < pv {
				s.pauseLocked(permissionCheck, true)
				s.permissionRetry = true
			}
		})
		signal(t.check)
	}
	if !t.haveOrg || org > t.orgVersion {
		t.orgChangedLocked(org, true)
	}
}

func (t *tenant) orgChangedLocked(version int64, known bool) {
	t.haveOrg, t.orgVersion = known, version
	t.generation++
	v := t.hub.opts.Visibility
	t.orgReady = t.hub.deps.Clock.Now().Add(v.OrgTreeDelay + jitter(v.OrgTreeJitter))
	t.eachLocked(func(s *Session) {
		if s.active && s.scope.Scope == principal.ScopeOrgAndBelow {
			s.recheckSoon = true
			s.requestRefreshLocked("permission", true)
		}
	})
}

// PermissionReset 标记权限和部门树均需重新核对。重连时保留独立的吊销记录。
func (h *Hub) PermissionReset() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, t := range h.tenants {
		t.mu.Lock()
		t.resetLocked()
		t.mu.Unlock()
	}
}

func (t *tenant) resetLocked() {
	t.epoch++
	t.needVersion = true
	t.orgChangedLocked(0, false)
	t.eachLocked(func(s *Session) {
		if s.active && s.idn.checkVersion() {
			s.pauseLocked(permissionCheck, true)
			s.permissionRetry = true
		}
	})
	signal(t.check)
}

func (t *tenant) stale(id Identity) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.permVersion <= id.Principal.PermVersion {
		t.needVersion = true
		signal(t.check)
	}
}

// readVersion 对同一租户只允许一个在途版本读取，且单独限制全副本并发。
// 不复用另一次查询的结果，防止广播之前已经返回旧数据的请求覆盖现在的判定。
func (t *tenant) readVersion(ctx context.Context, roles []string) (int64, bool, error) {
	select {
	case <-ctx.Done():
		return 0, false, ctx.Err()
	case t.reading <- struct{}{}:
	}
	defer func() { <-t.reading }()
	select {
	case <-ctx.Done():
		return 0, false, ctx.Err()
	case t.hub.checkSlots <- struct{}{}:
	}
	defer func() { <-t.hub.checkSlots }()
	return t.hub.deps.Permissions.CurrentVersion(ctx, t.id, roles)
}

func (t *tenant) verifyBehind(ctx context.Context, id Identity, epoch uint64) error {
	pv, ok, err := t.readVersion(ctx, id.Principal.Roles)
	if err != nil {
		return ErrUnavailable.WithCause(err)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.epoch != epoch {
		return nil
	}
	if !ok {
		return ErrRefresh
	}
	t.acceptVersionLocked(pv)
	if id.Principal.PermVersion < pv {
		return ErrRefresh
	}
	return nil
}

func (t *tenant) acceptVersionLocked(pv int64) {
	if t.permVersion != pv {
		t.permVersion = pv
		t.epoch++
	}
	t.eachLocked(func(s *Session) {
		if s.active && s.idn.checkVersion() && s.idn.Principal.PermVersion < pv {
			s.permissionRetry = false
			s.requireTokenLocked()
		}
	})
}

type subject struct {
	session *Session
	id      Identity
	retry   bool
}

func (t *tenant) permissionLoop(ctx context.Context) {
	timer := t.hub.deps.Clock.NewTimer(t.hub.deps.Clock.Until(t.permissionAt))
	defer timer.Stop()
	var retry backoff
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C():
		case <-t.check:
		}
		now := t.hub.deps.Clock.Now()
		if now.Before(retry.until) {
			timer.Reset(retry.until.Sub(now))
			continue
		}
		if err := t.checkPermissions(ctx); err != nil {
			retry = retry.failed(t.hub.deps.Clock.Now(), err)
			timer.Reset(t.hub.deps.Clock.Until(retry.until))
		} else {
			retry = backoff{}
			timer.Reset(t.hub.deps.Clock.Until(t.permissionAt))
		}
	}
}

func (t *tenant) subjectsLocked(direct bool) []subject {
	var users []subject
	t.eachLocked(func(s *Session) {
		if s.active && (s.permissionRetry || direct && s.idn.checkVersion()) {
			users = append(users, subject{s, s.idn, s.permissionRetry})
		}
	})
	return users
}

func (t *tenant) checkPermissions(ctx context.Context) error {
	t.mu.Lock()
	direct := t.needVersion || t.hub.deps.Clock.Until(t.permissionAt) <= 0
	epoch, pv := t.epoch, t.permVersion
	users := t.subjectsLocked(direct)
	t.mu.Unlock()
	if direct {
		var err error
		if epoch, pv, err = t.periodic(ctx, users, epoch); err != nil {
			return err
		}
	}
	var first error
	for i := range users {
		u := &users[i]
		if !u.retry {
			continue
		}
		g, err := t.allowed(ctx, u.id)
		if err == nil && u.id.checkVersion() && u.id.Principal.PermVersion < pv {
			err = t.verifyBehind(ctx, u.id, epoch)
			if err == nil {
				signal(t.check)
				return nil
			}
		}
		if err != nil && !errors.Is(err, ErrRefresh) {
			first = err
			continue
		}
		t.applyGrants(u, g, epoch, err)
	}
	return first
}

func (t *tenant) periodic(ctx context.Context, users []subject, epoch uint64) (uint64, int64, error) {
	var roles []string
	for i := range users {
		u := &users[i]
		if u.id.checkVersion() {
			roles = append(roles, u.id.Principal.Roles...)
		}
	}
	slices.Sort(roles)
	var pv int64
	var ok bool
	if len(roles) > 0 {
		var err error
		pv, ok, err = t.readVersion(ctx, slices.Compact(roles))
		if err != nil {
			return 0, 0, err
		}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if epoch != t.epoch {
		signal(t.check)
		return epoch, t.permVersion, nil
	}
	t.needVersion = false
	t.permissionAt = t.hub.deps.Clock.Now().Add(t.hub.refreshDelay())
	if ok {
		t.acceptVersionLocked(pv)
	} else if len(roles) > 0 {
		for i := range users {
			u := &users[i]
			s := u.session
			s.mu.Lock()
			if s.idn.Principal == u.id.Principal && s.idn.checkVersion() && s.ending == nil {
				s.permissionRetry = false
				s.requireTokenLocked()
			}
			s.mu.Unlock()
		}
	}
	return t.epoch, t.permVersion, nil
}

func (t *tenant) applyGrants(u *subject, g grants, epoch uint64, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := u.session
	s.mu.Lock()
	defer s.mu.Unlock()
	if t.epoch != epoch || s.ending != nil || s.idn.Principal != u.id.Principal || !s.permissionRetry {
		return
	}
	s.permissionRetry = false
	if err != nil || s.idn.UserVersion < s.minimumUV {
		s.requireTokenLocked()
		return
	}
	s.setGrantsLocked(g)
	t.reindexLocked(s)
	if !s.tokenPending {
		s.pauseLocked(permissionCheck, false)
	}
}
