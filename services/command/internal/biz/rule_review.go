package biz

import (
	"context"
	"time"
)

// DeliveryUnconfirmed 同时核对保守预标记和已提交的规则写出代次。
func (c Command) DeliveryUnconfirmed() bool {
	return !c.UnconfirmedAt.IsZero() || c.Rule != nil && (c.Rule.State == RuleSending || c.Rule.State == RuleUnknown)
}

func (c Command) ruleBlocked() bool {
	return c.Creator == RuleCreator && (c.Rule == nil || c.Rule.State != RuleReady || !c.UnconfirmedAt.IsZero())
}

// 每个事件应持有自己的不可变快照。更新只替换当前命令的指针，不能修改旧事件或仓储持有的对象。
func (m *Change) mutableRule() *RuleAction {
	next := *m.Rule
	m.Rule = &next
	m.Dirty = true
	return m.Rule
}

func (m *Change) clearReview() {
	if m.Rule != nil && !m.Rule.ReviewAt.IsZero() {
		r := m.mutableRule()
		r.ReviewAt, r.ReviewTrigger = time.Time{}, ""
	}
}

func (m *Change) endRuleDispatch() {
	m.clearReview()
	if m.Rule != nil && m.Rule.State == RuleSending {
		m.mutableRule().State = RuleUnknown
	}
}

func (m *Change) confirmRule() {
	if m.Rule == nil {
		return
	}
	m.clearReview()
	m.mutableRule().State = RuleWritten
}

// reconcileRule 在租约失效时冻结崩溃遗留的 SENDING。旧定时器只能对账，不能重新领走本次尝试。
func (m *Change) reconcileRule(now time.Time) bool {
	if !m.ruleBlocked() {
		return false
	}
	if m.Rule != nil && !m.DispatchUntil.After(now) {
		m.clearReview()
		if m.Rule.State == RuleSending || m.Rule.State == RuleReady {
			m.mutableRule().State = RuleUnknown
			m.DispatchUntil = time.Time{}
			m.emit(now)
		}
	}
	return true
}

func (m *Change) requestReview(trigger string, now time.Time) error {
	if m.DispatchUntil.After(now) {
		return &Deferred{Delay: m.DispatchUntil.Sub(now)}
	}
	if m.reconcileRule(now) {
		return nil
	}
	if !now.Before(m.Deadline) {
		m.Expire(m.Mode, now)
		return nil
	}
	if m.State == Created && trigger == SweepTrigger && m.Rule.ReviewAt.After(now) {
		return nil
	}
	if m.Rule.ReviewAt.IsZero() || now.Before(m.Rule.ReviewAt) {
		r := m.mutableRule()
		r.ReviewAt, r.ReviewTrigger = now, trigger
	}
	return nil
}

// pauseReview 保留原待办与期限。暂停期间不占用派发租约，过期后仍按原有状态机终结。
func (m *Change) pauseReview(now time.Time) {
	if !now.Before(m.Deadline) {
		m.Expire(m.Mode, now)
		return
	}
	m.mutableRule().ReviewAt = now.Add(min(lease, m.Deadline.Sub(now)))
}

// ReviewRule 由专用任务从已提交的复核标记领取。设备消费者与定时器只提交标记，不等待授权 RPC。
func (u *UseCase) ReviewRule(ctx context.Context, ref Ref) error {
	if pending, err := u.Store.PendingResend(ctx, ref); err != nil || pending {
		return err
	}
	job := dispatch{start: u.Clock.Now()}
	var claimed, resume bool
	c, err := u.Store.Change(ctx, ref, func(m *Change) error {
		claimed, resume = false, false
		now := u.Clock.Now().Truncate(time.Microsecond)
		if !m.claimableReview(now) {
			return nil
		}
		if !u.ruleAllowed(m.TenantID) {
			m.pauseReview(now)
			return nil
		}
		job.trigger = m.Rule.ReviewTrigger
		if job.trigger == ResendTrigger && m.State == Queued {
			// 暂停或崩溃恢复仍交还设备游标，不能从逐条扫描绕过顺序和限速。
			resume = true
			return nil
		}
		var err error
		claimed, err = u.acquire(m, &job)
		if claimed {
			m.mutableRule().ReviewAt = m.DispatchUntil
		}
		return err
	})
	if err != nil {
		return err
	}
	if resume {
		return u.resumeResend(ctx, c)
	}
	if !claimed {
		if c.Rule != nil && (c.State.Final() || c.ruleBlocked()) {
			u.dequeue(ctx, c)
		}
		return nil
	}
	job.command = c
	job.session, job.lookupErr = u.Sessions.Lookup(ctx, c)
	_, err = u.dispatch(ctx, job)
	return err
}

func (m *Change) claimableReview(now time.Time) bool {
	if m.Rule == nil || m.Rule.ReviewAt.IsZero() || m.Rule.ReviewAt.After(now) || m.DispatchUntil.After(now) {
		return false
	}
	if m.reconcileRule(now) || !m.dispatchable() || m.Mode != Async {
		m.clearReview()
		return false
	}
	return true
}

func (m *Change) deferRule(job *dispatch, now time.Time) error {
	if err := m.requestReview(job.trigger, now); err != nil {
		return err
	}
	if job.ordered && m.Rule != nil && !m.Rule.ReviewAt.IsZero() && !m.ruleBlocked() {
		m.mutableRule().ReviewTrigger = ResendTrigger
		m.pauseReview(now)
	}
	return nil
}

func (u *UseCase) resumeResend(ctx context.Context, c Command) error {
	s, err := u.Sessions.Lookup(ctx, c)
	if err != nil || s.Node == "" {
		return err
	}
	_, err = u.Store.StageResend(ctx, c.Ref, s.Epoch, u.Clock.Now())
	return err
}
