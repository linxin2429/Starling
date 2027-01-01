package biz

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/rulecommand"
)

const (
	lease = 10 * time.Second
	dedup = rulecommand.RetryWindow
	// RequestTrigger 是创建事务直接占用的首次下发。
	RequestTrigger = "request"
	// RetryTrigger 是定时器到期后的重试。
	RetryTrigger = "retry"
	// ResendTrigger 是新会话上线后按创建顺序补发。
	ResendTrigger = "resend"
	// SweepTrigger 是终结扫描重新投递未完成的异步指令。
	SweepTrigger = "sweep"
)

type dispatch struct {
	command     Command
	trigger     string
	start       time.Time
	session     Session
	lookupErr   error
	product     Product
	newMarker   bool
	queuePermit DispatchPermit
	ordered     bool
}

type dispatched struct {
	command Command
	err     error
	stop    bool
}

func (u *UseCase) dispatch(ctx context.Context, job dispatch) (dispatched, error) {
	ctx, end := u.Metrics.Begin(ctx, job.trigger, job.command)
	out := u.transmit(ctx, &job)
	defer end(out.Result, u.Clock.Since(job.start))
	c := job.command
	if out.Result == RuleLost {
		current, err := u.Store.Get(ctx, c.Ref)
		return dispatched{command: current}, err
	}
	enqueue, problem := u.decide(ctx, &job, out)
	var (
		direct  Intent
		applied bool
	)
	current, err := u.Store.Change(ctx, c.Ref, func(m *Change) error {
		direct, applied = m.complete(u.Clock.Now(), job, out, problem, enqueue)
		return nil
	})
	res := dispatched{command: current, stop: out.waitOnline()}
	if problem != nil && (applied || err != nil) {
		res.err = problem
	}
	if err != nil {
		return res, err
	}
	if (current.State != Queued || current.ruleBlocked()) && (c.State == Queued || enqueue) {
		u.dequeue(ctx, current)
	}
	if !applied || current.State != Queued || current.ruleBlocked() {
		return res, nil
	}
	return res, u.afterQueued(ctx, job, current, out, direct)
}

func (u *UseCase) afterQueued(ctx context.Context, job dispatch, current Command, out Outcome, direct Intent) error {
	if out.waitOnline() {
		return u.recheckSession(ctx, current, out, job.session)
	}
	if out.Result == SessionError {
		return ErrUnavailable
	}
	if job.trigger == RequestTrigger && direct.Kind == TimerRetry {
		// 登记意图已提交，失败时由登记者接管。
		if _, applyErr := u.apply(ctx, direct); applyErr != nil {
			u.Metrics.Degraded(ctx, "retry", applyErr)
		}
	}
	return nil
}

func (u *UseCase) transmit(ctx context.Context, job *dispatch) Outcome {
	if job.command.Creator == RuleCreator && (job.lookupErr != nil || job.session.Node == "") {
		return u.offlineRule(ctx, job)
	}
	if job.lookupErr != nil {
		return Outcome{Result: SessionError}
	}
	if job.session.Node == "" {
		return Outcome{Result: NoSession}
	}
	c := job.command
	if !u.Clock.Now().Before(c.Deadline) {
		return Outcome{Result: ExpiredAck}
	}
	if c.Creator == RuleCreator {
		return u.transmitRule(ctx, job)
	}
	attempted := false
	if c.Type == Raw {
		payload, out := u.encodeRaw(ctx, job)
		if out.Result != "" {
			return out
		}
		c.Payload = payload
		attempted = true
		if len(payload) > MaxPayload {
			return Outcome{Result: PayloadTooLarge, PayloadSize: len(payload), Attempted: true}
		}
	}
	first := u.send(ctx, c, job.session, job.trigger != RequestTrigger || c.Type == Raw, DispatchPermit{})
	first.Attempted = first.Attempted || attempted
	if !first.RetryOnce {
		return first
	}
	return u.second(ctx, job, c, first)
}

func (u *UseCase) second(ctx context.Context, job *dispatch, c Command, first Outcome) Outcome {
	if c.Creator == RuleCreator || (first.Result == Unknown && !c.mayRepeat()) {
		return first
	}
	session, err := u.Sessions.Lookup(ctx, c)
	var second Outcome
	switch {
	case err != nil:
		second.Result = SessionError
	case session.Node == "":
		second.Result = NoSession
	default:
		job.session = session
		second = u.send(ctx, c, session, true, DispatchPermit{})
	}
	if first.Result == Unknown && second.Result != Written {
		return first
	}
	second.Attempted = first.Attempted || second.Attempted
	return second
}

func (u *UseCase) send(ctx context.Context, c Command, s Session, check bool, permit DispatchPermit) Outcome {
	if check && c.Method == setMethod {
		newer, err := u.Store.Superseded(ctx, c)
		if err != nil {
			return Outcome{Result: Transient}
		}
		if newer {
			return Outcome{Result: Superseded}
		}
	}
	now := u.Clock.Now()
	until := now.Add(30 * time.Second)
	if c.Deadline.Before(until) {
		until = c.Deadline
	}
	// EXPIRED 只在实际下发的截止时间受去重窗口限制时表示投递未知。
	// 通常受限于 30 秒传输时限，不能仅按指令的长有效期归类。
	end := c.UnconfirmedAt.Add(dedup)
	if c.Rule != nil {
		end = c.Rule.FirstAttemptAt.Add(dedup)
	}
	cutoff := !c.UnconfirmedAt.IsZero() && end.Before(c.Deadline) && !end.After(until)
	if cutoff {
		until = end
	}
	if !now.Before(until) {
		return Outcome{Result: ExpiredAck, DedupCutoff: cutoff}
	}
	if c.Creator == RuleCreator {
		if !u.ruleAllowed(c.TenantID) {
			return Outcome{Result: RuleDenied}
		}
		if blocked := c.beforeOutbound(ctx, u.Clock.Now(), permit); blocked.Result != "" {
			return blocked
		}
	}
	out := u.Outbound.Send(ctx, s, c, until)
	if c.Creator == RuleCreator {
		out = out.ruleEvidence()
	}
	out.Attempted = true
	out.DedupCutoff = cutoff
	return out
}

// Deferred 使重复到达的定时器按租约剩余时间 NAK，而无需占用工作协程。
type Deferred struct{ Delay time.Duration }

func (d *Deferred) Error() string { return "指令正在下发" }

func (u *UseCase) claim(ctx context.Context, job dispatch, version int64) (dispatched, error) {
	c := job.command
	claimed := false
	current, err := u.Store.Change(ctx, c.Ref, func(m *Change) error {
		claimed = false
		if m.Mode != Async || m.State != c.State || !m.dispatchable() {
			return nil
		}
		if job.trigger == RetryTrigger && m.Attempts != version {
			return nil
		}
		if m.Creator == RuleCreator && (!job.ordered || !u.ruleAllowed(m.TenantID)) {
			return m.deferRule(&job, u.Clock.Now())
		}
		var lockErr error
		claimed, lockErr = u.acquire(m, &job)
		if claimed && m.Rule != nil {
			r := m.mutableRule()
			r.ReviewAt, r.ReviewTrigger = m.DispatchUntil, job.trigger
		}
		return lockErr
	})
	if err != nil {
		return dispatched{}, err
	}
	if !claimed {
		if c.State == Queued && current.State != Queued {
			u.dequeue(ctx, current)
		}
		return dispatched{command: current}, nil
	}
	job.command = current
	return u.dispatch(ctx, job)
}

// Redispatch 重新投递创建后没有完成下发的异步指令。
func (u *UseCase) Redispatch(ctx context.Context, ref Ref) error {
	return u.recoverDispatch(ctx, ref, SweepTrigger, 0, Created)
}

func (u *UseCase) recoverDispatch(ctx context.Context, ref Ref, trigger string, version int64, state State) error {
	c, err := u.Store.Get(ctx, ref)
	if errors.Is(err, ErrCommandNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if c.Mode != Async || c.State != state || (trigger == RetryTrigger && c.Attempts != version) {
		return nil
	}
	if c.State == Queued {
		if pending, err := u.Store.PendingResend(ctx, c.Ref); err != nil {
			return err
		} else if pending {
			return &Deferred{Delay: time.Second}
		}
	}
	if c.Creator == RuleCreator {
		_, err = u.claim(ctx, dispatch{command: c, trigger: trigger, start: u.Clock.Now()}, version)
		return err
	}
	s, err := u.Sessions.Lookup(ctx, c)
	if err != nil {
		return ErrUnavailable.WithCause(err)
	}
	_, err = u.claim(ctx, dispatch{command: c, trigger: trigger, start: u.Clock.Now(), session: s}, version)
	return err
}

func (u *UseCase) decide(ctx context.Context, job *dispatch, out Outcome) (bool, *errorx.Error) {
	c := job.command
	if out.Result == Unknown && (c.Creator == RuleCreator || !c.mayRepeat()) {
		return false, nil
	}
	problem := out.failure(&c)
	if !job.mayQueue(out) {
		return false, problem
	}
	err := u.enqueue(ctx, job)
	if err != nil && !errors.Is(err, ErrQueueFull) {
		u.Metrics.Degraded(ctx, "enqueue", err)
	}
	if errors.Is(err, ErrQueueFull) && out.Result != Unknown && (job.newMarker || c.UnconfirmedAt.IsZero()) {
		problem = ErrQueueFull.WithMetadata("command", c.Name(), "limit", strconv.Itoa(u.opts.QueueCapacity))
	}
	return err == nil, problem
}

// 尚未取得许可的动作只能留在 CREATED 复核，不能影响其他命令的离线容量。
func (job *dispatch) mayQueue(out Outcome) bool {
	c := job.command
	return (c.Creator != RuleCreator || job.queuePermit.CanDispatch != nil) &&
		c.Mode == Async && c.State == Created && out.Result != ScriptUnavailable && (out.retry() || out.waitOnline())
}

func (u *UseCase) acquire(m *Change, job *dispatch) (bool, error) {
	now := u.Clock.Now().Truncate(time.Microsecond)
	switch {
	case m.reconcileRule(now):
		return false, nil
	case !now.Before(m.Deadline):
		m.Expire(Async, now)
	case m.DispatchUntil.After(now):
		return false, &Deferred{Delay: m.DispatchUntil.Sub(now)}
	case m.unsettled(now):
		m.finish(Failed, ErrUnknown.Reason(), now)
	case m.awaiting():
		return false, m.waitSettlement(job.trigger, now)
	case m.State == Created && m.Attempts >= u.opts.MaxAttempts:
		m.finish(Failed, ErrAttempts.Reason(), now)
	default:
		m.Dirty = true
		m.DispatchUntil = now.Add(lease)
		if m.Rule == nil && job.session.Node != "" && m.UnconfirmedAt.IsZero() {
			job.newMarker = true
			m.UnconfirmedAt = now
		}
		return true, nil
	}
	return false, nil
}
