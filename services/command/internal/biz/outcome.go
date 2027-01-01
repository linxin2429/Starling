package biz

import (
	"strconv"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// Result 是一次下发至多两次请求合并后的结果。
type Result string

// 指标枚举只包含设计约定的有限标签。
const (
	Written             Result = "written"
	NotSubscribed       Result = "not_subscribed"
	RateLimitedAck      Result = "rate_limited"
	Transient           Result = "transient_error"
	NoSession           Result = "no_session"
	Draining            Result = "node_draining"
	ExpiredAck          Result = "expired"
	Rejected            Result = "rejected"
	Unknown             Result = "unknown"
	Superseded          Result = "superseded"
	ScriptError         Result = "script_error"
	ScriptRejected      Result = "script_rejected"
	PayloadTooLarge     Result = "payload_too_large"
	ScriptUnavailable   Result = "script_unavailable"
	SessionError        Result = "session_error"
	RuleDenied          Result = "revoked"
	RuleUnsafe          Result = "target_unsafe"
	RuleLost            Result = "write_conflict"
	RuleEpochRegression Result = "epoch_regression"
)

// Outcome 含回执细节或脚本执行错误。确定未发送时本轮可再发一次，回执超时只对可重复的指令适用。
type Outcome struct {
	Result               Result
	Detail               string
	RetryOnce, Attempted bool
	DedupCutoff          bool // 下行 expire_time 由设备去重窗口限制。
	ScriptCode           int32
	PayloadSize          int
}

func (o Outcome) waitOnline() bool { return o.Result == NoSession || o.Result == Draining }

func (o Outcome) retry() bool {
	switch o.Result {
	case NotSubscribed, RateLimitedAck, Transient, Unknown, ScriptUnavailable:
		return true
	default:
		return false
	}
}

func (o Outcome) problem(c *Command) *errorx.Error {
	switch o.Result {
	case Written, Unknown:
		return nil
	case NotSubscribed:
		return ErrNotSubscribed.WithMetadata("topic", c.Topic)
	case RateLimitedAck:
		return RateLimited(time.Second)
	case NoSession:
		return ErrOffline.WithMetadata("device", "devices/"+c.DeviceID.String())
	case ExpiredAck:
		return o.expiry(c)
	case Rejected:
		return ErrRejected.WithMetadata("detail", o.Detail)
	case RuleDenied, RuleEpochRegression:
		return ErrRuleRevoked
	case RuleUnsafe:
		return ErrRuleUnsafe
	case Superseded:
		return ErrSuperseded
	case ScriptError, ScriptRejected:
		return ErrScript.WithMetadata("code", strconv.Itoa(int(o.ScriptCode)))
	case PayloadTooLarge:
		return tooLarge(o.PayloadSize)
	default:
		return ErrUnavailable
	}
}

func (o Outcome) expiry(c *Command) *errorx.Error {
	// P2 可能带着早先未确认的标记重试。规则动作的未确认代次已经冻结，能重试的只有明确未写出。
	if c.Rule == nil && c.Mode == Async && o.DedupCutoff {
		return ErrUnknown
	}
	return ErrRejected.WithMetadata("detail", "expired")
}

func (o Outcome) failure(c *Command) *errorx.Error {
	if c.Mode == Async && (o.waitOnline() || o.retry() || o.Result == SessionError) {
		return nil
	}
	problem := o.problem(c)
	if problem == nil || (c.Mode == Async && o.Result == ExpiredAck && problem != ErrUnknown) {
		return nil
	}
	return problem.WithMetadata("command", c.Name())
}

func (m *Change) retryAt(now time.Time) time.Time {
	delay := [...]time.Duration{5, 10, 20, 40, 60}
	d := delay[min(m.RetryStep, int64(len(delay)-1))]
	m.RetryStep++
	return now.Add(d * time.Second)
}

// 不能再次下发的指令只登记终结的时刻。
func (m *Change) retry(now time.Time) Intent {
	intent := Intent{TenantID: m.TenantID, Kind: TimerRetry, Key: m.ID.String(), Version: m.Attempts}
	if m.awaiting() {
		intent.FireAt = m.settleAt()
	} else {
		intent.FireAt = m.retryAt(now)
	}
	m.Intents = append(m.Intents, intent)
	return intent
}

// waitSettlement 处理 settleAt 之前到达的触发。上线补发与重新投递跳过这条指令，不阻塞同一设备后面的指令。
// 提前不超过 lease 的 retry 视为主机时钟偏差，推迟时间不超过等待他人下发的上限。更早的由旧版本按重试间隔登记，
// 改为登记 settleAt 并确认消息。逐条推迟近十分钟会占满消费者的在途上限，使其他设备的定时器得不到处理。
func (m *Change) waitSettlement(trigger string, now time.Time) error {
	if trigger != RetryTrigger {
		return nil
	}
	if wait := m.settleAt().Sub(now); wait <= lease {
		return &Deferred{Delay: wait}
	}
	m.Dirty = true
	m.Attempts++
	m.UpdatedAt = now
	m.retry(now)
	return nil
}

// 先校验租约，再修改状态。WRITTEN 在终态后仍须补记。
func (m *Change) complete(now time.Time, job dispatch, o Outcome, problem *errorx.Error, enqueue bool) (Intent, bool) {
	if !m.settleRule(job.command, o) {
		return Intent{}, false
	}
	if !m.DispatchUntil.Equal(job.command.DispatchUntil) || !m.dispatchable() {
		m.lateWritten(now, job, o)
		return Intent{}, false
	}
	schedule := m.release(now, job, o, enqueue)
	m.applyOutcome(now, job.trigger, o, problem, enqueue)
	if m.Rule != nil && job.command.Rule.State == RuleSending && len(m.Events) == 0 {
		m.emit(now)
	}
	if schedule {
		return m.retry(now), true
	}
	return Intent{}, true
}

func (o Outcome) noReceipt() bool {
	return o.Detail == "qos0_or_downgraded" || o.Detail == "written_without_receipt"
}

func (m *Change) release(now time.Time, job dispatch, o Outcome, enqueue bool) bool {
	m.DispatchUntil = time.Time{}
	m.Dirty = true
	if job.newMarker && o.Result != Unknown {
		m.UnconfirmedAt = time.Time{}
	}
	schedule := !m.ruleBlocked() && m.Mode == Async && (m.State == Queued || enqueue) && o.retry()
	if o.Attempted || schedule {
		m.Attempts++
	}
	if job.trigger == ResendTrigger {
		m.RetryStep = 0
	}
	m.UpdatedAt = now

	return schedule
}

func (m *Change) lateWritten(now time.Time, job dispatch, o Outcome) {
	if o.Result == Written {
		// 应答、送达或超时先提交时会清除租约。随迟到的首次 WRITTEN 一起补记本轮尝试。
		if o.Attempted && m.SentAt.IsZero() && m.Attempts == job.command.Attempts {
			m.Attempts++
		}
		m.Written(now, o.noReceipt())
	}
}

func (m *Change) applyOutcome(now time.Time, trigger string, o Outcome, problem *errorx.Error, enqueue bool) {
	switch {
	case o.Result == Written:
		m.Written(now, o.noReceipt())
	case problem != nil:
		if trigger == RequestTrigger {
			m.RequestFailure = problem.Reason()
		}
		m.finish(Failed, problem.Reason(), now)
	case o.Result == ExpiredAck:
		m.finish(Expired, "", now)
	case enqueue:
		m.State = Queued
		m.emit(now)
	case m.Rule != nil && m.Mode == Async && m.State == Created && !m.ruleBlocked() && (o.retry() || o.waitOnline()):
		r := m.mutableRule()
		r.ReviewAt, r.ReviewTrigger = m.retryAt(now), SweepTrigger
		if r.ReviewAt.After(m.Deadline) {
			r.ReviewAt = m.Deadline
		}
	default:
	}
}
