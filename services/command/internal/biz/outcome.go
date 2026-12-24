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
	Written           Result = "written"
	NotSubscribed     Result = "not_subscribed"
	RateLimitedAck    Result = "rate_limited"
	Transient         Result = "transient_error"
	NoSession         Result = "no_session"
	Draining          Result = "node_draining"
	ExpiredAck        Result = "expired"
	Rejected          Result = "rejected"
	Unknown           Result = "unknown"
	Superseded        Result = "superseded"
	ScriptError       Result = "script_error"
	ScriptRejected    Result = "script_rejected"
	PayloadTooLarge   Result = "payload_too_large"
	ScriptUnavailable Result = "script_unavailable"
	SessionError      Result = "session_error"
)

// Outcome 含回执细节或脚本执行错误。只有超时与无响应者可在本轮再发一次。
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
		if c.Mode == Async && o.DedupCutoff {
			return ErrUnknown
		}
		return ErrRejected.WithMetadata("detail", "expired")
	case Rejected:
		return ErrRejected.WithMetadata("detail", o.Detail)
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

func (m *Change) retry(now time.Time) Intent {
	delay := [...]time.Duration{5, 10, 20, 40, 60}
	d := delay[min(m.RetryStep, int64(len(delay)-1))]
	m.RetryStep++
	intent := Intent{
		TenantID: m.TenantID, Kind: TimerRetry, Key: m.ID.String(),
		Version: m.Attempts, FireAt: now.Add(d * time.Second),
	}
	m.Intents = append(m.Intents, intent)
	return intent
}

// 先校验租约，再修改状态。WRITTEN 在终态后仍须补记。
func (m *Change) complete(now time.Time, job dispatch, o Outcome, problem *errorx.Error, enqueue bool) (Intent, bool) {
	if !m.DispatchUntil.Equal(job.command.DispatchUntil) || !m.dispatchable() {
		if o.Result == Written {
			// 应答、送达或超时先提交时会清除租约。随迟到的首次 WRITTEN 一起补记本轮尝试。
			if o.Attempted && m.SentAt.IsZero() && m.Attempts == job.command.Attempts {
				m.Attempts++
			}
			m.Written(now, o.noReceipt())
		}
		return Intent{}, false
	}
	schedule := m.release(now, job, o, enqueue)
	switch {
	case o.Result == Written:
		m.Written(now, o.noReceipt())
	case problem != nil:
		if job.trigger == RequestTrigger {
			m.RequestFailure = problem.Reason()
		}
		m.finish(Failed, problem.Reason(), now)
	case o.Result == ExpiredAck:
		m.finish(Expired, "", now)
	case enqueue:
		m.State = Queued
		m.emit(now)
	default:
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
	schedule := m.Mode == Async && (m.State == Queued || enqueue) && o.retry()
	if o.Attempted || schedule {
		m.Attempts++
	}
	if job.trigger == ResendTrigger {
		m.RetryStep = 0
	}
	m.UpdatedAt = now

	return schedule
}
