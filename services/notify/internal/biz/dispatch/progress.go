package dispatch

import (
	"maps"
	"slices"
	"time"
)

// ObservationAge 是唯一一条已发记录的观察期限，不跟随重报或补查顺延。
const ObservationAge = 72 * time.Hour

// WorkLease 是领取和失联回收的上界，实际拨号许可仍不超过一秒。
const WorkLease = 30 * time.Second

// RetryLimits 冻结含首次在内的真实发送上限与显式人工补偿上限。
type RetryLimits struct {
	AutoLimit, ManualLimit int
}

// Valid 允许平台收紧尝试上限，不能取消首次实际发送或增加预定的最高成本。
func (r RetryLimits) Valid() bool {
	return r.AutoLimit >= 1 && r.AutoLimit <= 4 && r.ManualLimit >= 0 && r.ManualLimit <= 2
}

// Progress 记录一条固定投递的持久结论、独立派发与查询次数和原始观察期。
type Progress struct {
	Update
	RetryLimits
	SendCount, ManualCount, QueryCount int
	ObserveFrom                        time.Time
	CanQuery                           bool
}

// Step 描述下一次到期待办。Operation 为空时不再处理，LocalOnly 仅维护超时和材料销毁。
type Step struct {
	Operation     Operation
	Due, Deadline time.Time
	LocalOnly     bool
}

// Backoff 依赖不可用只占等待时间，不增加物理尝试序号。
func Backoff(failures int) time.Duration {
	return time.Duration(min(60, 1<<min(max(failures, 0), 6))) * time.Second
}

// CanRetry 只为自动重试用尽的单成员业务失败保留原许可范围内的两次补偿。
func (p *Progress) CanRetry(now time.Time) bool {
	return p.Retryable && p.manualAvailable(now)
}

func (p *Progress) manualAvailable(now time.Time) bool {
	return !p.Disputed && p.Purpose == "BUSINESS" && p.MemberCount == 1 && p.State == "FAILED" &&
		p.AcceptedAt.IsZero() && p.ManualCount < p.ManualLimit && p.SendCount < p.AutoLimit+p.ManualLimit &&
		now.Add(8*time.Second).Before(p.ExpiresAt)
}

// Retry 重置本轮已知未受理的失败，不改变原截止或原目标。
func (p *Progress) Retry(now time.Time) Step {
	if !p.CanRetry(now) {
		return Step{}
	}
	p.ManualCount++
	p.State, p.Reason, p.EvidenceKind, p.Retryable = "", "", "", false
	return Step{Operation: Send, Due: now, Deadline: p.ExpiresAt}
}

// Stop 停止发放新许可。QUERY 失败不能使已受理的发送回到待发。
func (p *Progress) Stop(op Operation, now time.Time, reason string, denied bool) Step {
	if op == Query {
		p.CanQuery = false
		return p.Follow(now, 0)
	}
	p.State = "FAILED"
	if denied && op == Send {
		p.State = "SUPPRESSED"
	}
	p.Reason, p.Retryable = reason, false
	return Step{}
}

// ValidRejection 限制冻结成员失效的结算原因，禁止将上游错误文本写入派发或业务记录。
func ValidRejection(reason string) bool {
	switch reason {
	case "SOURCE_REVOKED", "ROUTE_DISABLED", "RECIPIENT_REVOKED", "EXPIRED", "QUIET_UNTIL_EXPIRED", "GROUP_INVALIDATED":
		return true
	}
	return false
}

// RejectMembers 冻结后任一成员失效即关闭原发送。失效明细仅供业务事务逐项结算，
// 物理派发只保存汇总原因。成员身份由持有冻结名单的业务层在同一事务内核对。
func (p *Progress) RejectMembers(op Operation, now time.Time, permit Permit) error {
	if op != Send || p.Purpose != "BUSINESS" || permit.Allowed || !permit.DeferUntil.IsZero() ||
		p.MemberCount < 1 || len(permit.Rejections) != p.MemberCount {
		return invalid("成员失效明细与派发不符")
	}
	reason := ""
	for id, why := range permit.Rejections {
		if !validID(id) || !ValidRejection(why) {
			return invalid("失效成员标识或原因不合规")
		}
		if why != "GROUP_INVALIDATED" {
			reason = why
		}
	}
	if reason == "" {
		return invalid("缺少失效成员")
	}
	if p.MemberCount > 1 {
		reason = "GROUP_INVALIDATED"
	}
	p.Stop(op, now, reason, reason != "EXPIRED")
	p.Rejections = maps.Clone(permit.Rejections)
	return nil
}

func (p *Progress) retryStep(o Observation, now time.Time, jitter int, late bool) Step {
	p.Reason = o.Evidence.Reason
	p.State, p.Retryable = "FAILED", false
	temporary := o.Result == NotSent && (p.Reason == "TRANSPORT" || p.Reason == "EXPIRED") ||
		o.Result == Rejected && (p.Reason == "TEMPORARY" || p.Reason == "RATE_LIMIT")
	if late || !temporary || p.SendCount <= 0 || p.Purpose != "BUSINESS" {
		return Step{}
	}
	delays := [...]time.Duration{5 * time.Second, 30 * time.Second, 120 * time.Second}
	if p.ManualCount == 0 && p.SendCount < p.AutoLimit && p.SendCount <= len(delays) {
		backoff := delays[p.SendCount-1]
		wait := max(backoff+backoff*time.Duration(jitter)/100, time.Duration(o.Evidence.RetryAfterSeconds)*time.Second)
		due := now.Add(wait)
		if due.Add(8 * time.Second).Before(p.ExpiresAt) {
			p.State = ""
			return Step{Operation: Send, Due: due, Deadline: p.ExpiresAt}
		}
		return Step{}
	}
	p.Retryable = p.manualAvailable(now)
	if p.Retryable {
		// 补偿资格只保留到原到期时间，之后主动销毁正文。
		return Step{Operation: Send, Due: p.ExpiresAt, Deadline: p.ExpiresAt, LocalOnly: true}
	}
	return Step{}
}

// Settle 应用已复核的观测。只有明确的未连接或拒绝结论才能安排下一次 SEND。
func (p *Progress) Settle(op Operation, o Observation, now time.Time, jitter int, late bool) Step {
	jitter = min(max(jitter, 0), 20)
	switch op {
	case Probe:
		p.State, p.Reason, p.EvidenceKind = "FAILED", o.Evidence.Reason, o.Evidence.Kind
		if o.Result == Connected {
			p.State = "CONNECTED"
		}
		return Step{}
	case Query:
		return p.settleQuery(o, now, jitter)
	case Send:
		if o.Result == Rejected || o.Result == NotSent {
			p.ReceiptPending, p.CanQuery = false, false
			p.ObserveFrom, p.ReconcileUntil = time.Time{}, time.Time{}
			if !o.StartedAt.IsZero() {
				p.ObserveFrom = o.StartedAt
				p.ReconcileUntil = o.StartedAt.Add(ObservationAge)
			}
			return p.retryStep(o, now, jitter, late)
		}
		p.ObserveFrom = o.StartedAt
		p.ReconcileUntil = p.ObserveFrom.Add(ObservationAge)
		p.State, p.Reason, p.EvidenceKind = string(o.Result), o.Evidence.Reason, o.Evidence.Kind
		p.ReceiptPending = p.CanQuery || o.Result == Unknown && o.Evidence.Reason == "LOST"
		if o.Result == Accepted || o.Result == Delivered {
			p.AcceptedAt = o.ObservedAt
		}
		if o.Result == Delivered {
			p.DeliveredAt = o.ObservedAt
			p.ReceiptPending, p.CanQuery = false, false
		}
		return p.Follow(now, jitter)
	}
	return Step{}
}

func (p *Progress) settleQuery(o Observation, now time.Time, jitter int) Step {
	if o.Result == Delivered || o.Result == Failed {
		if p.AcceptedAt.IsZero() {
			p.AcceptedAt = o.ObservedAt
		}
		p.ReceiptPending, p.CanQuery = false, false
		p.State, p.Reason, p.EvidenceKind = string(o.Result), o.Evidence.Reason, o.Evidence.Kind
		if o.Result == Delivered {
			p.DeliveredAt = o.ObservedAt
		}
		if o.Result == Failed {
			p.Reason = "DELIVERY_FAILED"
		}
		return Step{}
	}
	return p.Follow(now, jitter)
}

// Advance 使超过回证等待期的记录变为未知，并在观察期结束时封账。
func (p *Progress) Advance(now time.Time) {
	if !p.ReceiptPending {
		return
	}
	if p.State == "ACCEPTED" && !now.Before(p.ObserveFrom.Add(24*time.Hour)) {
		p.State, p.Reason = "UNKNOWN", "RECEIPT_TIMEOUT"
	}
	if !now.Before(p.ReconcileUntil) {
		p.ReceiptPending, p.CanQuery = false, false
	}
}

// Follow 查证严格沿用原始起点。未知且无法精确匹配的尝试只等迟到报告，不允许近似认领。
func (p *Progress) Follow(now time.Time, jitter int) Step {
	p.Advance(now)
	if !p.ReceiptPending {
		return Step{}
	}
	next := Step{Operation: Query, Due: p.ReconcileUntil, Deadline: p.ReconcileUntil, LocalOnly: true}
	if p.CanQuery {
		at := p.queryTime(now, min(max(jitter, 0), 10))
		if !at.IsZero() && at.Add(8*time.Second).Before(p.ReconcileUntil) {
			next.Due, next.LocalOnly = at, false
		}
	}
	if timeout := p.ObserveFrom.Add(24 * time.Hour); p.State == "ACCEPTED" && next.Due.After(timeout) {
		next.Due, next.LocalOnly = timeout, true
	}
	return next
}

func (p *Progress) queryTime(now time.Time, jitter int) time.Time {
	offsets := []time.Duration{
		30 * time.Second, 2 * time.Minute, 10 * time.Minute, time.Hour, 6 * time.Hour,
		24 * time.Hour, 48 * time.Hour, 71 * time.Hour,
	}
	switch p.Channel {
	case Webhook:
		offsets = slices.Insert(offsets, 0, 5*time.Second)
	case AliVoice:
		offsets = append([]time.Duration{5 * time.Minute}, offsets[2:]...)
	case AliSMS, TencentSMS:
	default:
		return time.Time{}
	}
	for _, d := range offsets {
		at := p.ObserveFrom.Add(d)
		if !now.Before(at) {
			continue
		}
		if d < 24*time.Hour {
			at = at.Add(d * time.Duration(jitter) / 100)
		}
		return at
	}
	return time.Time{}
}
