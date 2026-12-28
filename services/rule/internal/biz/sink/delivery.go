package sink

import (
	"cmp"
	"crypto/sha256"
	"math/rand/v2"
	"time"
	"uuid"

	"github.com/linxin2429/Starling/pkg/idgen"
)

// 工作状态与操作用途。一次外部写入丢失响应时，查询与重试始终使用原动作。
const (
	Ready          = "READY"
	Claimed        = "CLAIMED"
	Sending        = "SENDING"
	RetryWait      = "RETRY_WAIT"
	Verifying      = "VERIFYING"
	Unknown        = "UNKNOWN"
	Succeeded      = "SUCCEEDED"
	Failed         = "FAILED"
	Canceled       = "CANCELED"
	Expired        = "EXPIRED"
	Send           = "SEND"
	Query          = "QUERY"
	ProbeOnly      = "PROBE"
	MaxWrites      = 16
	LeasePeriod    = 15 * time.Second
	EvidenceWindow = 30 * 24 * time.Hour
)

// 适配器输出只允许白名单类别与证据摘要。拒绝和失败不得掩盖历史未知写入。
const (
	Confirmed     = "CONFIRMED"
	Rejected      = "REJECTED"
	Retryable     = "RETRYABLE"
	Ambiguous     = "AMBIGUOUS"
	Conflict      = "CONFLICT"
	Absent        = "ABSENT"
	Revoked       = "REVOKED"
	PolicyBlocked = "POLICY_BLOCKED"
	Deferred      = "DEFERRED"
)

// Outcome 是按单次租约归因的协议结论。
type Outcome struct {
	Kind, Reason string
	Protocol     string
	RetryAfter   time.Duration
	Evidence     [32]byte
	Fault        bool
	Phases       []Phase
}

// Result 生成单项去敏结论。外部引用只取摘要，不将对端原文传入日志和数据库。
func Result(kind, reason string, proof []byte) Outcome {
	o := Outcome{Kind: kind, Reason: reason}
	if len(proof) > 0 {
		o.Evidence = sha256.Sum256(proof)
	}
	return o
}

// Phase 保存连接测试单个阶段的脱敏证据。
type Phase struct {
	Name, State, Reason string
	Duration            time.Duration
}

// Probe 表示独立试连记录。只允许只读方法。
type Probe struct {
	ID, TargetID, State          string
	Revision, Credential, Policy int64
	Created, Updated             time.Time
	Phases                       []Phase
}

// Attempt 是单次领取及终结证据，使用首次创建时间定位原月分区。
type Attempt struct {
	ID, Purpose, Outcome, Reason           string
	Generation, Credential                 int64
	Created, Authorized, Started, Finished time.Time
	Evidence                               []byte
}

// Lease 是提交事务后才能使用的一次性认领。每次领取独立换发，失租后不得复用。
type Lease struct {
	TenantID, Group, TargetID, WorkID, AttemptID, RequestID, Purpose string
	ActionID                                                         string
	TargetRevision                                                   int64
	Generation                                                       int64
	Created, Until, Deadline                                         time.Time
}

// NewLease 生成一次独立尝试，不能延长原业务期限。
func NewLease(tenant, group, target, id, purpose string, generation int64, now, end time.Time) Lease {
	return Lease{
		TenantID: tenant, Group: group, TargetID: target, WorkID: id, Purpose: purpose,
		AttemptID: idgen.NewString(), RequestID: uuid.NewV4().String(), Generation: generation,
		Created: now, Until: now.Add(LeasePeriod), Deadline: end,
	}
}

// Material 是授权服务一次性发给持有者的材料。查证不返回可重发正文。
type Material struct {
	TenantID, TargetID, ActionID, Purpose, Signature string
	Revision, Policy, CredentialVersion              int64
	EventTime, WriteTime, Deadline, PermitUntil      time.Time
	Authorization, Digest, PartitionKey              [32]byte
	Config                                           Destination
	Credential                                       Credential
	Payload                                          []byte
	Size                                             int32
}

// Clear 擦除可写的明文副本。
func (m *Material) Clear() {
	m.Credential.Clear()
	clear(m.Payload)
	*m = Material{}
}

// Delivery 是已接管指针的持久状态。未获得发布和接管两份凭证的记录不可领取。
type Delivery struct {
	ID, ActionID, TargetID, State, Reason                                    string
	TargetRevision, Revision, Generation                                     int64
	Writes, Queries, Delays                                                  int32
	Unresolved, Queryable, Deduplicated, ManualQuery                         bool
	Created, Updated, Deadline, FirstWrite, LastWrite, NextAttempt, ClosedAt time.Time
	RetryNotBefore                                                           time.Time
	Attempts                                                                 []Attempt
}

// Claim 在传输证据齐全、预算允许且调度到期后选择用途。只读核对拥有独立的时限。
func (d *Delivery) Claim(tenant, group string, now time.Time) (Lease, bool) {
	if now.Before(d.NextAttempt) || !d.ClosedAt.IsZero() {
		return Lease{}, false
	}
	purpose, deadline := Send, d.Deadline
	switch d.State {
	case Verifying:
		purpose = Query
		deadline = earlier(d.NextAttempt.Add(30*time.Second), d.LastWrite.Add(EvidenceWindow))
	case Ready, RetryWait:
		if d.Writes >= MaxWrites || (d.Unresolved && !d.Deduplicated) {
			d.stop("RETRY_UNSAFE", now, Failed)
			return Lease{}, false
		}
	default:
		return Lease{}, false
	}
	if !now.Before(deadline) {
		if purpose == Query && !d.ManualQuery {
			d.verify(Outcome{Reason: "QUERY_EXPIRED"}, now)
			return Lease{}, false
		}
		d.stop("DEADLINE", now, Expired)
		return Lease{}, false
	}
	d.Generation++
	d.change(Claimed, "", now)
	l := NewLease(tenant, group, d.TargetID, d.ID, purpose, d.Generation, now, deadline)
	l.ActionID, l.TargetRevision = d.ActionID, d.TargetRevision
	return l, true
}

// Start 必须与当前行及尝试的 CAS 一起提交，成功后才允许业务字节离开本机。
func (d *Delivery) Start(l Lease, now, permit time.Time) error {
	if !d.owns(l) || d.State != Claimed || !now.Before(permit) || !now.Before(l.Deadline) || !now.Before(l.Until) {
		return ErrConflict
	}
	switch l.Purpose {
	case Send:
		if d.Writes >= MaxWrites || !now.Before(d.Deadline) {
			return ErrState
		}
		d.Writes++
		d.LastWrite = now
		d.FirstWrite = cmp.Or(d.FirstWrite, now)
		d.Queries = 0
		d.RetryNotBefore = time.Time{}
	case Query:
		d.Queries++
	default:
		return ErrDenied
	}
	d.change(Sending, "", now)
	return nil
}

func (d *Delivery) owns(l Lease) bool {
	return d.ID == l.WorkID && d.TargetID == l.TargetID && d.Generation == l.Generation &&
		d.ActionID == l.ActionID && d.TargetRevision == l.TargetRevision
}

// Complete 仅允许当前尝试改变最终状态。已写出的未知结果不能由后续失败改判为未写。
func (d *Delivery) Complete(l Lease, o Outcome, now time.Time) error {
	if !d.owns(l) || !d.inFlight() {
		return ErrConflict
	}
	if o.Kind == Confirmed && d.State != Sending {
		return ErrState
	}
	return d.apply(l, o, now)
}

func (d *Delivery) apply(l Lease, o Outcome, now time.Time) error {
	d.observeDelay(o, l, now)
	switch {
	case o.Kind == Confirmed:
		d.Unresolved = false
		d.change(Succeeded, o.Reason, now)
	case l.Purpose == Query:
		d.afterQuery(o, now)
	case o.Kind == Revoked:
		d.Unresolved = d.Unresolved || d.State == Sending
		d.stop(o.Reason, now, Canceled)
	case o.Kind == Rejected || o.Kind == PolicyBlocked || o.Kind == Conflict:
		d.stop(o.Reason, now, Failed)
	case o.Kind == Ambiguous:
		d.Unresolved = true
		d.verify(o, now)
	case o.Kind == Retryable || o.Kind == Deferred:
		d.retry(o, now)
	default:
		return ErrState
	}
	return nil
}

// Recover 处理已失租的最后一次状态。失去发送证据后只允许安全重试或只读核对。
func (d *Delivery) Recover(l Lease, now time.Time) error {
	if now.Before(l.Until) {
		return ErrConflict
	}
	kind := Deferred
	if d.State == Sending {
		kind = Ambiguous
	}
	return d.Complete(l, Outcome{Kind: kind, Reason: "LEASE_LOST"}, now)
}

// RequestQuery 是唯一允许从 UNKNOWN 恢复的人工操作，不修改原写入期限和已用次数。
func (d *Delivery) RequestQuery(revision int64, now time.Time) error {
	if d.Revision != revision {
		return ErrConflict
	}
	if now.Before(d.RetryNotBefore) || d.State != Unknown || !d.Queryable ||
		!now.Before(d.LastWrite.Add(EvidenceWindow)) || !d.ClosedAt.IsZero() {
		return ErrState
	}
	d.ManualQuery = true
	d.change(Verifying, "MANUAL_QUERY", now)
	d.NextAttempt = now
	return nil
}

// Retry 只允许确认失败的同一目标在原期限内重试。
func (d *Delivery) Retry(now time.Time) error {
	if now.Before(d.RetryNotBefore) || d.State != Failed || d.Unresolved ||
		d.Writes >= MaxWrites || !now.Before(d.Deadline) {
		return ErrState
	}
	d.change(Ready, "MANUAL_RETRY", now)
	d.NextAttempt = now
	return nil
}

func (d *Delivery) change(state, reason string, now time.Time) {
	d.State, d.Reason, d.Updated = state, reason, now
	d.Revision++
	d.NextAttempt = time.Time{}
}

func (d *Delivery) stop(reason string, now time.Time, ifCertain string) {
	if d.Unresolved {
		ifCertain = Unknown
	}
	d.change(ifCertain, reason, now)
}

func earlier(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func (d *Delivery) afterQuery(o Outcome, now time.Time) {
	if d.ManualQuery || o.Kind == Conflict || o.Kind == Revoked || o.Kind == PolicyBlocked {
		d.stop(o.Reason, now, Failed)
		return
	}
	if (o.Kind == Absent || d.Queries >= 4) && d.Deduplicated {
		d.retry(o, now)
		return
	}
	d.verify(o, now)
}

func (d *Delivery) verify(o Outcome, now time.Time) {
	delays := [...]time.Duration{5 * time.Second, time.Minute, 10 * time.Minute, time.Hour}
	if d.Queryable && d.Queries < int32(len(delays)) {
		next := d.LastWrite.Add(delays[d.Queries])
		expiry := next.Add(30 * time.Second)
		if !now.Before(expiry) || !d.RetryNotBefore.Before(expiry) {
			d.Queries++
			d.verify(o, now)
			return
		}
		d.change(Verifying, o.Reason, now)
		d.NextAttempt = later(next, d.RetryNotBefore)
		return
	}
	if d.Deduplicated {
		d.retry(o, now)
		return
	}
	d.stop(o.Reason, now, Unknown)
}

func (d *Delivery) retry(o Outcome, now time.Time) {
	d.Delays++
	next := later(now.Add(Backoff(d.Delays)), d.RetryNotBefore)
	if d.Writes >= MaxWrites || !next.Before(d.Deadline) {
		d.stop(o.Reason, now, Failed)
		return
	}
	d.change(RetryWait, o.Reason, now)
	d.NextAttempt = next
}

// Backoff 给出第 n 次安全重试的全局上限内抖动。此随机量不用于任何授权判断。
func Backoff(n int32) time.Duration {
	limit := min(300*time.Second, time.Second<<min(max(n-1, 0), 9))
	return limit/2 + rand.N(limit/2) //nolint:gosec // 只作退避抖动
}

func (d *Delivery) inFlight() bool { return d.State == Claimed || d.State == Sending }

// Abort 仅收尾尚未领取或已结束的排队项，未知的历史写出仍保留原责任。
func (d *Delivery) Abort(reason string, now time.Time) error {
	if d.State != Ready && d.State != RetryWait && d.State != Verifying {
		return ErrConflict
	}
	d.stop(reason, now, Canceled)
	return nil
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// 对方明确的等待时间跨越读回核对过程，避免查无记录便抢先写入。
// 查询领取后丢失许可也耗用该轮核对机会，禁止同一到期位置的无间隔重入。
func (d *Delivery) observeDelay(o Outcome, l Lease, now time.Time) {
	if o.RetryAfter > 0 {
		d.RetryNotBefore = later(d.RetryNotBefore, now.Add(min(o.RetryAfter, 24*time.Hour)))
	}
	if d.State == Claimed && l.Purpose == Query {
		d.Queries++
	}
}
