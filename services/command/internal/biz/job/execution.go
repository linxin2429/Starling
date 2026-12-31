package job

import (
	"time"

	"github.com/google/uuid"
)

// Operation 定义截止时间、投递方式和重连策略。
type Operation string

// 任务操作。
const (
	PropertySet   Operation = "property_set"
	ServiceInvoke Operation = "service_invoke"
	Message       Operation = "message"
	ConfigPush    Operation = "config_push"
	ShadowUpdate  Operation = "shadow_update"
	OTAUpgrade    Operation = "ota_upgrade"
)

func (o Operation) command() bool { return o == PropertySet || o == ServiceInvoke }
func (o Operation) notify() bool  { return o == Message || o == ConfigPush || o == OTAUpgrade }

// ExecutionState 与 job_execution.state 一致。
type ExecutionState string

// 每个设备的执行状态，终态不可逆。
const (
	Waiting    ExecutionState = "waiting"
	Ready      ExecutionState = "ready"
	Retrying   ExecutionState = "retrying"
	Releasing  ExecutionState = "releasing"
	InProgress ExecutionState = "in_progress"
	Succeeded  ExecutionState = "succeeded"
	Failed     ExecutionState = "failed"
	TimedOut   ExecutionState = "timed_out"
	Rejected   ExecutionState = "rejected"
	Canceled   ExecutionState = "canceled"
)

const alreadyApplied = "ALREADY_APPLIED"

// Execution 是单设备的执行快照。StageIndex 非空时只读，同设备重试不会再扣阶段名额。
type Execution struct {
	State, LastResult                                           ExecutionState
	Attempt, EvaluationRound                                    int
	StageIndex                                                  *int
	MessageID, GatewayID, ConflictJobID                         uuid.UUID
	NextAt, DeadlineAt, NotifiedAt, DeviceStartedAt, FinishedAt time.Time
	ErrorReason, StatusDetails                                  string
	Progress, ReleaseTries, DeferredCount                       int
	DeliveryUnconfirmed                                         bool
}

// NewExecution 在展开时创建执行。影子更新无需在线。
func NewExecution(now time.Time, op Operation, online bool) Execution {
	if !online && op != ShadowUpdate {
		return Execution{State: Waiting}
	}
	return Execution{State: Ready, NextAt: now}
}

func (e *Execution) queued() bool {
	return e.State == Ready || e.State == Retrying || e.State == Waiting
}

func (e *Execution) active() bool { return e.State == Releasing || e.State == InProgress }

func (e *Execution) enqueue(at time.Time) {
	e.State, e.NextAt = Ready, at
	if e.StageIndex != nil {
		e.State = Retrying
	}
}

// Online 唤醒等待中的执行。已进入进行中的通知仅提前下次发送，不延长截止。
func (e *Execution) Online(op Operation, at time.Time, delay time.Duration) bool {
	next := at.Add(delay)
	if e.State == InProgress && op.notify() && next.Before(e.NextAt) {
		e.NextAt = next
		return true
	}
	if e.State != Waiting {
		return false
	}
	e.enqueue(next)
	e.ReleaseTries, e.DeferredCount = 0, 0
	return true
}

// Offline 处理占用前的离线复核。已占用的行只能由对应租约退回。
func (e *Execution) Offline() bool {
	if e.State != Ready && e.State != Retrying {
		return false
	}
	e.State, e.NextAt = Waiting, time.Time{}
	return true
}

// Change 表示是否接受本次结果、是否产生新的归档。
type Change uint8

// Archive 只在本次尝试第一次结算时返回。迟到的成功只修正执行和计数。
const (
	Conflict Change = iota
	Duplicate
	Unresolved
	Updated
	Archive
)

// Cancel 在设备清理、跳过或强制取消时终止执行，不改变上次评估结果。
func (e *Execution) Cancel(now time.Time, reason string) Change {
	if !e.queued() && !e.active() {
		return Conflict
	}
	e.State, e.ErrorReason, e.FinishedAt, e.NextAt = Canceled, reason, now, time.Time{}
	if e.MessageID == uuid.Nil || reason == "DEVICE_DELETED" {
		return Updated
	}
	return Archive
}

// Sweep 在任务取消或到期时清扫。普通取消等在途结果，非指令放行租约到期后不再重发。
func (e *Execution) Sweep(j *Job, now time.Time) Change {
	reason := "JOB_CANCELED"
	if j.State != Canceling {
		if !j.ended(now) {
			return Conflict
		}
		reason = "JOB_ENDED"
	}
	if e.active() && !j.CancelForce && (e.State != Releasing || j.Operation.command() || e.NextAt.After(now)) {
		return Conflict
	}
	return e.Cancel(now, reason)
}

// Expire 对到期的非指令尝试结算。指令类必须先在同一事务中确定对应指令的结果。
func (e *Execution) Expire(j *Job, now time.Time) Change {
	if !e.active() || j.Operation.command() || e.DeadlineAt.IsZero() || e.DeadlineAt.After(now) {
		return Conflict
	}
	return e.settle(j, now, TimedOut, "")
}

// Report 是已经过对象与来源校验的尝试结果。设备未传尝试号时，使用锁内行的当前值。
type Report struct {
	CommandID       uuid.UUID
	Attempt         int
	State           ExecutionState
	Progress        int
	Details, Reason string
}

// Apply 处理该设备的尝试回报。指令类还要检查当前指令 ID。
// 送达先于放行事务回写时也可推进状态，此后原租约不能再提交。
func (e *Execution) Apply(j *Job, now time.Time, r Report) Change {
	if e.Attempt == 0 || !e.matches(j.Operation, r) {
		return Conflict
	}
	if !e.active() && !e.queued() {
		if e.State == r.State {
			return Duplicate
		}
		return Conflict
	}
	if j.Operation == OTAUpgrade && e.MessageID == uuid.Nil && e.LastResult == r.State {
		return Duplicate
	}
	if !e.accepts(j.Operation, r.State) || r.Progress < 0 || r.Progress > 100 {
		return Conflict
	}
	e.Progress, e.StatusDetails = r.Progress, r.Details
	if r.State == InProgress {
		if e.DeviceStartedAt.IsZero() {
			e.DeviceStartedAt = now
		}
		if e.State == Releasing {
			e.start(j, now)
		}
		return Updated
	}
	return e.settle(j, now, r.State, r.Reason)
}

func (e *Execution) matches(op Operation, r Report) bool {
	if op == Message && !e.queued() && !e.active() {
		return true
	}
	if r.Attempt != e.Attempt {
		return false
	}
	if op.command() {
		return r.CommandID != uuid.Nil && e.MessageID == r.CommandID && !e.queued()
	}
	return op == Message || op == OTAUpgrade
}

func (e *Execution) accepts(op Operation, result ExecutionState) bool {
	if e.queued() {
		if result == Succeeded && e.LastResult != "" && (op == Message || op == OTAUpgrade) {
			return true
		}
		if op != OTAUpgrade || e.MessageID == uuid.Nil {
			return false
		}
		return result == Succeeded || result == Failed || result == InProgress
	}
	switch result {
	case Succeeded, Failed, InProgress:
		return true
	case TimedOut:
		return op.command()
	case Rejected:
		return op == Message
	default:
		return false
	}
}

// Receipt 接受当前通知的送达证据。配置推送可以直接结束，其他通知仍需业务结果。
func (e *Execution) Receipt(j *Job, mid uuid.UUID, now time.Time) Change {
	if !j.Operation.notify() || !e.active() || mid == uuid.Nil || mid != e.MessageID {
		return Conflict
	}
	e.DeliveryUnconfirmed = false
	if j.Operation == ConfigPush {
		return e.settle(j, now, Succeeded, "")
	}
	if e.State == Releasing {
		e.start(j, now)
	}
	return Updated
}

func (e *Execution) start(j *Job, now time.Time) {
	if e.DeadlineAt.IsZero() {
		e.DeadlineAt = now.Add(j.ExecutionTimeout)
	}
	e.State, e.NextAt, e.ErrorReason = InProgress, e.DeadlineAt, ""
}

func (e *Execution) settle(j *Job, now time.Time, result ExecutionState, reason string) Change {
	change := Archive
	if e.MessageID == uuid.Nil {
		change = Updated
	}
	e.LastResult, e.ErrorReason = result, reason
	e.EvaluationRound = j.EvaluationRound
	if (result == Failed || result == TimedOut) && e.Attempt <= j.MaxRetries &&
		j.State != Canceling && !j.ended(now) {
		e.MessageID = uuid.Nil
		e.enqueue(now.Add(backoff(e.Attempt)))
		return change
	}
	e.State, e.FinishedAt, e.NextAt = result, now, time.Time{}
	return change
}

func backoff(n int) time.Duration {
	return min(time.Hour, time.Minute<<min(n-1, 6))
}
