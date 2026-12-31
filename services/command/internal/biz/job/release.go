package job

import (
	"time"

	"github.com/google/uuid"
)

// Lease 传给执行第二步的协程。接管者即使收到明确的未占用应答，
// 也不能证明前任发出的准备请求不会在随后建立可查询的升级。
type Lease struct {
	mid       uuid.UUID
	until     time.Time
	recovered bool
}

func (e *Execution) claim(j *Job, now time.Time, mid uuid.UUID) Lease {
	if e.MessageID == uuid.Nil {
		e.Attempt++
		e.MessageID = mid
		e.ReleaseTries, e.DeferredCount, e.Progress = 0, 0, 0
		e.NotifiedAt, e.DeviceStartedAt = time.Time{}, time.Time{}
		e.ErrorReason, e.StatusDetails, e.ConflictJobID = "", "", uuid.Nil
		e.DeliveryUnconfirmed = false
	} else if j.Operation.command() {
		e.MessageID = mid
	}
	e.State, e.NextAt, e.DeadlineAt = Releasing, now.Add(time.Minute), time.Time{}
	if j.Operation.command() || j.Operation == OTAUpgrade {
		e.DeadlineAt = now.Add(j.ExecutionTimeout)
	}
	if j.Operation.command() {
		e.NextAt = e.DeadlineAt
	}
	return Lease{mid: e.MessageID, until: e.NextAt}
}

// TakeOver 租约过期后在行锁内接管，不改变尝试、速率或 OTA 截止。
func (e *Execution) TakeOver(j *Job, now time.Time) (Lease, bool) {
	if j.State != Running || j.ended(now) || j.Operation.command() || e.State != Releasing ||
		now.Before(e.NextAt) || (!e.DeadlineAt.IsZero() && !now.Before(e.DeadlineAt)) {
		return Lease{}, false
	}
	e.NextAt = now.Add(time.Minute).Truncate(time.Microsecond)
	if !e.DeadlineAt.IsZero() && e.DeadlineAt.Before(e.NextAt) {
		e.NextAt = e.DeadlineAt
	}
	return Lease{mid: e.MessageID, until: e.NextAt, recovered: true}, true
}

// CanSend 发送前至少要留出五秒的租约。
func (l Lease) CanSend(now time.Time) bool {
	return l.mid != uuid.Nil && l.until.Sub(now) >= 5*time.Second
}

// Disposition 是适配器已分类的结果。OTAPrepared 表示占用已可查询，和通知是否写出无关。
type Disposition uint8

// 放行结果。Unsent 只用于明确未调用或已明确拒绝的请求。
const (
	Unsent Disposition = iota + 1
	NoSession
	Transient
	Written
	Unconfirmed
	Delivered
	DeliveryFailed
	OTADeferred
	OTAUnknown
	OTAAlreadyApplied
	OTASkipped
	OTAPrepared
)

// Dispatch 保存同一时钟读数的处理或发送时刻。WrittenAt 仅在有写出证据时设置。
type Dispatch struct {
	Result            Disposition
	SentAt, WrittenAt time.Time
	Reason            string
	ConflictJobID     uuid.UUID
}

// Finish 对照本次租约合并第二步结果。旧租约、回报已先到、已被取消均不再更改行。
func (l Lease) Finish(e *Execution, j *Job, now time.Time, d Dispatch) Change {
	if j.Operation.command() {
		return e.CommandDispatch(j, l.mid, now, d)
	}
	if e.State != Releasing || l.mid != e.MessageID || !l.until.Equal(e.NextAt) || !now.Before(l.until) {
		return Conflict
	}
	if j.Operation == OTAUpgrade {
		return l.finishOTA(e, j, now, d)
	}
	return e.finishDelivery(j, now, d)
}

// CommandDispatch 按指令表已确定的投递结果处理，即使重启后发现指令已过期也能退回。
// 指令截止是结算条件，不能用作拒绝结果的租约截止。重新占用后由新指令 ID 排除旧结果。
func (e *Execution) CommandDispatch(j *Job, mid uuid.UUID, now time.Time, d Dispatch) Change {
	if !j.Operation.command() || mid == uuid.Nil || mid != e.MessageID || e.State != Releasing {
		return Conflict
	}
	return e.finishDelivery(j, now, d)
}

func (e *Execution) finishDelivery(j *Job, now time.Time, d Dispatch) Change {
	switch d.Result {
	case NoSession:
		e.returnUnsent(d.Reason, time.Time{})
	case Unsent:
		e.returnUnsent(d.Reason, now.Add(30*time.Second))
	case Transient:
		e.ReleaseTries++
		if e.ReleaseTries >= 5 {
			return e.settle(j, now, Failed, d.Reason)
		}
		e.returnUnsent(d.Reason, now.Add(30*time.Second<<(e.ReleaseTries-1)))
	case Written, Unconfirmed:
		if d.SentAt.IsZero() {
			return Conflict
		}
		e.start(j, d.SentAt)
		e.DeliveryUnconfirmed = d.Result == Unconfirmed
		if d.Result == Written {
			e.NotifiedAt = d.SentAt
		}
	case Delivered:
		e.NotifiedAt = d.WrittenAt
		return e.settle(j, now, Succeeded, "")
	case DeliveryFailed:
		return e.settle(j, now, Failed, d.Reason)
	default:
		return Conflict
	}
	return Updated
}

func (e *Execution) returnUnsent(reason string, next time.Time) {
	if e.NotifiedAt.IsZero() && e.LastResult == "" {
		e.StageIndex = nil
	}
	e.DeadlineAt, e.ErrorReason = time.Time{}, reason
	e.enqueue(next)
	if next.IsZero() {
		e.State = Waiting
	}
}

func (l Lease) finishOTA(e *Execution, j *Job, now time.Time, d Dispatch) Change {
	if !now.Before(e.DeadlineAt) {
		return Conflict
	}
	switch d.Result {
	case OTAPrepared:
		e.start(j, now)
		e.NotifiedAt = d.WrittenAt
		return Updated
	case OTAUnknown:
		return Unresolved
	case OTADeferred, Unsent:
		if l.recovered {
			return Unresolved
		}
		delay := 30 * time.Second
		if d.Result == OTADeferred {
			e.DeferredCount++
			delay = backoff(e.DeferredCount)
		}
		e.returnUnsent(d.Reason, now.Add(delay))
		return Updated
	case OTAAlreadyApplied, OTASkipped:
		first := !l.recovered && e.Attempt == 1 && e.NotifiedAt.IsZero() && e.LastResult == ""
		if first {
			e.StageIndex = nil
		}
		if d.Result == OTASkipped {
			e.ConflictJobID = d.ConflictJobID
			return e.Cancel(now, d.Reason)
		}
		change := e.settle(j, now, Succeeded, alreadyApplied)
		if first {
			e.EvaluationRound = 0
		}
		return change
	default:
		return Conflict
	}
}

// Redeliver 更新进行中的通知，不改变尝试号或截止。重新准备发现目标已达成时计为成功。
func (e *Execution) Redeliver(j *Job, mid uuid.UUID, now time.Time, d Dispatch) Change {
	if e.State != InProgress || e.MessageID != mid || !j.Operation.notify() || !now.Before(e.DeadlineAt) {
		return Conflict
	}
	if j.Operation == OTAUpgrade && d.Result == OTAAlreadyApplied {
		return e.settle(j, now, Succeeded, alreadyApplied)
	}
	if !d.WrittenAt.IsZero() {
		e.NotifiedAt = d.WrittenAt
		e.DeliveryUnconfirmed = false
	}
	e.NextAt = e.DeadlineAt
	return Updated
}
