package job

import (
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// State 为任务状态，与逐设备执行状态分开。
type State string

// 任务状态与 job.state 一致。
const (
	Scheduled   State = "scheduled"
	Resolving   State = "resolving"
	Running     State = "running"
	Paused      State = "paused"
	Canceling   State = "canceling"
	Completed   State = "completed"
	JobFailed   State = "failed"
	JobCanceled State = "canceled"
)

// PauseReason 用于恢复时决定是否前进一个阶段。
type PauseReason string

// 暂停原因。
const (
	User                 PauseReason = "USER"
	FailureRate          PauseReason = "FAILURE_RATE"
	StageCompleted       PauseReason = "STAGE_COMPLETED"
	AuthorizationRevoked PauseReason = "AUTHORIZATION_REVOKED"
	OperationInvalid     PauseReason = "OPERATION_INVALID"
	TargetInvalid        PauseReason = "TARGET_INVALID"
)

// Stage 的 Count 与 Percent 互斥。目标是从首阶段开始的累计数。
type Stage struct {
	Count, Percent int64
	Manual         bool
	Observe        time.Duration
}

func (s Stage) target(total int64) int64 {
	if s.Percent > 0 {
		return max(1, (total*s.Percent+99)/100)
	}
	return s.Count
}

// Trip 记录触发暂停的计数快照，在途执行的后续结果不能改写它。
type Trip struct {
	At                                             time.Time
	Evaluated, EvaluatedFailed, Released, InFlight int64
}

// Authorizer 是当前授权人。恢复任务只更换授权人，创建时的范围快照不变。
type Authorizer struct {
	Type             string
	ID, AccessKeyRef uuid.UUID
	AppRevision      int64
}

// Job 保存迁移所需的任务行字段。输入来自已校验的任务，时间零值代表空列。
type Job struct {
	State                                             State
	Operation                                         Operation
	Authorizer                                        Authorizer
	PauseReason                                       PauseReason
	ErrorReason                                       string
	CancelForce, Continuous                           bool
	StartAt, EndAt, ResolvedAt, FinishedAt            time.Time
	Window                                            *Window
	Stages                                            []Stage
	StageIndex, EvaluationRound                       int
	StageDrainedAt                                    time.Time
	LastTrip                                          Trip
	MinFinished, FailureThresholdPercent              int64
	RolloutTAT                                        time.Time
	RatePerMinute, MaxInFlight, MaxInFlightPerGateway int64
	ExecutionTimeout                                  time.Duration
	MaxRetries                                        int
}

func (j *Job) ended(now time.Time) bool {
	return !j.EndAt.IsZero() && !now.Before(j.EndAt)
}

func (j *Job) conflict() error {
	return biz.ErrJobStateConflict.WithMetadata("state", string(j.State))
}

// Begin 在授权复核通过且允许展开时推进到解析状态。
func (j *Job) Begin(now time.Time) bool {
	if j.State != Scheduled || now.Before(j.StartAt) || j.ended(now) {
		return false
	}
	j.State = Resolving
	return true
}

// Resolved 与最后一页执行行一起提交。
func (j *Job) Resolved(now time.Time) bool {
	if j.State != Resolving || j.ended(now) {
		return false
	}
	j.State, j.ResolvedAt = Running, now
	return true
}

// Pause 处理外部暂停请求。失败率和阶段暂停由 Evaluate 根据当前快照决定。
func (j *Job) Pause(reason PauseReason, detail string) error {
	if j.State == Paused {
		return nil
	}
	if j.State != Running && j.State != Scheduled && j.State != Resolving {
		return j.conflict()
	}
	switch reason {
	case User, AuthorizationRevoked:
		detail = ""
	case OperationInvalid, TargetInvalid:
		if j.State != Running {
			return j.conflict()
		}
	default:
		return j.conflict()
	}
	j.State, j.PauseReason, j.ErrorReason = Paused, reason, detail
	return nil
}

// Resume 由已通过任务权限复核的主体调用。同一请求重复到达运行中的任务时不重复推进。
func (j *Job) Resume(now time.Time, who Authorizer, advance bool) error {
	if j.State == Running {
		return nil
	}
	if j.State != Paused || j.ended(now) {
		return j.conflict()
	}
	if advance && len(j.Stages) == 0 {
		return errorx.InvalidField("advance_stage", "任务没有阶段")
	}
	if advance || j.PauseReason == StageCompleted {
		if j.ResolvedAt.IsZero() || !j.staged() {
			return j.conflict()
		}
		j.StageIndex++
	}
	j.Authorizer = who
	j.PauseReason, j.ErrorReason = "", ""
	j.EvaluationRound++
	j.StageDrainedAt = time.Time{}
	switch {
	case now.Before(j.StartAt):
		j.State = Scheduled
	case j.ResolvedAt.IsZero():
		j.State = Resolving
	default:
		j.State = Running
	}
	return nil
}

// Cancel 用户取消时传空原因。展开时目标永久无效才进入失败清扫。
func (j *Job) Cancel(force bool, invalidTarget string) error {
	switch j.State {
	case JobCanceled:
		return nil
	case Canceling:
		j.CancelForce = j.CancelForce || force
	case Scheduled, Resolving, Running, Paused:
		if invalidTarget != "" && j.State != Resolving {
			return j.conflict()
		}
		j.State, j.CancelForce = Canceling, force
		j.PauseReason, j.ErrorReason = "", invalidTarget
	default:
		return j.conflict()
	}
	return nil
}

func (j *Job) staged() bool { return j.StageIndex < len(j.Stages) }

// Evaluate 在任务行锁内用最新汇总判定。即使没有候选或窗口关闭也要调用。
// 返回 false 表示不能在这次快照上占用，包括切换阶段后需要读取新轮次的情况。
func (j *Job) Evaluate(now time.Time, p Progress) bool {
	if p.Round != j.EvaluationRound {
		return false
	}
	if j.State == Canceling || j.ended(now) {
		if p.Pending() == 0 {
			j.finish(now)
		}
		return false
	}
	if j.State != Running {
		return false
	}
	drained := j.staged() && p.Released >= j.Stages[j.StageIndex].target(p.Total()) && p.InFlight()+p.Retrying == 0
	if p.Evaluated > 0 && (drained || p.Evaluated >= j.MinFinished) &&
		p.EvaluatedFailed*100 >= p.Evaluated*j.FailureThresholdPercent {
		j.State, j.PauseReason = Paused, FailureRate
		j.LastTrip = Trip{now, p.Evaluated, p.EvaluatedFailed, p.Released, p.InFlight()}
		return false
	}
	if p.Pending() == 0 && !j.Continuous {
		j.finish(now)
		return false
	}
	if !drained {
		j.StageDrainedAt = time.Time{}
		return true
	}
	j.observe(now)
	return false
}

func (j *Job) observe(now time.Time) {
	if j.StageDrainedAt.IsZero() {
		j.StageDrainedAt = now
	}
	stage := j.Stages[j.StageIndex]
	if now.Before(j.StageDrainedAt.Add(stage.Observe)) {
		return
	}
	if stage.Manual {
		j.State, j.PauseReason = Paused, StageCompleted
		return
	}
	j.StageIndex++
	j.EvaluationRound++
	j.StageDrainedAt = time.Time{}
}

func (j *Job) finish(now time.Time) {
	switch j.State {
	case Canceling:
		j.State = JobCanceled
		if j.ErrorReason != "" {
			j.State = JobFailed
		}
	case Running, Resolving, Paused, Scheduled:
		j.State = Completed
		j.ErrorReason, j.PauseReason = "", ""
	default:
		return
	}
	j.FinishedAt = now
}
