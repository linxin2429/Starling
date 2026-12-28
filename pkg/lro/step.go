package lro

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"
)

// Step 是一个事务步骤（ADR-0036 约定 3）。每步的总耗时必须小于 durable 的 HandlerTimeout：服务按数据量把任务拆成
// 有界的步骤，不依赖 InProgress 延长执行时间。
type Step interface {
	// Prepare 在事务外执行可重做的工作（读取对象、加密、上传分片等：重做时结果相同或覆盖同一目标），返回值交给 Apply。
	// t 是未加锁读取的快照；返回错误时按重投处理（mq.Permanent 或最后一次投递时任务置为失败）。
	Prepare(ctx context.Context, t *Task) (any, error)
	// Apply 在锁住任务行、核对状态与步骤号之后，在同一事务内执行业务写入；t 是加锁后读取的任务。
	// 普通步骤另核对取消标记：已请求取消时框架不调用 Apply。普通步骤必须调用 sc 的一个方法给出本步的结果；
	// 收尾步骤不检查取消标记，Apply 结束后任务一律进入 pending_state（可以调用 Succeed 写入最终结果）。
	// 返回错误时事务回滚，按重投处理。
	Apply(ctx context.Context, tx *gorm.DB, t *Task, prepared any, sc StepContext) error
}

// StepContext 是事务步骤给出结果的方式，每步至多调用一次。参数非法、重复调用或收尾步骤中调用了不允许的方法时
// 返回 ErrInvalidTask，Apply 应原样返回（事务回滚，按永久错误把任务置为失败）。
type StepContext interface {
	// Advance 推进到下一步：写入检查点（nil 表示不变，≤ MaxCheckpointBytes）、累计结果（nil 表示不变，
	// ≤ MaxResultBytes）与进度（0～100），并经 outbox 在同一事务内写入下一步的消息。收尾步骤中不能调用。
	Advance(checkpoint, result json.RawMessage, progressPercent int) error
	// Succeed 结束任务：普通步骤中直接进入 succeeded（不经收尾）；收尾步骤中写入最终结果，任务进入 pending_state。
	// result 为 nil 时保持已累计的结果。
	Succeed(result json.RawMessage) error
	// Fail 直接进入 failed（不经收尾），err 映射为任务的 error；err 不能为空。收尾步骤中不能调用
	// （pending_state 写入后不再改变；收尾无法完成时返回错误，按重投处理，最后一次投递置为失败）。
	Fail(err error) error
	// Finish 以目标终态 to 结束任务：Runner 注册了 Finalizer 时写入 pending_state（与 err）并排入收尾步骤，
	// 否则直接进入 to。to 为 failed 时 err 不能为空，为 succeeded 时 err 必须为空。收尾步骤中不能调用。
	Finish(to State, err error) error
}

// AdvanceAt 推进检查点并限定下一步的最早投递时刻，用于等待业务条件而不占用消费者、消耗重投次数。
// 零时刻与 StepContext.Advance 相同。自定义 StepContext 若不提供延迟推进能力，拒绝提前发送。
func AdvanceAt(sc StepContext, checkpoint, result json.RawMessage, progressPercent int, at time.Time) error {
	if at.IsZero() {
		return sc.Advance(checkpoint, result, progressPercent)
	}
	delayed, ok := sc.(interface {
		AdvanceAt(json.RawMessage, json.RawMessage, int, time.Time) error
	})
	if !ok {
		return fmt.Errorf("%w: 当前步骤不支持延迟推进", ErrInvalidTask)
	}
	return delayed.AdvanceAt(checkpoint, result, progressPercent, at)
}

// outcomeKind 是步骤结果的种类。
type outcomeKind int

const (
	outNone outcomeKind = iota
	outAdvance
	outSucceed
	outFail
	outFinish
)

// stepContext 记录 Apply 给出的结果，由 Runner 在 Apply 返回后落库。
type stepContext struct {
	finalizing bool
	kind       outcomeKind
	checkpoint json.RawMessage
	result     json.RawMessage
	progress   int
	notBefore  time.Time
	to         State
	err        error
}

var _ StepContext = (*stepContext)(nil)

// errNoOutcome 表示 Apply 返回 nil 但没有给出结果（编程错误）。
var errNoOutcome = fmt.Errorf("%w: Apply 没有调用 Advance、Succeed、Fail 或 Finish", ErrInvalidTask)

func (c *stepContext) set(k outcomeKind) error {
	if c.kind != outNone {
		return fmt.Errorf("%w: 每步只能给出一个结果", ErrInvalidTask)
	}
	c.kind = k
	return nil
}

func (c *stepContext) Advance(checkpoint, result json.RawMessage, progressPercent int) error {
	if c.finalizing {
		return fmt.Errorf("%w: 收尾步骤中不能调用 Advance", ErrInvalidTask)
	}
	if checkpoint != nil {
		if err := checkJSON("checkpoint", checkpoint, MaxCheckpointBytes, false); err != nil {
			return err
		}
	}
	if result != nil {
		if err := checkJSON("result", result, MaxResultBytes, false); err != nil {
			return err
		}
	}
	if progressPercent < 0 || progressPercent > 100 {
		return fmt.Errorf("%w: 进度 %d 不在 0～100", ErrInvalidTask, progressPercent)
	}
	if err := c.set(outAdvance); err != nil {
		return err
	}
	c.checkpoint, c.result, c.progress = checkpoint, result, progressPercent
	return nil
}

func (c *stepContext) AdvanceAt(checkpoint, result json.RawMessage, progressPercent int, at time.Time) error {
	if err := c.Advance(checkpoint, result, progressPercent); err != nil {
		return err
	}
	// PostgreSQL 时间精度为微秒，向上取整保证不会提前投递。
	c.notBefore = at.UTC().Add(time.Microsecond - time.Nanosecond).Truncate(time.Microsecond)
	return nil
}

func (c *stepContext) Succeed(result json.RawMessage) error {
	if result != nil {
		if err := checkJSON("result", result, MaxResultBytes, false); err != nil {
			return err
		}
	}
	if err := c.set(outSucceed); err != nil {
		return err
	}
	c.result = result
	return nil
}

func (c *stepContext) Fail(err error) error {
	if c.finalizing {
		return fmt.Errorf("%w: 收尾步骤中不能调用 Fail", ErrInvalidTask)
	}
	if err == nil {
		return fmt.Errorf("%w: Fail 的错误不能为空", ErrInvalidTask)
	}
	if serr := c.set(outFail); serr != nil {
		return serr
	}
	c.err = err
	return nil
}

func (c *stepContext) Finish(to State, err error) error {
	switch {
	case c.finalizing:
		return fmt.Errorf("%w: 收尾步骤中不能调用 Finish", ErrInvalidTask)
	case !to.Terminal():
		return fmt.Errorf("%w: Finish 的目标 %q 不是终态", ErrInvalidTask, to)
	case to == StateFailed && err == nil:
		return fmt.Errorf("%w: 以 failed 结束时错误不能为空", ErrInvalidTask)
	case to == StateSucceeded && err != nil:
		return errors.Join(fmt.Errorf("%w: 以 succeeded 结束时不能带错误", ErrInvalidTask), err)
	}
	if serr := c.set(outFinish); serr != nil {
		return serr
	}
	c.to, c.err = to, err
	return nil
}
