package lro

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/pkg/mq"
)

// RunnerOptions 定制一种任务的执行者。
type RunnerOptions struct {
	// Kind 为任务种类；必填。
	Kind string
	// Steps 按任务（检查点、步骤号）选择要执行的普通步骤；必填。返回错误按永久错误处理（任务置为失败）。
	Steps func(t *Task) (Step, error)
	// Finalizer 是可选的收尾步骤：普通步骤看到取消标记（不调用 Apply）、或 Apply 调用 Finish 时排入，负责处理
	// 未处理完的业务数据（如剩余的暂存行）并写出结果。框架执行它时只核对状态与步骤号、不检查取消标记，Apply 结束后
	// 任务一律进入 pending_state 并调用终态钩子；pending_state 写入后不再改变，因此收尾恰好执行一次（失败重投除外）。
	// 为空时取消与 Finish 直接进入终态。
	Finalizer Step
	// Consumer 为 durable 配置（ADR-0036 约定 2）：Service 默认取 Store 的服务名（必须一致），Durable 默认
	// <svc>-task-<kind>，kind 中的下划线换成连字符（MQ-45）。Streams 默认 TASKS，FilterSubjects 固定为
	// task.<svc>.<kind>，Handler 由 Runner 提供（必须为空）。
	// 最后一次投递按 NumDelivered ≥ MaxDeliver 判定；MaxDeliver、AckWait、HandlerTimeout 的默认值同 pkg/mq。
	Consumer mq.ConsumerSpec
	// SettleTimeout 可缩短失败置终态事务与 AfterTerminal 各自的时限。
	// 零值保留原有默认值，负值或大于默认值的配置拒绝启动。
	SettleTimeout time.Duration
}

// Runner 是一种任务的执行者（实现 app.Component）：基于 mq.Consumer，一条 TaskStep 消息执行一步。
//
//   - 任务行不存在、已是终态或 step 与消息不一致：ack 跳过（重投与重复投递不重复执行）；
//   - 先在事务外执行 Prepare，再在事务内锁住任务行、复核后执行 Apply，检查点与下一步消息同事务提交；
//   - 普通步骤看到已请求取消：不调用 Prepare 与 Apply，进入收尾或直接取消；收尾步骤不检查取消标记；
//   - 出错（含步骤与钩子 panic）：按 pkg/mq 退避重投；错误为 mq.Permanent（或 ErrInvalidTask）或是最后一次投递时，
//     先在新事务内把任务置为 failed（不经收尾，经终态钩子），再返回原错误使消息进入 DLQ；置失败时发现任务已终态或
//     步骤号已前进，说明消息已过期，ack 跳过。步骤超过 HandlerTimeout 时 ctx 到期，同样处理。
type Runner struct {
	store      *Store
	tx         Transactor
	kind       string
	steps      func(t *Task) (Step, error)
	finalizer  Step
	maxDeliver uint64
	// settleTimeout 是 handler 的 ctx 之外的收尾时限：置失败的事务与提交后的 AfterTerminal 各用一个，不受 handler
	// 剩余时限影响；取 AckWait 留给确认的余量的三分之一（至少 1s），两者加上 HandlerTimeout 不超过 AckWait。
	settleTimeout time.Duration
	consumer      *mq.Consumer
}

// NewRunner 创建执行者；conn 为服务的 NATS 连接。
func NewRunner(conn *mq.Conn, store *Store, tx Transactor, opts RunnerOptions) (*Runner, error) {
	if conn == nil {
		return nil, errors.New("lro: NATS 连接不能为空")
	}
	r, spec, err := newRunner(store, tx, opts)
	if err != nil {
		return nil, err
	}
	spec.Handler = func(ctx context.Context, d *mq.Delivery) error {
		return r.handle(ctx, &d.Message, d.NumDelivered())
	}
	r.consumer, err = mq.NewConsumer(conn, spec)
	if err != nil {
		return nil, fmt.Errorf("lro: %w", err)
	}
	return r, nil
}

// newRunner 校验配置并补全 durable 默认值（不创建消费者，供单元测试直接调用 handle）。
func newRunner(store *Store, tx Transactor, opts RunnerOptions) (*Runner, mq.ConsumerSpec, error) {
	spec := opts.Consumer
	switch {
	case store == nil || tx == nil:
		return nil, spec, errors.New("lro: Store 与 Transactor 不能为空")
	case opts.Steps == nil:
		return nil, spec, errors.New("lro: Steps 不能为空")
	case spec.Handler != nil:
		return nil, spec, errors.New("lro: Consumer.Handler 由 Runner 提供，必须为空")
	case spec.Service != "" && spec.Service != store.svc:
		return nil, spec, fmt.Errorf("lro: Consumer.Service %q 与 Store 的服务名 %q 不一致", spec.Service, store.svc)
	}
	if err := store.checkKind(opts.Kind); err != nil {
		return nil, spec, err
	}
	subject := mq.TaskSubject(store.svc, opts.Kind)
	if len(spec.FilterSubjects) > 0 && (len(spec.FilterSubjects) != 1 || spec.FilterSubjects[0] != subject) {
		return nil, spec, fmt.Errorf("lro: Consumer.FilterSubjects 只能是 %s", subject)
	}
	spec = consumerDefaults(spec, store.svc, opts.Kind)
	limit := max((spec.AckWait-spec.HandlerTimeout)/3, time.Second)
	if opts.SettleTimeout < 0 || opts.SettleTimeout > limit {
		return nil, spec, fmt.Errorf("lro: SettleTimeout 必须在 0 到 %s 之间", limit)
	}
	if opts.SettleTimeout > 0 {
		limit = opts.SettleTimeout
	}
	r := &Runner{
		store: store, tx: tx, kind: opts.Kind, steps: opts.Steps, finalizer: opts.Finalizer,
		maxDeliver:    uint64(spec.MaxDeliver), //nolint:gosec // consumerDefaults 保证 MaxDeliver 为正数
		settleTimeout: limit,
	}
	return r, spec, nil
}

// consumerDefaults 补全 durable 的默认值；MaxDeliver、AckWait、HandlerTimeout 与 pkg/mq 的默认值一致，
// 在这里显式写入，使 Runner 判定最后一次投递与置失败时限时使用的值与消费者相同。
func consumerDefaults(spec mq.ConsumerSpec, svc, kind string) mq.ConsumerSpec {
	spec.Service, spec.FilterSubjects = svc, []string{mq.TaskSubject(svc, kind)}
	if spec.Durable == "" {
		spec.Durable = svc + "-task-" + strings.ReplaceAll(kind, "_", "-")
	}
	if len(spec.Streams) == 0 {
		spec.Streams = []string{mq.StreamTasks}
	}
	if spec.MaxDeliver <= 0 {
		spec.MaxDeliver = mq.DefaultMaxDeliver
	}
	if spec.AckWait <= 0 {
		spec.AckWait = mq.DefaultAckWait
	}
	if spec.HandlerTimeout <= 0 {
		spec.HandlerTimeout = spec.AckWait / 2
	}
	return spec
}

// Name 返回组件名。
func (r *Runner) Name() string { return r.consumer.Name() }

// Run 运行消费者，阻塞直到 ctx 取消且在途消息处理完成。
func (r *Runner) Run(ctx context.Context) error { return r.consumer.Run(ctx) }

// errStale 表示锁住任务行后发现它已不需要处理（已删除、已终态或步骤号不一致）。
var errStale = errors.New("lro: 任务步骤已过期")

// handle 处理一条步骤消息，记录指标后按 pkg/mq 的返回值语义返回。
func (r *Runner) handle(ctx context.Context, m *mq.Message, delivered uint64) error {
	start := r.store.clock.Now()
	result, err := r.process(ctx, m, delivered)
	mt := r.store.metrics
	metrics.AddCtx(ctx, mt.steps.WithLabelValues(r.store.svc, r.kind, result), 1)
	metrics.ObserveCtx(ctx, mt.stepSeconds.WithLabelValues(r.store.svc, r.kind), r.store.clock.Since(start).Seconds())
	if result == resultSkipped {
		return mq.ErrSkip
	}
	return err
}

// stepMsg 是解码并校验过的步骤消息。
type stepMsg struct {
	tenantID, taskID uuid.UUID
	step             int64
}

// decode 解码消息体并核对租户（ce-tenant，MQ-52）、种类与步骤号；不合法时为永久错误。
func (r *Runner) decode(m *mq.Message) (stepMsg, error) {
	var body eventv1.TaskStep
	if err := m.Unmarshal(&body); err != nil {
		return stepMsg{}, mq.Permanent(fmt.Errorf("lro: 解码 TaskStep: %w", err))
	}
	tenant, terr := uuid.Parse(body.GetTenantId())
	id, ierr := uuid.Parse(body.GetTaskId())
	switch {
	case terr != nil || ierr != nil:
		return stepMsg{}, mq.Permanent(fmt.Errorf("lro: TaskStep 的租户或任务 ID 非法: %w", errors.Join(terr, ierr)))
	case m.Tenant() != tenant:
		return stepMsg{}, mq.Permanent(fmt.Errorf("lro: TaskStep 的租户 %s 与 ce-tenant %s 不一致", tenant, m.Tenant()))
	case body.GetKind() != r.kind:
		return stepMsg{}, mq.Permanent(fmt.Errorf("lro: TaskStep 的种类 %q 不是 %q", body.GetKind(), r.kind))
	case body.GetStep() < 0:
		return stepMsg{}, mq.Permanent(fmt.Errorf("lro: TaskStep 的步骤号 %d 为负", body.GetStep()))
	}
	return stepMsg{tenantID: tenant, taskID: id, step: body.GetStep()}, nil
}

// process 执行一步，返回结果标签与交给 pkg/mq 的错误。
func (r *Runner) process(ctx context.Context, m *mq.Message, delivered uint64) (result string, err error) {
	msg, err := r.decode(m)
	if err != nil {
		return resultError, err // 无法定位任务，只能让消息进入 DLQ
	}
	defer func() {
		// 步骤或钩子 panic 时 pkg/db 已回滚事务并重新 panic：在这里转为错误，照常判定重投或置失败，
		// 避免最后一次投递的消息进入 DLQ 而任务停在运行中。
		if p := recover(); p != nil {
			result, err = r.fail(ctx, msg, delivered, fmt.Errorf("lro: 第 %d 步 panic: %v", msg.step, p))
		}
	}()
	return r.run(ctx, msg, delivered)
}

// run 读取任务快照，执行 Prepare 与事务内的 Apply。
func (r *Runner) run(ctx context.Context, msg stepMsg, delivered uint64) (string, error) {
	var snap *Task
	err := r.tx.InTx(ctx, msg.tenantID, func(ctx context.Context, tx *gorm.DB) error {
		var lerr error
		snap, lerr = r.store.repo.load(ctx, tx, msg.tenantID, msg.taskID, false)
		return lerr
	})
	switch {
	case isNotFound(err):
		return resultSkipped, nil
	case err != nil:
		return r.fail(ctx, msg, delivered, err)
	case snap.State.Terminal() || snap.Step != msg.step:
		return resultSkipped, nil
	}
	// 锁内会再次核对步骤号，同一步期间的取消标记不改变运行状态和进度。
	state, progress := snap.State, snap.ProgressPercent
	var (
		step     Step
		prepared any
	)
	if !snap.CancelRequested || snap.PendingState != "" {
		if step, err = r.pick(snap); err != nil {
			return r.fail(ctx, msg, delivered, err)
		}
		// 快照保存上一条已提交消息的投递次数，准备阶段需要当前消息的实际次数。
		snap.Attempt = attemptOf(delivered)
		if prepared, err = step.Prepare(ctx, snap); err == nil {
			err = ctx.Err() // Prepare 超过 HandlerTimeout 后不再进入事务
		}
		if err != nil {
			return r.fail(ctx, msg, delivered, err)
		}
	}
	var (
		t      *Task
		result string
	)
	err = r.tx.InTx(ctx, msg.tenantID, func(ctx context.Context, tx *gorm.DB) error {
		var terr error
		t, result, terr = r.apply(ctx, tx, msg, delivered, step, prepared)
		return terr
	})
	switch {
	case errors.Is(err, errStale):
		return resultSkipped, nil
	case err != nil:
		return r.fail(ctx, msg, delivered, err)
	}
	if t.ended != nil {
		r.committed(ctx, t)
	} else if t.State != state || t.ProgressPercent != progress {
		r.store.publishUpdate(ctx, t)
	}
	return result, nil
}

// committed 在步骤或置失败的事务提交后触发 AfterTerminal：使用独立的 settleTimeout，不受 handler 剩余时限影响。
func (r *Runner) committed(ctx context.Context, t *Task) {
	if t == nil || t.ended == nil {
		return
	}
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.settleTimeout)
	defer cancel()
	r.store.Committed(cctx, t)
}

// pick 选择要执行的步骤：收尾中为 Finalizer，否则由 Steps 按任务选择（出错为永久错误）。
func (r *Runner) pick(t *Task) (Step, error) {
	if t.PendingState != "" {
		if r.finalizer == nil {
			return nil, mq.Permanent(fmt.Errorf("%w: 任务处于收尾中，但没有注册收尾步骤", ErrInvalidTask))
		}
		return r.finalizer, nil
	}
	s, err := r.steps(t)
	if err == nil && s == nil {
		err = fmt.Errorf("%w: Steps 没有返回第 %d 步", ErrInvalidTask, t.Step)
	}
	if err != nil {
		return nil, mq.Permanent(fmt.Errorf("lro: 选择第 %d 步: %w", t.Step, err))
	}
	return s, nil
}

// apply 在事务内锁住任务行、复核后执行取消或 Apply，并落库步骤结果。
func (r *Runner) apply(ctx context.Context, tx *gorm.DB, msg stepMsg, delivered uint64, step Step, prepared any,
) (*Task, string, error) {
	s := r.store
	t, err := s.repo.load(ctx, tx, msg.tenantID, msg.taskID, true)
	if isNotFound(err) {
		return nil, "", errStale
	}
	if err != nil {
		return nil, "", err
	}
	if t.State.Terminal() || t.Step != msg.step {
		return nil, "", errStale
	}
	now := s.clock.Now().UTC()
	t.Attempt = attemptOf(delivered)
	if t.State == StateQueued {
		t.State, t.StartTime, t.ProgressTime = StateRunning, &now, now
	}
	if t.CancelRequested && t.PendingState == "" {
		result := resultFinishing
		if r.finalizer == nil {
			result = resultEnded
		}
		return t, result, r.finish(ctx, tx, t, StateCanceled, nil)
	}
	if step == nil { // 快照中尚未请求取消时才会执行 Prepare；步骤号相同，取消标记只会由假变真，不会走到这里
		return nil, "", fmt.Errorf("%w: 快照与加锁后的任务不一致", ErrInvalidTask)
	}
	sc := &stepContext{finalizing: t.PendingState != ""}
	if err := step.Apply(ctx, tx, t, prepared, sc); err != nil {
		return nil, "", err
	}
	return r.outcome(ctx, tx, t, sc)
}

// outcome 落库 Apply 给出的结果。收尾步骤只可能是 Succeed 或没有给出结果，两者都进入 pending_state。
func (r *Runner) outcome(ctx context.Context, tx *gorm.DB, t *Task, sc *stepContext) (*Task, string, error) {
	s := r.store
	if sc.finalizing && sc.kind == outNone {
		sc.kind = outSucceed
	}
	switch sc.kind {
	case outAdvance:
		if sc.checkpoint != nil {
			t.Checkpoint = sc.checkpoint
		}
		if sc.result != nil {
			t.Result = sc.result
		}
		return t, resultAdvanced, r.advance(ctx, tx, t, sc.progress, sc.notBefore)
	case outSucceed:
		if sc.result != nil {
			t.Result = sc.result
		}
		to := StateSucceeded
		if sc.finalizing {
			to = t.PendingState
		}
		return t, resultEnded, s.end(ctx, tx, t, to, nil, PathStep, s.actor)
	case outFail:
		return t, resultEnded, s.end(ctx, tx, t, StateFailed, s.status(sc.err), PathStep, s.actor)
	case outFinish:
		result := resultFinishing
		if r.finalizer == nil {
			result = resultEnded
		}
		return t, result, r.finish(ctx, tx, t, sc.to, sc.err)
	default:
		return nil, "", mq.Permanent(errNoOutcome)
	}
}

// advance 推进到下一步并经 outbox 写入下一步的消息。
func (r *Runner) advance(ctx context.Context, tx *gorm.DB, t *Task, progress int, at time.Time) error {
	s := r.store
	now := s.clock.Now().UTC()
	t.Step++
	t.ProgressPercent, t.ProgressTime = progress, now
	if err := s.repo.update(ctx, tx, t, now, s.actor); err != nil {
		return err
	}
	return s.schedule(ctx, tx, t, at)
}

// finish 以目标终态 to 结束：注册了收尾步骤时写入 pending_state（与 error）并排入收尾步骤，否则直接进入终态。
func (r *Runner) finish(ctx context.Context, tx *gorm.DB, t *Task, to State, cause error) error {
	s := r.store
	if r.finalizer == nil {
		return s.end(ctx, tx, t, to, s.status(cause), PathStep, s.actor)
	}
	t.PendingState = to
	if cause != nil {
		t.Error = s.status(cause)
	}
	return r.advance(ctx, tx, t, t.ProgressPercent, time.Time{})
}

// fail 处理步骤出错：永久错误或最后一次投递时把任务置为失败（不经收尾），否则交给 pkg/mq 退避重投。
func (r *Runner) fail(ctx context.Context, msg stepMsg, delivered uint64, cause error) (string, error) {
	permanent := mq.IsPermanent(cause) || errors.Is(cause, ErrInvalidTask)
	lastTry := delivered >= r.maxDeliver
	if !permanent && !lastTry {
		return resultError, cause
	}
	if permanent {
		cause = mq.Permanent(cause)
	}
	path := PathMaxDeliver
	if permanent {
		path = PathError
	}
	// handler 的 ctx 可能已因 HandlerTimeout 到期：置失败使用独立的短时限，余量来自 AckWait 留给确认的部分。
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.settleTimeout)
	defer cancel()
	s := r.store
	var t *Task
	err := r.tx.InTx(fctx, msg.tenantID, func(ctx context.Context, tx *gorm.DB) error {
		var lerr error
		t, lerr = s.repo.load(ctx, tx, msg.tenantID, msg.taskID, true)
		switch {
		case isNotFound(lerr):
			return errStale
		case lerr != nil:
			return lerr
		case t.State.Terminal() || t.Step != msg.step:
			return errStale
		}
		t.Attempt = attemptOf(delivered)
		return s.end(ctx, tx, t, StateFailed, s.status(cause), path, s.actor)
	})
	switch {
	case err == nil:
		r.committed(ctx, t)
		return resultFailed, cause
	case errors.Is(err, errStale):
		// 任务已终态或步骤号已前进（如重复投递已推进这一步）：消息已过期，与 run 中的过期判定一样 ack 跳过，不进入 DLQ。
		return resultSkipped, nil
	case lastTry:
		// 消息随后进入 DLQ；任务仍未结束，由清理任务在 stuck_after 后置为失败。
		return resultError, errors.Join(cause, fmt.Errorf("lro: 将任务置为失败: %w", err))
	default:
		// 永久错误但置失败没有成功：去掉永久标记，下次投递再试，不让任务停在运行中。
		return resultError, fmt.Errorf("lro: 步骤永久失败（%s），将任务置为失败时出错: %w", cause.Error(), err)
	}
}

// attemptOf 把投递次数转换为 attempt 列的值（integer，超出时取上限）。
func attemptOf(delivered uint64) int {
	return int(min(delivered, uint64(math.MaxInt32)))
}
