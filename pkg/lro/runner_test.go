package lro

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

// funcStep 是可编程的步骤，记录 Prepare 与 Apply 的调用次数。
type funcStep struct {
	mu       sync.Mutex
	prepare  func(ctx context.Context, t *Task) (any, error)
	apply    func(ctx context.Context, t *Task, prepared any, sc StepContext) error
	prepared int
	applied  int
}

func (s *funcStep) Prepare(ctx context.Context, t *Task) (any, error) {
	s.mu.Lock()
	s.prepared++
	s.mu.Unlock()
	if s.prepare == nil {
		return t.Step, nil
	}
	return s.prepare(ctx, t)
}

func (s *funcStep) Apply(ctx context.Context, _ *gorm.DB, t *Task, prepared any, sc StepContext) error {
	s.mu.Lock()
	s.applied++
	s.mu.Unlock()
	return s.apply(ctx, t, prepared, sc)
}

func (s *funcStep) counts() (prepared, applied int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.prepared, s.applied
}

// countingStep 推进到第 last 步后成功；每步把步骤号累加到结果中。
func countingStep(last int64) *funcStep {
	return &funcStep{apply: func(_ context.Context, t *Task, prepared any, sc StepContext) error {
		if prepared.(int64) != t.Step {
			return fmt.Errorf("Prepare 的结果 %v 与步骤 %d 不符", prepared, t.Step)
		}
		res := json.RawMessage(fmt.Sprintf(`{"done":%d}`, t.Step+1))
		if t.Step == last {
			return sc.Succeed(res)
		}
		return sc.Advance(json.RawMessage(fmt.Sprintf(`{"cursor":%d}`, t.Step+1)), res, int((t.Step+1)*100/(last+1)))
	}}
}

func newTestRunner(t *testing.T, e *env, opts RunnerOptions) *Runner {
	t.Helper()
	if opts.Kind == "" {
		opts.Kind = "import"
	}
	if opts.Consumer.MaxDeliver == 0 {
		opts.Consumer.MaxDeliver = 3
	}
	r, _, err := newRunner(e.store, e.tx, opts)
	require.NoError(t, err)
	return r
}

// deliver 取出下一条步骤消息并以第 delivered 次投递处理。
func deliver(t *testing.T, e *env, r *Runner, delivered uint64) error {
	t.Helper()
	return r.handle(t.Context(), message(t, e.db.popEvent(t)), delivered)
}

func stepsOf(s Step) func(*Task) (Step, error) { return func(*Task) (Step, error) { return s, nil } }

func TestNewRunnerValidation(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	steps := stepsOf(countingStep(0))
	tests := []struct {
		name string
		opts RunnerOptions
		tx   Transactor
	}{
		{"缺少 Steps", RunnerOptions{Kind: "import"}, e.tx},
		{"种类非法", RunnerOptions{Kind: "Import", Steps: steps}, e.tx},
		{"缺少 Transactor", RunnerOptions{Kind: "import", Steps: steps}, nil},
		{"Handler 非空", RunnerOptions{Kind: "import", Steps: steps, Consumer: mq.ConsumerSpec{
			Handler: func(context.Context, *mq.Delivery) error { return nil },
		}}, e.tx},
		{"服务名不一致", RunnerOptions{Kind: "import", Steps: steps, Consumer: mq.ConsumerSpec{Service: "iam"}}, e.tx},
		{"过滤 subject 不一致", RunnerOptions{Kind: "import", Steps: steps, Consumer: mq.ConsumerSpec{
			FilterSubjects: []string{"task.device.>"},
		}}, e.tx},
	}
	for _, tt := range tests {
		_, _, err := newRunner(e.store, tt.tx, tt.opts)
		require.Error(t, err, tt.name)
	}
	_, _, err := newRunner(nil, e.tx, RunnerOptions{Kind: "import", Steps: steps})
	require.Error(t, err)

	r, spec, err := newRunner(e.store, e.tx, RunnerOptions{Kind: "import", Steps: steps, Consumer: mq.ConsumerSpec{
		FilterSubjects: []string{"task.device.import"}, AckWait: time.Minute, HandlerTimeout: 45 * time.Second,
	}})
	require.NoError(t, err)
	assert.Equal(t, "device", spec.Service)
	assert.Equal(t, "device-task-import", spec.Durable)
	assert.Equal(t, []string{mq.StreamTasks}, spec.Streams)
	assert.Equal(t, mq.DefaultMaxDeliver, spec.MaxDeliver)
	assert.Equal(t, 5*time.Second, r.settleTimeout)
	_, spec, err = newRunner(e.store, e.tx, RunnerOptions{Kind: "export", Steps: steps})
	require.NoError(t, err)
	assert.Equal(t, mq.DefaultAckWait/2, spec.HandlerTimeout)

	_, err = NewRunner(nil, e.store, e.tx, RunnerOptions{Kind: "import", Steps: steps})
	require.Error(t, err)
}

func TestNewRunnerWithConn(t *testing.T) {
	t.Parallel()
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{mqtest.RunServer(t)}
	conn, err := mq.Connect(t.Context(), cfg, mq.WithLogger(quiet()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	e := newEnv(t)
	r, err := NewRunner(conn, e.store, e.tx, RunnerOptions{Kind: "import", Steps: stepsOf(countingStep(0))})
	require.NoError(t, err)
	assert.Equal(t, "mq-consumer-device-task-import", r.Name())
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.NoError(t, r.Run(ctx), "确保 durable 期间 ctx 取消时正常退出")

	_, err = NewRunner(conn, e.store, e.tx, RunnerOptions{
		Kind: "import", Steps: stepsOf(countingStep(0)),
		Consumer: mq.ConsumerSpec{AckWait: time.Second, HandlerTimeout: time.Second},
	})
	require.Error(t, err, "pkg/mq 的配置校验")
}

func TestRunnerHappyPath(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	step := countingStep(2)
	r := newTestRunner(t, e, RunnerOptions{Steps: stepsOf(step)})
	task := e.create(t, tenantA, "import")

	e.clock.Advance(time.Minute)
	require.NoError(t, deliver(t, e, r, 1))
	got := e.db.task(task.ID)
	assert.Equal(t, StateRunning, got.State)
	assert.Equal(t, t0.Add(time.Minute), *got.StartTime)
	assert.Equal(t, int64(1), got.Step)
	assert.JSONEq(t, `{"cursor":1}`, string(got.Checkpoint))
	assert.JSONEq(t, `{"done":1}`, string(got.Result))
	assert.Equal(t, 33, got.ProgressPercent)
	assert.Equal(t, t0.Add(time.Minute), got.ProgressTime)
	assert.Equal(t, 1, got.Attempt)

	require.NoError(t, deliver(t, e, r, 2))
	assert.Equal(t, 2, e.db.task(task.ID).Attempt, "记录投递次数")
	require.NoError(t, deliver(t, e, r, 1))
	got = e.db.task(task.ID)
	assert.Equal(t, StateSucceeded, got.State)
	assert.Equal(t, 100, got.ProgressPercent)
	assert.JSONEq(t, `{"done":3}`, string(got.Result))
	assert.NotNil(t, got.EndTime)
	assert.Zero(t, e.db.eventCount(), "终态不再有步骤消息")
	assert.Equal(t, []hookCall{{id: task.ID, to: StateSucceeded}, {id: task.ID, to: StateSucceeded, after: true}},
		e.hooks.list())
	prepared, applied := step.counts()
	assert.Equal(t, 3, prepared)
	assert.Equal(t, 3, applied)
	assert.InDelta(t, 2, testutil.ToFloat64(e.metrics.steps.WithLabelValues("device", "import", resultAdvanced)), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(e.metrics.steps.WithLabelValues("device", "import", resultEnded)), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(
		e.metrics.finished.WithLabelValues("device", "import", "succeeded", PathStep)), 0)
}

func TestRunnerSkips(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	step := countingStep(1)
	r := newTestRunner(t, e, RunnerOptions{Steps: stepsOf(step)})
	task := e.create(t, tenantA, "import")
	first := message(t, e.db.popEvent(t))
	require.NoError(t, r.handle(t.Context(), first, 1))

	tests := []struct {
		name string
		msg  *mq.Message
	}{
		{"重复投递已执行的步骤", first},
		{"步骤号超前", stepMessage(t, tenantA, task.ID, "import", 5)},
		{"任务不存在", stepMessage(t, tenantA, uuid.Must(uuid.NewV7()), "import", 0)},
		{"其他租户的同 ID 任务", stepMessage(t, tenantB, task.ID, "import", 1)},
	}
	for _, tt := range tests {
		require.ErrorIs(t, r.handle(t.Context(), tt.msg, 1), mq.ErrSkip, tt.name)
	}
	require.NoError(t, deliver(t, e, r, 1))
	require.ErrorIs(t, r.handle(t.Context(), stepMessage(t, tenantA, task.ID, "import", 2), 1), mq.ErrSkip,
		"任务已结束")
	_, applied := step.counts()
	assert.Equal(t, 2, applied, "每步只执行一次")
	assert.InDelta(t, 5, testutil.ToFloat64(e.metrics.steps.WithLabelValues("device", "import", resultSkipped)), 0)
}

func TestRunnerDecodeErrors(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	r := newTestRunner(t, e, RunnerOptions{Steps: stepsOf(countingStep(0))})
	id := uuid.Must(uuid.NewV7())
	mismatch := stepMessage(t, tenantA, id, "import", 0)
	mismatch.Header.Set(mq.HeaderTenant, tenantB.String())
	badID := stepMessage(t, tenantA, id, "import", 0)
	badID.Data, _ = proto.Marshal(&eventv1.TaskStep{TenantId: tenantA.String(), TaskId: "x", Kind: "import"})
	tests := []struct {
		name string
		msg  *mq.Message
	}{
		{"消息体无法解码", &mq.Message{Data: []byte{0xff, 0xff}}},
		{"任务 ID 非法", badID},
		{"租户与 ce-tenant 不一致", mismatch},
		{"种类不符", stepMessage(t, tenantA, id, "export", 0)},
		{"步骤号为负", stepMessage(t, tenantA, id, "import", -1)},
	}
	for _, tt := range tests {
		err := r.handle(t.Context(), tt.msg, 1)
		require.Error(t, err, tt.name)
		assert.True(t, mq.IsPermanent(err), tt.name)
	}
}

func TestRunnerCancel(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		finalizer bool
	}{
		{"注册收尾步骤时先收尾再取消", true},
		{"未注册收尾步骤时直接取消", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			step := countingStep(5)
			fin := &funcStep{apply: func(_ context.Context, t *Task, _ any, sc StepContext) error {
				if t.PendingState != StateCanceled {
					return errors.New("收尾目标应为 canceled")
				}
				return sc.Succeed(json.RawMessage(`{"files":2}`))
			}}
			opts := RunnerOptions{Steps: stepsOf(step)}
			if tt.finalizer {
				opts.Finalizer = fin
			}
			r := newTestRunner(t, e, opts)
			task := e.create(t, tenantA, "import")
			require.NoError(t, deliver(t, e, r, 1)) // 第 0 步，进入运行中

			var changed bool
			require.NoError(t, e.tx.InTx(t.Context(), tenantA, func(ctx context.Context, tx *gorm.DB) error {
				var err error
				_, changed, err = e.store.RequestCancel(ctx, tx, tenantA, task.ID, "user:u1")
				return err
			}))
			assert.True(t, changed)
			require.NoError(t, deliver(t, e, r, 1)) // 第 1 步：看到取消标记
			prepared, applied := step.counts()
			assert.Equal(t, 1, prepared, "已请求取消时不执行 Prepare")
			assert.Equal(t, 1, applied, "取消提交后不再执行 Apply")
			got := e.db.task(task.ID)
			if !tt.finalizer {
				assert.Equal(t, StateCanceled, got.State)
				assert.Zero(t, e.db.eventCount())
				assert.Len(t, e.hooks.list(), 2)
				return
			}
			assert.Equal(t, StateRunning, got.State, "收尾期间仍为运行中")
			assert.Equal(t, StateCanceled, got.PendingState)
			assert.Equal(t, int64(2), got.Step)
			assert.Empty(t, e.hooks.list())

			require.NoError(t, deliver(t, e, r, 1)) // 收尾步骤
			got = e.db.task(task.ID)
			assert.Equal(t, StateCanceled, got.State)
			assert.Empty(t, got.PendingState)
			assert.JSONEq(t, `{"files":2}`, string(got.Result))
			assert.Equal(t, []hookCall{{id: task.ID, to: StateCanceled}, {id: task.ID, to: StateCanceled, after: true}},
				e.hooks.list())
			_, finApplied := fin.counts()
			assert.Equal(t, 1, finApplied)
		})
	}
}

func TestRunnerFinishAndFail(t *testing.T) {
	t.Parallel()
	quota := errorx.ResourceExhausted(errorx.ReasonQuotaExceeded, "配额不足")
	tests := []struct {
		name      string
		finalizer bool
		apply     func(sc StepContext) error
		wantState State
		wantSteps int // 进入终态前处理的消息数
		wantCode  int32
	}{
		{
			"Finish 经收尾进入目标终态并保留原因", true, func(sc StepContext) error { return sc.Finish(StateFailed, quota) },
			StateFailed, 2, int32(errorx.CodeResourceExhausted),
		},
		{
			"Finish 成功经收尾", true, func(sc StepContext) error { return sc.Finish(StateSucceeded, nil) },
			StateSucceeded, 2, 0,
		},
		{
			"未注册收尾步骤时 Finish 直接进入终态", false, func(sc StepContext) error { return sc.Finish(StateFailed, quota) },
			StateFailed, 1, int32(errorx.CodeResourceExhausted),
		},
		{
			"Fail 不经收尾", true, func(sc StepContext) error { return sc.Fail(quota) },
			StateFailed, 1, int32(errorx.CodeResourceExhausted),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			step := &funcStep{apply: func(_ context.Context, _ *Task, _ any, sc StepContext) error { return tt.apply(sc) }}
			fin := &funcStep{apply: func(_ context.Context, _ *Task, _ any, sc StepContext) error {
				return sc.Succeed(nil)
			}}
			opts := RunnerOptions{Steps: stepsOf(step)}
			if tt.finalizer {
				opts.Finalizer = fin
			}
			r := newTestRunner(t, e, opts)
			task := e.create(t, tenantA, "import")
			for range tt.wantSteps {
				require.NoError(t, deliver(t, e, r, 1))
			}
			got := e.db.task(task.ID)
			assert.Equal(t, tt.wantState, got.State)
			assert.Equal(t, tt.wantCode, got.Error.GetCode())
			assert.Zero(t, e.db.eventCount())
			assert.Len(t, e.hooks.list(), 2, "OnTerminal 与 AfterTerminal 各一次")
		})
	}
}

func TestRunnerFinalizerOutcome(t *testing.T) {
	t.Parallel()
	quota := errorx.ResourceExhausted(errorx.ReasonQuotaExceeded, "配额不足")
	tests := []struct {
		name      string
		apply     func(sc StepContext) error
		wantState State
		wantCode  int32
	}{
		{
			"没有给出结果时进入 pending_state", func(StepContext) error { return nil },
			StateFailed, int32(errorx.CodeResourceExhausted),
		},
		{
			"不能推进：按永久错误置失败", func(sc StepContext) error { return sc.Advance(nil, nil, 1) },
			StateFailed, int32(errorx.CodeInternal),
		},
		{
			"不能改为 Fail：按永久错误置失败", func(sc StepContext) error { return sc.Fail(quota) },
			StateFailed, int32(errorx.CodeInternal),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			step := &funcStep{apply: func(_ context.Context, _ *Task, _ any, sc StepContext) error {
				return sc.Finish(StateFailed, quota)
			}}
			fin := &funcStep{apply: func(_ context.Context, _ *Task, _ any, sc StepContext) error { return tt.apply(sc) }}
			r := newTestRunner(t, e, RunnerOptions{Steps: stepsOf(step), Finalizer: fin})
			task := e.create(t, tenantA, "import")
			require.NoError(t, deliver(t, e, r, 1)) // 第 0 步：Finish(failed) 进入收尾
			_ = deliver(t, e, r, 1)                 // 收尾步骤
			got := e.db.task(task.ID)
			assert.Equal(t, tt.wantState, got.State)
			assert.Empty(t, got.PendingState)
			assert.Equal(t, tt.wantCode, got.Error.GetCode())
			_, applied := fin.counts()
			assert.Equal(t, 1, applied, "收尾只执行一次")
			assert.Zero(t, e.db.eventCount(), "收尾之后没有新的步骤消息")
			assert.Len(t, e.hooks.list(), 2)
		})
	}
}

func TestRunnerErrors(t *testing.T) {
	t.Parallel()
	errBoom := errors.New("依赖不可用")
	tests := []struct {
		name     string
		finalize bool // 先进入收尾，错误发生在收尾步骤
		// prepare 模拟 Prepare；expire 使 handler 的 ctx 到期（模拟超过 HandlerTimeout）。
		prepare   func(ctx context.Context, expire func()) (any, error)
		apply     func(sc StepContext) error
		delivered uint64
		wantState State
		wantPerm  bool
		wantPath  string
		wantCode  int32
	}{
		{
			name: "暂时性错误重投", prepare: func(context.Context, func()) (any, error) { return nil, errBoom },
			delivered: 1, wantState: StateQueued,
		},
		{
			name: "最后一次投递置失败", prepare: func(context.Context, func()) (any, error) { return nil, errBoom },
			delivered: 3, wantState: StateFailed, wantPath: PathMaxDeliver, wantCode: int32(errorx.CodeInternal),
		},
		{
			name: "永久错误置失败", apply: func(StepContext) error { return mq.Permanent(errBoom) },
			delivered: 1, wantState: StateFailed, wantPerm: true, wantPath: PathError, wantCode: int32(errorx.CodeInternal),
		},
		{
			name: "Apply 没有给出结果", apply: func(StepContext) error { return nil },
			delivered: 1, wantState: StateFailed, wantPerm: true, wantPath: PathError,
		},
		{
			name: "结果参数非法", apply: func(sc StepContext) error { return sc.Advance(nil, nil, 101) },
			delivered: 1, wantState: StateFailed, wantPerm: true, wantPath: PathError,
		},
		{
			name: "超过 HandlerTimeout 按重投处理",
			prepare: func(ctx context.Context, expire func()) (any, error) {
				expire()
				<-ctx.Done()
				return nil, nil // 忽略 ctx 的步骤也不会再进入事务
			},
			delivered: 1, wantState: StateQueued,
		},
		{
			name: "超过 HandlerTimeout 的最后一次投递置失败",
			prepare: func(ctx context.Context, expire func()) (any, error) {
				expire()
				<-ctx.Done()
				return nil, context.DeadlineExceeded
			},
			delivered: 3, wantState: StateFailed, wantPath: PathMaxDeliver, wantCode: int32(errorx.CodeDeadlineExceeded),
		},
		{
			name: "收尾步骤最后一次投递仍失败时直接置失败", finalize: true,
			prepare:   func(context.Context, func()) (any, error) { return nil, errBoom },
			delivered: 3, wantState: StateFailed, wantPath: PathMaxDeliver, wantCode: int32(errorx.CodeInternal),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			ctx, expire := context.WithCancel(t.Context())
			defer expire()
			bad := &funcStep{
				prepare: func(ctx context.Context, _ *Task) (any, error) {
					if tt.prepare == nil {
						return nil, nil
					}
					return tt.prepare(ctx, expire)
				},
				apply: func(_ context.Context, _ *Task, _ any, sc StepContext) error {
					if tt.apply == nil {
						return sc.Succeed(nil)
					}
					return tt.apply(sc)
				},
			}
			first := &funcStep{apply: func(_ context.Context, _ *Task, _ any, sc StepContext) error {
				return sc.Finish(StateSucceeded, nil)
			}}
			opts := RunnerOptions{Steps: stepsOf(bad)}
			if tt.finalize {
				opts.Steps, opts.Finalizer = stepsOf(first), bad
			}
			r := newTestRunner(t, e, opts)
			task := e.create(t, tenantA, "import")
			wantBefore := StateQueued
			if tt.finalize {
				require.NoError(t, deliver(t, e, r, 1))
				wantBefore = StateRunning
			}
			err := r.handle(ctx, message(t, e.db.popEvent(t)), tt.delivered)
			require.Error(t, err)
			assert.Equal(t, tt.wantPerm, mq.IsPermanent(err))
			got := e.db.task(task.ID)
			if tt.wantPath == "" {
				assert.Equal(t, wantBefore, got.State, "暂时性错误不改变任务")
				assert.Empty(t, e.hooks.list())
				return
			}
			assert.Equal(t, tt.wantState, got.State)
			assert.Empty(t, got.PendingState)
			if tt.wantCode != 0 {
				assert.Equal(t, tt.wantCode, got.Error.GetCode())
			}
			assert.Equal(t, int(tt.delivered), got.Attempt)
			assert.Len(t, e.hooks.list(), 2)
			assert.InDelta(t, 1, testutil.ToFloat64(
				e.metrics.finished.WithLabelValues("device", "import", "failed", tt.wantPath)), 0)
		})
	}
}

func TestRunnerTransactionFailures(t *testing.T) {
	t.Parallel()

	t.Run("提交失败时检查点与下一步消息都不落库，重投后只执行一次", func(t *testing.T) {
		t.Parallel()
		e := newEnv(t)
		step := countingStep(3)
		r := newTestRunner(t, e, RunnerOptions{Steps: stepsOf(step)})
		task := e.create(t, tenantA, "import")
		msg := message(t, e.db.popEvent(t))
		e.tx.failNextCommit(1) // 快照读取的事务照常提交，步骤事务提交失败
		require.ErrorIs(t, r.handle(t.Context(), msg, 1), errCommit)
		got := e.db.task(task.ID)
		assert.Equal(t, int64(0), got.Step)
		assert.Equal(t, StateQueued, got.State)
		assert.Zero(t, e.db.eventCount(), "下一步消息随事务回滚")
		require.NoError(t, r.handle(t.Context(), msg, 2))
		assert.Equal(t, int64(1), e.db.task(task.ID).Step)
		assert.Equal(t, 1, e.db.eventCount())
	})

	t.Run("终态钩子失败时回滚且不调用 AfterTerminal", func(t *testing.T) {
		t.Parallel()
		e := newEnv(t)
		r := newTestRunner(t, e, RunnerOptions{Steps: stepsOf(countingStep(0))})
		task := e.create(t, tenantA, "import")
		msg := message(t, e.db.popEvent(t))
		e.hooks.onErr = errors.New("扣减计数失败")
		require.Error(t, r.handle(t.Context(), msg, 1))
		assert.Equal(t, StateQueued, e.db.task(task.ID).State)
		assert.Empty(t, e.hooks.list())
		e.hooks.onErr = nil
		require.NoError(t, r.handle(t.Context(), msg, 2))
		assert.Equal(t, StateSucceeded, e.db.task(task.ID).State)
	})

	t.Run("读取失败按重投处理", func(t *testing.T) {
		t.Parallel()
		e := newEnv(t)
		r := newTestRunner(t, e, RunnerOptions{Steps: stepsOf(countingStep(0))})
		e.create(t, tenantA, "import")
		msg := message(t, e.db.popEvent(t))
		e.db.loadErr = errors.New("db down")
		err := r.handle(t.Context(), msg, 1)
		require.ErrorIs(t, err, e.db.loadErr)
		assert.False(t, mq.IsPermanent(err))
		// 最后一次投递时置失败也失败：返回两者，消息进入 DLQ，任务留给清理任务。
		err = r.handle(t.Context(), msg, 3)
		require.ErrorIs(t, err, e.db.loadErr)
		assert.ErrorContains(t, err, "将任务置为失败")
	})

	t.Run("永久错误但置失败没有成功时去掉永久标记", func(t *testing.T) {
		t.Parallel()
		e := newEnv(t)
		step := &funcStep{apply: func(context.Context, *Task, any, StepContext) error { return mq.Permanent(errors.New("坏数据")) }}
		r := newTestRunner(t, e, RunnerOptions{Steps: stepsOf(step)})
		task := e.create(t, tenantA, "import")
		msg := message(t, e.db.popEvent(t))
		e.tx.failNextCommit(1) // 快照读取照常提交；Apply 的事务回滚，不计提交；置失败的事务提交失败
		err := r.handle(t.Context(), msg, 1)
		require.Error(t, err)
		assert.False(t, mq.IsPermanent(err), "下次投递再试")
		assert.Equal(t, StateQueued, e.db.task(task.ID).State)
		err = r.handle(t.Context(), msg, 2)
		assert.True(t, mq.IsPermanent(err))
		assert.Equal(t, StateFailed, e.db.task(task.ID).State)
	})

	t.Run("Prepare 期间任务被其他副本推进时跳过", func(t *testing.T) {
		t.Parallel()
		e := newEnv(t)
		step := &funcStep{
			prepare: func(_ context.Context, t *Task) (any, error) {
				other := cloneTask(t)
				other.Step = 9
				e.db.put(other)
				return nil, errors.New("依赖不可用")
			},
			apply: func(context.Context, *Task, any, StepContext) error { return nil },
		}
		r := newTestRunner(t, e, RunnerOptions{Steps: stepsOf(step)})
		task := e.create(t, tenantA, "import")
		msg := message(t, e.db.popEvent(t))
		err := r.handle(t.Context(), msg, 3)
		require.ErrorIs(t, err, mq.ErrSkip, "最后一次投递出错，但消息已过期：ack 跳过，不进入 DLQ")
		assert.Equal(t, StateQueued, e.db.task(task.ID).State, "步骤号已推进，不置失败")
		assert.Empty(t, e.hooks.list())
		step.prepare = nil
		err = r.handle(t.Context(), msg, 1)
		require.ErrorIs(t, err, mq.ErrSkip)
		_, applied := step.counts()
		assert.Zero(t, applied)
	})
}

func TestRunnerPanic(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		delivered uint64
		wantState State
	}{
		{"未到最后一次投递时按重投处理", 1, StateQueued},
		{"最后一次投递置失败", 3, StateFailed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			step := &funcStep{apply: func(context.Context, *Task, any, StepContext) error { panic("越界") }}
			r := newTestRunner(t, e, RunnerOptions{Steps: stepsOf(step)})
			task := e.create(t, tenantA, "import")
			err := r.handle(t.Context(), message(t, e.db.popEvent(t)), tt.delivered)
			require.ErrorContains(t, err, "panic: 越界")
			assert.False(t, mq.IsPermanent(err))
			got := e.db.task(task.ID)
			assert.Equal(t, tt.wantState, got.State)
			assert.Zero(t, e.db.eventCount(), "Apply 的事务已回滚")
			if tt.wantState != StateFailed {
				assert.Empty(t, e.hooks.list())
				return
			}
			assert.Equal(t, int32(errorx.CodeInternal), got.Error.GetCode())
			assert.Len(t, e.hooks.list(), 2, "OnTerminal 与 AfterTerminal 各一次")
			assert.InDelta(t, 1, testutil.ToFloat64(
				e.metrics.finished.WithLabelValues("device", "import", "failed", PathMaxDeliver)), 0)
		})
	}
}

func TestRunnerPickErrors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		steps func(*Task) (Step, error)
		setup func(e *env, task *Task)
	}{
		{"Steps 返回错误", func(*Task) (Step, error) { return nil, errors.New("未知的检查点") }, nil},
		{"Steps 返回空步骤", func(*Task) (Step, error) { return nil, nil }, nil},
		{"收尾中但没有收尾步骤", stepsOf(countingStep(0)), func(e *env, task *Task) {
			got := e.db.task(task.ID)
			got.State, got.PendingState = StateRunning, StateFailed
			e.db.put(got)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			r := newTestRunner(t, e, RunnerOptions{Steps: tt.steps})
			task := e.create(t, tenantA, "import")
			if tt.setup != nil {
				tt.setup(e, task)
			}
			err := r.handle(t.Context(), message(t, e.db.popEvent(t)), 1)
			assert.True(t, mq.IsPermanent(err))
			assert.Equal(t, StateFailed, e.db.task(task.ID).State)
		})
	}
}

func TestRunnerSettleTimeout(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	opt := RunnerOptions{
		Kind: "export", Steps: stepsOf(countingStep(0)),
		Consumer: mq.ConsumerSpec{AckWait: 180 * time.Second, HandlerTimeout: 90 * time.Second},
	}
	for _, tc := range []struct{ override, want time.Duration }{
		{0, 30 * time.Second},
		{10 * time.Second, 10 * time.Second},
		{30 * time.Second, 30 * time.Second},
		{30*time.Second + 1, 0},
		{-1, 0},
	} {
		opt.SettleTimeout = tc.override
		r, _, err := newRunner(e.store, e.tx, opt)
		if tc.want == 0 {
			require.Error(t, err)
			continue
		}
		require.NoError(t, err)
		require.Equal(t, tc.want, r.settleTimeout)
	}
}

func TestPrepareReceivesCurrentAttempt(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	step := countingStep(1)
	var attempts []int
	step.prepare = func(_ context.Context, task *Task) (any, error) {
		attempts = append(attempts, task.Attempt)
		return task.Step, nil
	}
	r := newTestRunner(t, e, RunnerOptions{Steps: stepsOf(step)})
	task := e.create(t, tenantA, "import")
	require.NoError(t, deliver(t, e, r, 2))
	require.NoError(t, deliver(t, e, r, 1))
	assert.Equal(t, []int{2, 1}, attempts)
	assert.Equal(t, 1, e.db.task(task.ID).Attempt)
}
