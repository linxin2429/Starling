package lro

import (
	"context"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

const creator = "user:0190f3c2-0000-7000-8000-0000000000a2"

type updates struct {
	*env
	conn     *mq.Conn
	sub      *mq.Subscription
	messages chan *mq.Message
}

func watchUpdates(t *testing.T, svc, kind, collection string) *updates {
	t.Helper()
	return watchFiltered(t, svc, kind, collection, nil)
}

func watchFiltered(t *testing.T, svc, kind, collection string, filter func(*Task) bool) *updates {
	t.Helper()
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{mqtest.RunServer(t)}
	conn, err := mq.Connect(t.Context(), cfg, mq.WithLogger(quiet()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.Background())) })
	u := &updates{env: newEnv(t), conn: conn, messages: make(chan *mq.Message, 32)}
	u.sub, err = conn.Subscribe(t.Context(), "rt.>", mq.SubscribeOptions{},
		func(_ context.Context, m *mq.Message) { u.messages <- m })
	require.NoError(t, err)
	require.NoError(t, conn.Flush(t.Context()))
	collections := map[string]string{kind: collection}
	u.store, err = newStore("device_task", memEvents{db: u.db}, memRepo{db: u.db}, StoreOptions{
		Service: svc, OnTerminal: u.hooks.onTerminal, AfterTerminal: u.hooks.afterTerminal, Clock: u.clock,
		Publisher: mq.NewPublisher(conn, mq.PublisherOptions{Service: svc}), Collections: collections,
		NotifyTask: filter,
		Metrics:    u.metrics, Logger: quiet(),
	})
	require.NoError(t, err)
	clear(collections) // 装配必须保留独立快照。
	return u
}

func TestNotifyTaskFilter(t *testing.T) {
	t.Parallel()
	u := watchFiltered(t, "rule", "publish", "rulePublishTasks", func(task *Task) bool {
		return task.CreatedBy == creator
	})
	internal := &Task{TenantID: tenantA, Kind: "publish", CreatedBy: "system:alarm"}
	require.NoError(t, u.tx.InTx(t.Context(), tenantA, func(ctx context.Context, tx *gorm.DB) error {
		return u.store.Create(ctx, tx, internal)
	}))
	visible := u.createTask(t, "publish")
	step := &funcStep{apply: func(_ context.Context, _ *Task, _ any, sc StepContext) error {
		return sc.Succeed(nil)
	}}
	runner, _, err := newRunner(u.store, u.tx, RunnerOptions{Kind: "publish", Steps: stepsOf(step)})
	require.NoError(t, err)
	for range 2 {
		require.NoError(t, deliver(t, u.env, runner, 1))
	}
	got := u.collect(t)
	require.Len(t, got, 1)
	assert.Equal(t, "rulePublishTasks/"+visible.ID.String(), got[0].GetName())
}

// collect 等待同一连接上之前的发布处理完成，再断言未产生多余推送。
func (u *updates) collect(t *testing.T) []*eventv1.TaskUpdate {
	t.Helper()
	require.NoError(t, u.conn.Flush(t.Context()))
	require.NoError(t, u.sub.Drain())
	select {
	case <-u.sub.Closed():
	case <-time.After(5 * time.Second):
		t.Fatal("订阅未排空")
	}
	close(u.messages)
	out := make([]*eventv1.TaskUpdate, 0, len(u.messages))
	ids := map[string]bool{}
	for m := range u.messages {
		var payload eventv1.TaskUpdate
		require.NoError(t, m.Unmarshal(&payload))
		require.NoError(t, protovalidate.Validate(&payload))
		assert.Equal(t, tenantA, m.Tenant())
		assert.Equal(t, tenantA.String(), payload.GetTenantId())
		assert.Equal(t, mq.RealtimeSubject(tenantA, "task"), m.Subject)
		assert.Equal(t, mq.TaskUpdatedType(payload.GetService(), payload.GetKind()), m.Type())
		assert.Equal(t, mq.SourceOf(payload.GetService()), m.Source())
		assert.Equal(t, payload.GetUpdateTime().AsTime().Truncate(time.Millisecond), m.Time())
		assert.Equal(t, uuid.Version(7), uuid.MustParse(m.ID()).Version())
		assert.False(t, ids[m.ID()])
		ids[m.ID()] = true
		out = append(out, &payload)
	}
	return out
}

func (u *updates) createTask(t *testing.T, kind string) *Task {
	t.Helper()
	task := &Task{TenantID: tenantA, Kind: kind, CreatedBy: creator}
	require.NoError(t, u.tx.InTx(t.Context(), tenantA, func(ctx context.Context, tx *gorm.DB) error {
		return u.store.Create(ctx, tx, task)
	}))
	return task
}

func TestUpdatesOnCommit(t *testing.T) {
	for _, tt := range []struct{ svc, kind, collection, durable string }{
		{"device", "import", "deviceImportTasks", "device-task-import"},
		{"device", "export", "deviceExportTasks", "device-task-export"},
		{"data", "dlq_replay", "dlqReplayTasks", "data-task-dlq-replay"},
	} {
		t.Run(tt.kind, func(t *testing.T) {
			t.Parallel()
			u := watchUpdates(t, tt.svc, tt.kind, tt.collection)
			task := u.createTask(t, tt.kind)
			step := &funcStep{apply: func(_ context.Context, task *Task, _ any, sc StepContext) error {
				switch task.Step {
				case 0:
					return sc.Advance(nil, nil, 0) // 只有状态变化。
				case 1:
					return sc.Advance(nil, nil, 25) // 只有进度变化。
				case 2:
					return sc.Advance(nil, nil, 25) // 仅推进检查点。
				default:
					return sc.Succeed(nil)
				}
			}}
			r, spec, err := newRunner(u.store, u.tx, RunnerOptions{Kind: tt.kind, Steps: stepsOf(step)})
			require.NoError(t, err)
			assert.Equal(t, tt.durable, spec.Durable)
			assert.Equal(t, []string{"task." + tt.svc + "." + tt.kind}, spec.FilterSubjects)
			msg := message(t, u.db.popEvent(t))
			u.tx.failNextCommit(1)
			require.ErrorIs(t, r.handle(t.Context(), msg, 1), errCommit)
			u.clock.Advance(time.Second)
			require.NoError(t, r.handle(t.Context(), msg, 2))
			require.ErrorIs(t, r.handle(t.Context(), msg, 3), mq.ErrSkip)
			for range 3 {
				u.clock.Advance(time.Second)
				require.NoError(t, deliver(t, u.env, r, 1))
			}
			got := u.collect(t)
			require.Len(t, got, 3, "创建、回滚、过期步骤、进度不变时均不能推送")
			for i, sec := range []int{1, 2, 4} {
				assert.Equal(t, t0.Add(time.Duration(sec)*time.Second), got[i].GetUpdateTime().AsTime())
				assert.Equal(t, tt.collection+"/"+task.ID.String(), got[i].GetName())
				assert.Equal(t, tt.svc, got[i].GetService())
				assert.Equal(t, tt.kind, got[i].GetKind())
				assert.Equal(t, creator, got[i].GetCreatedBy())
				assert.Empty(t, got[i].GetErrorReason())
				assert.Equal(t, []int32{0, 25, 100}[i], got[i].GetProgressPercent())
			}
			assert.Equal(t, eventv1.TaskUpdate_STATE_RUNNING, got[0].GetState())
			assert.Equal(t, eventv1.TaskUpdate_STATE_RUNNING, got[1].GetState())
			assert.Equal(t, eventv1.TaskUpdate_STATE_SUCCEEDED, got[2].GetState())
		})
	}
}

func TestCancellationUpdates(t *testing.T) {
	for _, running := range []bool{false, true} {
		u := watchUpdates(t, "device", "import", "deviceImportTasks")
		task := u.createTask(t, "import")
		r := newTestRunner(t, u.env, RunnerOptions{Steps: stepsOf(countingStep(1))})
		if running {
			require.NoError(t, deliver(t, u.env, r, 1))
		}
		var canceled *Task
		err := u.tx.InTx(t.Context(), tenantA, func(ctx context.Context, tx *gorm.DB) error {
			var err error
			canceled, _, err = u.store.RequestCancel(ctx, tx, tenantA, task.ID, creator)
			return err
		})
		require.NoError(t, err)
		u.store.Committed(t.Context(), canceled)
		u.store.Committed(t.Context(), canceled)
		if running {
			require.NoError(t, deliver(t, u.env, r, 1))
		}
		got := u.collect(t)
		if running {
			require.Len(t, got, 2, "只设置取消标记时没有推送")
			got = got[1:]
		}
		require.Len(t, got, 1)
		assert.Equal(t, eventv1.TaskUpdate_STATE_CANCELED, got[0].GetState())
		assert.Empty(t, got[0].GetErrorReason())
	}
}

func TestFailureUpdates(t *testing.T) {
	t.Parallel()
	u := watchUpdates(t, "device", "import", "deviceImportTasks")
	stuck := u.createTask(t, "import")
	_ = u.db.popEvent(t)
	u.clock.Advance(2 * time.Hour)
	c := newTestCleaner(t, u.env, &fakeElector{}, &auditLog{}, 1)
	st, err := c.RunOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, st.Failed)
	step := &funcStep{apply: func(_ context.Context, _ *Task, _ any, sc StepContext) error {
		return sc.Finish(StateFailed, errorx.InvalidArgument("INVALID_TASK", "不可回显原消息"))
	}}
	r := newTestRunner(t, u.env, RunnerOptions{Steps: stepsOf(step), Finalizer: countingStep(1)})
	failed := u.createTask(t, "import")
	require.NoError(t, deliver(t, u.env, r, 1))
	require.NoError(t, deliver(t, u.env, r, 1))
	got := u.collect(t)
	require.Len(t, got, 3)
	assert.Equal(t, "deviceImportTasks/"+stuck.ID.String(), got[0].GetName())
	assert.Equal(t, eventv1.TaskUpdate_STATE_FAILED, got[0].GetState())
	assert.NotEmpty(t, got[0].GetErrorReason())
	assert.Equal(t, eventv1.TaskUpdate_STATE_RUNNING, got[1].GetState())
	assert.Empty(t, got[1].GetErrorReason(), "收尾中的失败原因不对外发布")
	assert.Equal(t, "deviceImportTasks/"+failed.ID.String(), got[2].GetName())
	assert.Equal(t, eventv1.TaskUpdate_STATE_FAILED, got[2].GetState())
	assert.Equal(t, "INVALID_TASK", got[2].GetErrorReason())
}

func TestPublishUpdateErrors(t *testing.T) {
	t.Parallel()
	u := watchUpdates(t, "device", "import", "deviceImportTasks")
	for _, bad := range []map[string]string{{"Bad": "tasks"}, {"import": "invalid/collection"}} {
		_, err := newStore("device_task", memEvents{db: u.db}, memRepo{db: u.db}, StoreOptions{
			Service: "device", OnTerminal: u.hooks.onTerminal, Publisher: u.store.publisher, Collections: bad,
		})
		require.ErrorIs(t, err, ErrInvalidTask)
	}
	opts := RunnerOptions{Kind: "export", Steps: stepsOf(countingStep(0))}
	_, err := NewRunner(u.conn, u.store, u.tx, opts)
	require.ErrorIs(t, err, ErrInvalidTask)
	err = u.store.Create(t.Context(), nil, &Task{TenantID: tenantA, Kind: "export", CreatedBy: creator})
	require.ErrorIs(t, err, ErrInvalidTask)
	assert.Zero(t, u.db.eventCount())
	count := u.metrics.pushErrors.WithLabelValues("device", "import")
	assert.Zero(t, testutil.ToFloat64(count))
	require.NoError(t, u.conn.Close(t.Context()))
	task := u.createTask(t, "import")
	r := newTestRunner(t, u.env, RunnerOptions{Steps: opts.Steps})
	require.NoError(t, deliver(t, u.env, r, 1))
	assert.Equal(t, StateSucceeded, u.db.task(task.ID).State)
	assert.Len(t, u.hooks.list(), 2)
	assert.InDelta(t, 1, testutil.ToFloat64(count), 0)
}
