package lro

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
)

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func TestSchema(t *testing.T) {
	t.Parallel()
	up, err := SchemaUp("device_task", Roles{Platform: "device_platform"})
	require.NoError(t, err)
	for _, want := range []string{
		"CREATE TABLE device_task", "pending_state", "checkpoint", "progress_time",
		"idx_device_task_state_progress_time ON device_task (state, progress_time) WHERE state IN ('queued', 'running')",
		"idx_device_task_end_time ON device_task (end_time) WHERE state IN ('succeeded', 'failed', 'canceled')",
		"idx_device_task_tenant_id_kind_created_at", "idx_device_task_tenant_id_created_by_created_at",
		"ENABLE ROW LEVEL SECURITY", "FORCE ROW LEVEL SECURITY", "rls_device_task_platform",
		"REVOKE ALL ON device_task FROM device_platform", "GRANT SELECT ON device_task TO device_platform",
		"COMMENT ON COLUMN device_task.updated_by",
		"created_at       timestamptz NOT NULL DEFAULT now()", "updated_at       timestamptz NOT NULL DEFAULT now()",
		"CONSTRAINT ck_device_task_kind CHECK (kind ~ '^[a-z][a-z0-9_]{0,31}$')",
	} {
		assert.Contains(t, up, want)
	}
	assert.NotContains(t, up, "{t}")
	down, err := SchemaDown("device_task")
	require.NoError(t, err)
	assert.Equal(t, "DROP TABLE IF EXISTS device_task;\n", down)
	m, err := Migration(20261212000000, "device_task", Roles{Platform: "device_platform"})
	require.NoError(t, err)
	assert.Equal(t, int64(20261212000000), m.Version)

	tests := []struct {
		name  string
		table string
		roles Roles
	}{
		{"表名非法", "Device-Task", Roles{Platform: "p"}},
		{"表名过长", strings.Repeat("a", 30), Roles{Platform: "p"}},
		{"缺少平台账号", "device_task", Roles{}},
		{"平台账号非法", "device_task", Roles{Platform: "P;drop"}},
	}
	for _, tt := range tests {
		_, err := SchemaUp(tt.table, tt.roles)
		require.Error(t, err, tt.name)
		_, err = Migration(1, tt.table, tt.roles)
		require.Error(t, err, tt.name)
	}
	_, err = SchemaDown("bad name")
	require.Error(t, err)
	_, err = Migration(0, "device_task", Roles{Platform: "p"})
	require.ErrorContains(t, err, "版本号")
}

func TestNewStoreValidation(t *testing.T) {
	t.Parallel()
	on := func(context.Context, *gorm.DB, *Task, State) error { return nil }
	_, err := NewStore("device_task", nil, StoreOptions{Service: "device", OnTerminal: on})
	require.Error(t, err)
	s, err := NewStore("device_task", outbox.NewWriter(outbox.WriterOptions{Service: "device"}),
		StoreOptions{Service: "device", OnTerminal: on})
	require.NoError(t, err)
	assert.Equal(t, "device", s.Service())
	tests := []struct {
		name  string
		table string
		opts  StoreOptions
	}{
		{"表名非法", "bad-name", StoreOptions{Service: "device", OnTerminal: on}},
		{"缺少服务名", "device_task", StoreOptions{OnTerminal: on}},
		{"服务名非法", "device_task", StoreOptions{Service: "Device", OnTerminal: on}},
		{"缺少终态钩子", "device_task", StoreOptions{Service: "device"}},
	}
	for _, tt := range tests {
		_, err := newStore(tt.table, memEvents{}, memRepo{}, tt.opts)
		require.Error(t, err, tt.name)
	}
}

func TestStoreCreate(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	task := e.create(t, tenantA, "import")
	got := e.db.task(task.ID)
	require.NotNil(t, got)
	assert.NotEqual(t, uuid.Nil, got.ID)
	assert.Equal(t, StateQueued, got.State)
	assert.Equal(t, int64(0), got.Step)
	assert.Equal(t, t0, got.CreatedAt)
	assert.Equal(t, t0, got.ProgressTime, "创建时 progress_time 取创建时间")
	assert.JSONEq(t, `{}`, string(got.Checkpoint))
	assert.JSONEq(t, `{}`, string(got.Result))
	assert.Nil(t, got.StartTime)

	ev := e.db.popEvent(t)
	assert.Equal(t, "task.device.import", ev.Subject)
	assert.Equal(t, "iot.device.import.step_scheduled.v1", ev.Type)
	assert.Equal(t, tenantA, ev.Tenant)
	step, ok := ev.Payload.(*eventv1.TaskStep)
	require.True(t, ok)
	assert.Equal(t, task.ID.String(), step.GetTaskId())
	assert.Equal(t, tenantA.String(), step.GetTenantId())
	assert.Equal(t, "import", step.GetKind())
	assert.Zero(t, step.GetStep())
	assert.InDelta(t, 1, testutil.ToFloat64(e.metrics.created.WithLabelValues("device", "import")), 0)

	// 空参数取空对象；指定的 ID 保留。
	id := uuid.Must(uuid.NewV7())
	empty := &Task{ID: id, TenantID: tenantA, Kind: "export", CreatedBy: "user:u1"}
	require.NoError(t, e.store.Create(t.Context(), nil, empty))
	assert.Equal(t, id, empty.ID)
	assert.JSONEq(t, `{}`, string(e.db.task(id).Params))

	errBoom := errors.New("boom")
	tests := []struct {
		name   string
		task   Task
		inject func()
		want   error
	}{
		{"缺少租户", Task{Kind: "import", CreatedBy: "u"}, nil, ErrInvalidTask},
		{"缺少创建者", Task{TenantID: tenantA, Kind: "import"}, nil, ErrInvalidTask},
		{"种类非法", Task{TenantID: tenantA, Kind: "Import", CreatedBy: "u"}, nil, ErrInvalidTask},
		{"参数不是对象", Task{TenantID: tenantA, Kind: "import", CreatedBy: "u", Params: json.RawMessage(`[1]`)}, nil, ErrInvalidTask},
		{"参数不是 JSON", Task{TenantID: tenantA, Kind: "import", CreatedBy: "u", Params: json.RawMessage(`{`)}, nil, ErrInvalidTask},
		{"参数过大", Task{
			TenantID: tenantA, Kind: "import", CreatedBy: "u",
			Params: json.RawMessage(`{"a":"` + strings.Repeat("x", MaxParamsBytes) + `"}`),
		}, nil, ErrInvalidTask},
		{"写入失败", Task{TenantID: tenantA, Kind: "import", CreatedBy: "u"}, func() { e.db.insertErr = errBoom }, errBoom},
		{"写消息失败", Task{TenantID: tenantA, Kind: "import", CreatedBy: "u"}, func() { e.db.addErr = errBoom }, errBoom},
	}
	for _, tt := range tests {
		e.db.insertErr, e.db.addErr = nil, nil
		if tt.inject != nil {
			tt.inject()
		}
		task := tt.task
		require.ErrorIs(t, e.store.Create(t.Context(), nil, &task), tt.want, tt.name)
	}
}

func TestStoreRequestCancel(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		state       State
		pending     State
		requested   bool
		wantState   State
		wantChanged bool
		wantErr     error
		wantHooks   int // OnTerminal + AfterTerminal 的调用数（提交后）
	}{
		{"排队中直接取消", StateQueued, "", false, StateCanceled, true, nil, 2},
		{"运行中设置取消标记", StateRunning, "", false, StateRunning, true, nil, 0},
		{"运行中已请求取消", StateRunning, "", true, StateRunning, false, nil, 0},
		{"取消触发的收尾中返回当前任务", StateRunning, StateCanceled, true, StateRunning, false, nil, 0},
		{"收尾中目标为失败时任务已结束", StateRunning, StateFailed, false, StateRunning, false, ErrFinished, 0},
		{"收尾中目标为成功时任务已结束", StateRunning, StateSucceeded, false, StateRunning, false, ErrFinished, 0},
		{"已取消", StateCanceled, "", true, StateCanceled, false, nil, 0},
		{"已成功", StateSucceeded, "", false, StateSucceeded, false, ErrFinished, 0},
		{"已失败", StateFailed, "", false, StateFailed, false, ErrFinished, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			task := e.create(t, tenantA, "import")
			stored := e.db.task(task.ID)
			stored.State, stored.PendingState, stored.CancelRequested = tt.state, tt.pending, tt.requested
			if tt.state.Terminal() {
				stored.EndTime = &t0
			}
			e.db.put(stored)

			var (
				got     *Task
				changed bool
			)
			err := e.tx.InTx(t.Context(), tenantA, func(ctx context.Context, tx *gorm.DB) error {
				var cerr error
				got, changed, cerr = e.store.RequestCancel(ctx, tx, tenantA, task.ID, "user:u2")
				return cerr
			})
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				require.NotNil(t, got, "同时返回当前任务，供服务取 State / PendingState")
				assert.Equal(t, tt.pending, got.PendingState)
				assert.False(t, changed)
				assert.False(t, e.db.task(task.ID).CancelRequested, "不修改任务")
				return
			}
			require.NoError(t, err)
			e.store.Committed(t.Context(), got)
			e.store.Committed(t.Context(), got) // 可重复调用
			assert.Equal(t, tt.wantChanged, changed)
			assert.Equal(t, tt.wantState, e.db.task(task.ID).State)
			assert.Equal(t, tt.requested || tt.wantChanged, e.db.task(task.ID).CancelRequested)
			assert.Len(t, e.hooks.list(), tt.wantHooks)
			if tt.wantHooks > 0 {
				assert.Equal(t, []hookCall{{id: task.ID, to: StateCanceled}, {id: task.ID, to: StateCanceled, after: true}},
					e.hooks.list())
				assert.InDelta(t, 1, testutil.ToFloat64(
					e.metrics.finished.WithLabelValues("device", "import", "canceled", PathCancel)), 0)
				assert.NotNil(t, e.db.task(task.ID).EndTime)
			}
		})
	}

	t.Run("不存在或属于其他租户", func(t *testing.T) {
		t.Parallel()
		e := newEnv(t)
		task := e.create(t, tenantA, "import")
		_, _, err := e.store.RequestCancel(t.Context(), nil, tenantB, task.ID, "u")
		require.ErrorIs(t, err, ErrNotFound)
	})

	t.Run("终态钩子失败时回滚且不调用 AfterTerminal", func(t *testing.T) {
		t.Parallel()
		e := newEnv(t)
		task := e.create(t, tenantA, "import")
		e.hooks.onErr = errors.New("扣减计数失败")
		var got *Task
		err := e.tx.InTx(t.Context(), tenantA, func(ctx context.Context, tx *gorm.DB) error {
			var cerr error
			got, _, cerr = e.store.RequestCancel(ctx, tx, tenantA, task.ID, "u")
			return cerr
		})
		require.ErrorIs(t, err, e.hooks.onErr)
		assert.Nil(t, got)
		assert.Equal(t, StateQueued, e.db.task(task.ID).State, "事务回滚")
		assert.Empty(t, e.hooks.list())
	})

	t.Run("更新失败", func(t *testing.T) {
		t.Parallel()
		for _, state := range []State{StateQueued, StateRunning} {
			e := newEnv(t)
			task := e.create(t, tenantA, "import")
			stored := e.db.task(task.ID)
			stored.State = state
			e.db.put(stored)
			e.db.updateErr = errors.New("boom")
			_, _, err := e.store.RequestCancel(t.Context(), nil, tenantA, task.ID, "u")
			require.ErrorIs(t, err, e.db.updateErr, string(state))
		}
	})
}

func TestStoreGetAndCommitted(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	task := e.create(t, tenantA, "import")
	got, err := e.store.Get(t.Context(), nil, tenantA, task.ID)
	require.NoError(t, err)
	assert.Equal(t, task.ID, got.ID)
	_, err = e.store.Get(t.Context(), nil, tenantB, task.ID)
	require.ErrorIs(t, err, ErrNotFound)

	// 没有刚进入终态的任务时 Committed 什么也不做。
	e.store.Committed(t.Context(), nil)
	e.store.Committed(t.Context(), got)
	assert.Empty(t, e.hooks.list())

	// AfterTerminal 失败只计数。
	e.hooks.afterErr = errors.New("中止分片上传失败")
	got.State, got.ended = StateFailed, &ending{path: PathStep}
	e.store.Committed(t.Context(), got)
	assert.InDelta(t, 1, testutil.ToFloat64(e.metrics.afterErrors.WithLabelValues("device", "import")), 0)

	// 未注册 AfterTerminal 时只计数。
	e.store.afterTerminal = nil
	got.ended = &ending{path: PathStep}
	e.store.Committed(t.Context(), got)
	assert.InDelta(t, 2, testutil.ToFloat64(e.metrics.finished.WithLabelValues("device", "import", "failed", PathStep)), 0)
}

func TestStatusMapping(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	assert.Nil(t, e.store.status(nil))
	st := e.store.status(context.DeadlineExceeded)
	assert.Equal(t, int32(4), st.GetCode(), "DEADLINE_EXCEEDED")
	st = e.store.status(errors.New("内部细节"))
	assert.Equal(t, int32(13), st.GetCode())
	assert.NotContains(t, st.GetMessage(), "内部细节", "内部错误不暴露原始消息")
	require.NotEmpty(t, st.GetDetails())
}
