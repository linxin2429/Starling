package lro

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// fakeElector 立即当选；fenceErr 控制 FencingToken 的结果。
type fakeElector struct {
	mu       sync.Mutex
	fenceErr error
	fences   int
	runErr   error
}

func (e *fakeElector) Run(ctx context.Context, fn func(context.Context) error) error {
	if e.runErr != nil {
		return e.runErr
	}
	return fn(ctx)
}

func (e *fakeElector) FencingToken(context.Context) (uint64, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.fences++
	return uint64(e.fences), e.fenceErr
}

// auditLog 记录审计回调。
type auditLog struct {
	mu    sync.Mutex
	calls [][2]int
	err   error
	ch    chan struct{}
}

func (a *auditLog) audit(_ context.Context, deleted, failed int) error {
	a.mu.Lock()
	a.calls = append(a.calls, [2]int{deleted, failed})
	a.mu.Unlock()
	if a.ch != nil {
		a.ch <- struct{}{}
	}
	return a.err
}

// seed 写入一个指定状态、时间的任务。
func seed(e *env, tenant uuid.UUID, state State, progress time.Time, end *time.Time) *Task {
	t := &Task{
		ID: uuid.Must(uuid.NewV7()), TenantID: tenant, Kind: "import", State: state, CreatedBy: "user:u1",
		Params: orEmpty(nil), Checkpoint: orEmpty(nil), Result: orEmpty(nil),
		CreatedAt: progress, ProgressTime: progress, EndTime: end,
	}
	e.db.put(t)
	return t
}

func newTestCleaner(t *testing.T, e *env, el *fakeElector, a *auditLog, batch int) *Cleaner {
	t.Helper()
	c, err := NewCleaner(e.store, e.tx, e.tx, CleanerOptions{
		Retention: 30 * 24 * time.Hour, StuckAfter: time.Hour, BatchSize: batch,
		Elector: el, Audit: a.audit, Logger: quiet(),
	})
	require.NoError(t, err)
	return c
}

func TestCleanerRunOnce(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	now := t0
	old := now.Add(-31 * 24 * time.Hour)
	recent := now.Add(-time.Hour + time.Minute)
	expiredA := seed(e, tenantA, StateSucceeded, old, &old)
	expiredB := seed(e, tenantB, StateCanceled, old, &old)
	keptEnded := seed(e, tenantA, StateFailed, recent, &recent)
	stuckQueued := seed(e, tenantA, StateQueued, now.Add(-2*time.Hour), nil)
	stuckRunning := seed(e, tenantB, StateRunning, now.Add(-90*time.Minute), nil)
	active := seed(e, tenantA, StateRunning, recent, nil)

	a := &auditLog{}
	c := newTestCleaner(t, e, &fakeElector{}, a, 1) // 每批 1 个：多轮处理
	st, err := c.RunOnce(t.Context())
	require.NoError(t, err)
	assert.Equal(t, CleanupStats{Deleted: 2, Failed: 2}, st)
	assert.Nil(t, e.db.task(expiredA.ID))
	assert.Nil(t, e.db.task(expiredB.ID))
	assert.NotNil(t, e.db.task(keptEnded.ID), "未过保留期")
	for _, id := range []uuid.UUID{stuckQueued.ID, stuckRunning.ID} {
		got := e.db.task(id)
		assert.Equal(t, StateFailed, got.State, "排队中与运行中的卡住任务都被清理")
		assert.Equal(t, int32(4), got.Error.GetCode(), "DEADLINE_EXCEEDED")
		assert.NotNil(t, got.EndTime)
	}
	assert.Equal(t, StateRunning, e.db.task(active.ID).State)
	assert.Len(t, e.hooks.list(), 4, "两个卡住的任务各调用一次 OnTerminal 与 AfterTerminal")
	assert.Equal(t, [][2]int{{2, 2}}, a.calls, "每次运行一条审计")
	assert.Positive(t, e.tx.platform, "只以平台账号列出")
	for _, tenant := range e.tx.tenants {
		assert.Contains(t, []uuid.UUID{tenantA, tenantB}, tenant, "写操作按租户执行")
	}
	assert.InDelta(t, 2, testutil.ToFloat64(e.metrics.cleaned.WithLabelValues("device", cleanupDeleted)), 0)
	assert.InDelta(t, 2, testutil.ToFloat64(
		e.metrics.finished.WithLabelValues("device", "import", "failed", PathCleanup)), 0)

	// 再次运行没有可清理的任务，仍写审计。
	st, err = c.RunOnce(t.Context())
	require.NoError(t, err)
	assert.Equal(t, CleanupStats{}, st)
	assert.Len(t, a.calls, 2)
}

func TestCleanerFailures(t *testing.T) {
	t.Parallel()
	old := t0.Add(-40 * 24 * time.Hour)
	errBoom := errors.New("boom")

	t.Run("列出失败", func(t *testing.T) {
		t.Parallel()
		e := newEnv(t)
		e.db.listErr = errBoom
		a := &auditLog{}
		_, err := newTestCleaner(t, e, &fakeElector{}, a, 10).RunOnce(t.Context())
		require.ErrorIs(t, err, errBoom)
		assert.Equal(t, [][2]int{{0, 0}}, a.calls)
	})

	t.Run("租约失效时停止写入", func(t *testing.T) {
		t.Parallel()
		e := newEnv(t)
		task := seed(e, tenantA, StateSucceeded, old, &old)
		_, err := newTestCleaner(t, e, &fakeElector{fenceErr: errBoom}, &auditLog{}, 10).RunOnce(t.Context())
		require.ErrorIs(t, err, errBoom)
		assert.NotNil(t, e.db.task(task.ID))
	})

	t.Run("单个租户失败不影响其他租户", func(t *testing.T) {
		t.Parallel()
		e := newEnv(t)
		a := seed(e, tenantA, StateQueued, old, nil)
		b := seed(e, tenantB, StateQueued, old, nil)
		e.hooks.onErr = nil
		// 第一个租户的事务提交失败（按任务 ID 排序，a 先于 b）。
		e.tx.failNextCommit(1) // 平台列出的事务照常提交
		st, err := newTestCleaner(t, e, &fakeElector{}, &auditLog{}, 10).RunOnce(t.Context())
		require.ErrorIs(t, err, errCommit)
		assert.Equal(t, 1, st.FailedTenants)
		assert.Equal(t, 1, st.Failed)
		assert.Equal(t, StateQueued, e.db.task(a.ID).State, "回滚")
		assert.Equal(t, StateFailed, e.db.task(b.ID).State)
		var after []uuid.UUID
		for _, c := range e.hooks.list() {
			if c.after {
				after = append(after, c.id)
			}
		}
		assert.Equal(t, []uuid.UUID{b.ID}, after, "回滚的租户不调用 AfterTerminal")
	})

	t.Run("删除失败与审计失败", func(t *testing.T) {
		t.Parallel()
		e := newEnv(t)
		seed(e, tenantA, StateSucceeded, old, &old)
		e.db.deleteErr = errBoom
		a := &auditLog{err: errors.New("审计失败")}
		st, err := newTestCleaner(t, e, &fakeElector{}, a, 10).RunOnce(t.Context())
		require.ErrorIs(t, err, errBoom)
		require.ErrorIs(t, err, a.err)
		assert.Equal(t, 1, st.FailedTenants)
	})

	t.Run("加锁读取失败", func(t *testing.T) {
		t.Parallel()
		e := newEnv(t)
		seed(e, tenantA, StateRunning, old, nil)
		e.db.loadErr = errBoom
		st, err := newTestCleaner(t, e, &fakeElector{}, &auditLog{}, 10).RunOnce(t.Context())
		require.ErrorIs(t, err, errBoom)
		assert.Equal(t, 1, st.FailedTenants)
	})
}

func TestCleanerRunAndOptions(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	a := &auditLog{ch: make(chan struct{}, 4)}
	c := newTestCleaner(t, e, &fakeElector{}, a, 0)
	assert.Equal(t, DefaultCleanupBatch, c.opts.BatchSize)
	assert.Equal(t, DefaultCleanupInterval, c.opts.Interval)
	assert.Equal(t, "task-cleanup-device_task", c.Name())

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	<-a.ch // 当选后立即运行一次
	require.Eventually(t, func() bool { return e.clock.Waiters() > 0 }, 5*time.Second, time.Millisecond)
	e.clock.Advance(DefaultCleanupInterval)
	<-a.ch // 一个周期后再运行一次
	cancel()
	require.NoError(t, <-done)

	// 选主失败时返回错误。
	c2 := newTestCleaner(t, e, &fakeElector{runErr: errors.New("kv 不可用")}, &auditLog{}, 1)
	require.ErrorContains(t, c2.Run(t.Context()), "kv 不可用")

	// 失败时只记日志，继续下一轮。
	a3 := &auditLog{ch: make(chan struct{}, 1), err: errors.New("审计失败")}
	c3 := newTestCleaner(t, e, &fakeElector{}, a3, 1)
	ctx3, cancel3 := context.WithCancel(t.Context())
	done3 := make(chan error, 1)
	go func() { done3 <- c3.Run(ctx3) }()
	<-a3.ch
	cancel3()
	require.NoError(t, <-done3)

	tests := []struct {
		name string
		opts CleanerOptions
	}{
		{"缺少 Elector", CleanerOptions{Audit: a.audit}},
		{"缺少审计", CleanerOptions{Elector: &fakeElector{}}},
		{"时长为负", CleanerOptions{Elector: &fakeElector{}, Audit: a.audit, Retention: -1}},
	}
	for _, tt := range tests {
		_, err := NewCleaner(e.store, e.tx, e.tx, tt.opts)
		require.Error(t, err, tt.name)
	}
	_, err := NewCleaner(nil, e.tx, e.tx, CleanerOptions{Elector: &fakeElector{}, Audit: a.audit})
	require.Error(t, err)
	c4, err := NewCleaner(e.store, e.tx, e.tx, CleanerOptions{Elector: &fakeElector{}, Audit: a.audit})
	require.NoError(t, err)
	assert.Equal(t, DefaultRetention, c4.opts.Retention)
	assert.Equal(t, DefaultStuckAfter, c4.opts.StuckAfter)
}

func TestCleanupTransactionalHook(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	old := t0.Add(-40 * 24 * time.Hour)
	expired := seed(e, tenantA, StateFailed, old, &old)
	kept := seed(e, tenantA, StateSucceeded, t0, &t0)
	other := seed(e, tenantB, StateSucceeded, old, &old)
	clean := newTestCleaner(t, e, &fakeElector{}, &auditLog{}, 100)
	failed := errors.New("附表清理失败")
	var batches [][]ExpiredTask
	clean.opts.OnDeleteExpired = func(_ context.Context, _ *gorm.DB, tenant uuid.UUID, tasks []ExpiredTask) error {
		require.Equal(t, tenantA, tenant)
		batches = append(batches, tasks)
		if len(batches) == 1 {
			return failed
		}
		return nil
	}
	work := &tenantWork{expired: []uuid.UUID{expired.ID, kept.ID, other.ID}}
	deleted, _, err := clean.cleanTenant(t.Context(), tenantA, work, t0, t0)
	require.ErrorIs(t, err, failed)
	assert.Zero(t, deleted)
	assert.NotNil(t, e.db.task(expired.ID))
	deleted, _, err = clean.cleanTenant(t.Context(), tenantA, work, t0, t0)
	require.NoError(t, err)
	assert.EqualValues(t, 1, deleted)
	deleted, _, err = clean.cleanTenant(t.Context(), tenantA, work, t0, t0)
	require.NoError(t, err)
	assert.Zero(t, deleted)
	want := []ExpiredTask{{ID: expired.ID, Kind: "import"}}
	assert.Equal(t, [][]ExpiredTask{want, want}, batches)
	assert.Nil(t, e.db.task(expired.ID))
	assert.NotNil(t, e.db.task(kept.ID))
	assert.NotNil(t, e.db.task(other.ID))
}
