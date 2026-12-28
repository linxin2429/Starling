package lro

import (
	"context"
	"database/sql/driver"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/db/dbtest"
)

// 以下用假驱动覆盖 SQL 之外的流程与错误分支；真实 SQL 由集成测试（lro_integration_test.go）在 PostgreSQL 上验证。

// rowColumns 是 load 读取的列。
var rowColumns = []string{
	"id", "tenant_id", "kind", "state", "pending_state", "progress_percent", "step", "attempt",
	"cancel_requested", "params", "checkpoint", "result", "error", "start_time", "end_time", "progress_time",
	"created_at", "created_by",
}

func fakePool(t *testing.T, fake *dbtest.Driver, platform bool) *db.DB {
	t.Helper()
	d, err := db.FromSQLDB(fake.Open(), db.Config{AllowPlatform: platform})
	require.NoError(t, err)
	t.Cleanup(d.Close)
	return d
}

func TestPGRepoLoad(t *testing.T) {
	t.Parallel()
	id := uuid.Must(uuid.NewV7())
	errJSON := []byte(`{"code":8,"message":"配额不足","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo",` +
		`"reason":"QUOTA_EXCEEDED","domain":"device.iot"}]}`)
	row := []driver.Value{
		id.String(), tenantA.String(), "import", "running", "failed", int64(40), int64(3), int64(2),
		true, []byte(`{"p":1}`), []byte(`{"c":1}`), []byte(`{"r":1}`), errJSON, t0, nil, t0, t0, "user:u1",
	}
	fake := dbtest.New()
	fake.On(`FOR UPDATE`).Return(rowColumns, row)
	g := fakePool(t, fake, false).Gorm()
	r := pgRepo{table: "device_task"}
	got, err := r.load(t.Context(), g, tenantA, id, true)
	require.NoError(t, err)
	assert.Equal(t, id, got.ID)
	assert.Equal(t, StateRunning, got.State)
	assert.Equal(t, StateFailed, got.PendingState)
	assert.Equal(t, 40, got.ProgressPercent)
	assert.Equal(t, int64(3), got.Step)
	assert.Equal(t, 2, got.Attempt)
	assert.True(t, got.CancelRequested)
	assert.Equal(t, int32(8), got.Error.GetCode())
	assert.Equal(t, t0, *got.StartTime)
	assert.Nil(t, got.EndTime)
	assert.Contains(t, fake.Calls()[0].SQL, "FROM device_task WHERE tenant_id = $1 AND id = $2 FOR UPDATE")

	// 不加锁、行不存在。
	_, err = r.load(t.Context(), g, tenantA, id, false)
	require.ErrorIs(t, err, ErrNotFound)
	assert.NotContains(t, fake.Calls()[1].SQL, "FOR UPDATE")

	errBoom := errors.New("boom")
	bad := append([]driver.Value(nil), row...)
	bad[12] = []byte(`{"code":"x"}`)
	tests := []struct {
		name  string
		setup func(f *dbtest.Driver)
	}{
		{"查询失败", func(f *dbtest.Driver) { f.On(`SELECT`).Fail(errBoom) }},
		{"遍历失败", func(f *dbtest.Driver) { f.On(`SELECT`).Return(rowColumns).RowsErr(errBoom) }},
		{"扫描失败", func(f *dbtest.Driver) { f.On(`SELECT`).Return(rowColumns[:2], []driver.Value{"x", "y"}) }},
		{"error 列损坏", func(f *dbtest.Driver) { f.On(`SELECT`).Return(rowColumns, bad) }},
	}
	for _, tt := range tests {
		f := dbtest.New()
		tt.setup(f)
		_, err := r.load(t.Context(), fakePool(t, f, false).Gorm(), tenantA, id, false)
		require.Error(t, err, tt.name)
		assert.NotErrorIs(t, err, ErrNotFound, tt.name)
	}
}

func TestPGRepoWrites(t *testing.T) {
	t.Parallel()
	r := pgRepo{table: "device_task"}
	e := newEnv(t)
	task := e.create(t, tenantA, "import")
	task.Error = e.store.status(errors.New("x"))
	task.PendingState = StateFailed

	fake := dbtest.New()
	fake.On(`^UPDATE device_task`).Affect(1)
	g := fakePool(t, fake, false).Gorm()
	require.NoError(t, r.insert(t.Context(), g, task, t0))
	require.NoError(t, r.update(t.Context(), g, task, t0, "system:device"))
	calls := fake.Calls()
	assert.Contains(t, calls[0].SQL, "INSERT INTO device_task")
	assert.Equal(t, "failed", calls[1].Args[1], "pending_state")
	assert.Contains(t, calls[1].Args[8], `"code":13`, "error 列为 protojson")

	task.Error, task.PendingState = nil, ""
	require.NoError(t, r.update(t.Context(), g, task, t0, "system:device"))
	assert.Nil(t, fake.Calls()[2].Args[1])
	assert.Nil(t, fake.Calls()[2].Args[8])

	errBoom := errors.New("boom")
	tests := []struct {
		name string
		rule func(f *dbtest.Driver)
		call func(g *gorm.DB) error
		want error
	}{
		{
			"写入失败", func(f *dbtest.Driver) { f.On(`INSERT`).Fail(errBoom) },
			func(g *gorm.DB) error { return r.insert(t.Context(), g, task, t0) }, nil,
		},
		{
			"更新失败", func(f *dbtest.Driver) { f.On(`UPDATE`).Fail(errBoom) },
			func(g *gorm.DB) error { return r.update(t.Context(), g, task, t0, "s") }, nil,
		},
		{
			"更新不到行", func(f *dbtest.Driver) { f.On(`UPDATE`).Affect(0) },
			func(g *gorm.DB) error { return r.update(t.Context(), g, task, t0, "s") }, ErrNotFound,
		},
		{
			"删除失败", func(f *dbtest.Driver) { f.On(`DELETE`).Fail(errBoom) },
			func(g *gorm.DB) error {
				_, err := r.deleteExpired(t.Context(), g, tenantA, []uuid.UUID{task.ID}, t0)
				return err
			}, nil,
		},
		{
			"列出失败", func(f *dbtest.Driver) { f.On(`SELECT`).Fail(errBoom) },
			func(g *gorm.DB) error { _, err := r.listExpired(t.Context(), g, t0, 10); return err }, nil,
		},
		{
			"列出遍历失败", func(f *dbtest.Driver) { f.On(`SELECT`).Return([]string{"tenant_id", "id"}).RowsErr(errBoom) },
			func(g *gorm.DB) error { _, err := r.listStuck(t.Context(), g, t0, 10); return err }, nil,
		},
		{"列出扫描失败", func(f *dbtest.Driver) {
			f.On(`SELECT`).Return([]string{"tenant_id", "id"}, []driver.Value{"x", "y"})
		}, func(g *gorm.DB) error { _, err := r.listStuck(t.Context(), g, t0, 10); return err }, nil},
	}
	for _, tt := range tests {
		f := dbtest.New()
		tt.rule(f)
		err := tt.call(fakePool(t, f, false).Gorm())
		require.Error(t, err, tt.name)
		if tt.want != nil {
			require.ErrorIs(t, err, tt.want, tt.name)
		}
	}

	// 列出与删除的参数。
	f := dbtest.New()
	f.On(`ORDER BY end_time`).Return([]string{"tenant_id", "id"}, []driver.Value{tenantA.String(), task.ID.String()})
	f.On(`^DELETE`).Return([]string{"id", "kind"}, []driver.Value{task.ID.String(), "import"})
	g = fakePool(t, f, false).Gorm()
	refs, err := r.listExpired(t.Context(), g, t0, 10)
	require.NoError(t, err)
	assert.Equal(t, []taskRef{{tenantID: tenantA, id: task.ID}}, refs)
	deleted, err := r.deleteExpired(t.Context(), g, tenantA, []uuid.UUID{task.ID}, t0)
	require.NoError(t, err)
	assert.Equal(t, []ExpiredTask{{ID: task.ID, Kind: "import"}}, deleted)
	assert.Contains(t, f.Calls()[1].SQL, "state IN ('succeeded', 'failed', 'canceled') AND end_time < $3")
}

func TestDBAdapters(t *testing.T) {
	t.Parallel()
	fake := dbtest.New()
	pool := fakePool(t, fake, true)
	tx := NewTransactor(pool)
	var seen bool
	require.NoError(t, tx.InTx(t.Context(), tenantA, func(_ context.Context, g *gorm.DB) error {
		seen = g != nil
		return g.Exec(`SELECT 1`).Error
	}))
	assert.True(t, seen)
	txs := fake.Txs()
	require.Len(t, txs, 1)
	assert.True(t, txs[0].Committed)
	assert.Equal(t, tenantA.String(), fake.Calls()[0].Args[0], "按租户设置 app.tenant_id")

	pl := NewPlatformLister(pool)
	require.NoError(t, pl.InReadOnly(t.Context(), func(context.Context, *gorm.DB) error { return nil }))
	assert.Equal(t, "on", fake.Calls()[2].Args[1], "平台模式")

	// 未开启平台模式的连接池拒绝平台事务。
	err := NewPlatformLister(fakePool(t, dbtest.New(), false)).InReadOnly(t.Context(),
		func(context.Context, *gorm.DB) error { return nil })
	require.Error(t, err)
}
