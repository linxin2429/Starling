//go:build integration

package data_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/data"
	"github.com/linxin2429/Starling/services/device/internal/data/migrations"
	"github.com/linxin2429/Starling/services/device/internal/testutil"
)

// 本文件是导入导出任务（T5）数据层的集成测试：任务存储（创建、种类核对、取消、列表的过滤与创建者限定）、用量计数（活动任务、
// 跨日重置的每日计数与并发不超额）、暂存行与保存点、导出查询的上界时间与键集，以及终态钩子与清理组件（平台账号只读列出，
// 清理后暂存行被删除、活动任务数恢复）。

// taskEnv 是任务数据层的测试环境。
type taskEnv struct {
	db      *testutil.DB
	admin   *pgx.Conn
	data    *data.Data
	tx      *data.Transactor
	store   *lro.Store
	tasks   *data.TaskStore
	usage   *data.UsageRepo
	rows    *data.ImportRowRepo
	devices *data.DeviceRepo
	clk     *clock.Fake
}

func newTaskEnv(t *testing.T) *taskEnv {
	t.Helper()
	clk := clock.NewFake(time.Now())
	d := testutil.NewDB(t, pg, clk)
	dt := data.New(d.App, clk, idgen.V7{})
	usage := data.NewUsageRepo(dt, nil)
	hooks := data.NewTaskHooks(dt, usage, nil, nil, nil)
	store, err := lro.NewStore(migrations.TaskTable, outbox.NewWriter(outbox.WriterOptions{Service: data.ServiceName}),
		lro.StoreOptions{Service: data.ServiceName, OnTerminal: hooks.OnTerminal, Clock: clk})
	require.NoError(t, err)
	return &taskEnv{
		db: d, admin: adminConn(t, d), data: dt, tx: data.NewTransactor(dt), store: store,
		tasks: data.NewTaskStore(dt, store), usage: usage, rows: data.NewImportRowRepo(dt),
		devices: data.NewDeviceRepo(dt), clk: clk,
	}
}

// create 创建任务并占用一个活动任务名额（同 biz 的创建事务）。
func (e *taskEnv) create(t *testing.T, tenant uuid.UUID, kind biz.TaskKind, creator string) *biz.Task {
	t.Helper()
	task := &biz.Task{ID: idgen.New(), TenantID: tenant, Kind: kind, Params: []byte(`{}`), CreatedBy: creator}
	require.NoError(t, e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		if err := e.tasks.Create(ctx, task); err != nil {
			return err
		}
		return e.usage.AddActiveTask(ctx, tenant, 100)
	}))
	return task
}

func (e *taskEnv) count(t *testing.T, sql string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, e.admin.QueryRow(t.Context(), sql, args...).Scan(&n))
	return n
}

func TestTaskStore(t *testing.T) {
	e := newTaskEnv(t)
	tenant := idgen.New()
	imp := e.create(t, tenant, biz.TaskKindImport, "user:a")
	assert.Equal(t, biz.TaskQueued, imp.State)
	assert.False(t, imp.CreatedAt.IsZero())
	e.clk.Advance(time.Second)
	exp := e.create(t, tenant, biz.TaskKindExport, "user:b")
	e.clk.Advance(time.Second)
	imp2 := e.create(t, tenant, biz.TaskKindImport, "user:b")
	assert.Equal(t, 1, e.count(t, `SELECT count(*) FROM mq_outbox WHERE subject = 'task.device.export'`), "首步消息同事务")

	ctx := t.Context()
	err := e.tx.InReadOnly(ctx, tenant, func(ctx context.Context) error {
		got, err := e.tasks.Get(ctx, biz.TaskKindImport, tenant, imp.ID)
		require.NoError(t, err)
		assert.Equal(t, imp.ID, got.ID)
		_, err = e.tasks.Get(ctx, biz.TaskKindImport, tenant, exp.ID)
		assert.ErrorIs(t, err, biz.ErrDeviceImportTaskNotFound, "种类不符按不存在处理")
		_, err = e.tasks.Get(ctx, biz.TaskKindExport, idgen.New(), exp.ID)
		assert.ErrorIs(t, err, biz.ErrDeviceExportTaskNotFound, "他租户不可见")

		list, err := e.tasks.List(ctx, biz.TaskKindImport, tenant, biz.TaskListQuery{Page: listing.Page{Limit: 10}})
		require.NoError(t, err)
		require.Len(t, list, 2)
		assert.Equal(t, []uuid.UUID{imp2.ID, imp.ID}, []uuid.UUID{list[0].ID, list[1].ID}, "按创建时间倒序")
		mine, err := e.tasks.List(ctx, biz.TaskKindImport, tenant, biz.TaskListQuery{Creator: "user:a"})
		require.NoError(t, err)
		require.Len(t, mine, 1)
		assert.Equal(t, imp.ID, mine[0].ID)
		n, err := e.tasks.Count(ctx, biz.TaskKindImport, tenant, biz.TaskListQuery{Filter: []listing.FilterCondition{
			{Field: "state", Op: listing.OpEq, Value: "STATE_QUEUED"},
			{Field: "create_time", Op: listing.OpGt, Value: imp.CreatedAt.Format(time.RFC3339Nano)},
		}})
		require.NoError(t, err)
		assert.Equal(t, int64(1), n)
		_, err = e.tasks.Count(ctx, biz.TaskKindImport, tenant, biz.TaskListQuery{Filter: []listing.FilterCondition{
			{Field: "state", Op: listing.OpEq, Value: "BOGUS"},
		}})
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
		return nil
	})
	require.NoError(t, err)

	// 取消：排队中直接取消（终态钩子扣减活动任务），再次取消不变；已成功的任务返回 DEVICE_TASK_FINISHED
	var committed func(context.Context)
	require.NoError(t, e.tx.InTx(ctx, tenant, func(ctx context.Context) error {
		got, changed, after, err := e.tasks.RequestCancel(ctx, biz.TaskKindImport, tenant, imp.ID, "user:a")
		require.NoError(t, err)
		assert.True(t, changed)
		assert.Equal(t, biz.TaskCanceled, got.State)
		committed = after
		return nil
	}))
	committed(ctx)
	assert.Equal(t, 2, e.count(t, `SELECT active_task_count FROM device_tenant_usage WHERE tenant_id = $1`, tenant))
	require.NoError(t, e.tx.InTx(ctx, tenant, func(ctx context.Context) error {
		_, changed, _, err := e.tasks.RequestCancel(ctx, biz.TaskKindImport, tenant, imp.ID, "user:a")
		require.NoError(t, err)
		assert.False(t, changed)
		_, _, _, err = e.tasks.RequestCancel(ctx, biz.TaskKindExport, tenant, imp.ID, "user:a")
		assert.ErrorIs(t, err, biz.ErrDeviceExportTaskNotFound)
		return nil
	}))
	_, err = e.admin.Exec(ctx, `UPDATE device_task SET state = 'succeeded', end_time = now() WHERE id = $1`, exp.ID)
	require.NoError(t, err)
	err = e.tx.InTx(ctx, tenant, func(ctx context.Context) error {
		_, _, _, err := e.tasks.RequestCancel(ctx, biz.TaskKindExport, tenant, exp.ID, "user:b")
		return err
	})
	var xe *errorx.Error
	require.ErrorAs(t, err, &xe)
	assert.Equal(t, biz.ErrDeviceTaskFinished.Reason(), xe.Reason())
	assert.Equal(t, "STATE_SUCCEEDED", xe.Metadata()["state"])
}

func TestTaskUsage(t *testing.T) {
	e := newTaskEnv(t)
	tenant := idgen.New()
	day1 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	add := func(fn func(ctx context.Context) error) error { return e.tx.InTx(t.Context(), tenant, fn) }
	for range 2 {
		require.NoError(t, add(func(ctx context.Context) error { return e.usage.AddImportUpload(ctx, tenant, day1, 2) }))
	}
	checkUsage(t, e.admin, tenant, []int64{0, 0, 0, 2, 0})
	err := add(func(ctx context.Context) error { return e.usage.AddImportUpload(ctx, tenant, day1, 2) })
	assert.ErrorIs(t, err, biz.ErrQuotaExceeded)
	var xe *errorx.Error
	require.ErrorAs(t, err, &xe)
	assert.Equal(t, biz.QuotaImportUploadsPerTenantPerDay, xe.Metadata()["quota"])
	require.NoError(t, add(func(ctx context.Context) error {
		return e.usage.AddImportUpload(ctx, tenant, day1.AddDate(0, 0, 1), 2)
	}), "跨日重置为 1")
	assert.Equal(t, 1, e.count(t, `SELECT upload_count FROM device_tenant_usage WHERE tenant_id = $1`, tenant))
	require.NoError(t, add(func(ctx context.Context) error { return e.usage.AddExportTask(ctx, tenant, day1, 1) }))
	err = add(func(ctx context.Context) error { return e.usage.AddExportTask(ctx, tenant, day1, 1) })
	require.ErrorAs(t, err, &xe)
	assert.Equal(t, biz.QuotaExportTasksPerTenantPerDay, xe.Metadata()["quota"])
	checkUsage(t, e.admin, tenant, []int64{0, 0, 0, 1, 1})
	require.NoError(t, add(func(ctx context.Context) error {
		return e.usage.AddExportTask(ctx, tenant, day1.AddDate(0, 0, 1), 1)
	}), "导出跨日恢复配额")

	// 活动任务数：并发占用不超额
	results := make(chan error, 8)
	for range 8 {
		go func() {
			results <- add(func(ctx context.Context) error { return e.usage.AddActiveTask(ctx, tenant, 5) })
		}()
	}
	ok := 0
	for range 8 {
		if err := <-results; err == nil {
			ok++
		} else {
			assert.ErrorIs(t, err, biz.ErrQuotaExceeded)
		}
	}
	assert.Equal(t, 5, ok)
	assert.Equal(t, 5, e.count(t, `SELECT active_task_count FROM device_tenant_usage WHERE tenant_id = $1`, tenant))
	checkUsage(t, e.admin, tenant, []int64{0, 0, 5, 1, 1})
}

func TestImportRowsAndSavepoint(t *testing.T) {
	e := newTaskEnv(t)
	tenant, taskID, product := idgen.New(), idgen.New(), idgen.New()
	rows := []biz.ImportRow{
		{RowNumber: 1, DeviceName: "dev-0001", Status: biz.ImportRowPending, Settings: biz.DeviceSettings{
			DisplayName: "一号", Tags: map[string]string{"k": "v"},
			Location: &biz.Location{Longitude: 1, Latitude: 2, Altitude: 3, CoordinateSystem: biz.CoordGCJ02},
		}},
		{
			RowNumber: 2, DeviceName: "=bad", Status: biz.ImportRowInvalid, Reason: biz.RowReasonInvalid,
			Detail: "deviceName: invalid_device_name",
		},
		{RowNumber: 3, DeviceName: "dev-0003", Status: biz.ImportRowPending},
		{RowNumber: 4, DeviceName: "dev-0004", Status: biz.ImportRowPending},
	}
	ctx := t.Context()
	require.NoError(t, e.tx.InTx(ctx, tenant, func(ctx context.Context) error {
		return e.rows.InsertRows(ctx, tenant, taskID, rows)
	}))
	// 模拟待处理行由旧实例写入。读取仍使用原行号，三种状态推进都要同步扩展列。
	_, err := e.admin.Exec(ctx, `UPDATE device_import_row SET row_number_v2 = NULL
WHERE tenant_id = $1 AND task_id = $2 AND status = 'pending'`, tenant, taskID)
	require.NoError(t, err)
	var pending []biz.ImportRow
	require.NoError(t, e.tx.InReadOnly(ctx, tenant, func(ctx context.Context) error {
		var err error
		pending, err = e.rows.PendingRows(ctx, tenant, taskID, 2)
		return err
	}))
	require.Len(t, pending, 2)
	assert.Equal(t, rows[0].Settings, pending[0].Settings)
	assert.Equal(t, 3, pending[1].RowNumber)

	// 保存点：fn 失败时只回滚保存点之后的写入，事务继续
	sp := data.NewSavepoints(e.data)
	dev := &biz.Device{
		ID: idgen.New(), TenantID: tenant, ProductID: product, ProductKey: "a1B2c3D4e5F", Name: "dev-0001",
		Enabled: true, CredentialRevision: 1, Revision: 1, CreatedBy: "user:a", UpdatedBy: "user:a",
	}
	sealed := []biz.SealedSecret{{Cipher: []byte("c"), KeyVersion: 1}}
	require.NoError(t, e.tx.InTx(ctx, tenant, func(ctx context.Context) error {
		err := sp.InSavepoint(ctx, func(ctx context.Context) error {
			if _, err := e.devices.InsertDevices(ctx, []*biz.Device{dev}, sealed); err != nil {
				return err
			}
			return biz.QuotaExceeded(biz.QuotaDevicesPerTenant)
		})
		require.ErrorIs(t, err, biz.ErrQuotaExceeded)
		if err := e.rows.MarkFailed(ctx, tenant, []uuid.UUID{pending[0].ID}, biz.RowReasonQuota, ""); err != nil {
			return err
		}
		return sp.InSavepoint(ctx, func(ctx context.Context) error {
			return e.rows.MarkCreated(ctx, tenant, map[uuid.UUID]uuid.UUID{pending[1].ID: dev.ID})
		})
	}))
	assert.Equal(t, 0, e.count(t, `SELECT count(*) FROM device WHERE tenant_id = $1`, tenant), "回滚到保存点")
	n := 0
	require.NoError(t, e.tx.InTx(ctx, tenant, func(ctx context.Context) error {
		var err error
		n, err = e.rows.FailPending(ctx, tenant, taskID, biz.RowReasonNotProcessed, "")
		return err
	}))
	assert.Equal(t, 1, n)
	var all []biz.ImportRow
	require.NoError(t, e.tx.InReadOnly(ctx, tenant, func(ctx context.Context) error {
		var err error
		all, err = e.rows.Rows(ctx, tenant, taskID)
		return err
	}))
	got := map[int]biz.ImportRow{}
	for _, r := range all {
		got[r.RowNumber] = r
	}
	assert.Equal(t, biz.ImportRowFailed, got[1].Status)
	assert.Equal(t, biz.RowReasonQuota, got[1].Reason)
	assert.Equal(t, "deviceName: invalid_device_name", got[2].Detail)
	assert.Equal(t, biz.ImportRowCreated, got[3].Status)
	assert.Equal(t, dev.ID, got[3].DeviceID)
	assert.Equal(t, biz.RowReasonNotProcessed, got[4].Reason)
	require.Equal(t, len(rows), e.count(t, `SELECT count(*) FROM device_import_row
WHERE tenant_id = $1 AND task_id = $2 AND row_number_v2 = row_number`, tenant, taskID))
	err = e.tx.InTx(ctx, tenant, func(ctx context.Context) error {
		return e.rows.MarkFailed(ctx, tenant, []uuid.UUID{idgen.New()}, biz.RowReasonQuota, "")
	})
	assert.Error(t, err, "行数与预期不符时回滚")
}

func TestExportQuery(t *testing.T) {
	e := newTaskEnv(t)
	tenant, product := idgen.New(), idgen.New()
	q := data.NewExportQueryRepo(e.data)
	ids := make([]uuid.UUID, 0, 5)
	for i := range 5 {
		dev := &biz.Device{
			ID: idgen.New(), TenantID: tenant, ProductID: product, ProductKey: "a1B2c3D4e5F",
			Name: "dev-000" + string(rune('0'+i)), Enabled: true, CredentialRevision: 1, Revision: 1,
			CreatedBy: "user:a", UpdatedBy: "user:a",
		}
		require.NoError(t, e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
			_, err := e.devices.InsertDevices(ctx, []*biz.Device{dev}, []biz.SealedSecret{{Cipher: []byte("c"), KeyVersion: 1}})
			return err
		}))
		ids = append(ids, dev.ID)
		e.clk.Advance(time.Second)
	}
	var upper time.Time
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT created_at FROM device WHERE id = $1`, ids[2]).Scan(&upper))
	all := authz.ScopeFilter{TenantID: tenant.String(), Unrestricted: true}
	require.NoError(t, e.tx.InReadOnly(t.Context(), tenant, func(ctx context.Context) error {
		n, err := q.CountExport(ctx, tenant, biz.ExportQuery{Scope: all, Upper: upper}, 10)
		require.NoError(t, err)
		assert.Equal(t, int64(3), n, "只含创建时间不晚于上界的设备")
		n, err = q.CountExport(ctx, tenant, biz.ExportQuery{Scope: all, Upper: upper}, 1)
		require.NoError(t, err)
		assert.Equal(t, int64(2), n, "最多数到上限 + 1")
		page, err := q.ListExport(ctx, tenant, biz.ExportQuery{Scope: all, Upper: upper, Limit: 2})
		require.NoError(t, err)
		require.Len(t, page, 2)
		assert.Equal(t, []uuid.UUID{ids[0], ids[1]}, []uuid.UUID{page[0].ID, page[1].ID})
		next, err := q.ListExport(ctx, tenant, biz.ExportQuery{
			Scope: all, Upper: upper, Limit: 2,
			After: &biz.DeviceCursor{CreatedAt: page[1].CreatedAt, ID: page[1].ID},
		})
		require.NoError(t, err)
		require.Len(t, next, 1)
		assert.Equal(t, ids[2], next[0].ID)
		none, err := q.ListExport(ctx, tenant, biz.ExportQuery{
			Scope: authz.ScopeFilter{TenantID: tenant.String(), CreatorID: "user:other"}, Upper: upper, Limit: 10,
		})
		require.NoError(t, err)
		assert.Empty(t, none, "数据范围与条件以 AND 连接")
		return nil
	}))
}

// fakeElector 是始终持有租约的选主（清理组件的单元化运行）。
type fakeElector struct{}

func (fakeElector) Run(ctx context.Context, fn func(ctx context.Context) error) error { return fn(ctx) }

func (fakeElector) FencingToken(context.Context) (uint64, error) { return 1, nil }

func TestTaskCleanupHooks(t *testing.T) {
	e := newTaskEnv(t)
	tenant := idgen.New()
	stuck := e.create(t, tenant, biz.TaskKindImport, "user:a")
	old := e.create(t, tenant, biz.TaskKindExport, "user:a")
	fresh := e.create(t, tenant, biz.TaskKindImport, "user:a")
	require.NoError(t, e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		return e.rows.InsertRows(ctx, tenant, stuck.ID, []biz.ImportRow{
			{RowNumber: 1, DeviceName: "dev-0001", Status: biz.ImportRowPending},
		})
	}))
	_, err := e.admin.Exec(t.Context(), `UPDATE device_task SET progress_time = progress_time - interval '2 hours'
WHERE id = $1`, stuck.ID)
	require.NoError(t, err)
	_, err = e.admin.Exec(t.Context(), `UPDATE device_task SET state = 'succeeded', end_time = $2 WHERE id = $1`,
		old.ID, e.clk.Now().Add(-31*24*time.Hour))
	require.NoError(t, err)
	_, err = e.admin.Exec(t.Context(), `UPDATE device_tenant_usage SET active_task_count = active_task_count - 1
WHERE tenant_id = $1`, tenant) // old 已在别处结束
	require.NoError(t, err)

	var audits []int
	cleaner, err := lro.NewCleaner(e.store, lro.NewPlatformLister(e.db.Platform), lro.NewTransactor(e.db.App),
		lro.CleanerOptions{Elector: fakeElector{}, Audit: func(_ context.Context, deleted, failed int) error {
			audits = append(audits, deleted, failed)
			return nil
		}})
	require.NoError(t, err)
	st, err := cleaner.RunOnce(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 1, st.Deleted)
	assert.Equal(t, 1, st.Failed)
	assert.Equal(t, []int{1, 1}, audits)
	assert.Equal(t, "failed", queryStrings(t, e.admin, `SELECT state FROM device_task WHERE id = $1`, stuck.ID)[0])
	assert.Equal(t, "queued", queryStrings(t, e.admin, `SELECT state FROM device_task WHERE id = $1`, fresh.ID)[0])
	assert.Equal(t, 0, e.count(t, `SELECT count(*) FROM device_task WHERE id = $1`, old.ID))
	assert.Equal(t, 0, e.count(t, `SELECT count(*) FROM device_import_row WHERE task_id = $1`, stuck.ID), "暂存行被删除")
	assert.Equal(t, 1, e.count(t, `SELECT active_task_count FROM device_tenant_usage WHERE tenant_id = $1`, tenant),
		"活动任务数恢复（只剩未结束的 fresh）")
	checkUsage(t, e.admin, tenant, []int64{0, 0, 1, 0, 0})

	// 平台账号只能只读列出：不能改写任务表
	err = e.db.Platform.InTx(db.AsPlatform(t.Context()), func(ctx context.Context) error {
		tx, _ := e.db.Platform.Tx(ctx)
		return tx.Exec(`UPDATE device_task SET state = 'failed' WHERE id = ?`, fresh.ID).Error
	})
	require.Error(t, err)
	assert.Equal(t, "queued", queryStrings(t, e.admin, `SELECT state FROM device_task WHERE id = $1`, fresh.ID)[0])
}
