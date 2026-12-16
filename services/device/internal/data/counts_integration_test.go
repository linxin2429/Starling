//go:build integration

package data_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/data"
	"github.com/linxin2429/Starling/services/device/internal/data/migrations"
	"github.com/linxin2429/Starling/services/device/internal/testutil"
)

// checkUsage 按设备、分组、活动任务、上传和导出核对两组计数。NULL 不能解码为 int64。
func checkUsage(t *testing.T, conn *pgx.Conn, tenant uuid.UUID, want []int64) {
	t.Helper()
	var original, expanded []int64
	require.NoError(t, conn.QueryRow(t.Context(), `SELECT
  ARRAY[device_count, group_count, active_task_count, upload_count, export_count]::bigint[],
  ARRAY[device_count_v2, group_count_v2, active_task_count_v2, upload_count_v2, export_count_v2]
FROM device_tenant_usage WHERE tenant_id = $1`, tenant).Scan(&original, &expanded))
	require.Equal(t, want, original)
	require.Equal(t, original, expanded)
}

// TestCountMigrationRollingUpgrade 使用真实的上一版表结构和旧版 SQL，模拟灰度期间新旧实例交替写入。
func TestCountMigrationRollingUpgrade(t *testing.T) {
	e := newGroupEnv(t)
	ctx, tenant := t.Context(), e.tenant
	gm, err := migrations.GoMigrations(e.db.Roles)
	require.NoError(t, err)
	d := e.db.Database
	m, err := db.OpenMigrator(testutil.Config(d.MigratorDSN, d.Password, nil), migrations.FS,
		db.WithGoMigrations(gm...), db.WithOutput(io.Discard))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, m.Close()) })
	require.NoError(t, m.Run(ctx, []string{db.MigrateDownTo, "20261207020100"}))

	// 三张表共用同一测试 ID，便于用旧版列清单在升级前后各插入一组数据。
	legacyInsert := func(owner, id uuid.UUID) error {
		return e.tx.InTx(ctx, owner, func(ctx context.Context) error {
			for _, table := range []string{"device_tenant_usage", "device_group", "device_import_row"} {
				if err := insertRow(ctx, e.db, table, id, owner); err != nil {
					return err
				}
			}
			return nil
		})
	}
	id := idgen.New()
	require.NoError(t, legacyInsert(tenant, id))
	for range 2 {
		require.NoError(t, m.Run(ctx, []string{db.MigrateUp}))
	}
	other := idgen.New()
	require.NoError(t, legacyInsert(other, idgen.New()))
	cols := queryStrings(t, e.admin, `SELECT table_name || '.' || column_name FROM information_schema.columns
WHERE table_schema = 'public' AND data_type = 'bigint' AND is_nullable = 'YES' AND column_default IS NULL
AND table_name IN ('device_tenant_usage','device_group','device_import_row') AND right(column_name, 3) = '_v2'`)
	require.ElementsMatch(t, []string{
		"device_tenant_usage.device_count_v2", "device_tenant_usage.group_count_v2",
		"device_tenant_usage.active_task_count_v2", "device_tenant_usage.upload_count_v2",
		"device_tenant_usage.export_count_v2", "device_group.member_count_v2", "device_import_row.row_number_v2",
	}, cols)
	var untouched int
	require.NoError(t, e.admin.QueryRow(ctx, `SELECT count(*) FROM device_tenant_usage u
JOIN device_group g USING (tenant_id) JOIN device_import_row r USING (tenant_id)
WHERE (u.device_count_v2, u.group_count_v2, u.active_task_count_v2, u.upload_count_v2, u.export_count_v2,
       g.member_count_v2, r.row_number_v2) IS NULL`).Scan(&untouched))
	require.Equal(t, 2, untouched, "存量行未回填，旧版 INSERT 仍可执行")
	e.checkCountBounds(t, id)
	e.checkCountRLS(t, other, id)
	e.checkMixedWrites(t, id)
}

// checkCountBounds 确认扩展未扫描存量行，且后续写入逐列检查数值下界。
func (e *groupEnv) checkCountBounds(t *testing.T, id uuid.UUID) {
	t.Helper()
	constraints := queryStrings(t, e.admin, `SELECT conname FROM pg_constraint WHERE contype = 'c'
AND conrelid IN ('device_tenant_usage'::regclass, 'device_group'::regclass, 'device_import_row'::regclass)
AND NOT convalidated`)
	require.ElementsMatch(t, []string{
		"ck_device_tenant_usage_counts_v2", "ck_device_group_member_count_v2", "ck_device_import_row_row_number_v2",
	}, constraints)
	for _, stmt := range []string{
		"UPDATE device_tenant_usage SET device_count_v2 = -1 WHERE id = ?",
		"UPDATE device_tenant_usage SET group_count_v2 = -1 WHERE id = ?",
		"UPDATE device_tenant_usage SET active_task_count_v2 = -1 WHERE id = ?",
		"UPDATE device_tenant_usage SET upload_count_v2 = -1 WHERE id = ?",
		"UPDATE device_tenant_usage SET export_count_v2 = -1 WHERE id = ?",
		"UPDATE device_group SET member_count_v2 = -1 WHERE id = ?",
		"UPDATE device_import_row SET row_number_v2 = 0 WHERE id = ?",
	} {
		err := e.tx.InTx(t.Context(), e.tenant, func(ctx context.Context) error {
			return e.db.App.Conn(ctx).Exec(stmt, id).Error
		})
		require.Equal(t, db.SQLStateCheckViolation, db.SQLState(err), stmt)
	}
}

// checkCountRLS 故意只按其他租户的主键尝试写扩展列，验证应用账号仍受原策略约束。
func (e *groupEnv) checkCountRLS(t *testing.T, tenant, target uuid.UUID) {
	t.Helper()
	require.NoError(t, e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		for _, stmt := range []string{
			"UPDATE device_tenant_usage SET device_count_v2 = 1 WHERE id = ?",
			"UPDATE device_group SET member_count_v2 = 1 WHERE id = ?",
			"UPDATE device_import_row SET row_number_v2 = 1 WHERE id = ?",
		} {
			res := e.db.App.Conn(ctx).Exec(stmt, target)
			require.NoError(t, res.Error)
			require.Zero(t, res.RowsAffected)
		}
		return nil
	}))
}

func (e *groupEnv) checkMixedWrites(t *testing.T, id uuid.UUID) {
	t.Helper()
	ctx, tenant := t.Context(), e.tenant
	run := func(fn func(context.Context) error) error { return e.tx.InTx(ctx, tenant, fn) }
	require.NoError(t, run(func(ctx context.Context) error { return e.usage.AddDevices(ctx, tenant, 1, 5) }))
	checkUsage(t, e.admin, tenant, []int64{1, 0, 0, 0, 0})
	// 旧实例只改原计数。新实例必须按原列判断配额，不能累加落后的扩展列。
	require.NoError(t, run(func(ctx context.Context) error {
		return e.db.App.Conn(ctx).Exec(`UPDATE device_tenant_usage SET device_count = device_count + 2,
group_count = 1, active_task_count = 2, upload_count = 3, export_count = 4 WHERE tenant_id = ?`, tenant).Error
	}))
	require.ErrorIs(t, run(func(ctx context.Context) error {
		return e.usage.AddDevices(ctx, tenant, 1, 3)
	}), biz.ErrQuotaExceeded)
	rollback := errors.New("模拟后续业务失败")
	err := run(func(ctx context.Context) error {
		if err := e.usage.RemoveDevices(ctx, tenant, 1); err != nil {
			return err
		}
		return rollback
	})
	require.ErrorIs(t, err, rollback)
	var original, expanded int64
	require.NoError(t, e.admin.QueryRow(ctx, `SELECT device_count, device_count_v2 FROM device_tenant_usage
WHERE tenant_id = $1`, tenant).Scan(&original, &expanded))
	require.EqualValues(t, 3, original)
	require.EqualValues(t, 1, expanded, "失败事务连同扩展列一起回滚")
	require.NoError(t, run(func(ctx context.Context) error { return e.usage.RemoveDevices(ctx, tenant, 1) }))
	checkUsage(t, e.admin, tenant, []int64{2, 1, 2, 3, 4})

	// 不改变计数的元数据更新和行状态推进也同步旧行。
	rows := data.NewImportRowRepo(e.data)
	require.NoError(t, run(func(ctx context.Context) error {
		group, err := e.groups.GetGroup(ctx, tenant, id, biz.LockUpdate)
		if err != nil {
			return err
		}
		group.Description = "已更新"
		if _, err := e.groups.UpdateGroup(ctx, group); err != nil {
			return err
		}
		return rows.MarkFailed(ctx, tenant, []uuid.UUID{id}, biz.RowReasonQuota, "")
	}))
	var members, row int64
	require.NoError(t, e.admin.QueryRow(ctx, `SELECT member_count_v2, row_number_v2
FROM device_group JOIN device_import_row USING (tenant_id) WHERE tenant_id = $1`, tenant).Scan(&members, &row))
	require.Zero(t, members)
	require.EqualValues(t, 1, row)
}

func TestImportRowNumberBatches(t *testing.T) {
	e := newTaskEnv(t)
	tenant, task := idgen.New(), idgen.New()
	rows := make([]biz.ImportRow, 1001)
	for i := range rows {
		rows[i] = biz.ImportRow{RowNumber: i + 1, DeviceName: fmt.Sprintf("d-%d", i), Status: biz.ImportRowPending}
	}
	require.NoError(t, e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		return e.rows.InsertRows(ctx, tenant, task, rows)
	}))
	require.Equal(t, len(rows), e.count(t, `SELECT count(*) FROM device_import_row
WHERE tenant_id = $1 AND task_id = $2 AND row_number_v2 = row_number`, tenant, task))
}
