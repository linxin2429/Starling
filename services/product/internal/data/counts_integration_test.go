//go:build integration

package data_test

import (
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/data/migrations"
	"github.com/linxin2429/Starling/services/product/internal/testutil"
)

// TestCountExpansion 在扩展前写入租户数据，再执行两次 up。迁移不得改写种子、台账或历史版本。
func TestCountExpansion(t *testing.T) {
	e := newRepoEnv(t)
	d := e.db.Database
	gm, err := migrations.GoMigrations(e.db.Roles)
	require.NoError(t, err)
	m, err := db.OpenMigrator(testutil.Config(d.MigratorDSN, d.Password, nil), migrations.FS,
		db.WithGoMigrations(gm...), db.WithOutput(io.Discard))
	require.NoError(t, err)
	t.Cleanup(func() { _ = m.Close() })
	require.NoError(t, m.Run(t.Context(), []string{db.MigrateDownTo, "20261206030100"}))

	tenant := idgen.New()
	require.NoError(t, e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		for _, table := range []string{"product_tenant_usage", "product_tsl_version", "product_tsl_ledger"} {
			if err := insertRow(ctx, e.db, table, idgen.New(), tenant); err != nil {
				return err
			}
		}
		return nil
	}))
	for range 2 {
		require.NoError(t, m.Run(t.Context(), []string{db.MigrateUp}))
	}

	cols := queryStrings(t, e.adminConn(t), `SELECT table_name || '.' || column_name
FROM information_schema.columns WHERE table_schema = 'public' AND right(column_name, 3) = '_v2'
AND data_type = 'bigint' AND is_nullable = 'YES' AND column_default IS NULL`)
	assert.ElementsMatch(t, []string{
		"product_category.sort_order_v2", "product_tenant_usage.product_count_v2",
		"product_tsl_version.row_bytes_v2", "product_tsl_version.column_count_v2",
		"product_tsl_ledger.row_bytes_v2", "product_tsl_ledger.column_count_v2",
	}, cols)
	var unchanged bool
	require.NoError(t, e.adminRow(t, `SELECT
  (SELECT count(*) FROM product_category WHERE sort_order_v2 IS NULL) = 10
  AND (SELECT product_count = 0 AND product_count_v2 IS NULL FROM product_tenant_usage WHERE tenant_id = $1)
  AND (SELECT row_bytes = 8 AND column_count = 4 AND row_bytes_v2 IS NULL AND column_count_v2 IS NULL
       FROM product_tsl_version WHERE tenant_id = $1)
  AND (SELECT row_bytes = 8 AND column_count = 4 AND row_bytes_v2 IS NULL AND column_count_v2 IS NULL
       FROM product_tsl_ledger WHERE tenant_id = $1)`, tenant).Scan(&unchanged))
	require.True(t, unchanged)
	require.NoError(t, e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		c, err := e.categories.GetCategory(ctx, seedEnvironment, biz.LockNone)
		require.NoError(t, err)
		assert.Equal(t, int32(10), c.SortOrder, "旧迁移写入的品类仍按原列读取")
		return e.usage.AddProduct(ctx, tenant, 1, tmQuota)
	}))
	var count int64
	require.NoError(t, e.adminRow(t, "SELECT product_count_v2 FROM product_tenant_usage WHERE tenant_id = $1", tenant).
		Scan(&count))
	assert.Equal(t, int64(1), count, "首次修改补齐原本为空的新列")
}

func TestCategorySortOrderDualWrite(t *testing.T) {
	e := newRepoEnv(t)
	platform := biz.PlatformTenantID
	var created *biz.Category
	require.NoError(t, e.tx.InTx(t.Context(), platform, func(ctx context.Context) error {
		var err error
		created, err = e.categories.InsertCategory(ctx, &biz.Category{Code: "pump_sort", DisplayName: "水泵", SortOrder: 100000})
		return err
	}))
	check := func(want int64) {
		t.Helper()
		var a, b int64
		require.NoError(t, e.adminRow(t, "SELECT sort_order, sort_order_v2 FROM product_category WHERE id = $1",
			created.ID).Scan(&a, &b))
		assert.Equal(t, [2]int64{want, want}, [2]int64{a, b})
	}
	check(100000)
	execAs(t, e, platform, "UPDATE product_category SET sort_order = 0 WHERE id = ?", created.ID)
	require.NoError(t, e.tx.InTx(t.Context(), platform, func(ctx context.Context) error {
		c, err := e.categories.GetCategory(ctx, created.ID, biz.LockUpdate)
		require.NoError(t, err)
		assert.Zero(t, c.SortOrder, "旧实例刚写入的排序值优先")
		c.DisplayName = "改名"
		_, err = e.categories.UpdateCategory(ctx, c)
		return err
	}))
	check(0)
	execAs(t, e, platform, "UPDATE product_category SET sort_order = 11 WHERE id = ?", created.ID)
	require.NoError(t, e.tx.InTx(t.Context(), platform, func(ctx context.Context) error {
		return e.categories.SoftDeleteCategory(ctx, created.ID)
	}))
	check(11)
}

// TestProductCountDualWrite 用旧实例单写制造新旧列差异，核对配额、回滚和 RLS。
func TestProductCountDualWrite(t *testing.T) {
	e := newRepoEnv(t)
	tenant := idgen.New()
	quota := biz.Quota{ProductsPerTenant: 3, TSLBytesPerTenant: 100}
	add := func(n int64) error {
		return e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
			return e.usage.AddProduct(ctx, tenant, n, quota)
		})
	}
	remove := func() error {
		return e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
			return e.usage.RemoveProduct(ctx, tenant)
		})
	}
	legacy := func(count int64) {
		t.Helper()
		execAs(t, e, tenant, "UPDATE product_tenant_usage SET product_count = ? WHERE tenant_id = ?", count, tenant)
	}
	check := func(old, expanded, bytes int64) {
		t.Helper()
		var a, b, c int64
		require.NoError(t, e.adminRow(t,
			"SELECT product_count, product_count_v2, tsl_bytes FROM product_tenant_usage WHERE tenant_id = $1",
			tenant).Scan(&a, &b, &c))
		assert.Equal(t, [3]int64{old, expanded, bytes}, [3]int64{a, b, c})
	}
	require.NoError(t, add(10))
	check(1, 1, 10)
	legacy(3)
	require.ErrorIs(t, add(1), biz.ErrQuotaExceeded)
	check(3, 1, 10)
	require.NoError(t, remove())
	check(2, 2, 10)
	legacy(0)
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(remove()))
	require.ErrorIs(t, add(100), biz.ErrQuotaExceeded)
	check(0, 2, 10)
	require.NoError(t, add(1))
	check(1, 1, 11)
	// 只调整存储字节数时也应从原列恢复同步。
	for _, tc := range []struct{ count, delta, bytes int64 }{{3, 1, 12}, {2, -1, 11}} {
		legacy(tc.count)
		require.NoError(t, e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
			return e.usage.AdjustTSLBytes(ctx, tenant, tc.delta, quota.TSLBytesPerTenant)
		}))
		check(tc.count, tc.count, tc.bytes)
	}
	require.NoError(t, e.tx.InTx(t.Context(), idgen.New(), func(ctx context.Context) error {
		res := e.db.App.Conn(ctx).Exec("UPDATE product_tenant_usage SET product_count_v2 = 0")
		assert.Zero(t, res.RowsAffected, "省略租户条件也不能改写其他租户的新列")
		return res.Error
	}))
	check(2, 2, 11)
}

// TestThingModelBudgetDualWrite 验证旧版发布仍可读，新版发布时同步台账预算并写入不可变版本。
func TestThingModelBudgetDualWrite(t *testing.T) {
	e := newTMEnv(t, tmQuota)
	tenant := idgen.New()
	p := e.create(t, newProduct(tenant, "水泵"), emptyDoc(t))
	ledger := func(oldBytes, oldColumns, newBytes, newColumns int64) {
		t.Helper()
		var a, b, c, d int64
		require.NoError(t, e.adminRow(t, `SELECT row_bytes, column_count, row_bytes_v2, column_count_v2
FROM product_tsl_ledger WHERE product_id = $1`, p.ID).Scan(&a, &b, &c, &d))
		assert.Equal(t, [4]int64{oldBytes, oldColumns, newBytes, newColumns}, [4]int64{a, b, c, d})
	}
	ledger(8, 4, 8, 4)

	first := props("temperature")
	doc := docOf(t, first)
	l1 := planNext(t, &tsl.Ledger{}, first, nil)
	raw, err := l1.MarshalJSON()
	require.NoError(t, err)
	// 模拟滚动升级期间仍在服务的旧副本，发布 1 号版本时不认识扩展列。
	require.NoError(t, e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		tx := e.db.App.Conn(ctx)
		if err := tx.Exec(`UPDATE product_tsl_ledger SET version = 1, ledger = ?, row_bytes = 16, column_count = 5
WHERE tenant_id = ? AND product_id = ?`, string(raw), tenant, p.ID).Error; err != nil {
			return err
		}
		return tx.Exec(`INSERT INTO product_tsl_version
(id, tenant_id, product_id, version, content, content_sha256, row_bytes, column_count, charged_bytes, created_by, updated_by)
VALUES (?, ?, ?, 1, ?, ?, 16, 5, 100, 'old', 'old')`, idgen.New(), tenant, p.ID, string(doc.Content), doc.SHA256).Error
	}))
	ledger(16, 5, 8, 4)
	second := props("temperature", "pressure")
	require.NoError(t, e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		v, err := e.repo.GetVersionByNumber(ctx, tenant, p.ID, 1, true)
		require.NoError(t, err)
		assert.Equal(t, [2]int{16, 5}, [2]int{v.RowBytes, v.ColumnCount})
		l, err := e.repo.GetLedger(ctx, tenant, p.ID)
		require.NoError(t, err)
		next := planNext(t, l, second, first)
		require.NoError(t, e.repo.SaveLedger(ctx, tenant, p.ID, next))
		_, err = e.repo.InsertVersion(ctx, &biz.ThingModelVersion{
			ID: idgen.New(), TenantID: tenant, ProductID: p.ID, Version: 2, Doc: docOf(t, second),
			RowBytes: next.RowBytes(), ColumnCount: 1 + len(next.Columns()) + tsl.TagColumns, ChargedBytes: 200,
		})
		return err
	}))
	ledger(24, 6, 24, 6)
	var matched int
	require.NoError(t, e.adminRow(t, `SELECT count(*) FROM product_tsl_version WHERE product_id = $1 AND (
    (version = 1 AND row_bytes = 16 AND column_count = 5 AND row_bytes_v2 IS NULL AND column_count_v2 IS NULL)
 OR (version = 2 AND row_bytes = 24 AND row_bytes_v2 = 24 AND column_count = 6 AND column_count_v2 = 6))`,
		p.ID).Scan(&matched))
	assert.Equal(t, 2, matched, "历史版本不变，新版本双写")
	require.NoError(t, e.tx.InSnapshot(t.Context(), idgen.New(), func(ctx context.Context) error {
		var visible int
		err := e.db.App.Conn(ctx).Raw(`SELECT (SELECT count(row_bytes_v2) FROM product_tsl_version)
+ (SELECT count(column_count_v2) FROM product_tsl_ledger)`).Row().Scan(&visible)
		assert.Zero(t, visible, "其他租户无法读取新列")
		return err
	}))
}
