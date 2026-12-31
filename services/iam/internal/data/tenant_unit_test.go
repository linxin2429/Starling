package data

import (
	"context"
	"database/sql/driver"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/db/dbtest"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// 租户仓储的驱动错误被包装为带操作说明的 INTERNAL 错误；必须在事务内调用的方法在事务外直接报错。
func TestTenantRepoWrapsDriverErrors(t *testing.T) {
	t.Parallel()
	d, pool, boom := failingData(t)
	repo := NewTenantRepo(d)
	id := idgen.New()
	name := "n"
	ops := map[string]func(ctx context.Context) error{
		"创建租户": func(ctx context.Context) error {
			return repo.InsertTenant(ctx, &biz.Tenant{ID: id, Code: "acme", StorageTier: biz.StorageTierD30})
		},
		"创建租户设置": func(ctx context.Context) error {
			return repo.InsertTenantSetting(ctx, id, idgen.New(), &biz.SecurityPolicy{})
		},
		"锁定租户": func(ctx context.Context) error { _, err := repo.LockTenantRow(ctx, id); return err },
		"更新租户": func(ctx context.Context) error {
			_, err := repo.UpdateTenant(ctx, id, biz.TenantPatch{
				DisplayName: &name, FeatureOverrides: &map[string]bool{"open_api": true},
			})
			return err
		},
		"停用租户": func(ctx context.Context) error { _, err := repo.MarkTenantDisabled(ctx, id, testStart); return err },
		"启用租户": func(ctx context.Context) error { _, err := repo.MarkTenantEnabled(ctx, id); return err },
		"列出租户": func(ctx context.Context) error { _, err := repo.ListTenants(ctx, listing.Query{}); return err },
		"统计租户": func(ctx context.Context) error { _, err := repo.CountTenants(ctx, nil); return err },
	}
	for op, fn := range ops {
		var inner error
		err := pool.InTx(db.WithTenant(t.Context(), id.String()), func(ctx context.Context) error {
			inner = fn(ctx)
			return inner
		})
		require.Error(t, err, op)
		require.ErrorIs(t, inner, boom, op)
		assert.Contains(t, inner.Error(), op)
		assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(inner), op)

		require.ErrorIs(t, fn(t.Context()), errNotInTx, op)
	}

	_, err := repo.ListTenantStates(t.Context(), uuid.Nil, 10)
	require.ErrorIs(t, err, boom, "ListTenantStates 可在事务外调用")
	assert.Contains(t, err.Error(), "列出租户状态")
	_, err = repo.BatchQuotaInputs(t.Context(), []uuid.UUID{id})
	require.ErrorIs(t, err, boom)
}

func TestTenantQuotaOverrideRead(t *testing.T) {
	t.Parallel()
	for _, raw := range []string{
		"{", `{"apps_per_tenant":null}`, `{"apps_per_tenant":-1}`, `{"rules_per_tenant":1.5}`,
		`{"rules_per_tenant":"1"}`, `{"sub_devices_per_gateway":1501}`,
	} {
		row := &tenantModel{QuotaOverrides: []byte(raw), StorageTier: "d30"}
		_, err := tenantFromRow(t.Context(), row)
		require.Error(t, err, raw)
	}
	row := &tenantModel{QuotaOverrides: []byte(`{"future":{},"users_per_tenant":42}`)}
	got, err := readQuotaOverrides(t.Context(), row)
	require.NoError(t, err)
	require.Equal(t, map[string]int64{"users_per_tenant": 42}, got)
}

// 功能覆盖以 JSON 对象文本写入：nil 写为 {}（满足 ck_tenant_feature_overrides）。
func TestTenantEncodeOverrides(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		in   map[string]bool
		want string
	}{
		{nil, "{}"},
		{map[string]bool{}, "{}"},
		{map[string]bool{"open_api": false, "totp": true}, `{"open_api":false,"totp":true}`},
	} {
		got, err := encodeOverrides(c.in)
		require.NoError(t, err)
		assert.Equal(t, c.want, got)
	}
}

// fakeTenantRepo 返回基于假驱动的租户仓储与在事务内执行的入口。
func fakeTenantRepo(t *testing.T) (*TenantRepo, *dbtest.Driver, func(fn func(ctx context.Context) error) error) {
	t.Helper()
	fake := dbtest.New()
	fake.On(`set_config`)
	pool, err := db.FromSQLDB(fake.Open(), db.Config{})
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	run := func(fn func(ctx context.Context) error) error {
		return pool.InTx(db.WithTenant(t.Context(), idgen.NewString()), fn)
	}
	return NewTenantRepo(New(pool, clock.NewFake(testStart), idgen.V7{})), fake, run
}

// 读出的档位非法、未登记的过滤或排序字段、更新 0 行时报错而不是返回半成品。
func TestTenantRepoRowErrors(t *testing.T) {
	t.Parallel()
	id := idgen.New()
	badRow := []driver.Value{
		id.String(), "acme", "Acme", "active", "basic", "d7", []byte("{}"), false, nil, nil, int64(1), int64(1), testStart,
		testStart, "s", "s", []byte("{}"),
	}

	repo, fake, run := fakeTenantRepo(t)
	fake.On(`FROM "tenant_setting"`).Return(versionColumns, []driver.Value{id.String(), int64(1), int64(1), int64(0), int64(1)})
	fake.On(`FROM "tenant"`).Return(tenantColumns, badRow)
	err := run(func(ctx context.Context) error { _, err := repo.LockTenantRow(ctx, id); return err })
	require.ErrorContains(t, err, "存储档位")
	err = run(func(ctx context.Context) error { _, err := repo.ListTenants(ctx, listing.Query{}); return err })
	require.ErrorContains(t, err, "存储档位")

	repo, fake, _ = fakeTenantRepo(t)
	fake.On(`FROM "tenant"`).Return([]string{"id", "state", "storage_tier", "revision"},
		[]driver.Value{id.String(), "active", "d7", int64(1)})
	_, err = repo.ListTenantStates(t.Context(), uuid.Nil, 10)
	require.ErrorContains(t, err, "存储档位")

	repo, fake, run = fakeTenantRepo(t)
	fake.On(`FROM "tenant"`).Return(tenantColumns)
	err = run(func(ctx context.Context) error { _, err := repo.LockTenantRow(ctx, id); return err })
	require.ErrorIs(t, err, biz.ErrTenantNotFound, "锁定不存在的租户")
	assert.Equal(t, id.String(), errorx.From(err).Metadata()["tenant_id"])

	repo, fake, run = fakeTenantRepo(t)
	fake.On(`^UPDATE "tenant"`).Return(tenantColumns).Affect(0)
	err = run(func(ctx context.Context) error { _, err := repo.MarkTenantEnabled(ctx, id); return err })
	require.ErrorIs(t, err, biz.ErrTenantNotFound, "更新 0 行")

	repo, _, run = fakeTenantRepo(t)
	for name, q := range map[string]listing.Query{
		"filter":   {Filter: []listing.FilterCondition{{Field: "storage_tier", Op: listing.OpEq, Value: "d30"}}},
		"order_by": {OrderBy: []listing.OrderField{{Field: "display_name"}}},
	} {
		err = run(func(ctx context.Context) error { _, err := repo.ListTenants(ctx, q); return err })
		assert.Contains(t, errorx.From(err).Metadata(), "field."+name, name)
	}
	err = run(func(ctx context.Context) error {
		_, err := repo.CountTenants(ctx, []listing.FilterCondition{{Field: "state", Op: listing.OpEq, Value: "BAD"}})
		return err
	})
	assert.Contains(t, errorx.From(err).Metadata(), "field.filter")
}
