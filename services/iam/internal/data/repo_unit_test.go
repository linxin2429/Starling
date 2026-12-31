package data

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/db/dbtest"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// 仓储的 SQL 由集成测试在真实库上验证；这里用假驱动覆盖驱动错误的翻译分支（PG-47）。

var testStart = time.Date(2026, 11, 15, 8, 0, 0, 0, time.UTC)

// failingData 返回所有业务语句都失败的数据层（设置租户上下文的语句照常成功）。
func failingData(t *testing.T) (*Data, *db.DB, error) {
	t.Helper()
	fake := dbtest.New()
	fake.On(`set_config`)
	boom := errors.New("connection reset")
	fake.On(`.`).Fail(boom)
	pool, err := db.FromSQLDB(fake.Open(), db.Config{AllowPlatform: true})
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return New(pool, clock.NewFake(testStart), idgen.V7{}), pool, boom
}

func TestRepositoriesWrapDriverErrors(t *testing.T) {
	t.Parallel()
	d, pool, boom := failingData(t)
	tenant, id := idgen.New(), idgen.New()
	roles, versions, revoker := NewBuiltinRoleRepo(d), NewVersionRepo(d), NewRevokerRepo(d)
	tenants, policies := NewTenantReader(d), NewPolicyReader(d)
	dek, err := NewDEKStore(pool, pool, clock.NewFake(testStart), idgen.V7{})
	require.NoError(t, err)
	ops := map[string]func(ctx context.Context) error{
		"读取内置角色": func(ctx context.Context) error { _, err := roles.ListBuiltinRoles(ctx, tenant); return err },
		"创建内置角色": func(ctx context.Context) error {
			return roles.InsertBuiltinRole(ctx, tenant, biz.NewBuiltinRole{ID: id, Code: "x"})
		},
		"更新内置角色": func(ctx context.Context) error {
			return roles.UpdateBuiltinRole(ctx, tenant, id, "n", "", biz.DataScopeAll)
		},
		"删除角色权限": func(ctx context.Context) error { return roles.ReplaceRolePermissions(ctx, tenant, id, nil) },
		"记录目录版本": func(ctx context.Context) error { return roles.SetCatalogVersion(ctx, tenant, 1) },
		"锁定租户设置": func(ctx context.Context) error { _, err := versions.LockTenantSetting(ctx, tenant); return err },
		"递增权限版本": func(ctx context.Context) error { _, err := versions.BumpPermVersion(ctx, tenant); return err },
		"递增部门树版本": func(ctx context.Context) error {
			_, err := versions.BumpOrgTreeVersion(ctx, tenant)
			return err
		},
		"递增用户授权版本": func(ctx context.Context) error {
			_, err := versions.BumpUserAuthzVersion(ctx, tenant, id)
			return err
		},
		"读取角色": func(ctx context.Context) error {
			_, err := versions.RolePermissionsByCode(ctx, tenant, "x")
			return err
		},
		"吊销用户会话": func(ctx context.Context) error {
			_, err := revoker.RevokeUserSessions(ctx, tenant, id, "r", uuid.Nil)
			return err
		},
		"吊销会话": func(ctx context.Context) error {
			_, err := revoker.RevokeSessions(ctx, tenant, id, []uuid.UUID{id}, "r")
			return err
		},
		"禁用负责人的应用": func(ctx context.Context) error { _, err := revoker.DisableAppsByOwner(ctx, tenant, id); return err },
		"读取负责人的应用": func(ctx context.Context) error { _, err := revoker.ListAppsByOwner(ctx, tenant, id); return err },
		"读取租户":     func(ctx context.Context) error { _, err := tenants.GetTenant(ctx, tenant); return err },
		"按编码读取租户":  func(ctx context.Context) error { _, err := tenants.GetTenantByCode(ctx, "x"); return err },
		"遍历租户":     func(ctx context.Context) error { _, err := tenants.ListTenantIDs(ctx, uuid.Nil, 10); return err },
		"读取安全策略":   func(ctx context.Context) error { _, err := policies.GetSecurityPolicy(ctx, tenant); return err },
		"读取当前 DEK": func(ctx context.Context) error { _, err := dek.Current(ctx, tenant.String()); return err },
		"读取 DEK":   func(ctx context.Context) error { _, err := dek.Get(ctx, tenant.String(), 1); return err },
		"更新 DEK": func(ctx context.Context) error {
			return dek.UpdateWrapped(ctx, tenant.String(), 1, []byte{1}, 1)
		},
		"列出待重新包装的 DEK": func(ctx context.Context) error { _, err := dek.ListStale(ctx, 1, 10); return err },
	}
	for op, fn := range ops {
		err := fn(db.WithTenant(t.Context(), tenant.String()))
		require.Error(t, err, op)
		require.ErrorIs(t, err, boom, op)
		assert.Contains(t, err.Error(), op)
		assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err), op)
	}
}

// 读取到的行不合法时报错，而不是返回半成品。
func TestTenantFromRowInvalid(t *testing.T) {
	t.Parallel()
	_, err := tenantFromRow(t.Context(), &tenantModel{StorageTier: "d7"})
	require.ErrorContains(t, err, "存储档位")
	_, err = tenantFromRow(t.Context(), &tenantModel{StorageTier: "d30", FeatureOverrides: []byte("{")})
	require.ErrorContains(t, err, "功能覆盖")
}

// 写入的行数与期望不一致时报错。
func TestReplaceRolePermissionsRowCount(t *testing.T) {
	t.Parallel()
	fake := dbtest.New()
	fake.On(`^INSERT INTO "role_permission"`).Affect(1)
	pool, err := db.FromSQLDB(fake.Open(), db.Config{})
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	repo := NewBuiltinRoleRepo(New(pool, clock.NewFake(testStart), idgen.V7{}))
	err = repo.ReplaceRolePermissions(t.Context(), idgen.New(), idgen.New(), []string{"a:b:c", "a:b:d"})
	require.ErrorContains(t, err, "期望 2 行，实际 1 行")
	calls := fake.Calls()
	require.Len(t, calls, 2)
	assert.Contains(t, calls[0].SQL, `DELETE FROM "role_permission"`)
	assert.Len(t, calls[1].Args, 16, "一条多值 INSERT 写入两行")
}
