package data

import (
	"context"
	"database/sql/driver"
	"strings"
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

// 角色仓储的驱动错误在事务内被包装为带操作说明的 INTERNAL 错误；事务外调用直接报错。
func TestRoleRepoWrapsDriverErrors(t *testing.T) {
	t.Parallel()
	d, pool, boom := failingData(t)
	repo := NewRoleRepo(d)
	tenant, id := idgen.New(), idgen.New()
	name := "n"
	perms := []string{"a:b:c"}
	ops := map[string]func(ctx context.Context) error{
		"读取角色": func(ctx context.Context) error { _, err := repo.GetRole(ctx, tenant, id, biz.LockUpdate); return err },
		"批量读取角色": func(ctx context.Context) error {
			_, err := repo.GetRoles(ctx, tenant, []uuid.UUID{id}, biz.LockKeyShare)
			return err
		},
		"按编码读取角色": func(ctx context.Context) error {
			_, err := repo.GetRolesByCodes(ctx, tenant, []string{"x"})
			return err
		},
		"列出角色": func(ctx context.Context) error { _, err := repo.ListRoles(ctx, tenant, listing.Query{}); return err },
		"统计角色": func(ctx context.Context) error { _, err := repo.CountRoles(ctx, tenant, nil); return err },
		"创建角色": func(ctx context.Context) error {
			return repo.InsertRole(ctx, &biz.Role{ID: id, TenantID: tenant, Code: "x", DataScope: biz.DataScopeAll})
		},
		"更新角色": func(ctx context.Context) error {
			_, err := repo.UpdateRole(ctx, tenant, id, biz.RolePatch{DisplayName: &name, Permissions: &perms})
			return err
		},
		"删除角色":      func(ctx context.Context) error { return repo.DeleteRole(ctx, tenant, id) },
		"判断角色是否被绑定": func(ctx context.Context) error { _, err := repo.RoleInUse(ctx, tenant, id); return err },
		"读取角色被授予者的部门": func(ctx context.Context) error {
			_, err := repo.RoleGranteeDepartments(ctx, tenant, id)
			return err
		},
		"读取主体的角色": func(ctx context.Context) error {
			_, err := repo.SubjectRoles(ctx, tenant, biz.SubjectUser, id)
			return err
		},
		"批量读取主体的角色": func(ctx context.Context) error {
			_, err := repo.SubjectRoleIDs(ctx, tenant, biz.SubjectUser, []uuid.UUID{id})
			return err
		},
		"写入角色绑定": func(ctx context.Context) error {
			return repo.InsertSubjectBindings(ctx, tenant, biz.SubjectApp, map[uuid.UUID][]uuid.UUID{id: {id}})
		},
		"读取主体的角色绑定": func(ctx context.Context) error {
			_, _, err := repo.ReplaceSubjectRoles(ctx, tenant, biz.SubjectUser, id, []uuid.UUID{id})
			return err
		},
		"删除主体的角色绑定": func(ctx context.Context) error {
			_, err := repo.DeleteSubjectBindings(ctx, tenant, biz.SubjectUser, id)
			return err
		},
	}
	for op, fn := range ops {
		var inner error
		err := pool.InTx(db.WithTenant(t.Context(), tenant.String()), func(ctx context.Context) error {
			inner = fn(ctx)
			return inner
		})
		require.Error(t, err, op)
		require.ErrorIs(t, inner, boom, op)
		assert.Contains(t, inner.Error(), op)
		assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(inner), op)

		require.ErrorIs(t, fn(t.Context()), errNotInTx, op)
	}
}

// fakeRoleRepo 返回基于假驱动的角色仓储与在事务内执行的入口。
func fakeRoleRepo(t *testing.T) (*RoleRepo, *dbtest.Driver, func(fn func(ctx context.Context) error) error) {
	t.Helper()
	fake := dbtest.New()
	fake.On(`set_config`)
	pool, err := db.FromSQLDB(fake.Open(), db.Config{})
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	tenant := idgen.New()
	run := func(fn func(ctx context.Context) error) error {
		return pool.InTx(db.WithTenant(t.Context(), tenant.String()), fn)
	}
	return NewRoleRepo(New(pool, clock.NewFake(testStart), idgen.V7{})), fake, run
}

// 子表写入、后续读取等第二步失败时同样报告操作说明；行数不符、存储值非法时报错而不是返回半成品。
func TestRoleRepoSecondStepFailures(t *testing.T) {
	t.Parallel()
	id := idgen.New()
	roleRow := []driver.Value{
		id.String(), idgen.NewString(), "c", "n", "", nil, "all", int64(1), testStart, testStart, "s", "s",
	}
	cases := map[string]struct {
		setup func(fake *dbtest.Driver)
		call  func(ctx context.Context, repo *RoleRepo) error
		want  string
		// field 非空时还要求错误带 field.<field> 元数据（参数校验错误）。
		field string
	}{
		"权限读取失败": {
			setup: func(fake *dbtest.Driver) {
				fake.On(`^SELECT .* FROM "role" `).Return(roleColumns, roleRow)
				fake.On(`FROM "role_permission"`).Fail(errFake)
			},
			call: func(ctx context.Context, repo *RoleRepo) error {
				_, err := repo.GetRole(ctx, idgen.New(), id, biz.LockNone)
				return err
			},
			want: "读取角色权限",
		},
		"自定义部门读取失败": {
			setup: func(fake *dbtest.Driver) {
				fake.On(`^SELECT .* FROM "role" `).Return(roleColumns, roleRow)
				fake.On(`FROM "role_permission"`).Return([]string{"role_id", "permission"})
				fake.On(`FROM "role_department"`).Fail(errFake)
			},
			call: func(ctx context.Context, repo *RoleRepo) error {
				_, err := repo.GetRoles(ctx, idgen.New(), []uuid.UUID{id}, biz.LockNone)
				return err
			},
			want: "读取角色自定义部门",
		},
		"数据范围非法": {
			setup: func(fake *dbtest.Driver) {
				bad := append([]driver.Value(nil), roleRow...)
				bad[6] = "everything"
				fake.On(`^SELECT .* FROM "role" `).Return(roleColumns, bad)
			},
			call: func(ctx context.Context, repo *RoleRepo) error {
				_, err := repo.GetRolesByCodes(ctx, idgen.New(), []string{"c"})
				return err
			},
			want: "数据范围",
		},
		"权限写入行数不符": {
			setup: func(fake *dbtest.Driver) {
				fake.On(`^INSERT INTO "role" `).Affect(1)
				fake.On(`^INSERT INTO "role_permission"`).Affect(1)
			},
			call: func(ctx context.Context, repo *RoleRepo) error {
				return repo.InsertRole(ctx, &biz.Role{ID: id, Code: "c", Permissions: []string{"a:b:c", "a:b:d"}})
			},
			want: "期望 2 行，实际 1 行",
		},
		"自定义部门写入失败": {
			setup: func(fake *dbtest.Driver) {
				fake.On(`^INSERT INTO "role" `).Affect(1)
				fake.On(`^INSERT INTO "role_department"`).Fail(errFake)
			},
			call: func(ctx context.Context, repo *RoleRepo) error {
				return repo.InsertRole(ctx, &biz.Role{ID: id, Code: "c", CustomDepartmentIDs: []uuid.UUID{id}})
			},
			want: "写入角色自定义部门",
		},
		"更新时删除旧权限失败": {
			setup: func(fake *dbtest.Driver) {
				fake.On(`^UPDATE "role"`).Return(roleColumns, roleRow)
				fake.On(`^SELECT .* FROM "role_permission"`).Return([]string{"role_id", "permission"},
					[]driver.Value{id.String(), "old"})
				fake.On(`^SELECT .* FROM "role_department"`).Return([]string{"role_id", "department_id"})
				fake.On(`^DELETE FROM "role_permission"`).Fail(errFake)
			},
			call: func(ctx context.Context, repo *RoleRepo) error {
				perms := []string{"new"}
				_, err := repo.UpdateRole(ctx, idgen.New(), id, biz.RolePatch{Permissions: &perms})
				return err
			},
			want: "删除角色权限",
		},
		"更新时写入自定义部门失败": {
			setup: func(fake *dbtest.Driver) {
				fake.On(`^UPDATE "role"`).Return(roleColumns, roleRow)
				fake.On(`FROM "role_permission"`).Return([]string{"role_id", "permission"})
				fake.On(`FROM "role_department"`).Return([]string{"role_id", "department_id"})
				fake.On(`^INSERT INTO "role_department"`).Fail(errFake)
			},
			call: func(ctx context.Context, repo *RoleRepo) error {
				depts := []uuid.UUID{id}
				_, err := repo.UpdateRole(ctx, idgen.New(), id, biz.RolePatch{CustomDepartmentIDs: &depts})
				return err
			},
			want: "写入角色自定义部门",
		},
		"删除角色权限失败": {
			setup: func(fake *dbtest.Driver) {
				fake.On(`^DELETE FROM "role" `).Affect(1)
				fake.On(`^DELETE FROM "role_permission"`).Fail(errFake)
			},
			call: func(ctx context.Context, repo *RoleRepo) error { return repo.DeleteRole(ctx, idgen.New(), id) },
			want: "删除角色权限",
		},
		"删除角色自定义部门失败": {
			setup: func(fake *dbtest.Driver) {
				fake.On(`^DELETE FROM "role" `).Affect(1)
				fake.On(`^DELETE FROM "role_permission"`).Affect(0)
				fake.On(`^DELETE FROM "role_department"`).Fail(errFake)
			},
			call: func(ctx context.Context, repo *RoleRepo) error { return repo.DeleteRole(ctx, idgen.New(), id) },
			want: "删除角色自定义部门",
		},
		"替换绑定时删除失败": {
			setup: func(fake *dbtest.Driver) {
				fake.On(`^SELECT "role_id" FROM "role_binding"`).Return([]string{"role_id"}, []driver.Value{id.String()})
				fake.On(`^DELETE FROM "role_binding"`).Fail(errFake)
			},
			call: func(ctx context.Context, repo *RoleRepo) error {
				_, _, err := repo.ReplaceSubjectRoles(ctx, idgen.New(), biz.SubjectUser, id, nil)
				return err
			},
			want: "删除角色绑定",
		},
		"替换绑定时写入失败": {
			setup: func(fake *dbtest.Driver) {
				fake.On(`^SELECT "role_id" FROM "role_binding"`).Return([]string{"role_id"})
				fake.On(`^INSERT INTO "role_binding"`).Fail(errFake)
			},
			call: func(ctx context.Context, repo *RoleRepo) error {
				_, _, err := repo.ReplaceSubjectRoles(ctx, idgen.New(), biz.SubjectUser, id, []uuid.UUID{id})
				return err
			},
			want: "写入角色绑定",
		},
		"列表排序字段非法": {
			setup: func(*dbtest.Driver) {},
			call: func(ctx context.Context, repo *RoleRepo) error {
				_, err := repo.ListRoles(ctx, idgen.New(), listing.Query{OrderBy: []listing.OrderField{{Field: "x"}}})
				return err
			},
			want: "请求参数校验失败", field: "order_by",
		},
		"列表过滤字段非法": {
			setup: func(*dbtest.Driver) {},
			call: func(ctx context.Context, repo *RoleRepo) error {
				_, err := repo.ListRoles(ctx, idgen.New(), listing.Query{Filter: []listing.FilterCondition{{Field: "x"}}})
				return err
			},
			want: "请求参数校验失败", field: "filter",
		},
		"统计过滤字段非法": {
			setup: func(*dbtest.Driver) {},
			call: func(ctx context.Context, repo *RoleRepo) error {
				_, err := repo.CountRoles(ctx, idgen.New(), []listing.FilterCondition{{Field: "x"}})
				return err
			},
			want: "请求参数校验失败", field: "filter",
		},
		"批量加锁模式非法": {
			setup: func(*dbtest.Driver) {},
			call: func(ctx context.Context, repo *RoleRepo) error {
				_, err := repo.GetRoles(ctx, idgen.New(), []uuid.UUID{id}, biz.LockMode(42))
				return err
			},
			want: "未知的行锁模式",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			repo, fake, run := fakeRoleRepo(t)
			tc.setup(fake)
			err := run(func(ctx context.Context) error { return tc.call(ctx, repo) })
			require.Error(t, err)
			require.ErrorContains(t, err, tc.want)
			if tc.field != "" {
				assert.Contains(t, errorx.From(err).Metadata(), "field."+tc.field)
			}
		})
	}
}

var errFake = errorx.Internal("FAKE", "fake")

func TestRoleDiffSet(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		have, want, added, removed []string
	}{
		"全部新增":   {want: []string{"b", "a", "a"}, added: []string{"a", "b"}},
		"全部移除":   {have: []string{"b", "a"}, removed: []string{"a", "b"}},
		"交错":     {have: []string{"a", "c", "e"}, want: []string{"b", "c", "d", "f"}, added: []string{"b", "d", "f"}, removed: []string{"a", "e"}},
		"无变化":    {have: []string{"x", "y"}, want: []string{"y", "x"}},
		"两边都为空":  {},
		"新增在末尾":  {have: []string{"a"}, want: []string{"a", "z"}, added: []string{"z"}},
		"移除在末尾":  {have: []string{"a", "z"}, want: []string{"a"}, removed: []string{"z"}},
		"重复的已有值": {have: []string{"a", "a"}, want: []string{"a"}},
	}
	for name, tc := range cases {
		added, removed := roleDiffSet(tc.have, tc.want, strings.Compare)
		assert.Equal(t, tc.added, added, name)
		assert.Equal(t, tc.removed, removed, name)
	}
}
