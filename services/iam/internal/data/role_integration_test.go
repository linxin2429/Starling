//go:build integration

package data_test

import (
	"bytes"
	"context"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

// roleFixture 是角色仓储测试的环境：一个租户与角色仓储。
type roleFixture struct {
	*env
	tenant uuid.UUID
	repo   *data.RoleRepo
}

func newRoleFixture(t *testing.T) *roleFixture {
	t.Helper()
	e := newEnv(t)
	return &roleFixture{env: e, tenant: e.d.CreateTenant(t, testutil.TenantSpec{}), repo: data.NewRoleRepo(e.data)}
}

// inTx 在租户事务内执行 fn 并要求成功。
func (f *roleFixture) inTx(t *testing.T, fn func(ctx context.Context)) {
	t.Helper()
	require.NoError(t, f.tx.InTx(t.Context(), f.tenant, func(ctx context.Context) error {
		fn(ctx)
		return nil
	}))
}

// txErr 在租户事务内执行 fn 并返回其错误（出错的语句会中止事务，因此单独开事务）。
func (f *roleFixture) txErr(t *testing.T, fn func(ctx context.Context) error) error {
	t.Helper()
	return f.tx.InTx(t.Context(), f.tenant, fn)
}

// customRole 构造一个由调用方填好全部字段的自定义角色。
func (f *roleFixture) customRole(code string, scope biz.DataScope, perms []string, depts []uuid.UUID) *biz.Role {
	return &biz.Role{
		ID: idgen.New(), TenantID: f.tenant, Code: code, DisplayName: "名称-" + code, Description: "描述",
		DataScope: scope, Permissions: perms, CustomDepartmentIDs: depts, Revision: 1,
		CreatedAt: testNow, UpdatedAt: testNow, CreatedBy: "user:creator", UpdatedBy: "user:creator",
	}
}

// insertRoles 在一个事务内写入角色。
func (f *roleFixture) insertRoles(t *testing.T, roles ...*biz.Role) {
	t.Helper()
	f.inTx(t, func(ctx context.Context) {
		for _, r := range roles {
			require.NoError(t, f.repo.InsertRole(ctx, r))
		}
	})
}

// insertUser 写入用户；dept 为 uuid.Nil 表示无部门。
func (f *roleFixture) insertUser(ctx context.Context, t *testing.T, dept uuid.UUID, deleted bool) uuid.UUID {
	t.Helper()
	id := idgen.New()
	var deptArg, deletedArg any
	if dept != uuid.Nil {
		deptArg = dept
	}
	if deleted {
		deletedArg = testNow
	}
	require.NoError(t, f.d.App.Conn(ctx).Exec(`INSERT INTO iam_user (id, tenant_id, username, password_hash,
password_updated_at, department_id, deleted_at, created_by, updated_by) VALUES (?, ?, ?, 'h', now(), ?, ?, 's', 's')`,
		id, f.tenant, "u"+idgen.Compact(id), deptArg, deletedArg).Error)
	return id
}

// insertApp 写入负责人为 owner 的应用。
func (f *roleFixture) insertApp(ctx context.Context, t *testing.T, owner uuid.UUID) uuid.UUID {
	t.Helper()
	id := idgen.New()
	require.NoError(t, f.d.App.Conn(ctx).Exec(`INSERT INTO app (id, tenant_id, display_name, owner_user_id, created_by,
updated_by) VALUES (?, ?, ?, ?, 's', 's')`, id, f.tenant, "a-"+idgen.Compact(id), owner).Error)
	return id
}

// countRows 返回 table 中属于 roleID 的记录数。
func (f *roleFixture) countRows(ctx context.Context, t *testing.T, table string, roleID uuid.UUID) int {
	t.Helper()
	var n int
	require.NoError(t, f.d.App.Conn(ctx).Raw("SELECT count(*) FROM "+table+" WHERE role_id = ?", roleID).Row().Scan(&n))
	return n
}

func roleSortedIDs(ids ...uuid.UUID) []uuid.UUID {
	out := slices.Clone(ids)
	slices.SortFunc(out, func(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) })
	return out
}

func roleIDs(roles []*biz.Role) []uuid.UUID {
	out := make([]uuid.UUID, len(roles))
	for i, r := range roles {
		out[i] = r.ID
	}
	return out
}

func roleCodes(roles []*biz.Role) []string {
	out := make([]string, len(roles))
	for i, r := range roles {
		out[i] = r.Code
	}
	return out
}

func TestRoleRepoInsertGetDelete(t *testing.T) {
	f := newRoleFixture(t)
	d1, d2 := idgen.New(), idgen.New()
	role := f.customRole("ops_viewer", biz.DataScopeCustom, []string{"iam:user:read", "iam:role:*", "a_b:c:d"},
		[]uuid.UUID{d2, d1})
	f.insertRoles(t, role)

	f.inTx(t, func(ctx context.Context) {
		for _, lock := range []biz.LockMode{biz.LockNone, biz.LockKeyShare, biz.LockShare, biz.LockUpdate} {
			got, err := f.repo.GetRole(ctx, f.tenant, role.ID, lock)
			require.NoError(t, err)
			want := role.Clone()
			want.Permissions = []string{"a_b:c:d", "iam:role:*", "iam:user:read"}
			want.CustomDepartmentIDs = roleSortedIDs(d1, d2)
			assert.Equal(t, want, got, "权限与自定义部门按字节升序")
			assert.False(t, got.Builtin())
		}
		missing := idgen.New()
		_, err := f.repo.GetRole(ctx, f.tenant, missing, biz.LockUpdate)
		require.ErrorIs(t, err, biz.ErrRoleNotFound)
		assert.Equal(t, missing.String(), errorx.From(err).Metadata()["role"])
		_, err = f.repo.GetRole(ctx, f.tenant, role.ID, biz.LockMode(99))
		require.ErrorContains(t, err, "未知的行锁模式")
	})

	err := f.txErr(t, func(ctx context.Context) error {
		return f.repo.InsertRole(ctx, f.customRole("ops_viewer", biz.DataScopeAll, nil, nil))
	})
	require.ErrorIs(t, err, biz.ErrRoleCodeDuplicated)
	assert.Equal(t, "ops_viewer", errorx.From(err).Metadata()["code"])

	f.inTx(t, func(ctx context.Context) {
		require.NoError(t, f.repo.DeleteRole(ctx, f.tenant, role.ID))
		_, err := f.repo.GetRole(ctx, f.tenant, role.ID, biz.LockNone)
		require.ErrorIs(t, err, biz.ErrRoleNotFound)
		assert.Zero(t, f.countRows(ctx, t, "role_permission", role.ID), "权限随角色删除")
		assert.Zero(t, f.countRows(ctx, t, "role_department", role.ID), "自定义部门随角色删除")
		require.ErrorIs(t, f.repo.DeleteRole(ctx, f.tenant, role.ID), biz.ErrRoleNotFound)
	})

	_, err = f.repo.GetRole(t.Context(), f.tenant, role.ID, biz.LockNone)
	require.Error(t, err, "必须在事务内调用")
}

func TestRoleRepoUpdate(t *testing.T) {
	f := newRoleFixture(t)
	d1, d2, d3 := idgen.New(), idgen.New(), idgen.New()
	role := f.customRole("auditor_x", biz.DataScopeCustom, []string{"a:b:c", "a:b:d"}, []uuid.UUID{d1, d2})
	f.insertRoles(t, role)
	later := testNow.Add(time.Hour)
	f.clk.Set(later)

	permID := func(ctx context.Context, perm string) uuid.UUID {
		var id uuid.UUID
		require.NoError(t, f.d.App.Conn(ctx).Raw("SELECT id FROM role_permission WHERE role_id = ? AND permission = ?",
			role.ID, perm).Row().Scan(&id))
		return id
	}

	f.inTx(t, func(ctx context.Context) {
		name := "新名称"
		got, err := f.repo.UpdateRole(ctx, f.tenant, role.ID, biz.RolePatch{DisplayName: &name})
		require.NoError(t, err)
		assert.Equal(t, name, got.DisplayName)
		assert.Equal(t, int64(2), got.Revision)
		assert.Equal(t, []string{"a:b:c", "a:b:d"}, got.Permissions, "未修改的权限保留")
		assert.Equal(t, roleSortedIDs(d1, d2), got.CustomDepartmentIDs)
		assert.True(t, later.Equal(got.UpdatedAt))
		assert.Equal(t, "system:iam", got.UpdatedBy)
		assert.Equal(t, "user:creator", got.CreatedBy)

		kept := permID(ctx, "a:b:c")
		desc, scope := "", biz.DataScopeDepartment
		perms, depts := []string{"x:y:z", "a:b:c", "x:y:z"}, []uuid.UUID{d3, d2}
		got, err = f.repo.UpdateRole(ctx, f.tenant, role.ID, biz.RolePatch{
			Description: &desc, DataScope: &scope, Permissions: &perms, CustomDepartmentIDs: &depts,
		})
		require.NoError(t, err)
		assert.Equal(t, int64(3), got.Revision)
		assert.Empty(t, got.Description)
		assert.Equal(t, biz.DataScopeDepartment, got.DataScope)
		assert.Equal(t, []string{"a:b:c", "x:y:z"}, got.Permissions, "整体替换并去重")
		assert.Equal(t, roleSortedIDs(d2, d3), got.CustomDepartmentIDs)
		assert.Equal(t, kept, permID(ctx, "a:b:c"), "差集更新：保留的记录不重建")
		reread, err := f.repo.GetRole(ctx, f.tenant, role.ID, biz.LockNone)
		require.NoError(t, err)
		assert.Equal(t, got, reread, "返回值与库中一致")

		empty, none := []string{}, []uuid.UUID{}
		got, err = f.repo.UpdateRole(ctx, f.tenant, role.ID, biz.RolePatch{Permissions: &empty, CustomDepartmentIDs: &none})
		require.NoError(t, err)
		assert.Empty(t, got.Permissions)
		assert.Empty(t, got.CustomDepartmentIDs)
		reread, err = f.repo.GetRole(ctx, f.tenant, role.ID, biz.LockNone)
		require.NoError(t, err)
		assert.Equal(t, got, reread, "清空后的返回值与库中一致")
		assert.Zero(t, f.countRows(ctx, t, "role_permission", role.ID))
		assert.Zero(t, f.countRows(ctx, t, "role_department", role.ID))

		_, err = f.repo.UpdateRole(ctx, f.tenant, idgen.New(), biz.RolePatch{DisplayName: &name})
		require.ErrorIs(t, err, biz.ErrRoleNotFound)
	})
}

func TestRoleRepoBatchReadsAndBuiltin(t *testing.T) {
	f := newRoleFixture(t)
	builtin := data.NewBuiltinRoleRepo(f.data)
	adminID := idgen.New()
	f.inTx(t, func(ctx context.Context) {
		require.NoError(t, builtin.InsertBuiltinRole(ctx, f.tenant, biz.NewBuiltinRole{
			ID: adminID, Code: biz.TemplateTenantAdmin, DisplayName: "系统管理员", DataScope: biz.DataScopeAll,
		}))
		require.NoError(t, builtin.ReplaceRolePermissions(ctx, f.tenant, adminID, []string{"iam:*:*", "*"}))
	})
	zeta := f.customRole("zeta", biz.DataScopeSelf, []string{"a:b:c"}, nil)
	alpha := f.customRole("alpha", biz.DataScopeCustom, nil, []uuid.UUID{idgen.New()})
	f.insertRoles(t, zeta, alpha)

	f.inTx(t, func(ctx context.Context) {
		got, err := f.repo.GetRolesByCodes(ctx, f.tenant, []string{"zeta", biz.TemplateTenantAdmin, "ghost", "alpha"})
		require.NoError(t, err)
		assert.Equal(t, []string{"alpha", "tenant_admin", "zeta"}, roleCodes(got), "按编码升序，不存在的省略")
		admin := got[1]
		assert.True(t, admin.Builtin())
		assert.Equal(t, biz.TemplateTenantAdmin, admin.TemplateCode)
		assert.Equal(t, []string{"*", "iam:*:*"}, admin.Permissions)
		assert.Empty(t, admin.CustomDepartmentIDs)
		assert.Equal(t, alpha.CustomDepartmentIDs, got[0].CustomDepartmentIDs)
		assert.Empty(t, got[0].Permissions)

		ids := []uuid.UUID{zeta.ID, idgen.New(), adminID, alpha.ID}
		for _, lock := range []biz.LockMode{biz.LockNone, biz.LockKeyShare, biz.LockUpdate} {
			got, err = f.repo.GetRoles(ctx, f.tenant, ids, lock)
			require.NoError(t, err)
			assert.Equal(t, roleSortedIDs(zeta.ID, adminID, alpha.ID), roleIDs(got), "按 ID 升序，不存在的省略")
		}
		got, err = f.repo.GetRoles(ctx, f.tenant, nil, biz.LockUpdate)
		require.NoError(t, err)
		assert.Empty(t, got)
		got, err = f.repo.GetRolesByCodes(ctx, f.tenant, nil)
		require.NoError(t, err)
		assert.Empty(t, got)
		_, err = f.repo.GetRoles(ctx, f.tenant, ids, biz.LockMode(-1))
		require.Error(t, err)
	})
}

func TestRoleRepoList(t *testing.T) {
	f := newRoleFixture(t)
	builtin := data.NewBuiltinRoleRepo(f.data)
	f.inTx(t, func(ctx context.Context) {
		require.NoError(t, builtin.InsertBuiltinRole(ctx, f.tenant, biz.NewBuiltinRole{
			ID: idgen.New(), Code: "tenant_viewer", DisplayName: "只读", DataScope: biz.DataScopeAll,
		}))
	})
	roles := []*biz.Role{
		f.customRole("ops_a", biz.DataScopeAll, []string{"a:b:c"}, nil),
		f.customRole("ops_b", biz.DataScopeAll, nil, nil),
		f.customRole("dev_a", biz.DataScopeAll, nil, nil),
		f.customRole("ops_c", biz.DataScopeAll, nil, nil),
		// 非 C 排序规则在第一级比较中忽略 _，会把 opsb 排在 ops_c 之前
		f.customRole("opsb", biz.DataScopeAll, nil, nil),
	}
	roles[2].DisplayName = "开发_%"
	roles[3].DisplayName = "开发XY" // _ 与 % 未转义时会被前缀「开发_%」误匹配
	for i, r := range roles {
		r.CreatedAt = testNow.Add(time.Duration(i) * time.Minute)
	}
	f.insertRoles(t, roles...)

	eq := func(field, value string) listing.FilterCondition {
		return listing.FilterCondition{Field: field, Op: listing.OpEq, Value: value}
	}
	prefix := func(field, value string) listing.FilterCondition {
		return listing.FilterCondition{Field: field, Op: listing.OpEq, Value: value, Prefix: true}
	}
	cases := map[string]struct {
		q    listing.Query
		want []string
	}{
		"默认 create_time 降序": {
			q:    listing.Query{Filter: []listing.FilterCondition{eq("builtin", "false")}},
			want: []string{"opsb", "ops_c", "dev_a", "ops_b", "ops_a"},
		},
		"只看内置": {
			q:    listing.Query{Filter: []listing.FilterCondition{eq("builtin", "true")}},
			want: []string{"tenant_viewer"},
		},
		"编码前缀与排序": {
			q: listing.Query{
				Filter: []listing.FilterCondition{prefix("code", "ops_")}, OrderBy: []listing.OrderField{{Field: "code"}},
			},
			want: []string{"ops_a", "ops_b", "ops_c"},
		},
		"编码按字节序升序": {
			q: listing.Query{
				Filter: []listing.FilterCondition{prefix("code", "ops")}, OrderBy: []listing.OrderField{{Field: "code"}},
			},
			want: []string{"ops_a", "ops_b", "ops_c", "opsb"},
		},
		"显示名前缀转义通配": {
			q:    listing.Query{Filter: []listing.FilterCondition{prefix("display_name", "开发_%")}},
			want: []string{"dev_a"},
		},
		"编码精确匹配": {
			q:    listing.Query{Filter: []listing.FilterCondition{eq("code", "ops_b")}},
			want: []string{"ops_b"},
		},
		"分页": {
			q: listing.Query{
				OrderBy: []listing.OrderField{{Field: "code", Desc: true}}, Page: listing.Page{Offset: 1, Limit: 2},
			},
			want: []string{"opsb", "ops_c"},
		},
	}
	f.inTx(t, func(ctx context.Context) {
		for name, tc := range cases {
			got, err := f.repo.ListRoles(ctx, f.tenant, tc.q)
			require.NoError(t, err, name)
			assert.Equal(t, tc.want, roleCodes(got), name)
			if tc.q.Page.Limit == 0 {
				n, err := f.repo.CountRoles(ctx, f.tenant, tc.q.Filter)
				require.NoError(t, err, name)
				assert.Equal(t, int64(len(tc.want)), n, name)
			}
		}
		got, err := f.repo.ListRoles(ctx, f.tenant, listing.Query{Filter: []listing.FilterCondition{eq("code", "ops_a")}})
		require.NoError(t, err)
		require.Len(t, got, 1)
		assert.Equal(t, []string{"a:b:c"}, got[0].Permissions, "列表结果带权限")
		n, err := f.repo.CountRoles(ctx, f.tenant, nil)
		require.NoError(t, err)
		assert.Equal(t, int64(6), n, "租户角色总数含内置角色")

		_, err = f.repo.ListRoles(ctx, f.tenant, listing.Query{Filter: []listing.FilterCondition{eq("revision", "1")}})
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), "不在过滤白名单")
		_, err = f.repo.ListRoles(ctx, f.tenant, listing.Query{OrderBy: []listing.OrderField{{Field: "display_name"}}})
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), "不在排序白名单")
		_, err = f.repo.CountRoles(ctx, f.tenant, []listing.FilterCondition{eq("builtin", "maybe")})
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), "布尔取值非法")
	})
}

func TestRoleRepoBindings(t *testing.T) {
	f := newRoleFixture(t)
	r1 := f.customRole("r_one", biz.DataScopeAll, []string{"a:b:c"}, nil)
	r2 := f.customRole("r_two", biz.DataScopeAll, nil, nil)
	r3 := f.customRole("a_three", biz.DataScopeAll, nil, nil)
	f.insertRoles(t, r1, r2, r3)
	u1, u2, u3 := idgen.New(), idgen.New(), idgen.New()

	f.inTx(t, func(ctx context.Context) {
		require.NoError(t, f.repo.InsertSubjectBindings(ctx, f.tenant, biz.SubjectUser, map[uuid.UUID][]uuid.UUID{
			u2: {r1.ID}, u1: {r2.ID, r1.ID}, u3: nil,
		}))
		require.NoError(t, f.repo.InsertSubjectBindings(ctx, f.tenant, biz.SubjectApp, map[uuid.UUID][]uuid.UUID{
			u1: {r3.ID},
		}), "应用与用户的主体 ID 空间互不干扰")
		require.NoError(t, f.repo.InsertSubjectBindings(ctx, f.tenant, biz.SubjectUser, nil))

		ids, err := f.repo.SubjectRoleIDs(ctx, f.tenant, biz.SubjectUser, []uuid.UUID{u1, u2, u3})
		require.NoError(t, err)
		assert.Equal(t, map[uuid.UUID][]uuid.UUID{u1: roleSortedIDs(r1.ID, r2.ID), u2: {r1.ID}}, ids, "无绑定的主体不出现")
		ids, err = f.repo.SubjectRoleIDs(ctx, f.tenant, biz.SubjectUser, nil)
		require.NoError(t, err)
		assert.Empty(t, ids)

		roles, err := f.repo.SubjectRoles(ctx, f.tenant, biz.SubjectUser, u1)
		require.NoError(t, err)
		assert.Equal(t, []string{"r_one", "r_two"}, roleCodes(roles), "按编码升序")
		assert.Equal(t, []string{"a:b:c"}, roles[0].Permissions)
		roles, err = f.repo.SubjectRoles(ctx, f.tenant, biz.SubjectApp, u1)
		require.NoError(t, err)
		assert.Equal(t, []string{"a_three"}, roleCodes(roles))

		for role, want := range map[uuid.UUID]bool{r1.ID: true, r3.ID: true, idgen.New(): false} {
			inUse, err := f.repo.RoleInUse(ctx, f.tenant, role)
			require.NoError(t, err)
			assert.Equal(t, want, inUse)
		}

		added, removed, err := f.repo.ReplaceSubjectRoles(ctx, f.tenant, biz.SubjectUser, u1, []uuid.UUID{r3.ID, r2.ID, r3.ID})
		require.NoError(t, err)
		assert.Equal(t, []uuid.UUID{r3.ID}, added)
		assert.Equal(t, []uuid.UUID{r1.ID}, removed)
		added, removed, err = f.repo.ReplaceSubjectRoles(ctx, f.tenant, biz.SubjectUser, u1, []uuid.UUID{r2.ID, r3.ID})
		require.NoError(t, err)
		assert.Empty(t, added, "无变化")
		assert.Empty(t, removed)
		added, removed, err = f.repo.ReplaceSubjectRoles(ctx, f.tenant, biz.SubjectUser, u3, []uuid.UUID{r2.ID, r1.ID})
		require.NoError(t, err)
		assert.Equal(t, roleSortedIDs(r1.ID, r2.ID), added, "原无绑定的主体全部新增")
		assert.Empty(t, removed)

		removedAll, err := f.repo.DeleteSubjectBindings(ctx, f.tenant, biz.SubjectUser, u1)
		require.NoError(t, err)
		assert.Equal(t, roleSortedIDs(r2.ID, r3.ID), removedAll)
		removedAll, err = f.repo.DeleteSubjectBindings(ctx, f.tenant, biz.SubjectUser, u1)
		require.NoError(t, err)
		assert.Empty(t, removedAll)
		roles, err = f.repo.SubjectRoles(ctx, f.tenant, biz.SubjectApp, u1)
		require.NoError(t, err)
		assert.Len(t, roles, 1, "删除用户绑定不影响同 ID 的应用绑定")
	})

	err := f.txErr(t, func(ctx context.Context) error {
		return f.repo.InsertSubjectBindings(ctx, f.tenant, biz.SubjectUser, map[uuid.UUID][]uuid.UUID{u2: {r1.ID}})
	})
	assert.Equal(t, errorx.CodeAlreadyExists, errorx.CodeOf(err), "已有绑定的主体不能再走初始绑定")
}

func TestRoleGranteeDepartments(t *testing.T) {
	f := newRoleFixture(t)
	role := f.customRole("granted", biz.DataScopeAll, nil, nil)
	other := f.customRole("other", biz.DataScopeAll, nil, nil)
	f.insertRoles(t, role, other)
	d1, d2, d3, d4, d5 := idgen.New(), idgen.New(), idgen.New(), idgen.New(), idgen.New()

	f.inTx(t, func(ctx context.Context) {
		got, err := f.repo.RoleGranteeDepartments(ctx, f.tenant, role.ID)
		require.NoError(t, err)
		assert.Empty(t, got, "无绑定")

		users := []uuid.UUID{
			f.insertUser(ctx, t, d1, false),       // 绑定，贡献 d1
			f.insertUser(ctx, t, d1, false),       // 绑定，与上一个部门相同（去重）
			f.insertUser(ctx, t, d2, true),        // 绑定但已删除
			f.insertUser(ctx, t, uuid.Nil, false), // 绑定但无部门
		}
		ownerOK := f.insertUser(ctx, t, d3, false)
		ownerDeleted := f.insertUser(ctx, t, d4, true)
		ownerNoDept := f.insertUser(ctx, t, uuid.Nil, false)
		unbound := f.insertUser(ctx, t, d5, false)
		apps := []uuid.UUID{f.insertApp(ctx, t, ownerOK), f.insertApp(ctx, t, ownerDeleted), f.insertApp(ctx, t, ownerNoDept)}
		unboundApp := f.insertApp(ctx, t, unbound)

		bindings := map[uuid.UUID][]uuid.UUID{}
		for _, u := range users {
			bindings[u] = []uuid.UUID{role.ID}
		}
		bindings[unbound] = []uuid.UUID{other.ID}
		require.NoError(t, f.repo.InsertSubjectBindings(ctx, f.tenant, biz.SubjectUser, bindings))
		appBindings := map[uuid.UUID][]uuid.UUID{unboundApp: {other.ID}}
		for _, a := range apps {
			appBindings[a] = []uuid.UUID{role.ID}
		}
		require.NoError(t, f.repo.InsertSubjectBindings(ctx, f.tenant, biz.SubjectApp, appBindings))

		got, err = f.repo.RoleGranteeDepartments(ctx, f.tenant, role.ID)
		require.NoError(t, err)
		assert.Equal(t, roleSortedIDs(d1, d3), got, "用户部门 ∪ 应用负责人部门；已删除与无部门的不贡献")
		got, err = f.repo.RoleGranteeDepartments(ctx, f.tenant, other.ID)
		require.NoError(t, err)
		assert.Equal(t, []uuid.UUID{d5}, got, "未绑定的应用负责人自身绑定该角色时只计一次")
	})
}

// RLS：其他租户的事务看不到、也写不进本租户的角色与绑定，即使条件中写的是本租户。
func TestRoleRepoRLS(t *testing.T) {
	f := newRoleFixture(t)
	role := f.customRole("isolated", biz.DataScopeCustom, []string{"a:b:c"}, []uuid.UUID{idgen.New()})
	f.insertRoles(t, role)
	user := idgen.New()
	f.inTx(t, func(ctx context.Context) {
		require.NoError(t, f.repo.InsertSubjectBindings(ctx, f.tenant, biz.SubjectUser,
			map[uuid.UUID][]uuid.UUID{user: {role.ID}}))
	})
	other := f.d.CreateTenant(t, testutil.TenantSpec{})

	err := f.tx.InTx(t.Context(), other, func(ctx context.Context) error {
		_, err := f.repo.GetRole(ctx, f.tenant, role.ID, biz.LockUpdate)
		require.ErrorIs(t, err, biz.ErrRoleNotFound)
		got, err := f.repo.GetRolesByCodes(ctx, f.tenant, []string{role.Code})
		require.NoError(t, err)
		assert.Empty(t, got)
		n, err := f.repo.CountRoles(ctx, f.tenant, nil)
		require.NoError(t, err)
		assert.Zero(t, n)
		inUse, err := f.repo.RoleInUse(ctx, f.tenant, role.ID)
		require.NoError(t, err)
		assert.False(t, inUse)
		ids, err := f.repo.SubjectRoleIDs(ctx, f.tenant, biz.SubjectUser, []uuid.UUID{user})
		require.NoError(t, err)
		assert.Empty(t, ids)
		removed, err := f.repo.DeleteSubjectBindings(ctx, f.tenant, biz.SubjectUser, user)
		require.NoError(t, err)
		assert.Empty(t, removed)
		require.ErrorIs(t, f.repo.DeleteRole(ctx, f.tenant, role.ID), biz.ErrRoleNotFound)
		return nil
	})
	require.NoError(t, err)

	err = f.tx.InTx(t.Context(), other, func(ctx context.Context) error {
		return f.repo.InsertRole(ctx, f.customRole("intruder", biz.DataScopeAll, nil, nil))
	})
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), "不能写入其他租户的角色")

	f.inTx(t, func(ctx context.Context) {
		got, err := f.repo.GetRole(ctx, f.tenant, role.ID, biz.LockNone)
		require.NoError(t, err)
		assert.Equal(t, []string{"a:b:c"}, got.Permissions, "本租户数据不受影响")
		inUse, err := f.repo.RoleInUse(ctx, f.tenant, role.ID)
		require.NoError(t, err)
		assert.True(t, inUse)
	})
}

// FOR KEY SHARE 与 FOR UPDATE 互斥：引用角色的事务持有 KEY SHARE 时，改删角色的 FOR UPDATE 等待；
// 删除角色的事务持有 FOR UPDATE 时，引用方等待，删除提交后在锁内读到 ErrRoleNotFound（不会留下悬空绑定）。
func TestRoleLockKeyShareVsUpdate(t *testing.T) {
	f := newRoleFixture(t)
	role := f.customRole("locked", biz.DataScopeAll, nil, nil)
	f.insertRoles(t, role)
	ctx := t.Context()

	// 等待有会话阻塞在行锁上（eventually，不用 sleep）。
	waitBlocked := func() {
		require.Eventually(t, func() bool {
			var n int
			err := f.d.App.Conn(ctx).Raw(`SELECT count(*) FROM pg_stat_activity
WHERE datname = current_database() AND wait_event_type = 'Lock'`).Row().Scan(&n)
			return err == nil && n > 0
		}, 10*time.Second, 10*time.Millisecond)
	}

	// 1. 持有 KEY SHARE 时，另一个事务的 FOR UPDATE 等待（lock_timeout 到期即失败）；KEY SHARE 之间不互斥。
	release := make(chan struct{})
	held, holderDone := f.holdInTx(ctx, release, func(ctx context.Context) error {
		_, err := f.repo.GetRoles(ctx, f.tenant, []uuid.UUID{role.ID}, biz.LockKeyShare)
		return err
	}, nil)
	requireHeld(t, held, holderDone)
	err := f.txErr(t, func(ctx context.Context) error {
		roles, err := f.repo.GetRoles(ctx, f.tenant, []uuid.UUID{role.ID}, biz.LockKeyShare)
		require.NoError(t, err)
		require.Len(t, roles, 1, "KEY SHARE 之间不阻塞")
		if err := f.d.App.Conn(ctx).Exec("SET LOCAL lock_timeout = '200ms'").Error; err != nil {
			return err
		}
		_, err = f.repo.GetRole(ctx, f.tenant, role.ID, biz.LockUpdate)
		return err
	})
	assert.Equal(t, errorx.CodeDeadlineExceeded, errorx.CodeOf(err), "FOR UPDATE 被 KEY SHARE 阻塞直到锁超时")
	close(release)
	require.NoError(t, <-holderDone)

	// 2. 删除方持有 FOR UPDATE；引用方的 KEY SHARE 等待，删除提交后读不到角色。
	proceed := make(chan struct{})
	locked, deleterDone := f.holdInTx(ctx, proceed, func(ctx context.Context) error {
		_, err := f.repo.GetRole(ctx, f.tenant, role.ID, biz.LockUpdate)
		return err
	}, func(ctx context.Context) error {
		return f.repo.DeleteRole(ctx, f.tenant, role.ID)
	})
	requireHeld(t, locked, deleterDone)
	refDone := make(chan error, 1)
	go func() {
		refDone <- f.tx.InTx(ctx, f.tenant, func(ctx context.Context) error {
			_, err := f.repo.GetRole(ctx, f.tenant, role.ID, biz.LockKeyShare)
			return err
		})
	}()
	waitBlocked()
	close(proceed)
	require.NoError(t, <-deleterDone)
	require.ErrorIs(t, <-refDone, biz.ErrRoleNotFound, "锁内不存在即 ROLE_NOT_FOUND")
}

// holdInTx 在后台事务中执行 lock，成功后关闭返回的 held 通道并等待 release，再执行 after（可为 nil）后提交；
// done 返回事务结果。ctx 取消（测试结束）时放弃等待并回滚，后台 goroutine 总能退出。
func (f *roleFixture) holdInTx(ctx context.Context, release <-chan struct{}, lock, after func(ctx context.Context) error,
) (held <-chan struct{}, done <-chan error) {
	heldCh, doneCh := make(chan struct{}), make(chan error, 1)
	go func() {
		doneCh <- f.tx.InTx(ctx, f.tenant, func(ctx context.Context) error {
			if err := lock(ctx); err != nil {
				return err
			}
			close(heldCh)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
			if after != nil {
				return after(ctx)
			}
			return nil
		})
	}()
	return heldCh, doneCh
}

// requireHeld 等待后台事务取得锁；事务提前失败时报告其错误。
func requireHeld(t *testing.T, held <-chan struct{}, done <-chan error) {
	t.Helper()
	select {
	case <-held:
	case err := <-done:
		require.FailNow(t, "后台事务未取得锁", "%v", err)
	}
}
