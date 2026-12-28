package biz_test

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/biz/mock"
)

var roleTestNow = time.Date(2026, 11, 22, 8, 0, 0, 0, time.UTC)

// roleTestCatalog 构造角色测试用的目录：含一个不带保留前缀的模板与一个平台专用权限。
func roleTestCatalog(t *testing.T) *biz.Catalog {
	t.Helper()
	name := biz.I18nText{Zh: "名", En: "name"}
	c, err := biz.NewCatalog(1,
		[]biz.Menu{
			{Code: "platform", Kind: biz.MenuDirectory, Name: name, PlatformOnly: true},
			{Code: "platform-tenant", Parent: "platform", Kind: biz.MenuPage, Name: name, Permission: "iam:tenant:read"},
		},
		[]biz.RoleTemplate{
			{Code: "ops_builtin", Name: name, DataScope: biz.DataScopeAll, Assignable: true, Permissions: []string{"iam:user:read"}},
		},
		nil, nil)
	require.NoError(t, err)
	return c
}

// roleTestEnv 是角色用例的测试环境。
type roleTestEnv struct {
	t       *testing.T
	tx      *fakeTx
	roles   *mock.MockRoleRepo
	depts   *mock.MockDepartmentRepo
	vrepo   *mock.MockVersionRepo
	events  *recordingEvents
	audit   *recordingAuditor
	metrics *countingMetrics
	tree    orgTree
	uc      *biz.RoleUseCase
	userID  uuid.UUID
}

func newRoleTestEnv(t *testing.T) *roleTestEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &roleTestEnv{
		t: t, tx: &fakeTx{}, roles: mock.NewMockRoleRepo(ctrl), depts: mock.NewMockDepartmentRepo(ctrl),
		vrepo: mock.NewMockVersionRepo(ctrl), events: &recordingEvents{}, audit: &recordingAuditor{},
		metrics: newCountingMetrics(), tree: newOrgTree(), userID: uuid.New(),
	}
	cat := roleTestCatalog(t)
	versions := biz.NewVersions(e.vrepo, mock.NewMockSessionRevokeRepo(ctrl), mock.NewMockAppOwnerRepo(ctrl), e.events,
		e.metrics)
	e.uc = biz.NewRoleUseCase(biz.RoleDeps{
		Tx: e.tx, Callers: biz.NewCallerResolver(e.tx, e.roles, &treeExpander{deps: e.tree.all()}),
		Grants: biz.NewGrantChecker(cat), Catalog: cat, Roles: e.roles, Departments: e.depts, Versions: versions,
		Auditor: e.audit, Clock: clock.NewFake(roleTestNow), IDs: &seqIDs{},
	})
	e.vrepo.EXPECT().AdvanceEpochs(gomock.Any(), gomock.Any(), biz.EpochGrant, gomock.Any()).
		DoAndReturn(epochAdvanced).AnyTimes()
	return e
}

// padmCtx 返回平台超级管理员（代租户）的调用上下文：不读取角色。
func (e *roleTestEnv) padmCtx() context.Context {
	return principal.WithPrincipal(context.Background(), &principal.Principal{
		Type: principal.TypeUser, ID: e.userID.String(), TenantID: tenantA.String(),
		HomeTenantID: biz.PlatformTenantID.String(), PlatformAdmin: true,
	})
}

// userCtx 返回持有角色 mgr（权限 perms）、数据范围 ds / orgs 的用户调用上下文。
func (e *roleTestEnv) userCtx(ds principal.DataScope, orgs []uuid.UUID, perms ...string) context.Context {
	p := &principal.Principal{
		Type: principal.TypeUser, ID: e.userID.String(), TenantID: tenantA.String(), Roles: []string{"mgr"},
		DataScope: ds,
	}
	for _, o := range orgs {
		p.OrgIDs = append(p.OrgIDs, o.String())
	}
	e.roles.EXPECT().GetRolesByCodes(gomock.Any(), tenantA, []string{"mgr"}).
		Return([]*biz.Role{{Code: "mgr", Permissions: perms}}, nil).AnyTimes()
	return principal.WithPrincipal(context.Background(), p)
}

func (e *roleTestEnv) expectLockTenant() *gomock.Call {
	return e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), tenantA).
		Return(&biz.TenantSetting{TenantID: tenantA, PermVersion: 3}, nil)
}

func (e *roleTestEnv) expectBump() *gomock.Call {
	return e.vrepo.EXPECT().BumpPermVersion(gomock.Any(), tenantA).
		Return(&biz.TenantSetting{TenantID: tenantA, PermVersion: 4, OrgTreeVersion: 2}, nil)
}

// customRole 返回一个自定义角色。
func roleTestCustom(scope biz.DataScope, depts []uuid.UUID, perms ...string) *biz.Role {
	return &biz.Role{
		ID: uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-00000000a001"), TenantID: tenantA, Code: "ops",
		DisplayName: "运维", Description: "d", DataScope: scope, Permissions: perms, CustomDepartmentIDs: depts,
		Revision: 5,
	}
}

func TestRoleGetAndList(t *testing.T) {
	t.Parallel()
	e := newRoleTestEnv(t)
	ctx := e.userCtx(principal.ScopeSelf, nil, "iam:role:read")
	r := roleTestCustom(biz.DataScopeSelf, nil, "iam:user:read")
	e.roles.EXPECT().GetRole(gomock.Any(), tenantA, r.ID, biz.LockNone).Return(r, nil)
	got, err := e.uc.GetRole(ctx, r.ID)
	require.NoError(t, err)
	assert.Same(t, r, got)

	e.roles.EXPECT().GetRole(gomock.Any(), tenantA, r.ID, biz.LockNone).Return(nil, biz.ErrRoleNotFound)
	_, err = e.uc.GetRole(ctx, r.ID)
	require.ErrorIs(t, err, biz.ErrRoleNotFound)

	q := listing.Query{Filter: []listing.FilterCondition{{Field: "builtin", Op: listing.OpEq, Value: "false"}}}
	e.roles.EXPECT().ListRoles(gomock.Any(), tenantA, q).Return([]*biz.Role{r}, nil)
	e.roles.EXPECT().CountRoles(gomock.Any(), tenantA, q.Filter).Return(int64(7), nil)
	rows, total, err := e.uc.ListRoles(ctx, q)
	require.NoError(t, err)
	assert.Equal(t, []*biz.Role{r}, rows)
	assert.Equal(t, int64(7), total)

	boom := errors.New("boom")
	e.roles.EXPECT().ListRoles(gomock.Any(), tenantA, q).Return(nil, boom)
	_, _, err = e.uc.ListRoles(ctx, q)
	require.ErrorIs(t, err, boom)
	e.roles.EXPECT().ListRoles(gomock.Any(), tenantA, q).Return(nil, nil)
	e.roles.EXPECT().CountRoles(gomock.Any(), tenantA, q.Filter).Return(int64(0), boom)
	_, _, err = e.uc.ListRoles(ctx, q)
	require.ErrorIs(t, err, boom)
	assert.Equal(t, 10, e.tx.snapshots, "解析调用方与读取各在一个只读快照中执行")
	assert.Empty(t, e.tx.tenants, "读取不开写事务")

	// 没有主体：每个用例都先解析调用方。
	_, err = e.uc.GetRole(context.Background(), r.ID)
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
	_, _, err = e.uc.ListRoles(context.Background(), q)
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
	_, err = e.uc.CreateRole(context.Background(), biz.RoleDraft{Code: "ops", DisplayName: "x", DataScope: biz.DataScopeAll})
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
	_, err = e.uc.UpdateRole(context.Background(), r.ID, 0, biz.RolePatch{})
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(e.uc.DeleteRole(context.Background(), r.ID, 0)))
}

func TestRoleCreate(t *testing.T) {
	t.Parallel()
	e := newRoleTestEnv(t)
	ctx := e.userCtx(principal.ScopeOrgAndBelow, []uuid.UUID{e.tree.A.ID}, "iam:*:*", "device:*:read")
	depts := []uuid.UUID{e.tree.A1.ID, e.tree.A.ID, e.tree.A1.ID}
	gomock.InOrder(
		e.expectLockTenant(),
		e.roles.EXPECT().CountRoles(gomock.Any(), tenantA, nil).Return(int64(biz.MaxRolesPerTenant-1), nil),
		e.depts.EXPECT().GetDepartments(gomock.Any(), tenantA, []uuid.UUID{e.tree.A.ID, e.tree.A1.ID}, biz.LockKeyShare).
			Return([]*biz.Department{e.tree.A, e.tree.A1}, nil),
		e.roles.EXPECT().InsertRole(gomock.Any(), gomock.Any()).Return(nil),
	)
	got, err := e.uc.CreateRole(ctx, biz.RoleDraft{
		Code: "ops", DisplayName: "运维", Description: "d", DataScope: biz.DataScopeCustom,
		Permissions:         []string{"iam:user:read", "device:thing:read", "iam:user:read"},
		CustomDepartmentIDs: depts,
	})
	require.NoError(t, err)
	assert.Equal(t, &biz.Role{
		ID: got.ID, TenantID: tenantA, Code: "ops", DisplayName: "运维", Description: "d",
		DataScope: biz.DataScopeCustom, Permissions: []string{"device:thing:read", "iam:user:read"},
		CustomDepartmentIDs: []uuid.UUID{e.tree.A.ID, e.tree.A1.ID}, Revision: 1, CreatedAt: roleTestNow,
		UpdatedAt: roleTestNow, CreatedBy: "user:" + e.userID.String(), UpdatedBy: "user:" + e.userID.String(),
	}, got)
	assert.NotEqual(t, uuid.Nil, got.ID)
	require.Len(t, e.audit.entries, 1)
	a := e.audit.entries[0]
	assert.Equal(t, biz.AuditEntry{
		TenantID: tenantA, Entity: "role", Action: "created", ResourceType: "iam.iot/Role",
		ResourceName: "roles/" + got.ID.String(), New: got,
	}, a)
	assert.Empty(t, e.events.events, "新建角色不递增版本、不发事件")
	assert.Equal(t, []uuid.UUID{tenantA}, e.tx.tenants)
}

func TestRoleCreateErrors(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	valid := biz.RoleDraft{Code: "ops", DisplayName: "运维", DataScope: biz.DataScopeAll, Permissions: []string{"iam:user:read"}}
	with := func(f func(*biz.RoleDraft)) biz.RoleDraft {
		d := valid
		f(&d)
		return d
	}
	many := func(n int) []string {
		out := make([]string, n)
		for i := range out {
			out[i] = "m" + string(rune('a'+i%26)) + string(rune('a'+i/26%26)) + string(rune('a'+i/676)) + ":r:read"
		}
		return out
	}
	manyIDs := func(n int) []uuid.UUID {
		out := make([]uuid.UUID, n)
		for i := range out {
			out[i] = uuid.New()
		}
		return out
	}
	cases := []struct {
		name   string
		draft  biz.RoleDraft
		padm   bool
		ds     principal.DataScope
		setup  func(e *roleTestEnv)
		field  string
		target error
		code   errorx.Code
	}{
		{name: "缺编码", draft: with(func(d *biz.RoleDraft) { d.Code = "" }), field: "role.code"},
		{name: "编码格式", draft: with(func(d *biz.RoleDraft) { d.Code = "Ops" }), field: "role.code"},
		{name: "保留前缀", draft: with(func(d *biz.RoleDraft) { d.Code = "tenant_ops" }), field: "role.code"},
		{name: "模板编码", draft: with(func(d *biz.RoleDraft) { d.Code = "ops_builtin" }), target: biz.ErrRoleCodeDuplicated},
		{name: "缺显示名", draft: with(func(d *biz.RoleDraft) { d.DisplayName = " " }), field: "role.display_name"},
		{name: "缺数据范围", draft: with(func(d *biz.RoleDraft) { d.DataScope = 0 }), field: "role.data_scope"},
		{name: "权限过多", draft: with(func(d *biz.RoleDraft) { d.Permissions = many(biz.MaxRolePermissions + 1) }), field: "role.permissions"},
		{
			name: "custom 缺部门", draft: with(func(d *biz.RoleDraft) { d.DataScope = biz.DataScopeCustom }),
			field: "role.custom_departments",
		},
		{
			name: "非 custom 带部门", draft: with(func(d *biz.RoleDraft) { d.CustomDepartmentIDs = manyIDs(1) }),
			field: "role.custom_departments",
		},
		{
			name: "部门过多", field: "role.custom_departments",
			draft: with(func(d *biz.RoleDraft) {
				d.DataScope, d.CustomDepartmentIDs = biz.DataScopeCustom, manyIDs(biz.MaxRoleCustomDepartments+1)
			}),
		},
		{name: "权限模式非法", draft: with(func(d *biz.RoleDraft) { d.Permissions = []string{"bad"} }), target: biz.ErrPermissionInvalid},
		{name: "权限未覆盖", draft: with(func(d *biz.RoleDraft) { d.Permissions = []string{"pki:*:*"} }), target: biz.ErrPermissionNotGrantable},
		{
			name: "padm 也不能授予平台专用权限", padm: true, target: biz.ErrPermissionNotGrantable,
			draft: with(func(d *biz.RoleDraft) { d.Permissions = []string{"iam:tenant:read"} }),
		},
		{
			name: "租户锁失败", target: boom,
			setup: func(e *roleTestEnv) { e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), tenantA).Return(nil, boom) },
		},
		{
			name: "计数失败", target: boom,
			setup: func(e *roleTestEnv) {
				e.expectLockTenant()
				e.roles.EXPECT().CountRoles(gomock.Any(), tenantA, nil).Return(int64(0), boom)
			},
		},
		{
			name: "角色数达上限", target: biz.ErrRoleLimitExceeded,
			setup: func(e *roleTestEnv) {
				e.expectLockTenant()
				e.roles.EXPECT().CountRoles(gomock.Any(), tenantA, nil).Return(int64(biz.MaxRolesPerTenant), nil)
			},
		},
		{
			name: "数据范围宽于调用方", ds: principal.ScopeOrg, target: biz.ErrPermissionNotGrantable,
			setup: func(e *roleTestEnv) {
				e.expectLockTenant()
				e.roles.EXPECT().CountRoles(gomock.Any(), tenantA, nil).Return(int64(1), nil)
			},
		},
		{
			name: "插入失败", target: biz.ErrRoleCodeDuplicated,
			setup: func(e *roleTestEnv) {
				e.expectLockTenant()
				e.roles.EXPECT().CountRoles(gomock.Any(), tenantA, nil).Return(int64(1), nil)
				e.roles.EXPECT().InsertRole(gomock.Any(), gomock.Any()).Return(biz.ErrRoleCodeDuplicated)
			},
		},
		{
			name: "审计失败", target: boom,
			setup: func(e *roleTestEnv) {
				e.expectLockTenant()
				e.roles.EXPECT().CountRoles(gomock.Any(), tenantA, nil).Return(int64(1), nil)
				e.roles.EXPECT().InsertRole(gomock.Any(), gomock.Any()).Return(nil)
				e.audit.err = boom
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newRoleTestEnv(t)
			ctx := e.padmCtx()
			if !c.padm {
				ds := c.ds
				if ds == 0 {
					ds = principal.ScopeAll
				}
				ctx = e.userCtx(ds, []uuid.UUID{e.tree.A.ID}, "iam:*:*")
			}
			if c.setup != nil {
				c.setup(e)
			}
			draft := c.draft
			if draft.DisplayName == "" {
				draft = valid // 未给出输入的用例使用合法输入
			}
			_, err := e.uc.CreateRole(ctx, draft)
			require.Error(t, err)
			if c.field != "" {
				assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
				assert.Contains(t, errorx.From(err).Metadata(), "field."+c.field)
				return
			}
			require.ErrorIs(t, err, c.target)
			if errors.Is(c.target, biz.ErrRoleLimitExceeded) {
				// 固定上限等待不会解除：FAILED_PRECONDITION（不可重试），metadata limit。
				assert.Equal(t, errorx.CodeFailedPrecondition, errorx.CodeOf(err))
				assert.Equal(t, strconv.Itoa(biz.MaxRolesPerTenant), errorx.From(err).Metadata()["limit"])
			}
			assert.Empty(t, e.audit.entries)
		})
	}
}

func TestRoleCreateCustomDepartments(t *testing.T) {
	t.Parallel()
	missing := uuid.New()
	cases := []struct {
		name   string
		orgs   []uuid.UUID
		depts  []uuid.UUID
		found  bool
		target error
		md     map[string]string
	}{
		{
			name: "不可见的部门不论是否存在都不可授予", depts: []uuid.UUID{missing},
			target: biz.ErrPermissionNotGrantable, md: map[string]string{"check": "data_scope", "department": missing.String()},
		},
		{
			name: "可见但不存在", depts: []uuid.UUID{deptID(3)}, found: true,
			target: biz.ErrDepartmentNotFound, md: map[string]string{"department_id": deptID(3).String()},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newRoleTestEnv(t)
			ctx := e.userCtx(principal.ScopeOrgAndBelow, []uuid.UUID{e.tree.A.ID}, "iam:*:*")
			e.expectLockTenant()
			e.roles.EXPECT().CountRoles(gomock.Any(), tenantA, nil).Return(int64(1), nil)
			if c.found {
				e.depts.EXPECT().GetDepartments(gomock.Any(), tenantA, c.depts, biz.LockKeyShare).Return(nil, nil)
			}
			_, err := e.uc.CreateRole(ctx, biz.RoleDraft{
				Code: "ops", DisplayName: "x", DataScope: biz.DataScopeCustom, CustomDepartmentIDs: c.depts,
			})
			require.ErrorIs(t, err, c.target)
			for k, v := range c.md {
				assert.Equal(t, v, errorx.From(err).Metadata()[k], k)
			}
		})
	}

	e := newRoleTestEnv(t)
	boom := errors.New("boom")
	e.expectLockTenant()
	e.roles.EXPECT().CountRoles(gomock.Any(), tenantA, nil).Return(int64(1), nil)
	e.depts.EXPECT().GetDepartments(gomock.Any(), tenantA, gomock.Any(), biz.LockKeyShare).Return(nil, boom)
	_, err := e.uc.CreateRole(e.padmCtx(), biz.RoleDraft{
		Code: "ops", DisplayName: "x", DataScope: biz.DataScopeCustom, CustomDepartmentIDs: []uuid.UUID{deptID(2)},
	})
	require.ErrorIs(t, err, boom)
}

func TestRoleUpdate(t *testing.T) {
	t.Parallel()
	ptr := func(s string) *string { return &s }
	scope := func(s biz.DataScope) *biz.DataScope { return &s }
	perms := func(p ...string) *[]string { return &p }
	ids := func(v ...uuid.UUID) *[]uuid.UUID { return &v }
	tree := newOrgTree()
	cases := []struct {
		name     string
		old      *biz.Role
		patch    biz.RolePatch
		wantPat  biz.RolePatch
		grant    bool
		lockDept []uuid.UUID
		reason   string
	}{
		{
			name: "只改显示名不递增版本", old: roleTestCustom(biz.DataScopeAll, nil, "iam:user:read"),
			patch: biz.RolePatch{DisplayName: ptr("新名"), Description: ptr("d")}, wantPat: biz.RolePatch{DisplayName: ptr("新名")},
		},
		{
			name: "只改描述不递增版本", old: roleTestCustom(biz.DataScopeAll, nil, "iam:user:read"),
			patch: biz.RolePatch{Description: ptr("新描述")}, wantPat: biz.RolePatch{Description: ptr("新描述")},
		},
		{
			// 部门删除后 custom 角色的自定义部门可能为空：未涉及数据范围的请求照常执行。
			name: "自定义部门已清空的 custom 角色改显示名", old: roleTestCustom(biz.DataScopeCustom, nil, "iam:user:read"),
			patch: biz.RolePatch{DisplayName: ptr("新名")}, wantPat: biz.RolePatch{DisplayName: ptr("新名")},
		},
		{
			name: "自定义部门已清空的 custom 角色改权限", old: roleTestCustom(biz.DataScopeCustom, nil, "iam:user:read"),
			patch:   biz.RolePatch{Permissions: perms("iam:user:update")},
			wantPat: biz.RolePatch{Permissions: perms("iam:user:update")},
			grant:   true, reason: "perm/role_permissions_changed",
		},
		{
			name: "权限变化", old: roleTestCustom(biz.DataScopeAll, nil, "iam:user:read"),
			patch:   biz.RolePatch{Permissions: perms("iam:user:update", "iam:user:read", "iam:user:update")},
			wantPat: biz.RolePatch{Permissions: perms("iam:user:read", "iam:user:update")},
			grant:   true, reason: "perm/role_permissions_changed",
		},
		{
			name: "数据范围变化", old: roleTestCustom(biz.DataScopeAll, nil, "iam:user:read"),
			patch: biz.RolePatch{DataScope: scope(biz.DataScopeSelf)}, wantPat: biz.RolePatch{DataScope: scope(biz.DataScopeSelf)},
			grant: true, reason: "perm/role_data_scope_changed",
		},
		{
			name: "改为 custom 并锁部门", old: roleTestCustom(biz.DataScopeAll, nil, "iam:user:read"),
			patch: biz.RolePatch{DataScope: scope(biz.DataScopeCustom), CustomDepartmentIDs: ids(tree.B.ID, tree.A.ID)},
			wantPat: biz.RolePatch{
				DataScope: scope(biz.DataScopeCustom), CustomDepartmentIDs: ids(tree.A.ID, tree.B.ID),
			},
			grant: true, lockDept: []uuid.UUID{tree.A.ID, tree.B.ID}, reason: "perm/role_data_scope_changed",
		},
		{
			name: "离开 custom 时清空自定义部门", old: roleTestCustom(biz.DataScopeCustom, []uuid.UUID{tree.A.ID}, "iam:user:read"),
			patch:   biz.RolePatch{DataScope: scope(biz.DataScopeDepartment)},
			wantPat: biz.RolePatch{DataScope: scope(biz.DataScopeDepartment), CustomDepartmentIDs: &[]uuid.UUID{}},
			grant:   true, reason: "perm/role_data_scope_changed",
		},
		{
			name: "权限与范围同时变化只递增一次", old: roleTestCustom(biz.DataScopeAll, nil, "iam:user:read"),
			patch:   biz.RolePatch{Permissions: perms(), DataScope: scope(biz.DataScopeSelf)},
			wantPat: biz.RolePatch{Permissions: perms(), DataScope: scope(biz.DataScopeSelf)},
			grant:   true, reason: "perm/role_permissions_changed",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newRoleTestEnv(t)
			ctx := e.padmCtx()
			updated := c.old.Clone()
			updated.Revision++
			calls := []any{
				e.expectLockTenant(),
				e.roles.EXPECT().GetRole(gomock.Any(), tenantA, c.old.ID, biz.LockUpdate).Return(c.old.Clone(), nil),
			}
			if c.grant {
				calls = append(calls, e.roles.EXPECT().RoleGranteeDepartments(gomock.Any(), tenantA, c.old.ID).Return(nil, nil))
			}
			if c.lockDept != nil {
				calls = append(calls, e.depts.EXPECT().GetDepartments(gomock.Any(), tenantA, c.lockDept, biz.LockKeyShare).
					Return([]*biz.Department{e.tree.A, e.tree.B}, nil))
			}
			calls = append(calls, e.roles.EXPECT().UpdateRole(gomock.Any(), tenantA, c.old.ID, c.wantPat).Return(updated, nil))
			if c.reason != "" {
				calls = append(calls, e.expectBump())
			}
			gomock.InOrder(calls...)
			got, err := e.uc.UpdateRole(ctx, c.old.ID, c.old.Revision, c.patch)
			require.NoError(t, err)
			assert.Same(t, updated, got)
			require.Len(t, e.audit.entries, 1)
			assert.Equal(t, "updated", e.audit.entries[0].Action)
			assert.Equal(t, c.old, e.audit.entries[0].Old)
			assert.Same(t, updated, e.audit.entries[0].New)
			if c.reason == "" {
				assert.Empty(t, e.events.events)
				return
			}
			assert.Equal(t, []string{c.reason}, e.metrics.bumps)
			require.Len(t, e.events.events, 1)
			payload, ok := e.events.events[0].Payload.(biz.PermissionChanged)
			require.True(t, ok)
			assert.Equal(t, []string{"ops"}, payload.RoleCodes)
		})
	}
}

func TestRoleUpdateNoop(t *testing.T) {
	t.Parallel()
	e := newRoleTestEnv(t)
	old := roleTestCustom(biz.DataScopeCustom, []uuid.UUID{deptID(2)}, "iam:user:read")
	e.expectLockTenant()
	e.roles.EXPECT().GetRole(gomock.Any(), tenantA, old.ID, biz.LockUpdate).Return(old, nil)
	name := old.DisplayName
	perms := []string{"iam:user:read"}
	got, err := e.uc.UpdateRole(e.padmCtx(), old.ID, 0, biz.RolePatch{DisplayName: &name, Permissions: &perms})
	require.NoError(t, err)
	assert.Same(t, old, got)
	assert.Empty(t, e.audit.entries, "幂等无操作不记审计")
	assert.Empty(t, e.events.events)
}

func TestRoleUpdateErrors(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	empty := ""
	unspecified := biz.DataScopeUnspecified
	custom := biz.DataScopeCustom
	tooMany := make([]uuid.UUID, biz.MaxRoleCustomDepartments+1)
	for i := range tooMany {
		tooMany[i] = uuid.New()
	}
	manyPerms := make([]string, biz.MaxRolePermissions+1)
	for i := range manyPerms {
		manyPerms[i] = "m" + uuid.NewString()[:8] + ":r:read"
	}
	someDept := []uuid.UUID{deptID(2)}
	noDept := []uuid.UUID{}
	widen := []string{"pki:*:*"}
	allScope := biz.DataScopeAll
	below := biz.DataScopeDepartmentAndBelow
	base := func() *biz.Role { return roleTestCustom(biz.DataScopeDepartment, nil, "iam:user:read") }
	locked := func(r *biz.Role) func(e *roleTestEnv) {
		return func(e *roleTestEnv) {
			e.expectLockTenant()
			e.roles.EXPECT().GetRole(gomock.Any(), tenantA, gomock.Any(), biz.LockUpdate).Return(r, nil)
		}
	}
	cases := []struct {
		name   string
		padm   bool
		rev    int64
		patch  biz.RolePatch
		setup  func(e *roleTestEnv)
		field  string
		target error
		md     map[string]string
	}{
		{name: "显示名为空", patch: biz.RolePatch{DisplayName: &empty}, field: "role.display_name"},
		{name: "数据范围为空", patch: biz.RolePatch{DataScope: &unspecified}, field: "role.data_scope"},
		{name: "权限过多", patch: biz.RolePatch{Permissions: &manyPerms}, field: "role.permissions"},
		{name: "部门过多", patch: biz.RolePatch{CustomDepartmentIDs: &tooMany}, field: "role.custom_departments"},
		{
			name: "租户锁失败", target: boom,
			setup: func(e *roleTestEnv) { e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), tenantA).Return(nil, boom) },
		},
		{
			name: "角色不存在", target: biz.ErrRoleNotFound,
			setup: func(e *roleTestEnv) {
				e.expectLockTenant()
				e.roles.EXPECT().GetRole(gomock.Any(), tenantA, gomock.Any(), biz.LockUpdate).Return(nil, biz.ErrRoleNotFound)
			},
		},
		{
			name: "内置角色不可改", padm: true, target: biz.ErrRoleBuiltinImmutable,
			setup: func(e *roleTestEnv) {
				r := base()
				r.TemplateCode = "tenant_admin"
				locked(r)(e)
			},
		},
		{name: "etag 不匹配", rev: 4, target: biz.ErrConflict, setup: locked(base())},
		{
			name: "调用方不覆盖原有权限", target: biz.ErrPermissionNotGrantable,
			md:    map[string]string{"check": "target", "permission": "pki:*:*"},
			setup: locked(roleTestCustom(biz.DataScopeSelf, nil, "pki:*:*")),
		},
		{
			name: "原有数据范围宽于调用方", target: biz.ErrPermissionNotGrantable, md: map[string]string{"check": "target"},
			setup: locked(roleTestCustom(biz.DataScopeAll, nil, "iam:user:read")),
		},
		{
			name: "原有自定义部门不可见", target: biz.ErrPermissionNotGrantable,
			md:    map[string]string{"check": "target", "department": deptID(9).String()},
			setup: locked(roleTestCustom(biz.DataScopeCustom, []uuid.UUID{deptID(9)}, "iam:user:read")),
		},
		{
			name: "非 custom 不能带部门", patch: biz.RolePatch{CustomDepartmentIDs: &someDept},
			field: "role.custom_departments", setup: locked(base()),
		},
		{
			name: "custom 部门不能为空", patch: biz.RolePatch{DataScope: &custom, CustomDepartmentIDs: &noDept},
			field: "role.custom_departments", setup: locked(base()),
		},
		{
			name: "自定义部门已清空时设置 custom 仍须提供部门", patch: biz.RolePatch{DataScope: &custom},
			field: "role.custom_departments", setup: locked(roleTestCustom(biz.DataScopeCustom, nil, "iam:user:read")),
		},
		{
			name: "新权限未覆盖", patch: biz.RolePatch{Permissions: &widen}, target: biz.ErrPermissionNotGrantable,
			md: map[string]string{"check": "permission"}, setup: locked(base()),
		},
		{
			name: "读取被授予者部门失败", patch: biz.RolePatch{DataScope: &allScope}, padm: true, target: boom,
			setup: func(e *roleTestEnv) {
				locked(base())(e)
				e.roles.EXPECT().RoleGranteeDepartments(gomock.Any(), tenantA, gomock.Any()).Return(nil, boom)
			},
		},
		{
			name: "被授予者部门不可见", patch: biz.RolePatch{DataScope: &below},
			target: biz.ErrPermissionNotGrantable, md: map[string]string{"check": "data_scope", "department": deptID(4).String()},
			setup: func(e *roleTestEnv) {
				locked(base())(e)
				e.roles.EXPECT().RoleGranteeDepartments(gomock.Any(), tenantA, gomock.Any()).
					Return([]uuid.UUID{deptID(4)}, nil)
			},
		},
		{
			name: "更新失败", patch: biz.RolePatch{DisplayName: &[]string{"新"}[0]}, target: boom,
			setup: func(e *roleTestEnv) {
				locked(base())(e)
				e.roles.EXPECT().UpdateRole(gomock.Any(), tenantA, gomock.Any(), gomock.Any()).Return(nil, boom)
			},
		},
		{
			name: "递增版本失败", patch: biz.RolePatch{DataScope: &allScope}, padm: true, target: boom,
			setup: func(e *roleTestEnv) {
				locked(base())(e)
				e.roles.EXPECT().RoleGranteeDepartments(gomock.Any(), tenantA, gomock.Any()).Return(nil, nil)
				e.roles.EXPECT().UpdateRole(gomock.Any(), tenantA, gomock.Any(), gomock.Any()).Return(base(), nil)
				e.vrepo.EXPECT().BumpPermVersion(gomock.Any(), tenantA).Return(nil, boom)
			},
		},
		{
			name: "审计失败", patch: biz.RolePatch{DisplayName: &[]string{"新"}[0]}, target: boom,
			setup: func(e *roleTestEnv) {
				locked(base())(e)
				e.roles.EXPECT().UpdateRole(gomock.Any(), tenantA, gomock.Any(), gomock.Any()).Return(base(), nil)
				e.audit.err = boom
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newRoleTestEnv(t)
			ctx := e.padmCtx()
			if !c.padm {
				ctx = e.userCtx(principal.ScopeOrgAndBelow, []uuid.UUID{e.tree.A.ID}, "iam:*:*")
			}
			if c.setup != nil {
				c.setup(e)
			}
			_, err := e.uc.UpdateRole(ctx, base().ID, c.rev, c.patch)
			require.Error(t, err)
			if c.field != "" {
				assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
				assert.Contains(t, errorx.From(err).Metadata(), "field."+c.field)
				return
			}
			require.ErrorIs(t, err, c.target)
			for k, v := range c.md {
				assert.Equal(t, v, errorx.From(err).Metadata()[k], k)
			}
			assert.Empty(t, e.audit.entries)
		})
	}
}

func TestRoleDelete(t *testing.T) {
	t.Parallel()
	e := newRoleTestEnv(t)
	old := roleTestCustom(biz.DataScopeDepartment, nil, "iam:user:read")
	gomock.InOrder(
		e.expectLockTenant(),
		e.roles.EXPECT().GetRole(gomock.Any(), tenantA, old.ID, biz.LockUpdate).Return(old, nil),
		e.roles.EXPECT().RoleInUse(gomock.Any(), tenantA, old.ID).Return(false, nil),
		e.roles.EXPECT().DeleteRole(gomock.Any(), tenantA, old.ID).Return(nil),
		e.expectBump(),
	)
	ctx := e.userCtx(principal.ScopeOrgAndBelow, []uuid.UUID{e.tree.A.ID}, "iam:*:*")
	require.NoError(t, e.uc.DeleteRole(ctx, old.ID, old.Revision))
	require.Len(t, e.audit.epochs, 1)
	assert.Equal(t, &biz.EpochAudit{Kind: biz.EpochGrant, Value: 2, Reason: "role_deleted"}, e.audit.epochs[0].New)
	assert.Equal(t, []string{"perm/role_deleted"}, e.metrics.bumps)
	require.Len(t, e.events.events, 1)
	assert.Equal(t, biz.PermissionChanged{
		PermVersion: 4, OrgTreeVersion: 2, Reason: biz.PermReasonRoleDeleted, RoleCodes: []string{"ops"},
	}, e.events.events[0].Payload)
	assert.Equal(t, []biz.AuditEntry{{
		TenantID: tenantA, Entity: "role", Action: "deleted", ResourceType: "iam.iot/Role",
		ResourceName: "roles/" + old.ID.String(), Old: old,
	}}, e.audit.entries)
}

func TestRoleDeleteErrors(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	old := roleTestCustom(biz.DataScopeAll, nil, "iam:user:read")
	locked := func(e *roleTestEnv) {
		e.expectLockTenant()
		e.roles.EXPECT().GetRole(gomock.Any(), tenantA, old.ID, biz.LockUpdate).Return(old.Clone(), nil)
	}
	cases := []struct {
		name   string
		setup  func(e *roleTestEnv)
		target error
	}{
		{name: "角色不存在", target: biz.ErrRoleNotFound, setup: func(e *roleTestEnv) {
			e.expectLockTenant()
			e.roles.EXPECT().GetRole(gomock.Any(), tenantA, old.ID, biz.LockUpdate).Return(nil, biz.ErrRoleNotFound)
		}},
		{name: "仍被使用", target: biz.ErrRoleInUse, setup: func(e *roleTestEnv) {
			locked(e)
			e.roles.EXPECT().RoleInUse(gomock.Any(), tenantA, old.ID).Return(true, nil)
		}},
		{name: "判定使用失败", target: boom, setup: func(e *roleTestEnv) {
			locked(e)
			e.roles.EXPECT().RoleInUse(gomock.Any(), tenantA, old.ID).Return(false, boom)
		}},
		{name: "删除失败", target: boom, setup: func(e *roleTestEnv) {
			locked(e)
			e.roles.EXPECT().RoleInUse(gomock.Any(), tenantA, old.ID).Return(false, nil)
			e.roles.EXPECT().DeleteRole(gomock.Any(), tenantA, old.ID).Return(boom)
		}},
		{name: "代次审计失败", target: boom, setup: func(e *roleTestEnv) {
			locked(e)
			e.roles.EXPECT().RoleInUse(gomock.Any(), tenantA, old.ID).Return(false, nil)
			e.roles.EXPECT().DeleteRole(gomock.Any(), tenantA, old.ID).Return(nil)
			e.audit.epochErr = boom
		}},
		{name: "递增版本失败", target: boom, setup: func(e *roleTestEnv) {
			locked(e)
			e.roles.EXPECT().RoleInUse(gomock.Any(), tenantA, old.ID).Return(false, nil)
			e.roles.EXPECT().DeleteRole(gomock.Any(), tenantA, old.ID).Return(nil)
			e.vrepo.EXPECT().BumpPermVersion(gomock.Any(), tenantA).Return(nil, boom)
		}},
		{name: "审计失败", target: boom, setup: func(e *roleTestEnv) {
			locked(e)
			e.roles.EXPECT().RoleInUse(gomock.Any(), tenantA, old.ID).Return(false, nil)
			e.roles.EXPECT().DeleteRole(gomock.Any(), tenantA, old.ID).Return(nil)
			e.expectBump()
			e.audit.err = boom
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newRoleTestEnv(t)
			c.setup(e)
			err := e.uc.DeleteRole(e.padmCtx(), old.ID, 0)
			require.ErrorIs(t, err, c.target)
			assert.Empty(t, e.audit.entries)
		})
	}
	e := newRoleTestEnv(t)
	locked(e)
	err := e.uc.DeleteRole(e.padmCtx(), old.ID, 99)
	require.ErrorIs(t, err, biz.ErrConflict)

	// 低权限调用方不能删除其权限未覆盖的角色（角色可管理性）。
	e = newRoleTestEnv(t)
	locked(e)
	err = e.uc.DeleteRole(e.userCtx(principal.ScopeAll, nil, "iam:role:*"), old.ID, 0)
	assertNotGrantable(t, err, "check", "target", "permission", "iam:user:read")
}
