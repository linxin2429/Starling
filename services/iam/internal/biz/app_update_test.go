package biz_test

import (
	"context"
	"net/netip"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// expectBefore 登记 UpdateApp 对应用行的 FOR UPDATE 读取与修改前全貌（含自定义部门）的读取。
func (e *appEnv) expectBefore(a *biz.App, roles []*biz.Role, owner *biz.User) {
	e.expectGet(a, biz.LockUpdate)
	e.expectLoad(a, roles, owner, true)
}

// expectNewOwner 登记新负责人的 FOR SHARE 读取。
func (e *appEnv) expectNewOwner(u *biz.User, err error) {
	e.users.EXPECT().GetUser(gomock.Any(), tenantA, appUserV, biz.LockShare).Return(u, err)
}

// appPtr 返回 v 的指针（构造可选字段）。
func appPtr[T any](v T) *T { return &v }

func TestAppUpdateFields(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		in      biz.AppUpdate
		setup   func(e *appEnv)
		patch   biz.AppPatch
		changed string
	}{
		{
			name: "显示名", in: biz.AppUpdate{DisplayName: appPtr("新名称")},
			patch: biz.AppPatch{DisplayName: appPtr("新名称")}, changed: "display_name",
		},
		{
			name: "描述（不取租户锁）", in: biz.AppUpdate{Description: appPtr("")},
			patch: biz.AppPatch{Description: appPtr("")}, changed: "description",
		},
		{
			name: "scopes", in: biz.AppUpdate{Scopes: &[]string{"device:*:read", "device:*:read"}},
			patch: biz.AppPatch{Scopes: &[]string{"device:*:read"}}, changed: "scopes",
		},
		{
			name: "白名单", in: biz.AppUpdate{IPAllowlist: &[]string{"10.1.2.3/8"}},
			patch: biz.AppPatch{IPAllowlist: &[]netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}}, changed: "ip_allowlist",
		},
		{
			name: "限流", in: biz.AppUpdate{SetRateLimit: true, RateLimit: &biz.AppRateLimit{RPS: 10, Burst: 20}},
			patch:   biz.AppPatch{SetRateLimit: true, RateLimit: &biz.AppRateLimit{RPS: 10, Burst: 20}},
			changed: "rate_limit",
		},
		{
			name: "角色（只改角色时 patch 为空）", in: biz.AppUpdate{RoleIDs: &[]uuid.UUID{appRoleHi, appRoleLow}},
			setup: func(e *appEnv) {
				gomock.InOrder(
					e.expectLockTenant(),
					e.roles.EXPECT().GetRoles(gomock.Any(), tenantA, []uuid.UUID{appRoleLow, appRoleHi}, biz.LockKeyShare).
						Return([]*biz.Role{lowRole(), hiRole()}, nil),
					e.apps.EXPECT().GetApp(gomock.Any(), tenantA, appID, biz.LockUpdate).Return(appApp(), nil),
				)
				e.expectLoad(appApp(), []*biz.Role{lowRole()}, appUser(appOwnerID, userDeptA), true)
				e.roles.EXPECT().ReplaceSubjectRoles(gomock.Any(), tenantA, biz.SubjectApp, appID,
					[]uuid.UUID{appRoleLow, appRoleHi}).Return([]uuid.UUID{appRoleHi}, nil, nil)
			},
			patch: biz.AppPatch{}, changed: "roles",
		},
		{
			name: "负责人", in: biz.AppUpdate{OwnerID: appPtr(appUserV)},
			setup: func(e *appEnv) {
				gomock.InOrder(
					e.expectLockTenant(),
					e.users.EXPECT().GetUser(gomock.Any(), tenantA, appUserV, biz.LockShare).
						Return(appUser(appUserV, userDeptB), nil),
					e.apps.EXPECT().GetApp(gomock.Any(), tenantA, appID, biz.LockUpdate).Return(appApp(), nil),
				)
				e.expectLoad(appApp(), []*biz.Role{lowRole()}, appUser(appOwnerID, userDeptA), true)
				e.deps.EXPECT().GetDepartment(gomock.Any(), tenantA, userDeptB, biz.LockNone).Return(appDept(userDeptB), nil)
			},
			patch: biz.AppPatch{OwnerUserID: appPtr(appUserV)}, changed: "owner",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newAppEnv(t)
			ctx := e.admin()
			if tc.in.Scopes != nil {
				e.expectLockTenant()
			}
			if tc.setup != nil {
				tc.setup(e)
			} else {
				e.expectBefore(appApp(), []*biz.Role{lowRole()}, appUser(appOwnerID, userDeptA))
			}
			updated := appWith(appApp(), func(a *biz.App) { a.Revision = 4 })
			e.apps.EXPECT().UpdateApp(gomock.Any(), tenantA, appID, tc.patch).Return(updated, nil)
			e.expectKeys("ak-1", "ak-2")
			in := tc.in
			in.ID, in.ExpectedRevision = appID, 3
			v, err := e.uc.Update(ctx, in)
			require.NoError(t, err)
			assert.Equal(t, int64(4), v.App.Revision)
			assert.Equal(t,
				[]biz.AppChanged{{AppID: appID, AccessKeyIDs: []string{"ak-1", "ak-2"}, Change: biz.AppUpdated}},
				e.appChanges())
			require.Equal(t, []string{"app.updated"}, e.auditActions())
			got := e.auditor.entries[0]
			assert.Equal(t, []string{tc.changed}, got.ChangedFields)
			assert.Equal(t, int64(3), got.Old.(*biz.AppView).App.Revision)
			assert.Same(t, v, got.New)
		})
	}
}

func TestAppUpdateNoChange(t *testing.T) {
	t.Parallel()
	// 与原值相同：不写库、不发布、不审计，返回修改前的应用；只改描述类字段时不取租户锁。
	e := newAppEnv(t)
	ctx := e.admin()
	a := appWith(appApp(), func(x *biz.App) { x.RateLimit = &biz.AppRateLimit{RPS: 5} })
	e.expectLockTenant()
	e.expectBefore(a, []*biz.Role{lowRole()}, appUser(appOwnerID, userDeptA))
	v, err := e.uc.Update(ctx, biz.AppUpdate{
		ID: appID, DisplayName: appPtr(a.DisplayName), Description: appPtr(a.Description), Scopes: &[]string{},
		IPAllowlist: &[]string{}, SetRateLimit: true, RateLimit: &biz.AppRateLimit{RPS: 5},
	})
	require.NoError(t, err)
	assert.Equal(t, a, v.App)
	assert.Empty(t, e.events.events)
	assert.Empty(t, e.auditor.entries)

	// 负责人未变化时不因其状态（已禁用）拒绝。
	e = newAppEnv(t)
	ctx = e.admin()
	owner := appUser(appOwnerID, userDeptA)
	owner.State = biz.UserDisabled
	e.expectLockTenant()
	e.users.EXPECT().GetUser(gomock.Any(), tenantA, appOwnerID, biz.LockShare).Return(owner, nil)
	e.expectBefore(appApp(), []*biz.Role{lowRole()}, owner)
	_, err = e.uc.Update(ctx, biz.AppUpdate{ID: appID, OwnerID: appPtr(appOwnerID)})
	require.NoError(t, err)
	assert.Empty(t, e.auditor.entries)
}

func TestAppUpdateValidation(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		in     biz.AppUpdate
		reason string
		md     map[string]string
	}{
		{"显示名空白", biz.AppUpdate{DisplayName: appPtr(" ")}, "INVALID_ARGUMENT", map[string]string{"field.app.display_name": "不能为空"}},
		{"角色为空", biz.AppUpdate{RoleIDs: &[]uuid.UUID{}}, "INVALID_ARGUMENT", map[string]string{"field.app.roles": "不能为空"}},
		{"负责人为空", biz.AppUpdate{OwnerID: appPtr(uuid.Nil)}, "INVALID_ARGUMENT", map[string]string{"field.app.owner": "不能为空"}},
		{"scopes 非法", biz.AppUpdate{Scopes: &[]string{"x"}}, "PERMISSION_PATTERN_INVALID", map[string]string{"permission": "x"}},
		{
			"白名单非法",
			biz.AppUpdate{IPAllowlist: &[]string{"bad"}},
			"INVALID_ARGUMENT",
			map[string]string{"field.app.ip_allowlist[0]": "须为 CIDR 或 IP 地址"},
		},
		{
			"限流超出",
			biz.AppUpdate{SetRateLimit: true, RateLimit: &biz.AppRateLimit{RPS: 10001}},
			"INVALID_ARGUMENT",
			map[string]string{"field.app.rate_limit.requests_per_second": "须为 1～10000"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newAppEnv(t)
			ctx := e.admin()
			in := tc.in
			in.ID = appID
			_, err := e.uc.Update(ctx, in)
			assertAppErr(t, err, tc.reason, tc.md)
			assert.Empty(t, e.tx.tenants, "校验失败时不进入事务")
		})
	}
}

func TestAppUpdateRejections(t *testing.T) {
	t.Parallel()
	disabledV := appUser(appUserV, userDeptA)
	disabledV.State = biz.UserDisabled
	// grantRole 是 R（device:*:*，DEPARTMENT），scopes 收窄为 device:*:read 的应用。
	narrowed := appWith(appApp(), func(a *biz.App) { a.Scopes = []string{"device:*:read"} })
	cases := []struct {
		name   string
		caller func(e *appEnv) context.Context
		in     biz.AppUpdate
		setup  func(e *appEnv)
		reason string
		md     map[string]string
		is     error
	}{
		{
			name: "修改前不可管理", caller: (*appEnv).low, in: biz.AppUpdate{Description: appPtr("x")},
			setup: func(e *appEnv) {
				e.expectBefore(appApp(), []*biz.Role{hiRole()}, appUser(appOwnerID, userDeptA))
			},
			reason: "PERMISSION_NOT_GRANTABLE",
			md:     map[string]string{"check": "target", "app_id": appID.String(), "permission": "device:*:*"},
		},
		{
			name: "修改后不可管理：清空 scopes", caller: (*appEnv).low, in: biz.AppUpdate{Scopes: &[]string{}},
			setup: func(e *appEnv) {
				e.expectBefore(narrowed, []*biz.Role{hiRole()}, appUser(appOwnerID, userDeptA))
			},
			reason: "PERMISSION_NOT_GRANTABLE",
			md:     map[string]string{"check": "target", "app_id": appID.String(), "permission": "device:*:*"},
		},
		{
			name: "修改后不可管理：移交给不可见部门的负责人", caller: (*appEnv).self, in: biz.AppUpdate{OwnerID: appPtr(appUserV)},
			setup: func(e *appEnv) {
				e.expectLockTenant()
				e.expectNewOwner(appUser(appUserV, userDeptB), nil)
				role := userRole(appRoleLow, biz.DataScopeDepartment, "device:*:read")
				e.expectBefore(appApp(), []*biz.Role{role}, appUser(appOwnerID, uuid.Nil))
				e.deps.EXPECT().GetDepartment(gomock.Any(), tenantA, userDeptB, biz.LockNone).Return(appDept(userDeptB), nil)
			},
			reason: "PERMISSION_NOT_GRANTABLE", md: map[string]string{"check": "target", "app_id": appID.String()},
		},
		{
			name: "新增角色越权", caller: (*appEnv).low, in: biz.AppUpdate{RoleIDs: &[]uuid.UUID{appRoleLow, appRoleHi}},
			setup: func(e *appEnv) {
				e.expectLockTenant()
				e.roles.EXPECT().GetRoles(gomock.Any(), tenantA, gomock.Any(), biz.LockKeyShare).
					Return([]*biz.Role{lowRole(), hiRole()}, nil)
				e.expectBefore(appApp(), []*biz.Role{lowRole()}, appUser(appOwnerID, userDeptA))
			},
			reason: "PERMISSION_NOT_GRANTABLE", md: map[string]string{"check": "permission", "permission": "device:*:*"},
		},
		{
			name: "新增角色不存在先于应用判定", in: biz.AppUpdate{RoleIDs: &[]uuid.UUID{appRoleHi}},
			setup: func(e *appEnv) {
				e.expectLockTenant()
				e.roles.EXPECT().GetRoles(gomock.Any(), tenantA, gomock.Any(), biz.LockKeyShare).Return(nil, nil)
			},
			reason: "ROLE_NOT_FOUND", md: map[string]string{"role": appRoleHi.String()},
		},
		{
			name: "scopes 越权", caller: (*appEnv).low, in: biz.AppUpdate{Scopes: &[]string{"device:x:write"}},
			setup: func(e *appEnv) {
				e.expectBefore(appApp(), []*biz.Role{lowRole()}, appUser(appOwnerID, userDeptA))
			},
			reason: "PERMISSION_NOT_GRANTABLE", md: map[string]string{"check": "permission", "permission": "device:x:write"},
		},
		{
			name: "移交给已禁用的用户", in: biz.AppUpdate{OwnerID: appPtr(appUserV)},
			setup: func(e *appEnv) {
				e.expectLockTenant()
				e.expectNewOwner(disabledV, nil)
				e.expectBefore(appApp(), []*biz.Role{lowRole()}, appUser(appOwnerID, userDeptA))
			},
			reason: "INVALID_ARGUMENT", md: map[string]string{"field.app.owner": "负责人须为有效用户"},
		},
		{
			name: "移交给不可见的用户", caller: (*appEnv).dept, in: biz.AppUpdate{OwnerID: appPtr(appUserV)},
			setup: func(e *appEnv) {
				e.expectLockTenant()
				e.expectNewOwner(appUser(appUserV, userDeptB), nil)
				role := userRole(appRoleLow, biz.DataScopeSelf, "device:*:read")
				e.expectBefore(appApp(), []*biz.Role{role}, appUser(appOwnerID, userDeptA))
			},
			reason: "USER_NOT_FOUND", md: map[string]string{"user_id": appUserV.String()},
		},
		{
			name: "移交给不存在的用户", in: biz.AppUpdate{OwnerID: appPtr(appUserV)},
			setup: func(e *appEnv) {
				e.expectLockTenant()
				e.expectNewOwner(nil, biz.ErrUserNotFound.WithMetadata("user_id", appUserV.String()))
				e.expectBefore(appApp(), []*biz.Role{lowRole()}, appUser(appOwnerID, userDeptA))
			},
			reason: "USER_NOT_FOUND", md: map[string]string{"user_id": appUserV.String()},
		},
		{
			name: "新负责人读取失败立即返回", in: biz.AppUpdate{OwnerID: appPtr(appUserV)},
			setup: func(e *appEnv) {
				e.expectLockTenant()
				e.expectNewOwner(nil, errUserBoom)
			},
			is: errUserBoom,
		},
		{
			name: "新负责人可见性判定失败立即返回", in: biz.AppUpdate{OwnerID: appPtr(appUserV)},
			caller: func(e *appEnv) context.Context {
				return e.caller(2, []uuid.UUID{userDeptA}, "iam:*:*", "device:*:*") // 本部门及下级
			},
			setup: func(e *appEnv) {
				e.expectLockTenant()
				e.expectNewOwner(appUser(appUserV, userDeptB), nil)
				e.deps.EXPECT().ExpandSubtrees(gomock.Any(), tenantA, []uuid.UUID{userDeptA}, gomock.Any()).
					Return(nil, errUserBoom)
			},
			is: errUserBoom,
		},
		{
			name: "etag 冲突", in: biz.AppUpdate{Description: appPtr("x"), ExpectedRevision: 2},
			setup: func(e *appEnv) {
				e.expectBefore(appApp(), []*biz.Role{lowRole()}, appUser(appOwnerID, userDeptA))
			},
			reason: "CONFLICT",
		},
		{
			name: "改名重复原样返回", in: biz.AppUpdate{DisplayName: appPtr("重复")},
			setup: func(e *appEnv) {
				e.expectBefore(appApp(), []*biz.Role{lowRole()}, appUser(appOwnerID, userDeptA))
				e.apps.EXPECT().UpdateApp(gomock.Any(), tenantA, appID, gomock.Any()).
					Return(nil, biz.ErrAppNameDuplicated.WithMetadata("display_name", "重复"))
			},
			reason: "APP_NAME_DUPLICATED", md: map[string]string{"display_name": "重复"},
		},
		{
			name: "租户锁失败", in: biz.AppUpdate{RoleIDs: &[]uuid.UUID{appRoleLow}},
			setup: func(e *appEnv) {
				e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), tenantA).Return(nil, errUserBoom)
			},
			is: errUserBoom,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newAppEnv(t)
			ctx := e.admin()
			if tc.caller != nil {
				ctx = tc.caller(e)
			}
			if tc.in.Scopes != nil {
				e.expectLockTenant()
			}
			tc.setup(e)
			in := tc.in
			in.ID = appID
			_, err := e.uc.Update(ctx, in)
			if tc.is != nil {
				require.ErrorIs(t, err, tc.is)
			} else {
				assertAppErr(t, err, tc.reason, tc.md)
			}
			assert.Empty(t, e.auditor.entries)
			assert.Empty(t, e.events.events)
		})
	}
}

func TestAppUpdateRemoveRoleWithoutGrant(t *testing.T) {
	t.Parallel()
	// 移除角色不做可授予性判定：padm 移除（异常数据中的）不可分配模板角色，若误判新增会被 ④ 拒绝。
	e := newAppEnv(t)
	ctx := e.padm()
	tp, ok := e.cat.Template(biz.TemplatePlatformSuperAdmin)
	require.True(t, ok)
	psa := &biz.Role{
		ID: appRoleHi, TenantID: tenantA, TemplateCode: tp.Code, DataScope: tp.DataScope,
		Permissions: tp.Permissions,
	}
	e.expectLockTenant()
	e.roles.EXPECT().GetRoles(gomock.Any(), tenantA, []uuid.UUID{appRoleLow}, biz.LockKeyShare).
		Return([]*biz.Role{lowRole()}, nil)
	e.expectBefore(appApp(), []*biz.Role{lowRole(), psa}, appUser(appOwnerID, userDeptA))
	e.apps.EXPECT().UpdateApp(gomock.Any(), tenantA, appID, biz.AppPatch{}).
		Return(appWith(appApp(), func(a *biz.App) { a.Revision = 4 }), nil)
	e.roles.EXPECT().ReplaceSubjectRoles(gomock.Any(), tenantA, biz.SubjectApp, appID, []uuid.UUID{appRoleLow}).
		Return(nil, []uuid.UUID{appRoleHi}, nil)
	e.expectKeys()
	v, err := e.uc.Update(ctx, biz.AppUpdate{ID: appID, RoleIDs: &[]uuid.UUID{appRoleLow}})
	require.NoError(t, err)
	assert.Equal(t, []uuid.UUID{appRoleLow}, v.RoleIDs)
	assert.Equal(t, []uuid.UUID{appRoleLow, appRoleHi}, e.auditor.entries[0].Old.(*biz.AppView).RoleIDs)
}

func TestAppUpdateDeletedOwnerRolesOnly(t *testing.T) {
	t.Parallel()
	// 负责人已删除的应用只改角色：新增角色按「没有部门」判定（uuid.Nil），不解引用 nil 负责人。
	e := newAppEnv(t)
	ctx := e.low()
	r1 := userRole(appRoleLow, biz.DataScopeDepartment, "device:*:read")
	r2 := userRole(appRoleHi, biz.DataScopeDepartmentAndBelow, "device:x:read")
	e.expectLockTenant()
	e.roles.EXPECT().GetRoles(gomock.Any(), tenantA, []uuid.UUID{appRoleLow, appRoleHi}, biz.LockKeyShare).
		Return([]*biz.Role{r1, r2}, nil)
	e.expectBefore(appApp(), []*biz.Role{r1}, nil)
	e.apps.EXPECT().UpdateApp(gomock.Any(), tenantA, appID, biz.AppPatch{}).
		Return(appWith(appApp(), func(a *biz.App) { a.Revision = 4 }), nil)
	e.roles.EXPECT().ReplaceSubjectRoles(gomock.Any(), tenantA, biz.SubjectApp, appID, gomock.Any()).
		Return(nil, nil, nil)
	e.expectKeys("ak-1")
	v, err := e.uc.Update(ctx, biz.AppUpdate{ID: appID, RoleIDs: &[]uuid.UUID{appRoleHi, appRoleLow}})
	require.NoError(t, err)
	assert.Equal(t, int64(4), v.App.Revision, "只改角色也递增 revision")
	assert.Equal(t, []string{"roles"}, e.auditor.entries[0].ChangedFields)
}

func TestAppUpdateWriteFailures(t *testing.T) {
	t.Parallel()
	cases := map[string]func(e *appEnv){
		"写入角色绑定失败": func(e *appEnv) {
			e.apps.EXPECT().UpdateApp(gomock.Any(), tenantA, appID, gomock.Any()).Return(appApp(), nil)
			e.roles.EXPECT().ReplaceSubjectRoles(gomock.Any(), tenantA, biz.SubjectApp, appID, gomock.Any()).
				Return(nil, nil, errUserBoom)
		},
		"读取 AK 失败": func(e *appEnv) {
			e.apps.EXPECT().UpdateApp(gomock.Any(), tenantA, appID, gomock.Any()).Return(appApp(), nil)
			e.roles.EXPECT().ReplaceSubjectRoles(gomock.Any(), tenantA, biz.SubjectApp, appID, gomock.Any()).
				Return(nil, nil, nil)
			e.keys.EXPECT().AccessKeyIDsOfApp(gomock.Any(), tenantA, appID).Return(nil, errUserBoom)
		},
		"读取新角色的自定义部门失败": func(*appEnv) {},
	}
	for name, setup := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newAppEnv(t)
			ctx := e.admin()
			custom := userRole(appRoleHi, biz.DataScopeCustom, "device:x:read")
			custom.CustomDepartmentIDs = []uuid.UUID{userDeptB}
			e.expectLockTenant()
			e.roles.EXPECT().GetRoles(gomock.Any(), tenantA, gomock.Any(), biz.LockKeyShare).
				Return([]*biz.Role{lowRole(), custom}, nil)
			e.expectBefore(appApp(), []*biz.Role{lowRole()}, appUser(appOwnerID, userDeptA))
			if name == "读取新角色的自定义部门失败" {
				e.deps.EXPECT().GetDepartments(gomock.Any(), tenantA, []uuid.UUID{userDeptB}, biz.LockNone).
					Return(nil, errUserBoom)
			} else {
				e.deps.EXPECT().GetDepartments(gomock.Any(), tenantA, []uuid.UUID{userDeptB}, biz.LockNone).
					Return([]*biz.Department{appDept(userDeptB)}, nil)
			}
			setup(e)
			_, err := e.uc.Update(ctx, biz.AppUpdate{ID: appID, RoleIDs: &[]uuid.UUID{appRoleLow, appRoleHi}})
			require.ErrorIs(t, err, errUserBoom)
		})
	}
}
