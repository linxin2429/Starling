package biz_test

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// appCreateInput 返回合法的创建输入（负责人 appOwnerID、角色 lowRole）。
func appCreateInput() biz.AppCreate {
	return biz.AppCreate{
		DisplayName: "订单同步", Description: "同步订单", RoleIDs: []uuid.UUID{appRoleLow, appRoleLow},
		Scopes: []string{"device:*:read", "device:*:read"}, IPAllowlist: []string{"192.0.2.1", "10.1.2.3/8"},
		RateLimit: &biz.AppRateLimit{RPS: 100}, OwnerID: appOwnerID,
	}
}

func TestAppCommonGuards(t *testing.T) {
	t.Parallel()
	calls := map[string]func(ctx context.Context, uc *biz.AppUsecase) error{
		"Get": func(ctx context.Context, uc *biz.AppUsecase) error { _, err := uc.Get(ctx, appID); return err },
		"List": func(ctx context.Context, uc *biz.AppUsecase) error {
			_, err := uc.List(ctx, listing.Query{})
			return err
		},
		"Create": func(ctx context.Context, uc *biz.AppUsecase) error {
			_, err := uc.Create(ctx, appCreateInput())
			return err
		},
		"Update": func(ctx context.Context, uc *biz.AppUsecase) error {
			_, err := uc.Update(ctx, biz.AppUpdate{ID: appID})
			return err
		},
		"Disable": func(ctx context.Context, uc *biz.AppUsecase) error { _, err := uc.Disable(ctx, appID, 0); return err },
		"Enable":  func(ctx context.Context, uc *biz.AppUsecase) error { _, err := uc.Enable(ctx, appID, 0); return err },
		"Delete":  func(ctx context.Context, uc *biz.AppUsecase) error { return uc.Delete(ctx, appID, 0, false) },
		"GetAccessKey": func(ctx context.Context, uc *biz.AppUsecase) error {
			_, err := uc.GetAccessKey(ctx, appID, appKeyID)
			return err
		},
		"ListAccessKeys": func(ctx context.Context, uc *biz.AppUsecase) error {
			_, err := uc.ListAccessKeys(ctx, appID, listing.Page{Limit: 1})
			return err
		},
		"CreateAccessKey": func(ctx context.Context, uc *biz.AppUsecase) error {
			_, err := uc.CreateAccessKey(ctx, biz.AccessKeyCreate{AppID: appID})
			return err
		},
		"DeleteAccessKey": func(ctx context.Context, uc *biz.AppUsecase) error {
			return uc.DeleteAccessKey(ctx, appID, appKeyID)
		},
		"RotateAccessKey": func(ctx context.Context, uc *biz.AppUsecase) error {
			_, err := uc.RotateAccessKey(ctx, appID, appKeyID, nil)
			return err
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// 无主体。
			e := newAppEnv(t)
			err := call(t.Context(), e.uc)
			assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err), "%v", err)

			// 平台租户一律不开放，且不读取租户的功能。
			e = newAppEnv(t)
			ctx := principal.WithPrincipal(t.Context(), &principal.Principal{
				Type: principal.TypeUser, ID: userAdminID.String(), TenantID: biz.PlatformTenantID.String(),
				PlatformAdmin: true, DataScope: principal.ScopeAll,
			})
			assertAppErr(t, call(ctx, e.uc), "FEATURE_NOT_ENABLED", map[string]string{"feature": "open_api"})

			// 未开通 open_api 的套餐（basic）。
			e = newAppEnv(t)
			e.plan = "basic"
			assertAppErr(t, call(e.padm(), e.uc), "FEATURE_NOT_ENABLED", map[string]string{"feature": "open_api"})
		})
	}
}

func TestAppCreate(t *testing.T) {
	t.Parallel()
	e := newAppEnv(t)
	ctx := e.admin()
	var inserted *biz.App
	gomock.InOrder(
		e.expectLockTenant(),
		e.apps.EXPECT().CountApps(gomock.Any(), tenantA, []listing.FilterCondition(nil), biz.OrgScope{All: true}).
			Return(int64(biz.MaxAppsPerTenant-1), nil),
		e.roles.EXPECT().GetRoles(gomock.Any(), tenantA, []uuid.UUID{appRoleLow}, biz.LockKeyShare).
			Return([]*biz.Role{lowRole()}, nil),
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, appOwnerID, biz.LockShare).
			Return(appUser(appOwnerID, userDeptA), nil),
		e.apps.EXPECT().InsertApp(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, a *biz.App) error {
			inserted = a
			return nil
		}),
		e.roles.EXPECT().InsertSubjectBindings(gomock.Any(), tenantA, biz.SubjectApp, gomock.Any()).
			DoAndReturn(func(_ context.Context, _ uuid.UUID, _ biz.SubjectType, b map[uuid.UUID][]uuid.UUID) error {
				assert.Equal(t, map[uuid.UUID][]uuid.UUID{inserted.ID: {appRoleLow}}, b)
				assert.Empty(t, e.auditor.entries, "审计在写入绑定之后")
				return nil
			}),
	)
	v, err := e.uc.Create(ctx, appCreateInput())
	require.NoError(t, err)
	require.NotNil(t, inserted)
	assert.Equal(t, &biz.App{
		ID: inserted.ID, TenantID: tenantA, DisplayName: "订单同步", Description: "同步订单", State: biz.AppStateActive,
		Scopes: []string{"device:*:read"},
		IPAllowlist: []netip.Prefix{
			netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("192.0.2.1/32"),
		},
		RateLimit: &biz.AppRateLimit{RPS: 100}, OwnerUserID: appOwnerID, Revision: 1, CreatedAt: appNow,
		UpdatedAt: appNow, CreatedBy: "user:" + userAdminID.String(), UpdatedBy: "user:" + userAdminID.String(),
	}, inserted)
	assert.Equal(t, []uuid.UUID{appRoleLow}, v.RoleIDs)
	assert.Same(t, inserted, v.App)
	require.Equal(t, []string{"app.created"}, e.auditActions())
	got := e.auditor.entries[0]
	assert.Equal(t, biz.AppResourceType, got.ResourceType)
	assert.Equal(t, "apps/"+inserted.ID.String(), got.ResourceName)
	assert.True(t, got.Old == nil)
	assert.Same(t, v, got.New)
	assert.Empty(t, e.events.events, "CreateApp 不发布事件")
}

func TestAppCreateDefaultOwner(t *testing.T) {
	t.Parallel()
	// 默认负责人为调用方本人：即使本人所在部门对自己的数据范围不可见，也不判定可见性。
	e := newAppEnv(t)
	ctx := e.dept()
	in := appCreateInput()
	in.OwnerID, in.Scopes = uuid.Nil, nil
	e.expectLockTenant()
	e.apps.EXPECT().CountApps(gomock.Any(), tenantA, gomock.Any(), gomock.Any()).Return(int64(0), nil)
	e.roles.EXPECT().GetRoles(gomock.Any(), tenantA, []uuid.UUID{appRoleLow}, biz.LockKeyShare).
		Return([]*biz.Role{userRole(appRoleLow, biz.DataScopeSelf, "device:*:read")}, nil)
	e.users.EXPECT().GetUser(gomock.Any(), tenantA, userAdminID, biz.LockShare).
		Return(appUser(userAdminID, userDeptB), nil)
	e.apps.EXPECT().InsertApp(gomock.Any(), gomock.Any()).Return(nil)
	e.roles.EXPECT().InsertSubjectBindings(gomock.Any(), tenantA, biz.SubjectApp, gomock.Any()).Return(nil)
	v, err := e.uc.Create(ctx, in)
	require.NoError(t, err)
	assert.Equal(t, userAdminID, v.App.OwnerUserID)
	assert.Nil(t, v.App.Scopes, "空 scopes 规范为 nil")
}

func TestAppCreateErrors(t *testing.T) {
	t.Parallel()
	tpl := func(e *appEnv) *biz.Role {
		tp, ok := e.cat.Template(biz.TemplatePlatformSuperAdmin)
		require.True(t, ok)
		return &biz.Role{
			ID: appRoleHi, TenantID: tenantA, Code: tp.Code, TemplateCode: tp.Code, DataScope: tp.DataScope,
			Permissions: tp.Permissions,
		}
	}
	// prefix 登记租户锁、计数、角色与负责人的读取。
	prefix := func(e *appEnv, roles []*biz.Role, ids []uuid.UUID, owner *biz.User, ownerErr error) {
		e.expectLockTenant()
		e.apps.EXPECT().CountApps(gomock.Any(), tenantA, gomock.Any(), gomock.Any()).Return(int64(10), nil)
		e.roles.EXPECT().GetRoles(gomock.Any(), tenantA, ids, biz.LockKeyShare).Return(roles, nil)
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, appOwnerID, biz.LockShare).Return(owner, ownerErr)
	}
	low := []uuid.UUID{appRoleLow}
	cases := []struct {
		name   string
		caller func(e *appEnv) context.Context
		mutate func(in *biz.AppCreate)
		setup  func(e *appEnv)
		reason string
		md     map[string]string
		is     error
	}{
		{
			name: "显示名空白", mutate: func(in *biz.AppCreate) { in.DisplayName = " \t" },
			reason: "INVALID_ARGUMENT", md: map[string]string{"field.app.display_name": "不能为空"},
		},
		{
			name: "没有角色", mutate: func(in *biz.AppCreate) { in.RoleIDs = nil },
			reason: "INVALID_ARGUMENT", md: map[string]string{"field.app.roles": "至少 1 个"},
		},
		{
			name: "scopes 模式非法", mutate: func(in *biz.AppCreate) { in.Scopes = []string{"a:b"} },
			reason: "PERMISSION_PATTERN_INVALID", md: map[string]string{"permission": "a:b"},
		},
		{
			name: "白名单非法", mutate: func(in *biz.AppCreate) { in.IPAllowlist = []string{"10.0.0.1", "x"} },
			reason: "INVALID_ARGUMENT", md: map[string]string{"field.app.ip_allowlist[1]": "须为 CIDR 或 IP 地址"},
		},
		{
			name: "限流缺少 rps", mutate: func(in *biz.AppCreate) { in.RateLimit = &biz.AppRateLimit{Burst: 3} },
			reason: "INVALID_ARGUMENT", md: map[string]string{"field.app.rate_limit.requests_per_second": "必填"},
		},
		{
			name: "代租户未指定负责人", caller: (*appEnv).padm, mutate: func(in *biz.AppCreate) { in.OwnerID = uuid.Nil },
			reason: "INVALID_ARGUMENT", md: map[string]string{"field.app.owner": "代租户创建应用时必须指定负责人"},
		},
		{
			name: "应用数达到上限",
			setup: func(e *appEnv) {
				e.expectLockTenant()
				e.apps.EXPECT().CountApps(gomock.Any(), tenantA, gomock.Any(), gomock.Any()).
					Return(int64(biz.MaxAppsPerTenant), nil)
			},
			reason: "PRECONDITION_FAILED", md: map[string]string{"limit": "1000"},
		},
		{
			name: "角色不存在",
			setup: func(e *appEnv) {
				e.expectLockTenant()
				e.apps.EXPECT().CountApps(gomock.Any(), tenantA, gomock.Any(), gomock.Any()).Return(int64(0), nil)
				e.roles.EXPECT().GetRoles(gomock.Any(), tenantA, low, biz.LockKeyShare).Return(nil, nil)
			},
			reason: "ROLE_NOT_FOUND", md: map[string]string{"role": appRoleLow.String()},
		},
		{
			name: "负责人不存在",
			setup: func(e *appEnv) {
				prefix(e, []*biz.Role{lowRole()}, low, nil,
					biz.ErrUserNotFound.WithMetadata("user_id", appOwnerID.String()))
			},
			reason: "USER_NOT_FOUND", md: map[string]string{"user_id": appOwnerID.String()},
		},
		{
			name: "负责人不可见", caller: (*appEnv).dept,
			setup:  func(e *appEnv) { prefix(e, []*biz.Role{lowRole()}, low, appUser(appOwnerID, userDeptB), nil) },
			reason: "USER_NOT_FOUND", md: map[string]string{"user_id": appOwnerID.String()},
		},
		{
			name: "负责人已禁用",
			setup: func(e *appEnv) {
				owner := appUser(appOwnerID, userDeptA)
				owner.State = biz.UserDisabled
				prefix(e, []*biz.Role{lowRole()}, low, owner, nil)
			},
			reason: "INVALID_ARGUMENT", md: map[string]string{"field.app.owner": "负责人须为有效用户"},
		},
		{
			name:  "读取负责人失败",
			setup: func(e *appEnv) { prefix(e, []*biz.Role{lowRole()}, low, nil, errUserBoom) },
			is:    errUserBoom,
		},
		{
			name: "角色权限超出调用方", caller: (*appEnv).low,
			mutate: func(in *biz.AppCreate) { in.RoleIDs, in.Scopes = []uuid.UUID{appRoleHi}, nil },
			setup: func(e *appEnv) {
				prefix(e, []*biz.Role{hiRole()}, []uuid.UUID{appRoleHi}, appUser(appOwnerID, userDeptA), nil)
			},
			reason: "PERMISSION_NOT_GRANTABLE", md: map[string]string{"check": "permission", "permission": "device:*:*"},
		},
		{
			name: "角色数据范围宽于调用方", caller: (*appEnv).dept,
			setup:  func(e *appEnv) { prefix(e, []*biz.Role{lowRole()}, low, appUser(appOwnerID, userDeptA), nil) },
			reason: "PERMISSION_NOT_GRANTABLE", md: map[string]string{"check": "data_scope"},
		},
		{
			name: "不可分配的模板（padm 也拒绝）", caller: (*appEnv).padm,
			mutate: func(in *biz.AppCreate) { in.RoleIDs, in.Scopes = []uuid.UUID{appRoleHi}, nil },
			setup: func(e *appEnv) {
				prefix(e, []*biz.Role{tpl(e)}, []uuid.UUID{appRoleHi}, appUser(appOwnerID, userDeptA), nil)
			},
			reason: "PERMISSION_NOT_GRANTABLE", md: map[string]string{"check": "permission"},
		},
		{
			name: "scopes 超出调用方", caller: (*appEnv).low,
			mutate: func(in *biz.AppCreate) { in.Scopes = []string{"device:x:write"} },
			setup:  func(e *appEnv) { prefix(e, []*biz.Role{lowRole()}, low, appUser(appOwnerID, userDeptA), nil) },
			reason: "PERMISSION_NOT_GRANTABLE", md: map[string]string{"check": "permission", "permission": "device:x:write"},
		},
		{
			name: "显示名重复原样返回",
			setup: func(e *appEnv) {
				prefix(e, []*biz.Role{lowRole()}, low, appUser(appOwnerID, userDeptA), nil)
				e.apps.EXPECT().InsertApp(gomock.Any(), gomock.Any()).
					Return(biz.ErrAppNameDuplicated.WithMetadata("display_name", "订单同步"))
			},
			reason: "APP_NAME_DUPLICATED", md: map[string]string{"display_name": "订单同步"},
		},
		{
			name: "写入绑定失败",
			setup: func(e *appEnv) {
				prefix(e, []*biz.Role{lowRole()}, low, appUser(appOwnerID, userDeptA), nil)
				e.apps.EXPECT().InsertApp(gomock.Any(), gomock.Any()).Return(nil)
				e.roles.EXPECT().InsertSubjectBindings(gomock.Any(), tenantA, biz.SubjectApp, gomock.Any()).
					Return(errUserBoom)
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
			in := appCreateInput()
			if tc.mutate != nil {
				tc.mutate(&in)
			}
			if tc.setup != nil {
				tc.setup(e)
			}
			_, err := e.uc.Create(ctx, in)
			if tc.is != nil {
				require.ErrorIs(t, err, tc.is)
			} else {
				assertAppErr(t, err, tc.reason, tc.md)
			}
			assert.Empty(t, e.auditor.entries)
		})
	}
}

func TestAppGet(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		caller  func(e *appEnv) context.Context
		app     *biz.App
		owner   *biz.User
		visible bool
	}{
		{name: "系统管理员", caller: (*appEnv).admin, app: appApp(), owner: appUser(appOwnerID, userDeptB), visible: true},
		{name: "部门内负责人", caller: (*appEnv).dept, app: appApp(), owner: appUser(appOwnerID, userDeptA), visible: true},
		{name: "部门外负责人不可见", caller: (*appEnv).dept, app: appApp(), owner: appUser(appOwnerID, userDeptB)},
		{name: "负责人已删除对部门类不可见", caller: (*appEnv).dept, app: appApp()},
		{name: "padm 可见", caller: (*appEnv).padm, app: appApp(), owner: appUser(appOwnerID, userDeptB), visible: true},
		{name: "SELF 只见本人创建", caller: (*appEnv).self, app: appApp(), visible: true},
		{
			name: "SELF 看不到他人创建", caller: (*appEnv).self,
			app: appWith(appApp(), func(a *biz.App) { a.CreatedBy = "user:other" }),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newAppEnv(t)
			ctx := tc.caller(e)
			e.expectGet(tc.app, biz.LockNone)
			e.expectLoad(tc.app, []*biz.Role{hiRole(), lowRole()}, tc.owner, false)
			v, err := e.uc.Get(ctx, appID)
			if !tc.visible {
				assertAppErr(t, err, "APP_NOT_FOUND", map[string]string{"app_id": appID.String()})
				return
			}
			require.NoError(t, err)
			assert.Equal(t, []uuid.UUID{appRoleLow, appRoleHi}, v.RoleIDs, "角色 ID 升序")
			assert.Equal(t, tc.app, v.App)
			assert.Empty(t, e.tx.tenants, "只在只读快照中读取，不开启读写事务")
		})
	}

	e := newAppEnv(t)
	ctx := e.admin()
	e.apps.EXPECT().GetApp(gomock.Any(), tenantA, appID, biz.LockNone).Return(nil, biz.ErrAppNotFound)
	_, err := e.uc.Get(ctx, appID)
	require.ErrorIs(t, err, biz.ErrAppNotFound)

	e = newAppEnv(t)
	ctx = e.admin()
	e.expectGet(appApp(), biz.LockNone)
	e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectApp, appID).Return(nil, errUserBoom)
	_, err = e.uc.Get(ctx, appID)
	require.ErrorIs(t, err, errUserBoom)
}

func TestAppStateLoad(t *testing.T) {
	t.Parallel()
	owner := appUser(appOwnerID, userDeptA)
	// 负责人部门已删除：按没有部门处理（部门类调用方看不到该应用）。
	e := newAppEnv(t)
	ctx := e.dept()
	e.expectGet(appApp(), biz.LockNone)
	e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectApp, appID).Return([]*biz.Role{lowRole()}, nil)
	e.users.EXPECT().GetUser(gomock.Any(), tenantA, appOwnerID, biz.LockNone).Return(owner, nil)
	e.deps.EXPECT().GetDepartment(gomock.Any(), tenantA, userDeptA, biz.LockNone).Return(nil, biz.ErrDepartmentNotFound)
	_, err := e.uc.Get(ctx, appID)
	assertAppErr(t, err, "APP_NOT_FOUND", nil)

	cases := map[string]func(e *appEnv){
		"读取负责人失败": func(e *appEnv) {
			e.users.EXPECT().GetUser(gomock.Any(), tenantA, appOwnerID, biz.LockNone).Return(nil, errUserBoom)
		},
		"读取负责人部门失败": func(e *appEnv) {
			e.users.EXPECT().GetUser(gomock.Any(), tenantA, appOwnerID, biz.LockNone).Return(owner, nil)
			e.deps.EXPECT().GetDepartment(gomock.Any(), tenantA, userDeptA, biz.LockNone).Return(nil, errUserBoom)
		},
		"读取自定义部门失败": func(e *appEnv) {
			e.expectOwnerRead(appOwnerID, owner)
			e.deps.EXPECT().GetDepartments(gomock.Any(), tenantA, []uuid.UUID{userDeptB}, biz.LockNone).
				Return(nil, errUserBoom)
		},
	}
	for name, setup := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newAppEnv(t)
			ctx := e.admin()
			custom := userRole(appRoleLow, biz.DataScopeCustom, "device:*:read")
			custom.CustomDepartmentIDs = []uuid.UUID{userDeptB}
			e.expectGet(appApp(), biz.LockUpdate)
			e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectApp, appID).Return([]*biz.Role{custom}, nil)
			setup(e)
			e.expectLockTenant()
			require.ErrorIs(t, e.uc.Delete(ctx, appID, 0, true), errUserBoom)
		})
	}
}

func TestAppList(t *testing.T) {
	t.Parallel()
	e := newAppEnv(t)
	ctx := e.dept()
	other := appWith(appApp(), func(a *biz.App) { a.ID = appUserV })
	q := listing.Query{
		Filter: []listing.FilterCondition{{Field: "state", Op: listing.OpEq, Value: "STATE_ACTIVE"}},
		Page:   listing.Page{Limit: 3},
	}
	scope := biz.OrgScope{Departments: []uuid.UUID{userDeptA}}
	e.apps.EXPECT().ListApps(gomock.Any(), tenantA, q, scope).Return([]*biz.App{appApp(), other}, nil)
	e.apps.EXPECT().CountApps(gomock.Any(), tenantA, q.Filter, scope).Return(int64(7), nil)
	e.roles.EXPECT().SubjectRoleIDs(gomock.Any(), tenantA, biz.SubjectApp, []uuid.UUID{appID, appUserV}).
		Return(map[uuid.UUID][]uuid.UUID{appID: {appRoleHi, appRoleLow}}, nil)
	list, err := e.uc.List(ctx, q)
	require.NoError(t, err)
	assert.Equal(t, int64(7), list.Total)
	require.Len(t, list.Apps, 2)
	assert.Equal(t, []uuid.UUID{appRoleLow, appRoleHi}, list.Apps[0].RoleIDs)
	assert.Empty(t, list.Apps[1].RoleIDs)

	// 空结果不读取角色；读取失败原样返回。
	e = newAppEnv(t)
	ctx = e.self()
	selfScope := biz.OrgScope{CreatedBy: "user:" + userAdminID.String()}
	e.apps.EXPECT().ListApps(gomock.Any(), tenantA, listing.Query{}, selfScope).Return(nil, nil)
	e.apps.EXPECT().CountApps(gomock.Any(), tenantA, gomock.Any(), selfScope).Return(int64(0), nil)
	list, err = e.uc.List(ctx, listing.Query{})
	require.NoError(t, err)
	assert.Empty(t, list.Apps)

	e = newAppEnv(t)
	ctx = e.admin()
	e.apps.EXPECT().ListApps(gomock.Any(), tenantA, gomock.Any(), biz.OrgScope{All: true}).Return(nil, errUserBoom)
	_, err = e.uc.List(ctx, listing.Query{})
	require.ErrorIs(t, err, errUserBoom)

	e = newAppEnv(t)
	ctx = e.admin()
	e.apps.EXPECT().ListApps(gomock.Any(), tenantA, gomock.Any(), gomock.Any()).Return([]*biz.App{appApp()}, nil)
	e.apps.EXPECT().CountApps(gomock.Any(), tenantA, gomock.Any(), gomock.Any()).Return(int64(1), nil)
	e.roles.EXPECT().SubjectRoleIDs(gomock.Any(), tenantA, biz.SubjectApp, gomock.Any()).Return(nil, errUserBoom)
	_, err = e.uc.List(ctx, listing.Query{})
	require.ErrorIs(t, err, errUserBoom)
}

func TestAppDisable(t *testing.T) {
	t.Parallel()
	// 只要求可见：低权限管理员可以禁用高权限应用。
	e := newAppEnv(t)
	ctx := e.low()
	a := appApp()
	e.expectGet(a, biz.LockUpdate)
	e.expectLoad(a, []*biz.Role{hiRole()}, appUser(appOwnerID, userDeptA), false)
	updated := appWith(a, func(x *biz.App) { x.State, x.Revision = biz.AppStateDisabled, 4 })
	e.apps.EXPECT().SetAppState(gomock.Any(), tenantA, appID, biz.AppStateDisabled).Return(updated, nil)
	e.expectKeys("ak-1", "ak-2")
	e.expectLockTenant()
	v, err := e.uc.Disable(ctx, appID, 3)
	require.NoError(t, err)
	assert.Equal(t, updated, v.App)
	assert.Equal(t, []uuid.UUID{appRoleHi}, v.RoleIDs)
	assert.Equal(t, []biz.AppChanged{{AppID: appID, AccessKeyIDs: []string{"ak-1", "ak-2"}, Change: biz.AppDisabled}},
		e.appChanges())
	require.Equal(t, []string{"app.disabled"}, e.auditActions())
	got := e.auditor.entries[0]
	assert.Equal(t, biz.AppStateActive, got.Old.(*biz.AppView).App.State)
	assert.Same(t, v, got.New)
	assert.Equal(t, []string{"state"}, got.ChangedFields)

	// 已禁用时幂等：不写入、不发布、不审计（etag 仍校验）。
	e = newAppEnv(t)
	ctx = e.admin()
	e.expectGet(updated, biz.LockUpdate)
	e.expectLoad(updated, []*biz.Role{hiRole()}, appUser(appOwnerID, userDeptA), false)
	e.expectLockTenant()
	v, err = e.uc.Disable(ctx, appID, 4)
	require.NoError(t, err)
	assert.Equal(t, int64(4), v.App.Revision)
	assert.Empty(t, e.events.events)
	assert.Empty(t, e.auditor.entries)

	cases := []struct {
		name   string
		caller func(e *appEnv) context.Context
		rev    int64
		owner  *biz.User
		reason string
	}{
		{name: "etag 冲突", caller: (*appEnv).admin, rev: 2, owner: appUser(appOwnerID, userDeptA), reason: "CONFLICT"},
		{name: "不可见", caller: (*appEnv).dept, owner: appUser(appOwnerID, userDeptB), reason: "APP_NOT_FOUND"},
	}
	for _, tc := range cases {
		e := newAppEnv(t)
		ctx := tc.caller(e)
		e.expectGet(a, biz.LockUpdate)
		e.expectLoad(a, []*biz.Role{hiRole()}, tc.owner, false)
		e.expectLockTenant()
		_, err := e.uc.Disable(ctx, appID, tc.rev)
		assertAppErr(t, err, tc.reason, nil)
		assert.Empty(t, e.events.events, tc.name)
	}

	e = newAppEnv(t)
	ctx = e.admin()
	e.expectGet(a, biz.LockUpdate)
	e.expectLoad(a, []*biz.Role{hiRole()}, appUser(appOwnerID, userDeptA), false)
	e.apps.EXPECT().SetAppState(gomock.Any(), tenantA, appID, biz.AppStateDisabled).Return(updated, nil)
	e.keys.EXPECT().AccessKeyIDsOfApp(gomock.Any(), tenantA, appID).Return(nil, errUserBoom)
	e.expectLockTenant()
	_, err = e.uc.Disable(ctx, appID, 0)
	require.ErrorIs(t, err, errUserBoom)
}

func TestAppEnable(t *testing.T) {
	t.Parallel()
	disabled := appWith(appApp(), func(x *biz.App) { x.State = biz.AppStateDisabled })
	e := newAppEnv(t)
	ctx := e.admin()
	enabled := appWith(disabled, func(x *biz.App) { x.State, x.Revision = biz.AppStateActive, 4 })
	gomock.InOrder(
		e.expectLockTenant(),
		e.apps.EXPECT().GetApp(gomock.Any(), tenantA, appID, biz.LockUpdate).Return(disabled.Clone(), nil),
	)
	e.expectLoad(disabled, []*biz.Role{lowRole()}, appUser(appOwnerID, userDeptA), true)
	e.apps.EXPECT().SetAppState(gomock.Any(), tenantA, appID, biz.AppStateActive).Return(enabled, nil)
	e.expectKeys()
	v, err := e.uc.Enable(ctx, appID, 3)
	require.NoError(t, err)
	assert.Equal(t, enabled, v.App)
	assert.Equal(t, []biz.AppChanged{{AppID: appID, Change: biz.AppEnabled}}, e.appChanges(), "没有密钥也发布")
	assert.Equal(t, []string{"app.enabled"}, e.auditActions())

	// 已启用时幂等。
	e = newAppEnv(t)
	ctx = e.admin()
	e.expectLockTenant()
	e.expectGet(enabled, biz.LockUpdate)
	e.expectLoad(enabled, []*biz.Role{lowRole()}, appUser(appOwnerID, userDeptA), true)
	_, err = e.uc.Enable(ctx, appID, 0)
	require.NoError(t, err)
	assert.Empty(t, e.auditor.entries)

	disabledOwner := appUser(appOwnerID, userDeptA)
	disabledOwner.State = biz.UserDisabled
	cases := []struct {
		name   string
		caller func(e *appEnv) context.Context
		roles  []*biz.Role
		owner  *biz.User
		reason string
		md     map[string]string
	}{
		{
			name: "高权限应用不可管理", caller: (*appEnv).low, roles: []*biz.Role{hiRole()},
			owner: appUser(appOwnerID, userDeptA), reason: "PERMISSION_NOT_GRANTABLE",
			md: map[string]string{"check": "target", "app_id": appID.String()},
		},
		{
			name: "负责人已禁用", caller: (*appEnv).admin, roles: []*biz.Role{lowRole()}, owner: disabledOwner,
			reason: "PRECONDITION_FAILED", md: map[string]string{"owner": "users/" + appOwnerID.String()},
		},
		{
			name: "负责人已删除", caller: (*appEnv).admin, roles: []*biz.Role{lowRole()},
			reason: "PRECONDITION_FAILED", md: map[string]string{"owner": "users/" + appOwnerID.String()},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newAppEnv(t)
			ctx := tc.caller(e)
			e.expectLockTenant()
			e.expectGet(disabled, biz.LockUpdate)
			e.expectLoad(disabled, tc.roles, tc.owner, true)
			_, err := e.uc.Enable(ctx, appID, 0)
			assertAppErr(t, err, tc.reason, tc.md)
			assert.Empty(t, e.auditor.entries)
		})
	}

	e = newAppEnv(t)
	ctx = e.admin()
	e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), tenantA).Return(nil, errUserBoom)
	_, err = e.uc.Enable(ctx, appID, 0)
	require.ErrorIs(t, err, errUserBoom)
}

func TestAppDelete(t *testing.T) {
	t.Parallel()
	expired := appNow.Add(-time.Hour)
	keys := []*biz.AccessKey{
		{ID: uuid.New(), TenantID: tenantA, AppID: appID, AccessKeyID: "ak-1", SecretCipher: []byte("c"), KeyVersion: 1},
		{ID: uuid.New(), TenantID: tenantA, AppID: appID, AccessKeyID: "ak-2", ExpireAt: &expired},
	}
	e := newAppEnv(t)
	ctx := e.admin()
	a := appApp()
	e.expectGet(a, biz.LockUpdate)
	e.expectLoad(a, []*biz.Role{lowRole()}, appUser(appOwnerID, userDeptA), true)
	gomock.InOrder(
		e.keys.EXPECT().DeleteAppAccessKeys(gomock.Any(), tenantA, appID).Return(keys, nil),
		e.roles.EXPECT().DeleteSubjectBindings(gomock.Any(), tenantA, biz.SubjectApp, appID).
			Return([]uuid.UUID{appRoleLow}, nil),
		e.apps.EXPECT().DeleteApp(gomock.Any(), tenantA, appID).Return(nil),
	)
	e.expectLockTenant()
	require.NoError(t, e.uc.Delete(ctx, appID, 3, true))
	assert.Equal(t, []biz.AppChanged{{AppID: appID, AccessKeyIDs: []string{"ak-1", "ak-2"}, Change: biz.AppDeleted}},
		e.appChanges())
	require.Equal(t, []string{"app.deleted", "access_key.deleted", "access_key.deleted"}, e.auditActions())
	assert.Equal(t, []uuid.UUID{appRoleLow}, e.auditor.entries[0].Old.(*biz.AppView).RoleIDs)
	assert.True(t, e.auditor.entries[0].New == nil)
	k0 := e.auditor.entries[1]
	assert.Equal(t, biz.AccessKeyResourceType, k0.ResourceType)
	assert.Equal(t, "apps/"+appID.String()+"/accessKeys/"+keys[0].ID.String(), k0.ResourceName)
	kv := k0.Old.(*biz.AccessKeyView)
	assert.Nil(t, kv.Key.SecretCipher, "审计值不含密文")
	assert.Empty(t, kv.Secret)
	assert.False(t, kv.Expired)
	assert.True(t, e.auditor.entries[2].Old.(*biz.AccessKeyView).Expired)
	assert.Equal(t, []byte("c"), keys[0].SecretCipher, "不修改仓储返回的密钥")

	// 非强制删除：仍有有效密钥时拒绝；只有已过期的密钥时可删。
	e = newAppEnv(t)
	ctx = e.admin()
	e.expectGet(a, biz.LockUpdate)
	e.expectLoad(a, []*biz.Role{lowRole()}, appUser(appOwnerID, userDeptA), true)
	e.keys.EXPECT().CountValidAccessKeys(gomock.Any(), tenantA, appID, appNow).Return(2, nil)
	e.expectLockTenant()
	assertAppErr(t, e.uc.Delete(ctx, appID, 0, false), "PRECONDITION_FAILED", map[string]string{"access_keys": "2"})
	assert.Empty(t, e.auditor.entries)

	e = newAppEnv(t)
	ctx = e.admin()
	e.expectGet(a, biz.LockUpdate)
	e.expectLoad(a, []*biz.Role{lowRole()}, appUser(appOwnerID, userDeptA), true)
	e.keys.EXPECT().CountValidAccessKeys(gomock.Any(), tenantA, appID, appNow).Return(0, nil)
	e.keys.EXPECT().DeleteAppAccessKeys(gomock.Any(), tenantA, appID).Return(keys[1:], nil)
	e.roles.EXPECT().DeleteSubjectBindings(gomock.Any(), tenantA, biz.SubjectApp, appID).Return(nil, nil)
	e.apps.EXPECT().DeleteApp(gomock.Any(), tenantA, appID).Return(nil)
	e.expectLockTenant()
	require.NoError(t, e.uc.Delete(ctx, appID, 0, false))
	assert.Equal(t, []string{"app.deleted", "access_key.deleted"}, e.auditActions())

	cases := []struct {
		name   string
		caller func(e *appEnv) context.Context
		rev    int64
		roles  []*biz.Role
		setup  func(e *appEnv)
		reason string
		is     error
	}{
		{
			name: "高权限应用不可管理", caller: (*appEnv).low, roles: []*biz.Role{hiRole()},
			reason: "PERMISSION_NOT_GRANTABLE",
		},
		{name: "etag 冲突", caller: (*appEnv).admin, rev: 9, roles: []*biz.Role{lowRole()}, reason: "CONFLICT"},
		{
			name: "统计有效密钥失败", caller: (*appEnv).admin, roles: []*biz.Role{lowRole()}, is: errUserBoom,
			setup: func(e *appEnv) {
				e.keys.EXPECT().CountValidAccessKeys(gomock.Any(), tenantA, appID, appNow).Return(0, errUserBoom)
			},
		},
		{
			name: "删除密钥失败", caller: (*appEnv).admin, roles: []*biz.Role{lowRole()}, is: errUserBoom,
			setup: func(e *appEnv) {
				e.keys.EXPECT().CountValidAccessKeys(gomock.Any(), tenantA, appID, appNow).Return(0, nil)
				e.keys.EXPECT().DeleteAppAccessKeys(gomock.Any(), tenantA, appID).Return(nil, errUserBoom)
			},
		},
		{
			name: "删除应用失败", caller: (*appEnv).admin, roles: []*biz.Role{lowRole()}, is: errUserBoom,
			setup: func(e *appEnv) {
				e.keys.EXPECT().CountValidAccessKeys(gomock.Any(), tenantA, appID, appNow).Return(0, nil)
				e.keys.EXPECT().DeleteAppAccessKeys(gomock.Any(), tenantA, appID).Return(nil, nil)
				e.roles.EXPECT().DeleteSubjectBindings(gomock.Any(), tenantA, biz.SubjectApp, appID).Return(nil, nil)
				e.apps.EXPECT().DeleteApp(gomock.Any(), tenantA, appID).Return(errUserBoom)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newAppEnv(t)
			ctx := tc.caller(e)
			e.expectGet(a, biz.LockUpdate)
			e.expectLoad(a, tc.roles, appUser(appOwnerID, userDeptA), true)
			if tc.setup != nil {
				tc.setup(e)
			}
			e.expectLockTenant()
			err := e.uc.Delete(ctx, appID, tc.rev, false)
			if tc.is != nil {
				require.ErrorIs(t, err, tc.is)
				return
			}
			assertAppErr(t, err, tc.reason, nil)
		})
	}
}
