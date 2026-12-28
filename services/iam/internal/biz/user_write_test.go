package biz_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// userStrongPassword 满足默认口令策略（长度 12、3 类字符、不含登录名）。
const userStrongPassword = "Str0ng-Secret!x"

func userDept(id uuid.UUID) *biz.Department {
	return &biz.Department{
		ID: id, TenantID: tenantA, Kind: biz.DepartmentKindDepartment, Path: biz.ChildDepartmentPath("", id), Depth: 1,
	}
}

func TestUserCreate(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	ctx := e.admin()
	ops := userRole(userRoleOps, biz.DataScopeSelf, "device:device:read")
	e.policies.EXPECT().GetSecurityPolicy(gomock.Any(), tenantA).Return(nil, nil)
	e.roles.EXPECT().GetRoles(gomock.Any(), tenantA, []uuid.UUID{userRoleOps}, biz.LockKeyShare).
		Return([]*biz.Role{ops}, nil)
	e.deps.EXPECT().GetDepartments(gomock.Any(), tenantA, []uuid.UUID{userDeptA}, biz.LockKeyShare).
		Return([]*biz.Department{userDept(userDeptA)}, nil)
	var inserted []*biz.User
	e.users.EXPECT().InsertUsers(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, users []*biz.User) error { inserted = users; return nil })
	e.roles.EXPECT().InsertSubjectBindings(gomock.Any(), tenantA, biz.SubjectUser, gomock.Any()).
		DoAndReturn(func(_ context.Context, _ uuid.UUID, _ biz.SubjectType, b map[uuid.UUID][]uuid.UUID) error {
			assert.Equal(t, map[uuid.UUID][]uuid.UUID{inserted[0].ID: {userRoleOps}}, b)
			return nil
		})
	v, err := e.uc.Create(ctx, biz.UserCreate{
		Username: " Li.Si ", DisplayName: "李四", Email: " LI@Example.com ", Phone: " +8613900001111",
		DepartmentID: userDeptA, RoleIDs: []uuid.UUID{userRoleOps, userRoleOps}, Password: userStrongPassword,
	})
	require.NoError(t, err)
	require.Len(t, inserted, 1)
	u := inserted[0]
	assert.Equal(t, "li.si", u.Username)
	assert.Equal(t, biz.UserActive, u.State)
	assert.True(t, u.PasswordChangeRequired)
	assert.Equal(t, "h:"+userStrongPassword, u.PasswordHash)
	assert.Equal(t, []string{u.PasswordHash}, u.PasswordHistory)
	assert.Equal(t, []byte("enc:li@example.com"), u.PII.EmailCipher, "邮箱规范化后加密")
	assert.Equal(t, int64(1), u.Revision)
	assert.Equal(t, int64(1), u.AuthzVersion)
	assert.Equal(t, "user:"+userAdminID.String(), u.CreatedBy)
	assert.Equal(t, userNow, u.CreatedAt)
	assert.Equal(t, "l***@example.com", v.Email)
	assert.Equal(t, "+86*******1111", v.Phone)
	assert.Equal(t, []uuid.UUID{userRoleOps}, v.RoleIDs)
	require.Len(t, e.events.events, 1)
	assert.Equal(t, biz.UserCreated{UserID: u.ID, Username: "li.si", DisplayName: "李四", DepartmentID: userDeptA},
		e.events.events[0].Payload)
	assert.Equal(t, int64(1), e.events.events[0].AggregateVersion)
	assert.Equal(t, []string{"user.created"}, e.auditActions())
	audit := e.auditor.entries[0]
	assert.Nil(t, audit.Old)
	nv, ok := audit.New.(*biz.UserView)
	require.True(t, ok)
	assert.Empty(t, nv.Email, "审计值不含 PII")
	assert.Equal(t, "users/"+u.ID.String(), audit.ResourceName)
}

func TestUserBatchCreateRandomPassword(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	ctx := e.admin()
	var inserted []*biz.User
	e.users.EXPECT().InsertUsers(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, users []*biz.User) error { inserted = users; return nil })
	e.roles.EXPECT().InsertSubjectBindings(gomock.Any(), tenantA, biz.SubjectUser, map[uuid.UUID][]uuid.UUID{}).
		Return(nil)
	views, err := e.uc.BatchCreate(ctx, []biz.UserCreate{{Username: "a1"}, {Username: "b2"}})
	require.NoError(t, err)
	require.Len(t, views, 2)
	require.Len(t, inserted, 2)
	assert.Equal(t, "a1", views[0].User.Username)
	assert.NotEqual(t, inserted[0].PasswordHash, inserted[1].PasswordHash, "随机初始口令互不相同")
	assert.True(t, inserted[0].PII.Empty())
	assert.Len(t, e.events.events, 2)
	assert.Equal(t, []string{"user.created", "user.created"}, e.auditActions())
}

func TestUserCreateBySelfScope(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	ctx := e.self()
	e.users.EXPECT().InsertUsers(gomock.Any(), gomock.Any()).Return(nil)
	e.roles.EXPECT().InsertSubjectBindings(gomock.Any(), tenantA, biz.SubjectUser, map[uuid.UUID][]uuid.UUID{}).
		Return(nil)
	v, err := e.uc.Create(ctx, biz.UserCreate{Username: "li"})
	require.NoError(t, err, "SELF 调用方可以创建无部门的用户（按创建者可见）")
	assert.Equal(t, "user:"+userAdminID.String(), v.User.CreatedBy)

	// SELF 调用方可把用户建在自己创建的部门（该部门对其 GetDepartment 可见）。
	e2 := newUserEnv(t)
	own := userDept(userDeptA)
	own.CreatedBy = "user:" + userAdminID.String()
	e2.deps.EXPECT().GetDepartments(gomock.Any(), tenantA, []uuid.UUID{userDeptA}, biz.LockKeyShare).
		Return([]*biz.Department{own}, nil)
	e2.users.EXPECT().InsertUsers(gomock.Any(), gomock.Any()).Return(nil)
	e2.roles.EXPECT().InsertSubjectBindings(gomock.Any(), tenantA, biz.SubjectUser, map[uuid.UUID][]uuid.UUID{}).
		Return(nil)
	v, err = e2.uc.Create(e2.self(), biz.UserCreate{Username: "li", DepartmentID: userDeptA})
	require.NoError(t, err)
	assert.Equal(t, userDeptA, v.User.DepartmentID)
}

func TestUserCreateErrors(t *testing.T) {
	t.Parallel()
	valid := biz.UserCreate{Username: "li", Password: userStrongPassword, DepartmentID: userDeptA}
	withRole := valid
	withRole.RoleIDs = []uuid.UUID{userRoleOps}
	cases := []struct {
		name   string
		batch  []biz.UserCreate
		in     biz.UserCreate
		dept   bool // 调用方为部门 A 的管理员
		caller func(e *userEnv) context.Context
		setup  func(e *userEnv)
		reason string
		field  string
		err    error
	}{
		{name: "登录名必填", in: biz.UserCreate{}, reason: errorx.ReasonInvalidArgument, field: "field.user.username"},
		{name: "登录名格式", in: biz.UserCreate{Username: "-x"}, reason: errorx.ReasonInvalidArgument},
		{
			name: "角色过多", in: biz.UserCreate{Username: "li", RoleIDs: make([]uuid.UUID, biz.MaxRolesPerSubject+1)},
			reason: errorx.ReasonInvalidArgument,
		},
		{
			name: "批量内重复", batch: []biz.UserCreate{{Username: "li"}, {Username: "LI"}},
			reason: "USERNAME_DUPLICATED",
		},
		{
			name: "批量字段路径", batch: []biz.UserCreate{{Username: "li"}, {}}, reason: errorx.ReasonInvalidArgument,
			field: "field.requests[1].user.username",
		},
		{name: "批量为空", batch: []biz.UserCreate{}, reason: errorx.ReasonInvalidArgument},
		{
			name: "读取策略失败", in: valid, err: errUserBoom,
			setup: func(e *userEnv) {
				e.policies.EXPECT().GetSecurityPolicy(gomock.Any(), tenantA).Return(nil, errUserBoom)
			},
		},
		{
			name: "口令不满足策略", in: biz.UserCreate{Username: "li", Password: "short"}, reason: "PASSWORD_POLICY_VIOLATED",
			setup: func(e *userEnv) { e.policies.EXPECT().GetSecurityPolicy(gomock.Any(), tenantA).Return(nil, nil) },
		},
		{
			name: "随机口令哈希失败", in: biz.UserCreate{Username: "li"}, err: errUserBoom,
			setup: func(e *userEnv) { e.hasher.err = errUserBoom },
		},
		{
			name: "加密失败", in: biz.UserCreate{Username: "li"}, err: errUserBoom,
			setup: func(e *userEnv) { e.sealer.sealErr = errUserBoom },
		},
		{
			name: "角色不存在", in: withRole, reason: "ROLE_NOT_FOUND",
			setup: func(e *userEnv) {
				e.policies.EXPECT().GetSecurityPolicy(gomock.Any(), tenantA).Return(nil, nil)
				e.roles.EXPECT().GetRoles(gomock.Any(), tenantA, gomock.Any(), biz.LockKeyShare).Return(nil, nil)
			},
		},
		{
			name: "读取角色失败", in: withRole, err: errUserBoom,
			setup: func(e *userEnv) {
				e.policies.EXPECT().GetSecurityPolicy(gomock.Any(), tenantA).Return(nil, nil)
				e.roles.EXPECT().GetRoles(gomock.Any(), tenantA, gomock.Any(), biz.LockKeyShare).Return(nil, errUserBoom)
			},
		},
		{
			name: "部门不存在", in: valid, reason: "DEPARTMENT_NOT_FOUND",
			setup: func(e *userEnv) {
				e.policies.EXPECT().GetSecurityPolicy(gomock.Any(), tenantA).Return(nil, nil)
				e.deps.EXPECT().GetDepartments(gomock.Any(), tenantA, gomock.Any(), biz.LockKeyShare).Return(nil, nil)
			},
		},
		{
			name: "读取部门失败", in: valid, err: errUserBoom,
			setup: func(e *userEnv) {
				e.policies.EXPECT().GetSecurityPolicy(gomock.Any(), tenantA).Return(nil, nil)
				e.deps.EXPECT().GetDepartments(gomock.Any(), tenantA, gomock.Any(), biz.LockKeyShare).
					Return(nil, errUserBoom)
			},
		},
		{
			name: "部门不可见", in: biz.UserCreate{Username: "li", DepartmentID: userDeptB}, dept: true,
			reason: "DEPARTMENT_NOT_FOUND",
			setup: func(e *userEnv) {
				e.deps.EXPECT().GetDepartments(gomock.Any(), tenantA, gomock.Any(), biz.LockKeyShare).
					Return([]*biz.Department{userDept(userDeptB)}, nil)
			},
		},
		{
			name: "部门类调用方必须指定部门", in: biz.UserCreate{Username: "li"}, dept: true,
			reason: errorx.ReasonInvalidArgument, field: "field.user.department",
		},
		{
			// SELF 按创建者判定部门可见性（与 GetDepartment 一致）：他人创建的部门不可见。
			name: "SELF 调用方不能指定他人创建的部门", in: biz.UserCreate{Username: "li", DepartmentID: userDeptA},
			caller: (*userEnv).self, reason: "DEPARTMENT_NOT_FOUND",
			setup: func(e *userEnv) {
				e.deps.EXPECT().GetDepartments(gomock.Any(), tenantA, gomock.Any(), biz.LockKeyShare).
					Return([]*biz.Department{userDept(userDeptA)}, nil)
			},
		},
		{
			name: "子树外的部门不可见", in: biz.UserCreate{Username: "li", DepartmentID: userDeptB},
			caller: (*userEnv).subtree, reason: "DEPARTMENT_NOT_FOUND",
			setup: func(e *userEnv) {
				e.deps.EXPECT().GetDepartments(gomock.Any(), tenantA, gomock.Any(), biz.LockKeyShare).
					Return([]*biz.Department{userDept(userDeptB)}, nil)
			},
		},
		{
			name: "平台超级管理员不可分配", in: withRole, reason: "PERMISSION_NOT_GRANTABLE",
			setup: func(e *userEnv) {
				padm := e.template(biz.TemplatePlatformSuperAdmin)
				padm.ID = userRoleOps
				e.policies.EXPECT().GetSecurityPolicy(gomock.Any(), tenantA).Return(nil, nil)
				e.roles.EXPECT().GetRoles(gomock.Any(), tenantA, gomock.Any(), biz.LockKeyShare).
					Return([]*biz.Role{padm}, nil)
				e.deps.EXPECT().GetDepartments(gomock.Any(), tenantA, gomock.Any(), biz.LockKeyShare).
					Return([]*biz.Department{userDept(userDeptA)}, nil)
			},
		},
		{
			name: "登录名已存在", in: valid, reason: "USERNAME_DUPLICATED",
			setup: func(e *userEnv) {
				e.policies.EXPECT().GetSecurityPolicy(gomock.Any(), tenantA).Return(nil, nil)
				e.deps.EXPECT().GetDepartments(gomock.Any(), tenantA, gomock.Any(), biz.LockKeyShare).
					Return([]*biz.Department{userDept(userDeptA)}, nil)
				e.users.EXPECT().InsertUsers(gomock.Any(), gomock.Any()).
					Return(biz.ErrUsernameDuplicated.WithMetadata("username", "li"))
			},
		},
		{
			name: "写入绑定失败", in: valid, err: errUserBoom,
			setup: func(e *userEnv) {
				e.policies.EXPECT().GetSecurityPolicy(gomock.Any(), tenantA).Return(nil, nil)
				e.deps.EXPECT().GetDepartments(gomock.Any(), tenantA, gomock.Any(), biz.LockKeyShare).
					Return([]*biz.Department{userDept(userDeptA)}, nil)
				e.users.EXPECT().InsertUsers(gomock.Any(), gomock.Any()).Return(nil)
				e.roles.EXPECT().InsertSubjectBindings(gomock.Any(), tenantA, biz.SubjectUser, gomock.Any()).
					Return(errUserBoom)
			},
		},
		{
			name: "发布事件失败", in: valid, err: errUserBoom,
			setup: func(e *userEnv) {
				e.events.err = errUserBoom
				e.policies.EXPECT().GetSecurityPolicy(gomock.Any(), tenantA).Return(nil, nil)
				e.deps.EXPECT().GetDepartments(gomock.Any(), tenantA, gomock.Any(), biz.LockKeyShare).
					Return([]*biz.Department{userDept(userDeptA)}, nil)
				e.users.EXPECT().InsertUsers(gomock.Any(), gomock.Any()).Return(nil)
				e.roles.EXPECT().InsertSubjectBindings(gomock.Any(), tenantA, biz.SubjectUser, gomock.Any()).Return(nil)
			},
		},
		{
			name: "审计失败", in: valid, err: errUserBoom,
			setup: func(e *userEnv) {
				e.auditor.err = errUserBoom
				e.policies.EXPECT().GetSecurityPolicy(gomock.Any(), tenantA).Return(nil, nil)
				e.deps.EXPECT().GetDepartments(gomock.Any(), tenantA, gomock.Any(), biz.LockKeyShare).
					Return([]*biz.Department{userDept(userDeptA)}, nil)
				e.users.EXPECT().InsertUsers(gomock.Any(), gomock.Any()).Return(nil)
				e.roles.EXPECT().InsertSubjectBindings(gomock.Any(), tenantA, biz.SubjectUser, gomock.Any()).Return(nil)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newUserEnv(t)
			ctx := e.admin()
			if tc.dept {
				ctx = e.deptAdmin()
			}
			if tc.caller != nil {
				ctx = tc.caller(e)
			}
			if tc.setup != nil {
				tc.setup(e)
			}
			var err error
			if tc.batch != nil {
				_, err = e.uc.BatchCreate(ctx, tc.batch)
			} else {
				_, err = e.uc.Create(ctx, tc.in)
			}
			if tc.err != nil {
				require.ErrorIs(t, err, tc.err)
			} else {
				assertUserReason(t, err, tc.reason)
			}
			if tc.field != "" {
				assert.Contains(t, errorx.From(err).Metadata(), tc.field)
			}
		})
	}
}

// expectUpdateTarget 登记 UpdateUser 的前置读取与锁内读取。
func (e *userEnv) expectUpdateTarget(pre, locked *biz.User, roles ...*biz.Role) {
	e.users.EXPECT().GetUser(gomock.Any(), tenantA, pre.ID, biz.LockNone).Return(pre, nil)
	e.expectLocked(locked, roles...)
}

func TestUserUpdateDisplayName(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	ctx := e.admin()
	u := userTarget()
	e.expectUpdateTarget(u, u)
	name := "张三丰"
	updated := userWith(u, func(x *biz.User) { x.DisplayName, x.Revision = name, 4 })
	e.users.EXPECT().UpdateUser(gomock.Any(), tenantA, userTargetID, biz.UserPatch{DisplayName: &name}).
		Return(updated, nil)
	v, err := e.uc.Update(ctx, biz.UserUpdate{ID: userTargetID, DisplayName: &name, ExpectedRevision: 3})
	require.NoError(t, err)
	assert.Equal(t, int64(4), v.User.Revision)
	assert.Equal(t, "z***@example.com", v.Email)
	assert.Equal(t, []string{"user.updated"}, e.auditActions())
	assert.Equal(t, []string{"display_name"}, e.auditor.entries[0].ChangedFields)
	assert.Empty(t, e.events.events, "未调部门不递增版本")
}

func TestUserUpdateNoop(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	ctx := e.admin()
	u := userTarget()
	e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockNone).Return(u, nil).Times(2)
	e.deps.EXPECT().GetDepartment(gomock.Any(), tenantA, userDeptA, biz.LockKeyShare).Return(userDept(userDeptA), nil)
	e.expectLocked(u)
	name, email, dept := u.DisplayName, "ZHANG@example.com", userDeptA
	v, err := e.uc.Update(ctx, biz.UserUpdate{ID: userTargetID, DisplayName: &name, Email: &email, DepartmentID: &dept})
	require.NoError(t, err)
	assert.Equal(t, int64(3), v.User.Revision)
	assert.Empty(t, e.auditor.entries, "幂等无操作不审计")
	assert.Zero(t, e.sealer.seals, "PII 未变化不重新加密")
}

func TestUserUpdatePIIRetry(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	ctx := e.admin()
	first := userTarget()
	second := userWith(first, func(x *biz.User) {
		x.Revision = 4
		x.PII = userSealed(biz.UserPII{Email: "new@example.com", Phone: "+8613800001234"})
	})
	phone := "+8613911112222"
	// 第一次：事务外读到 revision 3，锁内已是 4，放弃并重试。
	e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockNone).Return(first, nil).Times(2)
	e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockUpdate).Return(second, nil)
	// 第二次：读到 revision 4，合并并保留并发修改的邮箱。
	e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockNone).Return(second, nil).Times(2)
	e.expectLocked(second)
	want := userSealed(biz.UserPII{Email: "new@example.com", Phone: phone})
	e.users.EXPECT().UpdateUser(gomock.Any(), tenantA, userTargetID, biz.UserPatch{PII: &want}).
		Return(userWith(second, func(x *biz.User) { x.PII, x.Revision = want, 5 }), nil)
	v, err := e.uc.Update(ctx, biz.UserUpdate{ID: userTargetID, Phone: &phone})
	require.NoError(t, err)
	assert.Equal(t, "n***@example.com", v.Email)
	assert.Equal(t, []string{"phone"}, e.auditor.entries[0].ChangedFields)
}

func TestUserUpdatePIIConflict(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	ctx := e.admin()
	stale := userTarget()
	fresh := userWith(stale, func(x *biz.User) { x.Revision = 9 })
	email := "x@example.com"
	e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockNone).Return(stale, nil).AnyTimes()
	e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockUpdate).Return(fresh, nil).Times(3)
	_, err := e.uc.Update(ctx, biz.UserUpdate{ID: userTargetID, Email: &email})
	assertUserReason(t, err, errorx.ReasonConflict)
	assert.Equal(t, 3, e.sealer.seals, "每次重试都重新合并加密")
}

func TestUserUpdateDepartment(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	ctx := e.admin()
	u := userTarget()
	e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockNone).Return(u, nil)
	// 调部门：租户锁 → 部门可见性前置读取 → 部门 FOR KEY SHARE → 用户 FOR UPDATE。
	gomock.InOrder(
		e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), tenantA).Return(&biz.TenantSetting{TenantID: tenantA}, nil),
		e.deps.EXPECT().GetDepartment(gomock.Any(), tenantA, userDeptB, biz.LockNone).Return(userDept(userDeptB), nil),
		e.deps.EXPECT().GetDepartment(gomock.Any(), tenantA, userDeptB, biz.LockKeyShare).
			Return(userDept(userDeptB), nil),
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockUpdate).Return(u, nil),
	)
	e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, userTargetID).Return(nil, nil)
	dept := userDeptB
	e.users.EXPECT().UpdateUser(gomock.Any(), tenantA, userTargetID, biz.UserPatch{DepartmentID: &dept}).
		Return(userWith(u, func(x *biz.User) { x.DepartmentID = dept }), nil)
	e.vrepo.EXPECT().BumpUserAuthzVersion(gomock.Any(), tenantA, userTargetID).Return(int64(2), nil)
	e.vrepo.EXPECT().AdvanceEpochs(gomock.Any(), tenantA, biz.EpochOwner, userTargetID).
		DoAndReturn(epochAdvanced)
	e.apps.EXPECT().ListAppsByOwner(gomock.Any(), tenantA, userTargetID).
		Return([]biz.OwnedApp{{AppID: uuid.New()}}, nil)
	_, err := e.uc.Update(ctx, biz.UserUpdate{ID: userTargetID, DepartmentID: &dept})
	require.NoError(t, err)
	require.Len(t, e.events.events, 2)
	assert.Equal(t, biz.TokenRevoked{
		UserID: userTargetID, Reason: biz.RevokeUserDepartmentChanged, RefreshAllowed: true, MinUserVersion: 2,
	}, e.events.events[0].Payload)
	assert.IsType(t, biz.AppChanged{}, e.events.events[1].Payload)
	assert.Equal(t, []string{"department"}, e.auditor.entries[0].ChangedFields)
}

// SELF 调用方可把自己创建的用户调入自己创建的部门（与 GetDepartment 的可见性一致）。
func TestUserUpdateDepartmentBySelfScope(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	ctx := e.self()
	own := "user:" + userAdminID.String()
	u := userWith(userTarget(), func(x *biz.User) { x.CreatedBy = own })
	dept := userDept(userDeptB)
	dept.CreatedBy = own
	e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockNone).Return(u, nil)
	e.expectLockTenant()
	e.deps.EXPECT().GetDepartment(gomock.Any(), tenantA, userDeptB, biz.LockNone).Return(dept, nil)
	e.deps.EXPECT().GetDepartment(gomock.Any(), tenantA, userDeptB, biz.LockKeyShare).Return(dept, nil)
	e.expectLocked(u)
	id := userDeptB
	e.users.EXPECT().UpdateUser(gomock.Any(), tenantA, userTargetID, biz.UserPatch{DepartmentID: &id}).
		Return(userWith(u, func(x *biz.User) { x.DepartmentID = id }), nil)
	e.vrepo.EXPECT().BumpUserAuthzVersion(gomock.Any(), tenantA, userTargetID).Return(int64(2), nil)
	e.vrepo.EXPECT().AdvanceEpochs(gomock.Any(), tenantA, biz.EpochOwner, userTargetID).
		DoAndReturn(epochAdvanced)
	e.apps.EXPECT().ListAppsByOwner(gomock.Any(), tenantA, userTargetID).Return(nil, nil)
	v, err := e.uc.Update(ctx, biz.UserUpdate{ID: userTargetID, DepartmentID: &id})
	require.NoError(t, err)
	assert.Equal(t, userDeptB, v.User.DepartmentID)
}

func TestUserUpdatePresentError(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	ctx := e.admin()
	u := userTarget()
	e.expectUpdateTarget(u, u)
	name := "张三丰"
	e.users.EXPECT().UpdateUser(gomock.Any(), tenantA, userTargetID, gomock.Any()).
		Return(userWith(u, func(x *biz.User) { x.DisplayName = name }), nil)
	e.sealer.openErr = errUserBoom
	_, err := e.uc.Update(ctx, biz.UserUpdate{ID: userTargetID, DisplayName: &name})
	require.ErrorIs(t, err, errUserBoom)
}

func TestUserUpdateErrors(t *testing.T) {
	t.Parallel()
	deptA, deptB, none := userDeptA, userDeptB, uuid.Nil
	name := "x"
	cases := []struct {
		name      string
		in        biz.UserUpdate
		dept      bool
		subtree   bool
		selfScope bool // 调用方为 SELF 范围
		self      bool // 目标就是调用方
		setup     func(e *userEnv, u *biz.User)
		reason    string
		err       error
	}{
		{
			name: "目标不存在", in: biz.UserUpdate{DisplayName: &name}, reason: "USER_NOT_FOUND",
			setup: func(e *userEnv, u *biz.User) {
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockNone).Return(nil, biz.ErrUserNotFound)
			},
		},
		{
			name: "目标不可见", in: biz.UserUpdate{DisplayName: &name}, dept: true, reason: "USER_NOT_FOUND",
			setup: func(e *userEnv, u *biz.User) {
				u.DepartmentID = userDeptB
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockNone).Return(u, nil)
			},
		},
		{
			name: "新部门不存在", in: biz.UserUpdate{DepartmentID: &deptB}, reason: "DEPARTMENT_NOT_FOUND",
			setup: func(e *userEnv, u *biz.User) {
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockNone).Return(u, nil)
				e.expectLockTenant()
				e.deps.EXPECT().GetDepartment(gomock.Any(), tenantA, userDeptB, biz.LockNone).
					Return(nil, biz.ErrDepartmentNotFound)
			},
		},
		{
			// 不锁定范围外的部门：存在与否都返回 DEPARTMENT_NOT_FOUND。
			name: "新部门不可见", in: biz.UserUpdate{DepartmentID: &deptB}, dept: true, reason: "DEPARTMENT_NOT_FOUND",
			setup: func(e *userEnv, u *biz.User) {
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockNone).Return(u, nil)
				e.expectLockTenant()
				e.deps.EXPECT().GetDepartment(gomock.Any(), tenantA, userDeptB, biz.LockNone).
					Return(userDept(userDeptB), nil)
			},
		},
		{
			// SELF 按创建者判定部门可见性：他人创建的部门不可见。
			name: "SELF 不能调入他人创建的部门", in: biz.UserUpdate{DepartmentID: &deptB}, selfScope: true,
			reason: "DEPARTMENT_NOT_FOUND",
			setup: func(e *userEnv, u *biz.User) {
				u.CreatedBy = "user:" + userAdminID.String()
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockNone).Return(u, nil)
				e.expectLockTenant()
				e.deps.EXPECT().GetDepartment(gomock.Any(), tenantA, userDeptB, biz.LockNone).
					Return(userDept(userDeptB), nil)
			},
		},
		{
			name: "租户锁失败", in: biz.UserUpdate{DepartmentID: &deptB}, err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockNone).Return(u, nil)
				e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), tenantA).Return(nil, errUserBoom)
			},
		},
		{
			name: "锁定新部门失败", in: biz.UserUpdate{DepartmentID: &deptB}, err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockNone).Return(u, nil)
				e.expectLockTenant()
				e.deps.EXPECT().GetDepartment(gomock.Any(), tenantA, userDeptB, biz.LockNone).
					Return(userDept(userDeptB), nil)
				e.deps.EXPECT().GetDepartment(gomock.Any(), tenantA, userDeptB, biz.LockKeyShare).
					Return(nil, errUserBoom)
			},
		},
		{
			// 对自己调部门也先判定部门可见性，USER_PROTECTED 不能被用来探测范围外部门是否存在。
			name: "自己调入不可见部门", in: biz.UserUpdate{DepartmentID: &deptB}, dept: true, self: true,
			reason: "DEPARTMENT_NOT_FOUND",
			setup: func(e *userEnv, u *biz.User) {
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockNone).Return(u, nil)
				e.expectLockTenant()
				e.deps.EXPECT().GetDepartment(gomock.Any(), tenantA, userDeptB, biz.LockNone).
					Return(userDept(userDeptB), nil)
			},
		},
		{
			name: "展开调用方部门失败", in: biz.UserUpdate{DisplayName: &name}, subtree: true, err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockNone).Return(u, nil)
				e.expectExpandFails()
			},
		},
		{
			name: "PII 前置读取失败", in: biz.UserUpdate{Email: &name}, err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockNone).Return(nil, errUserBoom)
			},
		},
		{
			name: "部门类调用方不能移出部门", in: biz.UserUpdate{DepartmentID: &none}, dept: true,
			reason: errorx.ReasonInvalidArgument,
			setup: func(e *userEnv, u *biz.User) {
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockNone).Return(u, nil)
				e.expectLockTenant()
				e.expectLocked(u)
			},
		},
		{
			name: "不能修改自己的部门", in: biz.UserUpdate{DepartmentID: &deptB}, self: true, reason: "USER_PROTECTED",
			setup: func(e *userEnv, u *biz.User) {
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockNone).Return(u, nil)
				e.expectLockTenant()
				e.deps.EXPECT().GetDepartment(gomock.Any(), tenantA, userDeptB, biz.LockNone).
					Return(userDept(userDeptB), nil)
				e.deps.EXPECT().GetDepartment(gomock.Any(), tenantA, userDeptB, biz.LockKeyShare).
					Return(userDept(userDeptB), nil)
				e.expectLocked(u)
			},
		},
		{
			// 未持有租户锁时部门被并发改动、本次请求要改回原部门：重试并在第二次先取租户锁。
			name: "部门被并发改动后重试", in: biz.UserUpdate{DepartmentID: &deptA}, err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				moved := userWith(u, func(x *biz.User) { x.DepartmentID, x.Revision = userDeptB, 4 })
				gomock.InOrder(
					e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockNone).Return(u, nil),
					e.deps.EXPECT().GetDepartment(gomock.Any(), tenantA, userDeptA, biz.LockKeyShare).
						Return(userDept(userDeptA), nil),
					e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockUpdate).Return(moved, nil),
					e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockNone).Return(moved, nil),
					e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), tenantA).Return(nil, errUserBoom),
				)
				e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, u.ID).Return(nil, nil)
			},
		},
		{
			name: "etag 不匹配", in: biz.UserUpdate{DisplayName: &name, ExpectedRevision: 2}, reason: errorx.ReasonConflict,
			setup: func(e *userEnv, u *biz.User) { e.expectUpdateTarget(u, u) },
		},
		{
			name: "目标权限未被覆盖", in: biz.UserUpdate{DisplayName: &name}, reason: "PERMISSION_NOT_GRANTABLE",
			setup: func(e *userEnv, u *biz.User) {
				e.expectUpdateTarget(u, u, userRole(userRoleOps, biz.DataScopeSelf, "billing:*:*"))
			},
		},
		{
			name: "锁内读取失败", in: biz.UserUpdate{DisplayName: &name}, err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockNone).Return(u, nil)
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockUpdate).Return(nil, errUserBoom)
			},
		},
		{
			name: "读取角色失败", in: biz.UserUpdate{DisplayName: &name}, err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockNone).Return(u, nil)
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockUpdate).Return(u, nil)
				e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, u.ID).Return(nil, errUserBoom)
			},
		},
		{
			name: "写入失败", in: biz.UserUpdate{DisplayName: &name}, err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.expectUpdateTarget(u, u)
				e.users.EXPECT().UpdateUser(gomock.Any(), tenantA, u.ID, gomock.Any()).Return(nil, errUserBoom)
			},
		},
		{
			name: "递增用户版本失败", in: biz.UserUpdate{DepartmentID: &none}, err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.expectLockTenant()
				e.expectUpdateTarget(u, u)
				e.users.EXPECT().UpdateUser(gomock.Any(), tenantA, u.ID, gomock.Any()).Return(u, nil)
				e.vrepo.EXPECT().BumpUserAuthzVersion(gomock.Any(), tenantA, u.ID).Return(int64(0), errUserBoom)
			},
		},
		{
			name: "通知应用失败", in: biz.UserUpdate{DepartmentID: &none}, err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.expectLockTenant()
				e.expectUpdateTarget(u, u)
				e.users.EXPECT().UpdateUser(gomock.Any(), tenantA, u.ID, gomock.Any()).Return(u, nil)
				e.vrepo.EXPECT().BumpUserAuthzVersion(gomock.Any(), tenantA, u.ID).Return(int64(2), nil)
				e.vrepo.EXPECT().AdvanceEpochs(gomock.Any(), tenantA, biz.EpochOwner, u.ID).
					DoAndReturn(epochAdvanced)
				e.apps.EXPECT().ListAppsByOwner(gomock.Any(), tenantA, u.ID).Return(nil, errUserBoom)
			},
		},
		{
			name: "解密原值失败", in: biz.UserUpdate{Email: &name}, err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.sealer.openErr = errUserBoom
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockNone).Return(u, nil)
			},
		},
		{
			name: "加密失败", in: biz.UserUpdate{Email: &name}, err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.sealer.sealErr = errUserBoom
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockNone).Return(u, nil)
			},
		},
		{
			name: "PII 前置读取不可见", in: biz.UserUpdate{Email: &name}, dept: true, reason: "USER_NOT_FOUND",
			setup: func(e *userEnv, u *biz.User) {
				u.DepartmentID = userDeptB
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockNone).Return(u, nil)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newUserEnv(t)
			ctx := e.admin()
			switch {
			case tc.dept:
				ctx = e.deptAdmin()
			case tc.subtree:
				ctx = e.subtree()
			case tc.selfScope:
				ctx = e.self()
			}
			u := userTarget()
			if tc.self {
				u.ID = userAdminID
			}
			tc.setup(e, u)
			in := tc.in
			in.ID = u.ID
			_, err := e.uc.Update(ctx, in)
			if tc.err != nil {
				require.ErrorIs(t, err, tc.err)
			} else {
				assertUserReason(t, err, tc.reason)
			}
			assert.Empty(t, e.auditor.entries)
		})
	}
}

func TestUserDelete(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	ctx := e.admin()
	u := userTarget()
	admin := e.template(biz.TemplateTenantAdmin)
	dep := userDept(userDeptA)
	dep.Revision = 5
	appID := uuid.New()
	e.expectLockTenant()
	e.deps.EXPECT().ClearLeader(gomock.Any(), tenantA, userTargetID).Return([]*biz.Department{dep}, nil)
	e.expectLocked(u, admin)
	e.users.EXPECT().CountActiveUsersWithTemplate(gomock.Any(), tenantA, biz.TemplateTenantAdmin).Return(int64(2), nil)
	deleted := userWith(u, func(x *biz.User) { x.Revision = 4 })
	e.users.EXPECT().SoftDeleteUser(gomock.Any(), tenantA, userTargetID).Return(deleted, nil)
	e.roles.EXPECT().DeleteSubjectBindings(gomock.Any(), tenantA, biz.SubjectUser, userTargetID).
		Return([]uuid.UUID{admin.ID}, nil)
	e.sessions.EXPECT().RevokeUserSessions(gomock.Any(), tenantA, userTargetID, "user_deleted", uuid.Nil).
		Return([]uuid.UUID{uuid.New()}, nil)
	e.vrepo.EXPECT().AdvanceEpochs(gomock.Any(), tenantA, biz.EpochOwner, userTargetID).
		DoAndReturn(epochAdvanced)
	e.apps.EXPECT().DisableAppsByOwner(gomock.Any(), tenantA, userTargetID).
		Return([]biz.OwnedApp{{AppID: appID, Disabled: true}}, nil)
	e.login.EXPECT().Unlock(gomock.Any(), biz.LoginSubject{TenantID: tenantA, Username: "zhang"}).Return(nil)
	require.NoError(t, e.uc.Delete(ctx, userTargetID, 3))

	assert.Equal(t, []string{"user.deleted", "department.updated", "app.disabled"}, e.auditActions())
	depAudit := e.auditor.entries[1]
	assert.Equal(t, userTargetID, depAudit.Old.(*biz.Department).LeaderUserID)
	assert.Equal(t, int64(4), depAudit.Old.(*biz.Department).Revision)
	assert.Equal(t, "apps/"+appID.String(), e.auditor.entries[2].ResourceName)
	names := make([]string, 0, len(e.events.events))
	for _, ev := range e.events.events {
		entity, action := ev.Payload.EventName()
		names = append(names, entity+"."+action)
	}
	assert.Equal(t, []string{"token.revoked", "app.changed", "user.deleted"}, names)
	assert.Equal(t, int64(4), e.events.events[2].AggregateVersion)
}

func TestUserDeleteLoginStateFailure(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	ctx := e.admin()
	u := userTarget()
	e.expectLockTenant()
	e.deps.EXPECT().ClearLeader(gomock.Any(), tenantA, userTargetID).Return(nil, nil)
	e.expectLocked(u)
	e.users.EXPECT().SoftDeleteUser(gomock.Any(), tenantA, userTargetID).Return(u, nil)
	e.roles.EXPECT().DeleteSubjectBindings(gomock.Any(), tenantA, biz.SubjectUser, userTargetID).Return(nil, nil)
	e.sessions.EXPECT().RevokeUserSessions(gomock.Any(), tenantA, userTargetID, gomock.Any(), uuid.Nil).Return(nil, nil)
	e.vrepo.EXPECT().AdvanceEpochs(gomock.Any(), tenantA, biz.EpochOwner, userTargetID).
		DoAndReturn(epochAdvanced)
	e.expectGrantBroadcast()
	e.apps.EXPECT().DisableAppsByOwner(gomock.Any(), tenantA, userTargetID).Return(nil, nil)
	e.login.EXPECT().Unlock(gomock.Any(), gomock.Any()).Return(biz.ErrStateUnavailable)
	e.metrics.EXPECT().LoginStateCleanupFailed()
	require.NoError(t, e.uc.Delete(ctx, userTargetID, 0), "删除已提交，Valkey 失败不报错")
}

func TestUserDeleteErrors(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		self   bool
		setup  func(e *userEnv, u *biz.User)
		reason string
		err    error
	}{
		{
			name: "租户锁失败", err: errUserBoom,
			setup: func(e *userEnv, _ *biz.User) {
				e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), tenantA).Return(nil, errUserBoom)
			},
		},
		{
			name: "清空负责人失败", err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.expectLockTenant()
				e.deps.EXPECT().ClearLeader(gomock.Any(), tenantA, u.ID).Return(nil, errUserBoom)
			},
		},
		{
			name: "不能删除自己", self: true, reason: "USER_PROTECTED",
			setup: func(e *userEnv, u *biz.User) {
				e.expectLockTenant()
				e.deps.EXPECT().ClearLeader(gomock.Any(), tenantA, u.ID).Return(nil, nil)
				e.expectLocked(u)
			},
		},
		{
			name: "最后一个系统管理员", reason: "USER_PROTECTED",
			setup: func(e *userEnv, u *biz.User) {
				e.expectLockTenant()
				e.deps.EXPECT().ClearLeader(gomock.Any(), tenantA, u.ID).Return(nil, nil)
				e.expectLocked(u, e.template(biz.TemplateTenantAdmin))
				e.users.EXPECT().CountActiveUsersWithTemplate(gomock.Any(), tenantA, biz.TemplateTenantAdmin).
					Return(int64(1), nil)
			},
		},
		{
			name: "etag 不匹配", reason: errorx.ReasonConflict,
			setup: func(e *userEnv, u *biz.User) {
				u.Revision = 8
				e.expectLockTenant()
				e.deps.EXPECT().ClearLeader(gomock.Any(), tenantA, u.ID).Return(nil, nil)
				e.expectLocked(u)
			},
		},
		{
			name: "软删除失败", err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.expectLockTenant()
				e.deps.EXPECT().ClearLeader(gomock.Any(), tenantA, u.ID).Return(nil, nil)
				e.expectLocked(u)
				e.users.EXPECT().SoftDeleteUser(gomock.Any(), tenantA, u.ID).Return(nil, errUserBoom)
			},
		},
		{
			name: "解除绑定失败", err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.expectLockTenant()
				e.deps.EXPECT().ClearLeader(gomock.Any(), tenantA, u.ID).Return(nil, nil)
				e.expectLocked(u)
				e.users.EXPECT().SoftDeleteUser(gomock.Any(), tenantA, u.ID).Return(u, nil)
				e.roles.EXPECT().DeleteSubjectBindings(gomock.Any(), tenantA, biz.SubjectUser, u.ID).
					Return(nil, errUserBoom)
			},
		},
		{
			name: "吊销会话失败", err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.expectLockTenant()
				e.deps.EXPECT().ClearLeader(gomock.Any(), tenantA, u.ID).Return(nil, nil)
				e.expectLocked(u)
				e.users.EXPECT().SoftDeleteUser(gomock.Any(), tenantA, u.ID).Return(u, nil)
				e.roles.EXPECT().DeleteSubjectBindings(gomock.Any(), tenantA, biz.SubjectUser, u.ID).Return(nil, nil)
				e.sessions.EXPECT().RevokeUserSessions(gomock.Any(), tenantA, u.ID, gomock.Any(), uuid.Nil).
					Return(nil, errUserBoom)
			},
		},
		{
			name: "禁用应用失败", err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.expectLockTenant()
				e.deps.EXPECT().ClearLeader(gomock.Any(), tenantA, u.ID).Return(nil, nil)
				e.expectLocked(u)
				e.users.EXPECT().SoftDeleteUser(gomock.Any(), tenantA, u.ID).Return(u, nil)
				e.roles.EXPECT().DeleteSubjectBindings(gomock.Any(), tenantA, biz.SubjectUser, u.ID).Return(nil, nil)
				e.sessions.EXPECT().RevokeUserSessions(gomock.Any(), tenantA, u.ID, gomock.Any(), uuid.Nil).
					Return(nil, nil)
				e.vrepo.EXPECT().AdvanceEpochs(gomock.Any(), tenantA, biz.EpochOwner, u.ID).
					DoAndReturn(epochAdvanced)
				e.expectGrantBroadcast()
				e.apps.EXPECT().DisableAppsByOwner(gomock.Any(), tenantA, u.ID).Return(nil, errUserBoom)
			},
		},
		{
			name: "发布事件失败", err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.events.err = errUserBoom
				e.expectLockTenant()
				e.deps.EXPECT().ClearLeader(gomock.Any(), tenantA, u.ID).Return(nil, nil)
				e.expectLocked(u)
				e.users.EXPECT().SoftDeleteUser(gomock.Any(), tenantA, u.ID).Return(u, nil)
				e.roles.EXPECT().DeleteSubjectBindings(gomock.Any(), tenantA, biz.SubjectUser, u.ID).Return(nil, nil)
				e.sessions.EXPECT().RevokeUserSessions(gomock.Any(), tenantA, u.ID, gomock.Any(), uuid.Nil).
					Return(nil, nil)
				e.vrepo.EXPECT().AdvanceEpochs(gomock.Any(), tenantA, biz.EpochOwner, u.ID).
					DoAndReturn(epochAdvanced)
				e.expectGrantBroadcast()
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newUserEnv(t)
			ctx := e.admin()
			u := userTarget()
			if tc.self {
				u.ID = userAdminID
			}
			tc.setup(e, u)
			err := e.uc.Delete(ctx, u.ID, 3)
			if tc.err != nil {
				require.ErrorIs(t, err, tc.err)
			} else {
				assertUserReason(t, err, tc.reason)
			}
		})
	}
}
