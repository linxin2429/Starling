package biz_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

func TestUserDisable(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	ctx := e.admin()
	u := userTarget()
	appID := uuid.New()
	e.expectLockTenant()
	e.expectLocked(u)
	disabled := userWith(u, func(x *biz.User) { x.State, x.Revision = biz.UserDisabled, 4 })
	e.users.EXPECT().SetUserState(gomock.Any(), tenantA, userTargetID, biz.UserDisabled).Return(disabled, nil)
	e.sessions.EXPECT().RevokeUserSessions(gomock.Any(), tenantA, userTargetID, "user_disabled", uuid.Nil).
		Return([]uuid.UUID{uuid.New()}, nil)
	e.vrepo.EXPECT().AdvanceEpochs(gomock.Any(), tenantA, biz.EpochOwner, userTargetID).
		Return([]biz.EpochStep{
			{Kind: biz.EpochUser, ID: userTargetID, After: 14},
			{Kind: biz.EpochApp, ID: appID, After: 25},
		}, nil)
	e.apps.EXPECT().DisableAppsByOwner(gomock.Any(), tenantA, userTargetID).
		Return([]biz.OwnedApp{{AppID: appID, Disabled: true}}, nil)
	v, err := e.uc.Disable(ctx, userTargetID, 3)
	require.NoError(t, err)
	assert.Equal(t, biz.UserDisabled, v.User.State)
	assert.Equal(t, []string{"user.disabled", "app.disabled"}, e.auditActions())
	require.Len(t, e.auditor.epochs, 2)
	assert.Equal(t, &biz.EpochAudit{Kind: biz.EpochUser, Value: 13}, e.auditor.epochs[0].Old)
	assert.Equal(t, "apps/"+appID.String(), e.auditor.epochs[1].ResourceName)
	assert.Equal(t, &biz.EpochAudit{Kind: biz.EpochApp, Value: 25, Reason: "user_disabled"}, e.auditor.epochs[1].New)
	assert.Len(t, e.events.events, 2)

	// 已禁用时幂等：不写入、不审计。
	e2 := newUserEnv(t)
	ctx = e2.admin()
	e2.expectLockTenant()
	e2.expectLocked(disabled)
	v, err = e2.uc.Disable(ctx, userTargetID, 0)
	require.NoError(t, err)
	assert.Equal(t, int64(4), v.User.Revision)
	assert.Empty(t, e2.auditor.entries)
	assert.Empty(t, e2.auditor.epochs)
}

func TestUserDisableErrors(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		self   bool
		padm   bool
		setup  func(e *userEnv, u *biz.User)
		reason string
		err    error
	}{
		{
			name: "不能禁用自己", self: true, reason: "USER_PROTECTED",
			setup: func(e *userEnv, u *biz.User) { e.expectLockTenant(); e.expectLocked(u) },
		},
		{
			name: "padm 也不能禁用平台超级管理员", padm: true, reason: "USER_PROTECTED",
			setup: func(e *userEnv, u *biz.User) {
				e.expectLockTenant()
				e.expectLocked(u, e.template(biz.TemplatePlatformSuperAdmin))
			},
		},
		{
			name: "统计管理员失败", err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.expectLockTenant()
				e.expectLocked(u, e.template(biz.TemplateTenantAdmin))
				e.users.EXPECT().CountActiveUsersWithTemplate(gomock.Any(), tenantA, biz.TemplateTenantAdmin).
					Return(int64(0), errUserBoom)
			},
		},
		{
			name: "读取目标失败", err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.expectLockTenant()
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockUpdate).Return(nil, errUserBoom)
			},
		},
		{
			name: "修改状态失败", err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.expectLockTenant()
				e.expectLocked(u)
				e.users.EXPECT().SetUserState(gomock.Any(), tenantA, u.ID, biz.UserDisabled).Return(nil, errUserBoom)
			},
		},
		{
			name: "吊销会话失败", err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.expectLockTenant()
				e.expectLocked(u)
				e.users.EXPECT().SetUserState(gomock.Any(), tenantA, u.ID, biz.UserDisabled).Return(u, nil)
				e.sessions.EXPECT().RevokeUserSessions(gomock.Any(), tenantA, u.ID, gomock.Any(), uuid.Nil).
					Return(nil, errUserBoom)
			},
		},
		{
			name: "禁用应用失败", err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.expectLockTenant()
				e.expectLocked(u)
				e.users.EXPECT().SetUserState(gomock.Any(), tenantA, u.ID, biz.UserDisabled).Return(u, nil)
				e.sessions.EXPECT().RevokeUserSessions(gomock.Any(), tenantA, u.ID, gomock.Any(), uuid.Nil).Return(nil, nil)
				e.vrepo.EXPECT().AdvanceEpochs(gomock.Any(), tenantA, biz.EpochOwner, u.ID).
					DoAndReturn(epochAdvanced)
				e.expectGrantBroadcast()
				e.apps.EXPECT().DisableAppsByOwner(gomock.Any(), tenantA, u.ID).Return(nil, errUserBoom)
			},
		},
		{
			name: "租户锁失败", err: errUserBoom,
			setup: func(e *userEnv, _ *biz.User) {
				e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), tenantA).Return(nil, errUserBoom)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newUserEnv(t)
			ctx := e.admin()
			if tc.padm {
				ctx = e.padm()
			}
			u := userTarget()
			if tc.self {
				u.ID = userAdminID
			}
			tc.setup(e, u)
			_, err := e.uc.Disable(ctx, u.ID, 0)
			if tc.err != nil {
				require.ErrorIs(t, err, tc.err)
			} else {
				assertUserReason(t, err, tc.reason)
			}
		})
	}
}

func TestUserStatePresentError(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	ctx := e.admin()
	e.expectLocked(userTarget())
	e.sealer.openErr = errUserBoom
	_, err := e.uc.Enable(ctx, userTargetID, 0)
	require.ErrorIs(t, err, errUserBoom, "提交后解密失败时报错")
}

func TestUserEnable(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	ctx := e.admin()
	disabled := userWith(userTarget(), func(x *biz.User) { x.State = biz.UserDisabled })
	e.expectLocked(disabled)
	e.users.EXPECT().SetUserState(gomock.Any(), tenantA, userTargetID, biz.UserActive).Return(userTarget(), nil)
	v, err := e.uc.Enable(ctx, userTargetID, 0)
	require.NoError(t, err)
	assert.True(t, v.User.Active())
	assert.Equal(t, []string{"user.enabled"}, e.auditActions())
	assert.Empty(t, e.events.events, "启用不恢复应用")

	// 已启用时幂等；写入失败透传；不能启用自己。
	e.expectLocked(userTarget())
	_, err = e.uc.Enable(ctx, userTargetID, 0)
	require.NoError(t, err)
	assert.Len(t, e.auditor.entries, 1)

	e.expectLocked(disabled)
	e.users.EXPECT().SetUserState(gomock.Any(), tenantA, userTargetID, biz.UserActive).Return(nil, errUserBoom)
	_, err = e.uc.Enable(ctx, userTargetID, 0)
	require.ErrorIs(t, err, errUserBoom)

	self := userWith(disabled, func(x *biz.User) { x.ID = userAdminID })
	e.expectLocked(self)
	_, err = e.uc.Enable(ctx, userAdminID, 0)
	assertUserReason(t, err, "USER_PROTECTED")

	// 目标不可管理：权限未被覆盖。
	e.expectLocked(disabled, userRole(userRoleOps, biz.DataScopeSelf, "billing:*:*"))
	_, err = e.uc.Enable(ctx, userTargetID, 0)
	assertUserReason(t, err, "PERMISSION_NOT_GRANTABLE")
}

func TestUserResetPassword(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	ctx := e.admin()
	u := userTarget()
	e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockNone).Return(u, nil)
	e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, userTargetID).Return(nil, nil)
	e.policies.EXPECT().GetSecurityPolicy(gomock.Any(), tenantA).Return(nil, nil)
	e.expectLocked(u)
	e.users.EXPECT().SetPassword(gomock.Any(), tenantA, userTargetID, biz.PasswordChange{
		Hash: "h:" + userStrongPassword, History: []string{"h:" + userStrongPassword, "h:Old-Passw0rd!"},
		ChangeRequired: true,
	}).Return(userWith(u, func(x *biz.User) { x.Revision = 4 }), nil)
	e.sessions.EXPECT().RevokeUserSessions(gomock.Any(), tenantA, userTargetID, "password_changed", uuid.Nil).
		Return([]uuid.UUID{uuid.New()}, nil)
	v, err := e.uc.ResetPassword(ctx, userTargetID, userStrongPassword, 3)
	require.NoError(t, err)
	assert.Equal(t, int64(4), v.User.Revision)
	assert.Equal(t, []string{"user.password_reset"}, e.auditActions())
	require.Len(t, e.events.events, 1)
}

func TestUserResetPasswordErrors(t *testing.T) {
	t.Parallel()
	precheck := func(e *userEnv, u *biz.User) {
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockNone).Return(u, nil)
		e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, u.ID).Return(nil, nil)
		e.policies.EXPECT().GetSecurityPolicy(gomock.Any(), tenantA).Return(nil, nil)
	}
	cases := []struct {
		name     string
		password string
		expected int64
		self     bool
		padm     bool
		setup    func(e *userEnv, u *biz.User)
		reason   string
		err      error
	}{
		{name: "口令必填", reason: errorx.ReasonInvalidArgument, setup: func(*userEnv, *biz.User) {}},
		{
			name: "不能重置自己的口令", password: userStrongPassword, self: true, reason: "USER_PROTECTED",
			setup: func(*userEnv, *biz.User) {},
		},
		{
			name: "padm 也不能重置自己的口令", password: userStrongPassword, self: true, padm: true,
			reason: "USER_PROTECTED", setup: func(*userEnv, *biz.User) {},
		},
		{
			name: "前置读取目标不存在", password: userStrongPassword, reason: "USER_NOT_FOUND",
			setup: func(e *userEnv, u *biz.User) {
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockNone).Return(nil, biz.ErrUserNotFound)
			},
		},
		{
			name: "前置读取角色失败", password: userStrongPassword, err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockNone).Return(u, nil)
				e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, u.ID).Return(nil, errUserBoom)
			},
		},
		{
			name: "前置 etag 不匹配", password: userStrongPassword, expected: 2, reason: errorx.ReasonConflict,
			setup: func(e *userEnv, u *biz.User) {
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockNone).Return(u, nil)
				e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, u.ID).Return(nil, nil)
			},
		},
		{
			name: "锁内 etag 不匹配", password: userStrongPassword, expected: 3, reason: errorx.ReasonConflict,
			setup: func(e *userEnv, u *biz.User) {
				precheck(e, u)
				e.expectLocked(userWith(u, func(x *biz.User) { x.Revision = 4 }))
			},
		},
		{
			name: "锁内读取失败", password: userStrongPassword, err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				precheck(e, u)
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockUpdate).Return(nil, errUserBoom)
			},
		},
		{
			name: "锁内读取角色失败", password: userStrongPassword, err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				precheck(e, u)
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockUpdate).Return(u, nil)
				e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, u.ID).Return(nil, errUserBoom)
			},
		},
		{
			name: "复用历史口令", password: "Old-Passw0rd!", reason: "PASSWORD_POLICY_VIOLATED",
			setup: precheck,
		},
		{
			name: "目标不可管理", password: userStrongPassword, reason: "PERMISSION_NOT_GRANTABLE",
			setup: func(e *userEnv, u *biz.User) {
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockNone).Return(u, nil)
				e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, u.ID).
					Return([]*biz.Role{userRole(userRoleOps, biz.DataScopeSelf, "billing:*:*")}, nil)
			},
		},
		{
			name: "读取策略失败", password: userStrongPassword, err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockNone).Return(u, nil)
				e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, u.ID).Return(nil, nil)
				e.policies.EXPECT().GetSecurityPolicy(gomock.Any(), tenantA).Return(nil, errUserBoom)
			},
		},
		{
			name: "口令被并发修改", password: userStrongPassword, reason: errorx.ReasonConflict,
			setup: func(e *userEnv, u *biz.User) {
				precheck(e, u)
				e.expectLocked(userWith(u, func(x *biz.User) { x.PasswordHash = "h:other" }))
			},
		},
		{
			name: "写入失败", password: userStrongPassword, err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				precheck(e, u)
				e.expectLocked(u)
				e.users.EXPECT().SetPassword(gomock.Any(), tenantA, u.ID, gomock.Any()).Return(nil, errUserBoom)
			},
		},
		{
			name: "吊销会话失败", password: userStrongPassword, err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				precheck(e, u)
				e.expectLocked(u)
				e.users.EXPECT().SetPassword(gomock.Any(), tenantA, u.ID, gomock.Any()).Return(u, nil)
				e.sessions.EXPECT().RevokeUserSessions(gomock.Any(), tenantA, u.ID, gomock.Any(), uuid.Nil).
					Return(nil, errUserBoom)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newUserEnv(t)
			ctx := e.admin()
			if tc.padm {
				ctx = e.padm()
			}
			u := userTarget()
			if tc.self {
				u.ID = userAdminID
			}
			tc.setup(e, u)
			_, err := e.uc.ResetPassword(ctx, u.ID, tc.password, tc.expected)
			if tc.err != nil {
				require.ErrorIs(t, err, tc.err)
			} else {
				assertUserReason(t, err, tc.reason)
			}
		})
	}
}

func TestUserUnlock(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	ctx := e.deptAdmin()
	until := userNow.Add(10 * time.Minute)
	locked := userWith(userTarget(), func(x *biz.User) { x.LockedUntil, x.FailedLoginCount = &until, 5 })
	// 只要求可见：目标权限未被覆盖也能解锁。
	e.expectLocked(locked, userRole(userRoleOps, biz.DataScopeSelf, "billing:*:*"))
	e.users.EXPECT().ClearLockout(gomock.Any(), tenantA, userTargetID).Return(userTarget(), nil)
	e.login.EXPECT().Unlock(gomock.Any(), biz.LoginSubject{TenantID: tenantA, Username: "zhang"}).Return(nil)
	v, err := e.uc.Unlock(ctx, userTargetID)
	require.NoError(t, err)
	assert.False(t, v.Locked)
	assert.Equal(t, []string{"user.unlocked"}, e.auditActions())
	assert.True(t, e.auditor.entries[0].Old.(*biz.UserView).Locked)

	// 未锁定：不写库、不审计，但仍清理 Valkey；Valkey 失败返回 UNAVAILABLE。
	e.expectLocked(userTarget())
	e.login.EXPECT().Unlock(gomock.Any(), gomock.Any()).Return(biz.ErrStateUnavailable)
	_, err = e.uc.Unlock(ctx, userTargetID)
	assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
	require.ErrorIs(t, err, biz.ErrStateUnavailable)
	assert.Len(t, e.auditor.entries, 1)

	// 不可见。
	e.expectLocked(userWith(userTarget(), func(x *biz.User) { x.DepartmentID = userDeptB }))
	_, err = e.uc.Unlock(ctx, userTargetID)
	assertUserReason(t, err, "USER_NOT_FOUND")

	// 清除失败。
	e.expectLocked(locked)
	e.users.EXPECT().ClearLockout(gomock.Any(), tenantA, userTargetID).Return(nil, errUserBoom)
	_, err = e.uc.Unlock(ctx, userTargetID)
	require.ErrorIs(t, err, errUserBoom)
}

func TestUserUnlockByUsername(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	actor := biz.SystemActor("iam-cli")
	locked := userWith(userTarget(), func(x *biz.User) { x.FailedLoginCount = 2 })
	e.users.EXPECT().GetUserByUsername(gomock.Any(), tenantA, "zhang", biz.LockUpdate).Return(locked, nil)
	e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, userTargetID).Return(nil, nil)
	e.users.EXPECT().ClearLockout(gomock.Any(), tenantA, userTargetID).Return(userTarget(), nil)
	e.login.EXPECT().Unlock(gomock.Any(), biz.LoginSubject{TenantID: tenantA, Username: "zhang"}).Return(nil)
	u, err := e.uc.UnlockByUsername(t.Context(), tenantA, " Zhang ", actor)
	require.NoError(t, err)
	assert.Equal(t, userTargetID, u.ID)
	// 目标租户与平台租户各一条，都以 actor 记录。
	require.Len(t, e.auditor.entries, 2)
	assert.Equal(t, []uuid.UUID{tenantA, biz.PlatformTenantID}, e.tx.tenants)
	assert.Equal(t, tenantA, e.auditor.entries[0].TenantID)
	platform := e.auditor.entries[1]
	assert.Equal(t, biz.PlatformTenantID, platform.TenantID)
	assert.Equal(t, "user.unlocked", platform.Entity+"."+platform.Action)
	assert.Equal(t, "users/"+userTargetID.String(), platform.ResourceName)
	assert.Same(t, actor, e.auditor.entries[0].Actor)
	assert.Same(t, actor, platform.Actor)

	// 库内未锁定（只清 Valkey）：仍记平台审计。
	e.auditor.entries = nil
	e.users.EXPECT().GetUserByUsername(gomock.Any(), tenantA, "zhang", biz.LockUpdate).Return(userTarget(), nil)
	e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, userTargetID).Return(nil, nil)
	e.login.EXPECT().Unlock(gomock.Any(), gomock.Any()).Return(nil)
	_, err = e.uc.UnlockByUsername(t.Context(), tenantA, "zhang", actor)
	require.NoError(t, err)
	require.Len(t, e.auditor.entries, 1)
	assert.Equal(t, biz.PlatformTenantID, e.auditor.entries[0].TenantID)

	e.users.EXPECT().GetUserByUsername(gomock.Any(), tenantA, "nobody", biz.LockUpdate).Return(nil, biz.ErrUserNotFound)
	_, err = e.uc.UnlockByUsername(t.Context(), tenantA, "nobody", actor)
	require.ErrorIs(t, err, biz.ErrUserNotFound)

	e.users.EXPECT().GetUserByUsername(gomock.Any(), tenantA, "zhang", biz.LockUpdate).Return(userTarget(), nil)
	e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, userTargetID).Return(nil, errUserBoom)
	_, err = e.uc.UnlockByUsername(t.Context(), tenantA, "zhang", actor)
	require.ErrorIs(t, err, errUserBoom)

	e.users.EXPECT().GetUserByUsername(gomock.Any(), tenantA, "zhang", biz.LockUpdate).Return(userTarget(), nil)
	e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, userTargetID).Return(nil, nil)
	e.login.EXPECT().Unlock(gomock.Any(), gomock.Any()).Return(biz.ErrStateUnavailable)
	_, err = e.uc.UnlockByUsername(t.Context(), tenantA, "zhang", actor)
	assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))

	// 审计失败：库内有变化时在目标租户事务内失败；库内未锁定时平台审计失败。两种情况都不清 Valkey。
	e.auditor.err = errUserBoom
	e.users.EXPECT().GetUserByUsername(gomock.Any(), tenantA, "zhang", biz.LockUpdate).Return(locked, nil)
	e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, userTargetID).Return(nil, nil)
	e.users.EXPECT().ClearLockout(gomock.Any(), tenantA, userTargetID).Return(userTarget(), nil)
	_, err = e.uc.UnlockByUsername(t.Context(), tenantA, "zhang", actor)
	require.ErrorIs(t, err, errUserBoom)

	e.users.EXPECT().GetUserByUsername(gomock.Any(), tenantA, "zhang", biz.LockUpdate).Return(userTarget(), nil)
	e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, userTargetID).Return(nil, nil)
	_, err = e.uc.UnlockByUsername(t.Context(), tenantA, "zhang", actor)
	require.ErrorIs(t, err, errUserBoom)
}

func TestUserForceLogout(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	ctx := e.deptAdmin()
	e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockShare).Return(userTarget(), nil)
	e.sessions.EXPECT().RevokeUserSessions(gomock.Any(), tenantA, userTargetID, "force_logout", uuid.Nil).
		Return([]uuid.UUID{uuid.New(), uuid.New()}, nil)
	n, err := e.uc.ForceLogout(ctx, userTargetID)
	require.NoError(t, err)
	assert.Equal(t, 2, n)
	assert.Equal(t, []string{"user.force_logged_out"}, e.auditActions())

	// 没有有效会话不审计；不可见；吊销失败。
	e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockShare).Return(userTarget(), nil)
	e.sessions.EXPECT().RevokeUserSessions(gomock.Any(), tenantA, userTargetID, gomock.Any(), uuid.Nil).Return(nil, nil)
	n, err = e.uc.ForceLogout(ctx, userTargetID)
	require.NoError(t, err)
	assert.Zero(t, n)
	assert.Len(t, e.auditor.entries, 1)

	e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockShare).
		Return(userWith(userTarget(), func(x *biz.User) { x.DepartmentID = uuid.Nil }), nil)
	_, err = e.uc.ForceLogout(ctx, userTargetID)
	assertUserReason(t, err, "USER_NOT_FOUND")

	e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockShare).Return(userTarget(), nil)
	e.sessions.EXPECT().RevokeUserSessions(gomock.Any(), tenantA, userTargetID, gomock.Any(), uuid.Nil).
		Return(nil, errUserBoom)
	_, err = e.uc.ForceLogout(ctx, userTargetID)
	require.ErrorIs(t, err, errUserBoom)

	e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockShare).Return(nil, errUserBoom)
	_, err = e.uc.ForceLogout(ctx, userTargetID)
	require.ErrorIs(t, err, errUserBoom)
}

func TestUserAssignRoles(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	ctx := e.admin()
	u := userTarget()
	ops := userRole(userRoleOps, biz.DataScopeSelf, "device:device:read")
	view := userRole(userRoleView, biz.DataScopeSelf, "iam:user:read")
	e.expectLockTenant()
	e.roles.EXPECT().GetRoles(gomock.Any(), tenantA, []uuid.UUID{userRoleOps, userRoleView}, biz.LockKeyShare).
		Return([]*biz.Role{ops, view}, nil)
	e.expectLocked(u, view)
	e.roles.EXPECT().ReplaceSubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, userTargetID,
		[]uuid.UUID{userRoleOps, userRoleView}).Return([]uuid.UUID{userRoleOps}, nil, nil)
	e.users.EXPECT().UpdateUser(gomock.Any(), tenantA, userTargetID, biz.UserPatch{}).
		Return(userWith(u, func(x *biz.User) { x.Revision = 4 }), nil)
	e.vrepo.EXPECT().BumpUserAuthzVersion(gomock.Any(), tenantA, userTargetID).Return(int64(2), nil)
	v, err := e.uc.AssignRoles(ctx, userTargetID, []uuid.UUID{userRoleView, userRoleOps, userRoleOps}, 3)
	require.NoError(t, err)
	assert.Equal(t, []uuid.UUID{userRoleOps, userRoleView}, v.RoleIDs)
	assert.Equal(t, int64(4), v.User.Revision, "角色变化递增 revision")
	assert.Equal(t, []string{"user.roles_assigned"}, e.auditActions())
	assert.Equal(t, []string{"roles"}, e.auditor.entries[0].ChangedFields)
	require.Len(t, e.events.events, 1)
	assert.Equal(t, biz.RevokeUserRolesChanged, e.events.events[0].Payload.(biz.TokenRevoked).Reason)

	// 角色集合不变：幂等。
	e.expectLockTenant()
	e.roles.EXPECT().GetRoles(gomock.Any(), tenantA, []uuid.UUID{userRoleView}, biz.LockKeyShare).
		Return([]*biz.Role{view}, nil)
	e.expectLocked(u, view)
	_, err = e.uc.AssignRoles(ctx, userTargetID, []uuid.UUID{userRoleView}, 0)
	require.NoError(t, err)
	assert.Len(t, e.auditor.entries, 1)
}

func TestUserAssignRolesErrors(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		roles  []uuid.UUID
		self   bool
		setup  func(e *userEnv, u *biz.User)
		reason string
		err    error
	}{
		{
			name: "角色过多", roles: make([]uuid.UUID, biz.MaxRolesPerSubject+1), reason: errorx.ReasonInvalidArgument,
			setup: func(*userEnv, *biz.User) {},
		},
		{
			name: "角色不存在", roles: []uuid.UUID{userRoleOps}, reason: "ROLE_NOT_FOUND",
			setup: func(e *userEnv, _ *biz.User) {
				e.expectLockTenant()
				e.roles.EXPECT().GetRoles(gomock.Any(), tenantA, gomock.Any(), biz.LockKeyShare).Return(nil, nil)
			},
		},
		{
			name: "不能改自己的角色", self: true, reason: "USER_PROTECTED",
			setup: func(e *userEnv, u *biz.User) { e.expectLockTenant(); e.expectLocked(u) },
		},
		{
			name: "不能移除最后一个系统管理员", reason: "USER_PROTECTED",
			setup: func(e *userEnv, u *biz.User) {
				e.expectLockTenant()
				e.expectLocked(u, e.template(biz.TemplateTenantAdmin))
				e.users.EXPECT().CountActiveUsersWithTemplate(gomock.Any(), tenantA, biz.TemplateTenantAdmin).
					Return(int64(1), nil)
			},
		},
		{
			name: "新增角色不可授予", roles: []uuid.UUID{userRoleOps}, reason: "PERMISSION_NOT_GRANTABLE",
			setup: func(e *userEnv, u *biz.User) {
				e.expectLockTenant()
				e.roles.EXPECT().GetRoles(gomock.Any(), tenantA, gomock.Any(), biz.LockKeyShare).
					Return([]*biz.Role{userRole(userRoleOps, biz.DataScopeSelf, "billing:*:*")}, nil)
				e.expectLocked(u)
			},
		},
		{
			name: "替换绑定失败", roles: []uuid.UUID{userRoleOps}, err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.expectLockTenant()
				e.roles.EXPECT().GetRoles(gomock.Any(), tenantA, gomock.Any(), biz.LockKeyShare).
					Return([]*biz.Role{userRole(userRoleOps, biz.DataScopeSelf)}, nil)
				e.expectLocked(u)
				e.roles.EXPECT().ReplaceSubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, u.ID, gomock.Any()).
					Return(nil, nil, errUserBoom)
			},
		},
		{
			name: "递增 revision 失败", roles: []uuid.UUID{userRoleOps}, err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.expectLockTenant()
				e.roles.EXPECT().GetRoles(gomock.Any(), tenantA, gomock.Any(), biz.LockKeyShare).
					Return([]*biz.Role{userRole(userRoleOps, biz.DataScopeSelf)}, nil)
				e.expectLocked(u)
				e.roles.EXPECT().ReplaceSubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, u.ID, gomock.Any()).
					Return(nil, nil, nil)
				e.users.EXPECT().UpdateUser(gomock.Any(), tenantA, u.ID, biz.UserPatch{}).Return(nil, errUserBoom)
			},
		},
		{
			name: "递增用户版本失败", roles: []uuid.UUID{userRoleOps}, err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.expectLockTenant()
				e.roles.EXPECT().GetRoles(gomock.Any(), tenantA, gomock.Any(), biz.LockKeyShare).
					Return([]*biz.Role{userRole(userRoleOps, biz.DataScopeSelf)}, nil)
				e.expectLocked(u)
				e.roles.EXPECT().ReplaceSubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, u.ID, gomock.Any()).
					Return(nil, nil, nil)
				e.users.EXPECT().UpdateUser(gomock.Any(), tenantA, u.ID, biz.UserPatch{}).Return(u, nil)
				e.vrepo.EXPECT().BumpUserAuthzVersion(gomock.Any(), tenantA, u.ID).Return(int64(0), errUserBoom)
			},
		},
		{
			name: "租户锁失败", err: errUserBoom,
			setup: func(e *userEnv, _ *biz.User) {
				e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), tenantA).Return(nil, errUserBoom)
			},
		},
		{
			name: "锁定目标失败", err: errUserBoom,
			setup: func(e *userEnv, u *biz.User) {
				e.expectLockTenant()
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockUpdate).Return(nil, errUserBoom)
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
			_, err := e.uc.AssignRoles(ctx, u.ID, tc.roles, 0)
			if tc.err != nil {
				require.ErrorIs(t, err, tc.err)
			} else {
				assertUserReason(t, err, tc.reason)
			}
			assert.Empty(t, e.auditor.entries)
		})
	}
}

func TestUserWritesRequireCaller(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	ctx := t.Context()
	checks := map[string]error{}
	_, checks["list"] = e.uc.List(ctx, listing.Query{}, 10)
	_, checks["batchGet"] = e.uc.BatchGet(ctx, []uuid.UUID{userTargetID})
	_, checks["create"] = e.uc.Create(ctx, biz.UserCreate{Username: "li"})
	_, checks["update"] = e.uc.Update(ctx, biz.UserUpdate{ID: userTargetID})
	checks["delete"] = e.uc.Delete(ctx, userTargetID, 0)
	_, checks["disable"] = e.uc.Disable(ctx, userTargetID, 0)
	_, checks["enable"] = e.uc.Enable(ctx, userTargetID, 0)
	_, checks["reset"] = e.uc.ResetPassword(ctx, userTargetID, "x", 0)
	_, checks["unlock"] = e.uc.Unlock(ctx, userTargetID)
	_, checks["logout"] = e.uc.ForceLogout(ctx, userTargetID)
	_, checks["assign"] = e.uc.AssignRoles(ctx, userTargetID, nil, 0)
	for name, err := range checks {
		assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err), name)
	}
}
