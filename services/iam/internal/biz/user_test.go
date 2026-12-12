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
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

func TestMaskPII(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"":                  "",
		"alice@example.com": "a***@example.com",
		"+8613800001234":    "+86*******1234",
		"+12345678":         "+1*****78",
		"abcd":              "a**d",
		"ab":                "**",
		"@x":                "**",
	}
	for in, want := range cases {
		assert.Equal(t, want, biz.MaskPII(in), in)
	}
}

func TestUserGet(t *testing.T) {
	t.Parallel()
	t.Run("返回掩码与角色", func(t *testing.T) {
		t.Parallel()
		e := newUserEnv(t)
		ctx := e.admin()
		u := userWith(userTarget(), func(u *biz.User) {
			until := userNow.Add(time.Minute)
			u.LockedUntil = &until
		})
		padm := e.template(biz.TemplatePlatformSuperAdmin)
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockNone).Return(u, nil)
		e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, userTargetID).
			Return([]*biz.Role{userRole(userRoleOps, biz.DataScopeSelf), padm}, nil)
		v, err := e.uc.Get(ctx, userTargetID)
		require.NoError(t, err)
		assert.Equal(t, "z***@example.com", v.Email)
		assert.Equal(t, "+86*******1234", v.Phone)
		assert.True(t, v.PlatformAdmin)
		assert.True(t, v.Locked)
		assert.Len(t, v.RoleIDs, 2)
		assert.Equal(t, 2, e.tx.snapshots, "解析调用方与读取用户、角色各一个只读快照")
		assert.Empty(t, e.tx.tenants, "读路径不开读写事务")
	})
	t.Run("不可见按不存在处理", func(t *testing.T) {
		t.Parallel()
		e := newUserEnv(t)
		ctx := e.deptAdmin()
		u := userWith(userTarget(), func(u *biz.User) { u.DepartmentID = userDeptB })
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockNone).Return(u, nil)
		_, err := e.uc.Get(ctx, userTargetID)
		assertUserReason(t, err, "USER_NOT_FOUND")
		assert.Equal(t, map[string]string{"user_id": userTargetID.String()}, errorx.From(err).Metadata())
		assert.Zero(t, e.sealer.opens, "不可见用户的 PII 不解密")
	})
	t.Run("错误透传", func(t *testing.T) {
		t.Parallel()
		e := newUserEnv(t)
		ctx := e.admin()
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockNone).Return(nil, biz.ErrUserNotFound)
		_, err := e.uc.Get(ctx, userTargetID)
		require.ErrorIs(t, err, biz.ErrUserNotFound)

		e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockNone).Return(userTarget(), nil)
		e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, userTargetID).Return(nil, errUserBoom)
		_, err = e.uc.Get(ctx, userTargetID)
		require.ErrorIs(t, err, errUserBoom)

		e.sealer.openErr = errUserBoom
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockNone).Return(userTarget(), nil)
		e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, userTargetID).Return(nil, nil)
		_, err = e.uc.Get(ctx, userTargetID)
		require.ErrorIs(t, err, errUserBoom)
	})
	t.Run("没有主体", func(t *testing.T) {
		t.Parallel()
		e := newUserEnv(t)
		_, err := e.uc.Get(t.Context(), userTargetID)
		assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
	})
	t.Run("SELF 调用方只看到自己创建的用户", func(t *testing.T) {
		t.Parallel()
		e := newUserEnv(t)
		ctx := e.self()
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockNone).Return(userTarget(), nil)
		e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, userTargetID).Return(nil, nil)
		_, err := e.uc.Get(ctx, userTargetID)
		require.NoError(t, err, "userTarget 由调用方创建")

		other := userWith(userTarget(), func(u *biz.User) { u.CreatedBy = "user:" + uuid.NewString() })
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockNone).Return(other, nil)
		_, err = e.uc.Get(ctx, userTargetID)
		assertUserReason(t, err, "USER_NOT_FOUND")
	})
	t.Run("展开调用方部门失败", func(t *testing.T) {
		t.Parallel()
		e := newUserEnv(t)
		ctx := e.subtree()
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockNone).Return(userTarget(), nil)
		e.expectExpandFails()
		_, err := e.uc.Get(ctx, userTargetID)
		require.ErrorIs(t, err, errUserBoom)
	})
}

func TestUserList(t *testing.T) {
	t.Parallel()
	t.Run("按可见性列出并补全角色", func(t *testing.T) {
		t.Parallel()
		e := newUserEnv(t)
		ctx := e.deptAdmin()
		q := listing.Query{Filter: []listing.FilterCondition{{Field: "state", Op: listing.OpEq, Value: "STATE_ACTIVE"}}}
		scope := biz.OrgScope{Departments: []uuid.UUID{userDeptA}}
		other := userWith(userTarget(), func(u *biz.User) { u.ID, u.PII = uuid.New(), biz.SealedPII{} })
		e.users.EXPECT().ListUsers(gomock.Any(), tenantA, q, scope).Return([]*biz.User{userTarget(), other}, nil)
		e.users.EXPECT().CountUsers(gomock.Any(), tenantA, q.Filter, scope).Return(int64(7), nil)
		e.roles.EXPECT().SubjectRoleIDs(gomock.Any(), tenantA, biz.SubjectUser, []uuid.UUID{userTargetID, other.ID}).
			Return(map[uuid.UUID][]uuid.UUID{userTargetID: {userRoleView, userRoleOps}}, nil)
		list, err := e.uc.List(ctx, q, 2)
		require.NoError(t, err)
		assert.Equal(t, int64(7), list.Total)
		require.Len(t, list.Users, 2)
		assert.Equal(t, []uuid.UUID{userRoleOps, userRoleView}, list.Users[0].RoleIDs, "角色升序")
		assert.Equal(t, "z***@example.com", list.Users[0].Email)
		assert.Empty(t, list.Users[1].Email)
		assert.False(t, list.Users[0].PlatformAdmin)
		assert.Equal(t, 2, e.sealer.opens)
	})
	t.Run("多取的一行不解密", func(t *testing.T) {
		t.Parallel()
		e := newUserEnv(t)
		ctx := e.admin()
		extra := userWith(userTarget(), func(u *biz.User) { u.ID = uuid.New() })
		e.users.EXPECT().ListUsers(gomock.Any(), tenantA, gomock.Any(), gomock.Any()).
			Return([]*biz.User{userTarget(), extra}, nil)
		e.users.EXPECT().CountUsers(gomock.Any(), tenantA, gomock.Any(), gomock.Any()).Return(int64(5), nil)
		e.roles.EXPECT().SubjectRoleIDs(gomock.Any(), tenantA, biz.SubjectUser, gomock.Any()).Return(nil, nil)
		list, err := e.uc.List(ctx, listing.Query{Page: listing.Page{Limit: 2}}, 1)
		require.NoError(t, err)
		require.Len(t, list.Users, 2, "多取的一行仍返回，供 service 判断下一页")
		assert.Equal(t, "z***@example.com", list.Users[0].Email)
		assert.Equal(t, extra.ID, list.Users[1].User.ID)
		assert.Empty(t, list.Users[1].Email)
		assert.Equal(t, 1, e.sealer.opens, "只解密页内的行")
	})
	t.Run("SELF 调用方按创建者过滤", func(t *testing.T) {
		t.Parallel()
		e := newUserEnv(t)
		ctx := e.self()
		scope := biz.OrgScope{CreatedBy: "user:" + userAdminID.String()}
		e.users.EXPECT().ListUsers(gomock.Any(), tenantA, gomock.Any(), scope).Return(nil, nil)
		e.users.EXPECT().CountUsers(gomock.Any(), tenantA, gomock.Any(), scope).Return(int64(0), nil)
		list, err := e.uc.List(ctx, listing.Query{}, 10)
		require.NoError(t, err)
		assert.Empty(t, list.Users)
	})
	t.Run("平台租户标记平台超级管理员", func(t *testing.T) {
		t.Parallel()
		e := newUserEnv(t)
		ctx := e.as(&principal.Principal{
			Type: principal.TypeUser, ID: userAdminID.String(), TenantID: biz.PlatformTenantID.String(),
			PlatformAdmin: true,
		})
		u := userWith(userTarget(), func(u *biz.User) { u.TenantID = biz.PlatformTenantID })
		padm := e.template(biz.TemplatePlatformSuperAdmin)
		e.users.EXPECT().ListUsers(gomock.Any(), biz.PlatformTenantID, gomock.Any(), biz.OrgScope{All: true}).
			Return([]*biz.User{u}, nil)
		e.users.EXPECT().CountUsers(gomock.Any(), biz.PlatformTenantID, gomock.Any(), gomock.Any()).Return(int64(1), nil)
		e.roles.EXPECT().SubjectRoleIDs(gomock.Any(), biz.PlatformTenantID, biz.SubjectUser, gomock.Any()).
			Return(map[uuid.UUID][]uuid.UUID{userTargetID: {padm.ID}}, nil)
		e.roles.EXPECT().GetRolesByCodes(gomock.Any(), biz.PlatformTenantID, []string{biz.TemplatePlatformSuperAdmin}).
			Return([]*biz.Role{padm}, nil)
		list, err := e.uc.List(ctx, listing.Query{}, 10)
		require.NoError(t, err)
		assert.True(t, list.Users[0].PlatformAdmin)
	})
	t.Run("错误透传", func(t *testing.T) {
		t.Parallel()
		e := newUserEnv(t)
		ctx := e.admin()
		e.users.EXPECT().ListUsers(gomock.Any(), tenantA, gomock.Any(), gomock.Any()).Return(nil, errUserBoom)
		_, err := e.uc.List(ctx, listing.Query{}, 10)
		require.ErrorIs(t, err, errUserBoom)

		e.users.EXPECT().ListUsers(gomock.Any(), tenantA, gomock.Any(), gomock.Any()).Return(nil, nil)
		e.users.EXPECT().CountUsers(gomock.Any(), tenantA, gomock.Any(), gomock.Any()).Return(int64(0), errUserBoom)
		_, err = e.uc.List(ctx, listing.Query{}, 10)
		require.ErrorIs(t, err, errUserBoom)

		e.users.EXPECT().ListUsers(gomock.Any(), tenantA, gomock.Any(), gomock.Any()).
			Return([]*biz.User{userTarget()}, nil)
		e.users.EXPECT().CountUsers(gomock.Any(), tenantA, gomock.Any(), gomock.Any()).Return(int64(1), nil)
		e.roles.EXPECT().SubjectRoleIDs(gomock.Any(), tenantA, biz.SubjectUser, gomock.Any()).Return(nil, errUserBoom)
		_, err = e.uc.List(ctx, listing.Query{}, 10)
		require.ErrorIs(t, err, errUserBoom)

		e.sealer.openErr = errUserBoom
		e.users.EXPECT().ListUsers(gomock.Any(), tenantA, gomock.Any(), gomock.Any()).
			Return([]*biz.User{userTarget()}, nil)
		e.users.EXPECT().CountUsers(gomock.Any(), tenantA, gomock.Any(), gomock.Any()).Return(int64(1), nil)
		e.roles.EXPECT().SubjectRoleIDs(gomock.Any(), tenantA, biz.SubjectUser, gomock.Any()).Return(nil, nil)
		_, err = e.uc.List(ctx, listing.Query{}, 10)
		require.ErrorIs(t, err, errUserBoom)
	})
}

func TestUserBatchGet(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	ctx := e.deptAdmin()
	visible := userTarget()
	hidden := userWith(userTarget(), func(u *biz.User) { u.ID, u.DepartmentID = uuid.New(), userDeptB })
	missing := uuid.New()
	e.users.EXPECT().GetUsers(gomock.Any(), tenantA, gomock.Any()).
		DoAndReturn(func(_ any, _ uuid.UUID, ids []uuid.UUID) ([]*biz.User, error) {
			assert.Len(t, ids, 3, "去重")
			return []*biz.User{visible, hidden}, nil
		})
	e.roles.EXPECT().SubjectRoleIDs(gomock.Any(), tenantA, biz.SubjectUser, []uuid.UUID{userTargetID}).
		Return(map[uuid.UUID][]uuid.UUID{}, nil)
	got, err := e.uc.BatchGet(ctx, []uuid.UUID{missing, hidden.ID, userTargetID, userTargetID})
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, userTargetID, got[0].User.ID)

	_, err = e.uc.BatchGet(ctx, nil)
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	_, err = e.uc.BatchGet(ctx, make([]uuid.UUID, biz.MaxBatchUsers+1))
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))

	e.users.EXPECT().GetUsers(gomock.Any(), tenantA, gomock.Any()).Return(nil, errUserBoom)
	_, err = e.uc.BatchGet(ctx, []uuid.UUID{userTargetID})
	require.ErrorIs(t, err, errUserBoom)

	e.sealer.openErr = errUserBoom
	e.users.EXPECT().GetUsers(gomock.Any(), tenantA, gomock.Any()).Return([]*biz.User{visible}, nil)
	e.roles.EXPECT().SubjectRoleIDs(gomock.Any(), tenantA, biz.SubjectUser, gomock.Any()).Return(nil, nil)
	_, err = e.uc.BatchGet(ctx, []uuid.UUID{userTargetID})
	require.ErrorIs(t, err, errUserBoom)
}

func TestUserBatchGetExpandError(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	ctx := e.subtree()
	e.users.EXPECT().GetUsers(gomock.Any(), tenantA, gomock.Any()).Return([]*biz.User{userTarget()}, nil)
	e.expectExpandFails()
	_, err := e.uc.BatchGet(ctx, []uuid.UUID{userTargetID})
	require.ErrorIs(t, err, errUserBoom)
}

func TestUserBatchGetPlatformRoleError(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	ctx := e.as(&principal.Principal{
		Type: principal.TypeUser, ID: userAdminID.String(), TenantID: biz.PlatformTenantID.String(), PlatformAdmin: true,
	})
	u := userWith(userTarget(), func(u *biz.User) { u.TenantID = biz.PlatformTenantID })
	e.users.EXPECT().GetUsers(gomock.Any(), biz.PlatformTenantID, gomock.Any()).Return([]*biz.User{u}, nil)
	e.roles.EXPECT().SubjectRoleIDs(gomock.Any(), biz.PlatformTenantID, biz.SubjectUser, gomock.Any()).Return(nil, nil)
	e.roles.EXPECT().GetRolesByCodes(gomock.Any(), biz.PlatformTenantID, gomock.Any()).Return(nil, errUserBoom)
	_, err := e.uc.BatchGet(ctx, []uuid.UUID{userTargetID})
	require.ErrorIs(t, err, errUserBoom)
}
