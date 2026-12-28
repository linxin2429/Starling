package service

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/biz/mock"
	"github.com/linxin2429/Starling/services/iam/internal/data/catalog"
)

var userTestTenant = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000aa")

// userSvcEnv 是 UserService 的测试环境：真实 biz 用例 + mock 仓储，调用方为代租户的平台超级管理员
// （不读取角色，便于聚焦 proto ↔ biz 转换）。
type userSvcEnv struct {
	users    *mock.MockUserRepo
	roles    *mock.MockRoleRepo
	deps     *mock.MockDepartmentRepo
	vrepo    *mock.MockVersionRepo
	sessions *mock.MockSessionRevokeRepo
	apps     *mock.MockAppOwnerRepo
	policies *mock.MockPolicyReader
	login    *mock.MockLoginStateStore
	sealer   *mock.MockPIISealer
	hasher   *mock.MockPasswordHasher
	svc      *UserService
	ctx      context.Context
}

func newUserSvcEnv(t *testing.T) *userSvcEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	cat, err := catalog.Load()
	require.NoError(t, err)
	e := &userSvcEnv{
		users: mock.NewMockUserRepo(ctrl), roles: mock.NewMockRoleRepo(ctrl), deps: mock.NewMockDepartmentRepo(ctrl),
		vrepo: mock.NewMockVersionRepo(ctrl), sessions: mock.NewMockSessionRevokeRepo(ctrl),
		apps: mock.NewMockAppOwnerRepo(ctrl), policies: mock.NewMockPolicyReader(ctrl),
		login: mock.NewMockLoginStateStore(ctrl), sealer: mock.NewMockPIISealer(ctrl),
		hasher: mock.NewMockPasswordHasher(ctrl),
	}
	events, auditor, weak := mock.NewMockEventPublisher(ctrl), mock.NewMockAuditor(ctrl),
		mock.NewMockWeakPasswordChecker(ctrl)
	events.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	weak.EXPECT().IsWeak(gomock.Any()).Return(false).AnyTimes()
	e.sealer.EXPECT().Open(gomock.Any(), userTestTenant, gomock.Any(), gomock.Any()).
		Return(biz.UserPII{Email: "zhang@example.com"}, nil).AnyTimes()
	e.sealer.EXPECT().Seal(gomock.Any(), userTestTenant, gomock.Any(), gomock.Any()).
		Return(biz.SealedPII{}, nil).AnyTimes()
	e.hasher.EXPECT().Hash(gomock.Any(), gomock.Any()).Return("h", nil).AnyTimes()
	e.hasher.EXPECT().Verify(gomock.Any(), gomock.Any(), gomock.Any()).Return(false, nil).AnyTimes()
	tx := snapshotTx{}
	uc := biz.NewUserUsecase(biz.UserDeps{
		Tx: tx, Callers: biz.NewCallerResolver(tx, e.roles, e.deps), Grants: biz.NewGrantChecker(cat),
		Users: e.users, Roles: e.roles, Departments: e.deps,
		Versions: biz.NewVersions(e.vrepo, e.sessions, e.apps, events, nil), Events: events, Auditor: auditor,
		Policies: e.policies, Bounds: biz.DefaultPolicyBounds(), Passwords: biz.NewPasswords(e.hasher, weak),
		Sealer: e.sealer, LoginState: e.login, Clock: clock.NewFake(userTestNow), IDs: idgen.V7{},
	})
	pager, err := pagination.NewPager("0123456789abcdef0123456789abcdef", "")
	require.NoError(t, err)
	e.svc = NewUserService(uc, pager)
	e.ctx = principal.WithPrincipal(t.Context(), &principal.Principal{
		Type: principal.TypeUser, ID: uuid.NewString(), TenantID: userTestTenant.String(), PlatformAdmin: true,
	})
	e.vrepo.EXPECT().AdvanceEpochs(gomock.Any(), gomock.Any(), biz.EpochOwner, gomock.Any()).
		DoAndReturn(epochAdvanced).AnyTimes()
	return e
}

func userSvcTarget() *biz.User {
	return &biz.User{
		ID: userTestID, TenantID: userTestTenant, Username: "zhang", State: biz.UserActive, Revision: 3,
		PasswordHash: "h0", DepartmentID: userTestDept, CreatedAt: userTestNow, UpdatedAt: userTestNow,
	}
}

const userTestName = "users/0190f3c2-7a4b-7c3d-8e5f-0000000000b1"

// expectLocked 登记对目标的 FOR UPDATE 读取与角色读取。
func (e *userSvcEnv) expectLocked(u *biz.User) {
	e.users.EXPECT().GetUser(gomock.Any(), userTestTenant, u.ID, biz.LockUpdate).Return(u, nil)
	e.roles.EXPECT().SubjectRoles(gomock.Any(), userTestTenant, biz.SubjectUser, u.ID).Return(nil, nil)
}

func TestUserServiceRead(t *testing.T) {
	t.Parallel()
	e := newUserSvcEnv(t)
	u := userSvcTarget()
	e.users.EXPECT().GetUser(gomock.Any(), userTestTenant, userTestID, biz.LockNone).Return(u, nil)
	e.roles.EXPECT().SubjectRoles(gomock.Any(), userTestTenant, biz.SubjectUser, userTestID).Return(nil, nil)
	got, err := e.svc.GetUser(e.ctx, &iamv1.GetUserRequest{Name: userTestName})
	require.NoError(t, err)
	assert.Equal(t, "z***@example.com", got.GetEmail())
	assert.Equal(t, `"3"`, got.GetEtag())
	_, err = e.svc.GetUser(e.ctx, &iamv1.GetUserRequest{Name: "users/bad"})
	require.ErrorIs(t, err, biz.ErrUserNotFound)
	e.users.EXPECT().GetUser(gomock.Any(), userTestTenant, userTestID, biz.LockNone).Return(nil, biz.ErrUserNotFound)
	_, err = e.svc.GetUser(e.ctx, &iamv1.GetUserRequest{Name: userTestName})
	require.ErrorIs(t, err, biz.ErrUserNotFound)

	// 列表：多取 1 条判断下一页，总数来自 CountUsers。
	rows := []*biz.User{u, userSvcTarget(), userSvcTarget()}
	e.users.EXPECT().ListUsers(gomock.Any(), userTestTenant, gomock.Any(), biz.OrgScope{All: true}).
		DoAndReturn(func(_ context.Context, _ uuid.UUID, q listing.Query, _ biz.OrgScope) ([]*biz.User, error) {
			assert.Equal(t, listing.Page{Offset: 0, Limit: 3}, q.Page)
			assert.Equal(t, []listing.OrderField{{Field: "username"}}, q.OrderBy)
			return rows, nil
		})
	e.users.EXPECT().CountUsers(gomock.Any(), userTestTenant, gomock.Any(), gomock.Any()).Return(int64(9), nil)
	e.roles.EXPECT().SubjectRoleIDs(gomock.Any(), userTestTenant, biz.SubjectUser, gomock.Any()).Return(nil, nil)
	list, err := e.svc.ListUsers(e.ctx, &iamv1.ListUsersRequest{PageSize: 2, OrderBy: "username", Filter: "state = STATE_ACTIVE"})
	require.NoError(t, err)
	assert.Len(t, list.GetUsers(), 2)
	assert.NotEmpty(t, list.GetNextPageToken())
	assert.Equal(t, int32(9), list.GetTotalSize())

	for _, req := range []*iamv1.ListUsersRequest{{Filter: "nope = 1"}, {OrderBy: "email"}, {PageToken: "garbage"}} {
		_, err := e.svc.ListUsers(e.ctx, req)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	}
	_, err = e.svc.ListUsers(t.Context(), &iamv1.ListUsersRequest{})
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
	e.users.EXPECT().ListUsers(gomock.Any(), userTestTenant, gomock.Any(), gomock.Any()).Return(nil, errorx.Internal("X", "x"))
	_, err = e.svc.ListUsers(e.ctx, &iamv1.ListUsersRequest{})
	require.Error(t, err)

	// 批量：非法资源名被省略；全部非法时不查询。
	e.users.EXPECT().GetUsers(gomock.Any(), userTestTenant, []uuid.UUID{userTestID}).Return([]*biz.User{u}, nil)
	e.roles.EXPECT().SubjectRoleIDs(gomock.Any(), userTestTenant, biz.SubjectUser, gomock.Any()).Return(nil, nil)
	batch, err := e.svc.BatchGetUsers(e.ctx, &iamv1.BatchGetUsersRequest{Names: []string{"users/bad", userTestName}})
	require.NoError(t, err)
	assert.Len(t, batch.GetUsers(), 1)
	batch, err = e.svc.BatchGetUsers(e.ctx, &iamv1.BatchGetUsersRequest{Names: []string{"users/bad"}})
	require.NoError(t, err)
	assert.Empty(t, batch.GetUsers())
	_, err = e.svc.BatchGetUsers(e.ctx, &iamv1.BatchGetUsersRequest{})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	e.users.EXPECT().GetUsers(gomock.Any(), userTestTenant, gomock.Any()).Return(nil, errorx.Internal("X", "x"))
	_, err = e.svc.BatchGetUsers(e.ctx, &iamv1.BatchGetUsersRequest{Names: []string{userTestName}})
	require.Error(t, err)
}

func TestUserServiceCreate(t *testing.T) {
	t.Parallel()
	e := newUserSvcEnv(t)
	e.policies.EXPECT().GetSecurityPolicy(gomock.Any(), userTestTenant).Return(nil, nil)
	e.deps.EXPECT().GetDepartments(gomock.Any(), userTestTenant, []uuid.UUID{userTestDept}, biz.LockKeyShare).
		Return([]*biz.Department{{ID: userTestDept}}, nil)
	e.users.EXPECT().InsertUsers(gomock.Any(), gomock.Any()).Return(nil)
	e.roles.EXPECT().InsertSubjectBindings(gomock.Any(), userTestTenant, biz.SubjectUser, gomock.Any()).Return(nil)
	got, err := e.svc.CreateUser(e.ctx, &iamv1.CreateUserRequest{User: &iamv1.User{
		Username: "li", Email: "li@example.com", Department: "departments/" + userTestDept.String(),
		Password: "Str0ng-Secret!x",
	}, RequestId: uuid.NewString()})
	require.NoError(t, err)
	assert.Equal(t, "li", got.GetUsername())
	assert.Equal(t, "l***@example.com", got.GetEmail())
	assert.True(t, got.GetPasswordChangeRequired())
	assert.Empty(t, got.GetPassword(), "口令不回显")

	_, err = e.svc.CreateUser(e.ctx, &iamv1.CreateUserRequest{User: &iamv1.User{Roles: []string{"bad"}}})
	require.ErrorIs(t, err, biz.ErrRoleNotFound)
	_, err = e.svc.CreateUser(e.ctx, &iamv1.CreateUserRequest{User: &iamv1.User{}})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))

	e.users.EXPECT().InsertUsers(gomock.Any(), gomock.Any()).Return(nil)
	e.roles.EXPECT().InsertSubjectBindings(gomock.Any(), userTestTenant, biz.SubjectUser, gomock.Any()).Return(nil)
	resp, err := e.svc.BatchCreateUsers(e.ctx, &iamv1.BatchCreateUsersRequest{Requests: []*iamv1.CreateUserRequest{
		{User: &iamv1.User{Username: "a1"}}, {User: &iamv1.User{Username: "b2"}},
	}})
	require.NoError(t, err)
	require.Len(t, resp.GetUsers(), 2)
	assert.Equal(t, "b2", resp.GetUsers()[1].GetUsername())
	_, err = e.svc.BatchCreateUsers(e.ctx, &iamv1.BatchCreateUsersRequest{Requests: []*iamv1.CreateUserRequest{
		{User: &iamv1.User{Department: "x"}},
	}})
	require.ErrorIs(t, err, biz.ErrDepartmentNotFound)
	_, err = e.svc.BatchCreateUsers(e.ctx, &iamv1.BatchCreateUsersRequest{})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
}

func TestUserServiceUpdate(t *testing.T) {
	t.Parallel()
	e := newUserSvcEnv(t)
	u := userSvcTarget()
	e.users.EXPECT().GetUser(gomock.Any(), userTestTenant, userTestID, biz.LockNone).Return(u, nil)
	e.expectLocked(u)
	name := "新名字"
	e.users.EXPECT().UpdateUser(gomock.Any(), userTestTenant, userTestID, biz.UserPatch{DisplayName: &name}).
		Return(&biz.User{ID: userTestID, TenantID: userTestTenant, DisplayName: name, Revision: 4}, nil)
	got, err := e.svc.UpdateUser(e.ctx, &iamv1.UpdateUserRequest{
		User:       &iamv1.User{Name: userTestName, DisplayName: name, Etag: `"3"`, Username: "ignored"},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"display_name"}},
	})
	require.NoError(t, err)
	assert.Equal(t, name, got.GetDisplayName())
	assert.Equal(t, `"4"`, got.GetEtag())

	_, err = e.svc.UpdateUser(e.ctx, &iamv1.UpdateUserRequest{
		User: &iamv1.User{Name: userTestName}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"username"}},
	})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	_, err = e.svc.UpdateUser(e.ctx, &iamv1.UpdateUserRequest{User: &iamv1.User{Name: "bad", DisplayName: "x"}})
	require.ErrorIs(t, err, biz.ErrUserNotFound)
	_, err = e.svc.UpdateUser(e.ctx, &iamv1.UpdateUserRequest{User: &iamv1.User{Name: userTestName, Etag: "zz"}})
	assert.Equal(t, errorx.ReasonConflict, errorx.ReasonOf(err))
	e.users.EXPECT().GetUser(gomock.Any(), userTestTenant, userTestID, biz.LockNone).Return(nil, biz.ErrUserNotFound)
	_, err = e.svc.UpdateUser(e.ctx, &iamv1.UpdateUserRequest{User: &iamv1.User{Name: userTestName, DisplayName: "x"}})
	require.ErrorIs(t, err, biz.ErrUserNotFound)
}

func TestUserServiceDelete(t *testing.T) {
	t.Parallel()
	e := newUserSvcEnv(t)
	u := userSvcTarget()
	e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), userTestTenant).Return(&biz.TenantSetting{}, nil)
	e.deps.EXPECT().ClearLeader(gomock.Any(), userTestTenant, userTestID).Return(nil, nil)
	e.expectLocked(u)
	e.users.EXPECT().SoftDeleteUser(gomock.Any(), userTestTenant, userTestID).Return(u, nil)
	e.roles.EXPECT().DeleteSubjectBindings(gomock.Any(), userTestTenant, biz.SubjectUser, userTestID).Return(nil, nil)
	e.sessions.EXPECT().RevokeUserSessions(gomock.Any(), userTestTenant, userTestID, gomock.Any(), uuid.Nil).
		Return(nil, nil)
	e.vrepo.EXPECT().BumpPermVersion(gomock.Any(), userTestTenant).
		Return(&biz.TenantSetting{TenantID: userTestTenant, PermVersion: 2, OrgTreeVersion: 1}, nil)
	e.apps.EXPECT().DisableAppsByOwner(gomock.Any(), userTestTenant, userTestID).Return(nil, nil)
	e.login.EXPECT().Unlock(gomock.Any(), biz.LoginSubject{TenantID: userTestTenant, Username: "zhang"}).Return(nil)
	// etag 取自 if-match。
	ctx := metadata.NewIncomingContext(e.ctx, metadata.Pairs("if-match", `"3"`))
	_, err := e.svc.DeleteUser(ctx, &iamv1.DeleteUserRequest{Name: userTestName})
	require.NoError(t, err)

	_, err = e.svc.DeleteUser(e.ctx, &iamv1.DeleteUserRequest{Name: "x"})
	require.ErrorIs(t, err, biz.ErrUserNotFound)
	_, err = e.svc.DeleteUser(e.ctx, &iamv1.DeleteUserRequest{Name: userTestName, Etag: "bad"})
	assert.Equal(t, errorx.ReasonConflict, errorx.ReasonOf(err))
	e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), userTestTenant).Return(nil, biz.ErrTenantNotFound)
	_, err = e.svc.DeleteUser(e.ctx, &iamv1.DeleteUserRequest{Name: userTestName})
	require.ErrorIs(t, err, biz.ErrTenantNotFound)
}

func TestUserServiceStateMethods(t *testing.T) {
	t.Parallel()
	e := newUserSvcEnv(t)
	active := userSvcTarget()
	disabled := userSvcTarget()
	disabled.State = biz.UserDisabled

	e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), userTestTenant).Return(&biz.TenantSetting{}, nil)
	e.expectLocked(disabled)
	got, err := e.svc.DisableUser(e.ctx, &iamv1.DisableUserRequest{Name: userTestName})
	require.NoError(t, err)
	assert.Equal(t, iamv1.User_STATE_DISABLED, got.GetState(), "已禁用时幂等返回")

	e.expectLocked(active)
	got, err = e.svc.EnableUser(e.ctx, &iamv1.EnableUserRequest{Name: userTestName})
	require.NoError(t, err)
	assert.Equal(t, iamv1.User_STATE_ACTIVE, got.GetState())

	e.users.EXPECT().GetUser(gomock.Any(), userTestTenant, userTestID, biz.LockNone).Return(active, nil)
	e.roles.EXPECT().SubjectRoles(gomock.Any(), userTestTenant, biz.SubjectUser, userTestID).Return(nil, nil)
	e.policies.EXPECT().GetSecurityPolicy(gomock.Any(), userTestTenant).Return(nil, nil)
	e.expectLocked(active)
	e.users.EXPECT().SetPassword(gomock.Any(), userTestTenant, userTestID, gomock.Any()).Return(active, nil)
	e.sessions.EXPECT().RevokeUserSessions(gomock.Any(), userTestTenant, userTestID, "password_changed", uuid.Nil).
		Return(nil, nil)
	_, err = e.svc.ResetUserPassword(e.ctx, &iamv1.ResetUserPasswordRequest{
		Name: userTestName, NewPassword: "Str0ng-Secret!x",
	})
	require.NoError(t, err)

	e.expectLocked(active)
	e.login.EXPECT().Unlock(gomock.Any(), gomock.Any()).Return(nil)
	_, err = e.svc.UnlockUser(e.ctx, &iamv1.UnlockUserRequest{Name: userTestName})
	require.NoError(t, err)

	e.users.EXPECT().GetUser(gomock.Any(), userTestTenant, userTestID, biz.LockShare).Return(active, nil)
	e.sessions.EXPECT().RevokeUserSessions(gomock.Any(), userTestTenant, userTestID, "force_logout", uuid.Nil).
		Return([]uuid.UUID{uuid.New()}, nil)
	out, err := e.svc.ForceLogoutUser(e.ctx, &iamv1.ForceLogoutUserRequest{Name: userTestName})
	require.NoError(t, err)
	assert.Equal(t, int32(1), out.GetRevokedSessionCount())

	e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), userTestTenant).Return(&biz.TenantSetting{}, nil)
	e.expectLocked(active)
	_, err = e.svc.AssignUserRoles(e.ctx, &iamv1.AssignUserRolesRequest{Name: userTestName})
	require.NoError(t, err, "角色集合不变时幂等返回")

	// 资源名或引用非法。
	_, err = e.svc.DisableUser(e.ctx, &iamv1.DisableUserRequest{Name: "x"})
	require.ErrorIs(t, err, biz.ErrUserNotFound)
	_, err = e.svc.EnableUser(e.ctx, &iamv1.EnableUserRequest{Name: "x"})
	require.ErrorIs(t, err, biz.ErrUserNotFound)
	_, err = e.svc.ResetUserPassword(e.ctx, &iamv1.ResetUserPasswordRequest{Name: "x"})
	require.ErrorIs(t, err, biz.ErrUserNotFound)
	_, err = e.svc.UnlockUser(e.ctx, &iamv1.UnlockUserRequest{Name: "x"})
	require.ErrorIs(t, err, biz.ErrUserNotFound)
	_, err = e.svc.ForceLogoutUser(e.ctx, &iamv1.ForceLogoutUserRequest{Name: "x"})
	require.ErrorIs(t, err, biz.ErrUserNotFound)
	_, err = e.svc.AssignUserRoles(e.ctx, &iamv1.AssignUserRolesRequest{Name: "x"})
	require.ErrorIs(t, err, biz.ErrUserNotFound)
	_, err = e.svc.AssignUserRoles(e.ctx, &iamv1.AssignUserRolesRequest{Name: userTestName, Roles: []string{"bad"}})
	require.ErrorIs(t, err, biz.ErrRoleNotFound)
	e.users.EXPECT().GetUser(gomock.Any(), userTestTenant, userTestID, biz.LockShare).Return(nil, biz.ErrUserNotFound)
	_, err = e.svc.ForceLogoutUser(e.ctx, &iamv1.ForceLogoutUserRequest{Name: userTestName})
	require.ErrorIs(t, err, biz.ErrUserNotFound)
	e.users.EXPECT().GetUser(gomock.Any(), userTestTenant, userTestID, biz.LockUpdate).Return(nil, biz.ErrUserNotFound)
	_, err = e.svc.UnlockUser(e.ctx, &iamv1.UnlockUserRequest{Name: userTestName})
	require.ErrorIs(t, err, biz.ErrUserNotFound)
}
